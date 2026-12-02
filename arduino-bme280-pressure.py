import time
import serial
import logging
import argparse
import csv
import sys
import os
from datetime import datetime
from itertools import count
from pathlib import Path
from threading import Event, Lock, Thread
import re

from libs.launch_history import record_launch

BME_PATTERN = re.compile(
    r"^temperature:(-?\d+\.\d+)\*C\s+pressure:(\d+\.\d+)hPa\s+humidity:(\d+\.\d+)%\s+altitude:(-?\d+\.\d+)m$"
)
DATA_DIR = Path.home() / "arduino" / "bme280" / "DAQ"
CSV_HEADER = ("Timestamp", "Temperature (°C)", "Pressure (hPa)", "Humidity (%)", "Altitude (m)")
DB_RETRY_SECONDS = 5
DB_BATCH_ROWS = 1000
DB_SHUTDOWN_SECONDS = 5

# Add the parent directory (../) to the Python path
parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(parent_dir)

# Logging Setup
file_handler = logging.FileHandler("bme280_log.log")
file_handler.setLevel(logging.ERROR)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        file_handler,
        logging.StreamHandler()
    ]
)

class ArduinoBME280Reader:
    """Reads BME280 environmental data from Arduino via serial."""
    def __init__(self, port):
        try:
            self.ser = serial.Serial(port, 115200, timeout=2)
            time.sleep(2)
            logging.info(f"Connected to Arduino on {port}")
        except serial.SerialException as e:
            logging.error(f"Failed to connect to Arduino on {port}: {e}")
            raise

    def read_line(self):
        try:
            line = self.ser.readline().decode('utf-8').strip()
            return line
        except Exception as e:
            logging.warning(f"Error reading from Arduino: {e}")
            return None


class CsvLogger:
    """Save daily CSVs and upload this session's rows with one bookmark per file."""

    def __init__(self, table):
        import psycopg2
        import psql_credentials as creds

        self.driver = psycopg2
        self.connection_options = dict(
            host=creds.PGHOST, port=creds.PGPORT, dbname=creds.PGDATABASE,
            user=creds.PGUSER, password=creds.PGPASSWORD,
            connect_timeout=3, options="-c statement_timeout=5000",
            keepalives=1, keepalives_idle=5, keepalives_interval=2, keepalives_count=2,
        )
        self.table = table
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self.file = self.writer = self.day = None
        self.days = {}
        self.lock = Lock()
        self.wake = Event()
        self.finished = Event()
        self.shutdown_at = float("inf")
        self.worker = Thread(target=self.upload, name="csv-uploader", daemon=True)
        self.worker.start()

    @staticmethod
    def save_bookmark(path, uploaded):
        bookmark = path.with_suffix(".bookmark")
        temporary = path.with_suffix(".bookmark.tmp")
        with temporary.open("w", encoding="utf-8") as stream:
            stream.write(f"{uploaded}\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, bookmark)

    def open_day(self, day):
        if self.file is not None:
            self.file.close()
        self.file = self.writer = self.day = None
        new_file = day not in self.days
        if new_file:
            for number in count(1):
                stem = day if number == 1 else f"{day}_{number}"
                path = DATA_DIR / f"{stem}.csv"
                if any(path.with_suffix(suffix).exists() for suffix in (".bookmark", ".bookmark.tmp")):
                    continue
                try:
                    stream = path.open("x", newline="", encoding="utf-8")
                except FileExistsError:
                    continue
                break
        else:
            path = self.days[day]["path"]
            stream = path.open("a", newline="", encoding="utf-8")
        writer = csv.writer(stream)
        if new_file:
            try:
                writer.writerow(CSV_HEADER)
                stream.flush()
                os.fsync(stream.fileno())
                offset = os.fstat(stream.fileno()).st_size
                self.save_bookmark(path, 0)
            except OSError:
                stream.close()
                path.unlink()
                raise
            with self.lock:
                self.days[day] = dict(path=path, saved=0, uploaded=0, offset=offset)
            logging.info("CSV logging started. File: %s", path)
        self.file, self.writer, self.day = stream, writer, day

    def append(self, timestamp, fields):
        day = timestamp[:10]
        if day != self.day:
            self.open_day(day)
        position = self.file.tell()
        try:
            self.writer.writerow([timestamp, *fields])
            self.file.flush()
            os.fsync(self.file.fileno())
        except OSError:
            self.file.seek(position)
            self.file.truncate()
            raise
        with self.lock:
            self.days[day]["saved"] += 1
        self.wake.set()

    def read_batch(self, info):
        rows = []
        with info["path"].open("rb") as stream:
            stream.seek(info["offset"])
            for _ in range(min(DB_BATCH_ROWS, info["saved"] - info["uploaded"])):
                line = stream.readline()
                if not line.endswith(b"\n"):
                    raise ValueError(f"Incomplete CSV row in {info['path']}")
                timestamp, *fields = next(csv.reader([line.decode("utf-8")]))
                channels = "{" + ",".join(fields) + "}"
                rows.append((timestamp, channels))
            return rows, stream.tell()

    def upload(self):
        from psycopg2 import sql
        from psycopg2.extras import execute_values

        connection = committed = last_error = None
        try:
            while time.monotonic() < self.shutdown_at:
                self.wake.clear()
                if committed is None:
                    # Scan for pending rows after reading the shutdown flag.
                    stopping = self.finished.is_set()
                    with self.lock:
                        pending = next(((day, dict(info)) for day, info in self.days.items()
                                        if info["saved"] > info["uploaded"]), None)
                    if pending is None:
                        if stopping:
                            break
                        self.wake.wait()
                        continue
                try:
                    if committed is None:
                        day, info = pending
                        rows, offset = self.read_batch(info)
                        if connection is None:
                            connection = self.driver.connect(**self.connection_options)
                            with connection.cursor() as cursor:
                                cursor.execute("SELECT parse_ident(%s)", (self.table,))
                                parts, = cursor.fetchone()
                            table = sql.Identifier(*parts).as_string(connection).replace("%", "%%")
                            insert = f"INSERT INTO {table} (time, channels) VALUES %s"
                        with connection.cursor() as cursor:
                            execute_values(cursor, insert, rows, page_size=DB_BATCH_ROWS)
                        connection.commit()
                        committed = (day, info["path"], info["uploaded"] + len(rows), offset, len(rows))

                    # Keep the committed batch in memory until its bookmark is saved.
                    day, path, uploaded, offset, count = committed
                    self.save_bookmark(path, uploaded)
                    with self.lock:
                        self.days[day].update(uploaded=uploaded, offset=offset)
                    committed = None
                    if count > 1 or last_error:
                        logging.info("Uploaded %s rows from %s. Bookmark is now %s.", count, path.name, uploaded)
                    last_error = None
                except (self.driver.Error, OSError, ValueError, csv.Error) as error:
                    if isinstance(error, self.driver.Error):
                        if connection is not None:
                            connection.close()
                            connection = None
                        source = "Database upload"
                    else:
                        source = "CSV upload progress"
                    if source != last_error:
                        logging.error("%s pending (%s). Retrying in %s seconds.", source, error, DB_RETRY_SECONDS)
                    last_error = source
                    if self.finished.wait(DB_RETRY_SECONDS):
                        if committed is None:
                            break
                        time.sleep(.1)
        finally:
            if connection is not None:
                connection.close()
            if committed is not None:
                logging.error("A database commit succeeded and its CSV bookmark still needs saving.")

    def close(self):
        try:
            if self.file is not None:
                self.file.close()
        finally:
            self.shutdown_at = time.monotonic() + DB_SHUTDOWN_SECONDS
            self.finished.set()
            self.wake.set()
            self.worker.join(DB_SHUTDOWN_SECONDS)
        with self.lock:
            pending = sum(info["saved"] - info["uploaded"] for info in self.days.values())
        if pending:
            logging.info("%s rows are still pending in this session's CSV files.", pending)


def parse_bme280_line(line):
    match = BME_PATTERN.match(line)
    if not match:
        logging.warning(f"Rejected line (format mismatch): '{line}'")
        return None
    try:
        return tuple(map(float, match.groups()))
    except Exception as e:
        logging.warning(f"Unexpected error parsing line: '{line}' — {e}")
        return None


def main():
    parser = argparse.ArgumentParser(description="Arduino BME280 Sensor Logging Script")
    parser.add_argument('--table', required=True, help="Name of the database table to log data to.")
    parser.add_argument('--com', required=True, help="Serial port for the Arduino (e.g., /dev/ttyUSB0).")
    args = parser.parse_args()
    record_launch()

    table_name = args.table
    com_port = args.com

    try:
        bme_reader = ArduinoBME280Reader(com_port)
    except Exception:
        logging.error("Failed to initialize Arduino reader. Exiting.")
        sys.exit(1)

    csv_log = CsvLogger(table_name)
    try:
        while True:
            line = bme_reader.read_line()
            if not line:
                continue

            logging.info(line)
            parsed = parse_bme280_line(line)

            if parsed:
                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                csv_log.append(timestamp, parsed)

            time.sleep(1)

    except KeyboardInterrupt:
        logging.info("Keyboard interrupt received. Stopping data acquisition.")
    finally:
        csv_log.close()
        logging.info("Resources cleaned up and program terminated.")

if __name__ == "__main__":
    main()
