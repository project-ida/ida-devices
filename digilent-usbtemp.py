from __future__ import absolute_import, division, print_function
from builtins import *
import time
import logging
import argparse
from uldaq import TempScale, DaqDeviceInfo, get_daq_device_inventory, InterfaceType, DaqDevice
from pathlib import Path
from threading import Event, Lock, Thread
from datetime import datetime
from itertools import count
import csv
import sys
import os

from libs.launch_history import record_launch

# Add the parent directory (../) to the Python path
parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(parent_dir)

# Setup logging
file_handler = logging.FileHandler("usb_temp_log.log")
file_handler.setLevel(logging.ERROR)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        file_handler,
        logging.StreamHandler()
    ]
)

TEMPERATURE_CHANNELS = [0, 1, 2, 3, 4, 5]

DATA_DIR = Path.home() / "digilent" / "usbtemp" / "DAQ"

DB_RETRY_SECONDS = 5
DB_BATCH_ROWS = 1000
DB_SHUTDOWN_SECONDS = 5


class CsvLogger:
    """Save daily CSVs and upload this session's rows with one bookmark per file."""

    def __init__(self, table, header, directory="."):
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
        self.header = header
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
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
                path = self.directory / f"{stem}.csv"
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
                writer.writerow(self.header)
                stream.flush()
                os.fsync(stream.fileno())
                offset = os.fstat(stream.fileno()).st_size
                self.save_bookmark(path, 0)
            except OSError:
                stream.close()
                # The new file has only a header and is still private to this writer.
                path.unlink()
                raise
            with self.lock:
                self.days[day] = dict(path=path, saved=0, uploaded=0, offset=offset)
            logging.info("CSV logging started. File: %s", path)
        self.file, self.writer, self.day = stream, writer, day

    def append(self, timestamp, fields):
        day = timestamp[:10]  # The date of the measurement on the local clock.
        if day != self.day:
            self.open_day(day)
        position = self.file.tell()
        try:
            self.writer.writerow([timestamp] + list(fields))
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
                channels, = fields
                # Match the existing database representation for missing readings.
                channels = channels.replace("NULL", "NaN")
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
                    with self.lock:
                        pending = next(((day, dict(info)) for day, info in self.days.items()
                                        if info["saved"] > info["uploaded"]), None)
                    if pending is None:
                        if self.finished.is_set():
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

                    # Once committed, a failed bookmark write only retries the bookmark.
                    day, path, uploaded, offset, count = committed
                    self.save_bookmark(path, uploaded)
                    with self.lock:
                        self.days[day].update(uploaded=uploaded, offset=offset)
                    committed = None
                    if count > 1 or last_error:
                        logging.info("Database upload: %s rows from %s, bookmark now %s", count, path.name, uploaded)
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
                        logging.error("%s pending: %s. Keeping rows on disk and retrying in %ss.",
                                      source, error, DB_RETRY_SECONDS)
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
        self.shutdown_at = time.monotonic() + DB_SHUTDOWN_SECONDS
        self.finished.set()
        self.wake.set()
        try:
            if self.file is not None:
                self.file.close()
        finally:
            self.worker.join(DB_SHUTDOWN_SECONDS)
        with self.lock:
            pending = sum(info["saved"] - info["uploaded"] for info in self.days.values())
        if pending:
            logging.info("%s rows are still pending in this session's CSV files.", pending)


def prompt_for_temp_device():
    """
    Automatically selects a temperature device if only one is available.
    Prompts the user to select a device if multiple are detected.
    """
    devices = get_daq_device_inventory(InterfaceType.USB)
    num_devices = len(devices)

    if num_devices == 0:
        logging.error("No USB-TEMP devices found. Exiting.")
        raise RuntimeError("No USB-TEMP devices found.")

    if num_devices == 1:
        logging.info(f"Automatically selecting the only available device: {devices[0].product_name}")
        return DaqDevice(devices[0])

    print("Please enter a board number from the following:")
    for i, d in enumerate(devices):
        name = DaqDevice(d).get_descriptor().product_name
        id = DaqDevice(d).get_descriptor().unique_id
        print(f"{i}) {name} ({id})")
    temp_index = int(input("Index of USB-TEMP Device: "))
    return DaqDevice(devices[temp_index])

def read_temperatures(device: DaqDevice):
    """
    Read temperatures from the specified device.
    """
    output = {}
    for c in TEMPERATURE_CHANNELS:
        output[c] = device.get_ai_device().t_in(c, TempScale.CELSIUS)
    return output

def main():
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description="USB-TEMP DAQ Logging Script")
    parser.add_argument('--table', required=True, help="Name of the database table to log data to.")
    args = parser.parse_args()
    record_launch()

    table_name = args.table  # Assign the passed table name

    # Prompt user for temperature device or auto-select if only one is available
    usb_temp = prompt_for_temp_device()
    usb_temp.connect()

    csv_log = None
    try:
        csv_log = CsvLogger(table_name, ["time", "channels"], DATA_DIR)
        while True:
            try:
                # Read temperature data
                temperature_data = read_temperatures(usb_temp)
                
                # Get current timestamp
                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
                
                print(f"\n\n{timestamp}")                
                print(f"\nRaw temperature Data: {temperature_data}")
                
                # Mark out-of-range values as missing in the CSV
                processed_temperatures = []
                
                for ch, temp in temperature_data.items():
                    if temp < -273 or temp > 2000:
                        #logging.info(f"Ch. {ch}: Replacing {temp} with NULL.")
                        processed_temperatures.append(None)  # Use None instead of "NULL"
                        print(f"  Channel {ch}: None")
                    else:
                        processed_temperatures.append(f"{temp:.3f}") 
                        print(f"  Channel {ch}: {temp:.3f} C")
                
                channels_string = "{" + ",".join(
                    "NULL" if v is None else str(v) for v in processed_temperatures
                ) + "}"
                csv_log.append(timestamp, [channels_string])

            except Exception as e:
                logging.error(f"Error during data acquisition: {e}")

            # Wait for 1 second before the next reading
            time.sleep(1)

    except KeyboardInterrupt:
        logging.info("Keyboard interrupt received. Stopping data acquisition.")
    finally:
        try:
            usb_temp.disconnect()
        finally:
            if csv_log is not None:
                csv_log.close()
        logging.info("Resources cleaned up and program terminated.")

if __name__ == "__main__":
    main()
