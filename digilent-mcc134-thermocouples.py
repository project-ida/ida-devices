#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""Read MCC134 thermocouples and save daily CSVs under ~/digilent/mcc134/DAQ.

Use --table to select the PostgreSQL table. Saved rows upload in the background.
"""

from __future__ import print_function
from time import sleep
import logging
import argparse
import csv
import sys
import os
from pathlib import Path
from threading import Event, Lock, Thread
import time
from datetime import datetime
from itertools import count
from daqhats import mcc134, HatIDs, HatError, TcTypes

# Add the parent directory (../) to the Python path
parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(parent_dir)

# Add the helper library path
sys.path.append(os.path.expanduser("~/daqhats/examples/python/mcc134"))
from daqhats_utils import select_hat_device

from libs.launch_history import record_launch

# Logging Setup
file_handler = logging.FileHandler("mcc134_log.log")
file_handler.setLevel(logging.ERROR)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        file_handler,
        logging.StreamHandler()
    ]
)

# Constants
CURSOR_BACK_2 = '\x1b[2D'
ERASE_TO_END_OF_LINE = '\x1b[0K'
TEMPERATURE_CHANNELS = [0, 1, 2, 3]
DELAY_BETWEEN_READS = 1  # Seconds

DATA_DIR = Path.home() / "digilent" / "mcc134" / "DAQ"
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
                channels = "{" + ",".join(field or "NaN" for field in fields) + "}"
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


def main():
    """
    Main function to run the MCC 134 thermocouple data acquisition.
    """
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description="MCC 134 Thermocouple DAQ Logging Script")
    parser.add_argument('--table', required=True, help="Name of the database table to log data to.")
    args = parser.parse_args()
    record_launch()
    table_name = args.table  # Assign the passed table name

    fields = ["Timestamp"] + [f"TC_Ch{i} (°C)" for i in TEMPERATURE_CHANNELS]
    csv_log = CsvLogger(table_name, fields, directory=DATA_DIR)

    try:
        # Get an instance of the selected MCC 134 device
        address = select_hat_device(HatIDs.MCC_134)
        hat = mcc134(address)

        # Assign thermocouple types to each channel
        hat.tc_type_write(0, TcTypes.TYPE_K)
        hat.tc_type_write(1, TcTypes.TYPE_K)
        hat.tc_type_write(2, TcTypes.TYPE_T)
        hat.tc_type_write(3, TcTypes.TYPE_K)

        logging.info("MCC 134 Thermocouple DAQ initialized.")
        print('\nAcquiring data ... Press Ctrl-C to abort')

        sample_count = 0

        while True:
            try:
                # Increment sample count
                sample_count += 1

                # Read temperature data
                temperature_data = []
                for channel in TEMPERATURE_CHANNELS:
                    value = hat.t_in_read(channel)
                    if value == mcc134.OPEN_TC_VALUE:
                        logging.warning(f"Channel {channel}: Open thermocouple detected.")
                        temperature_data.append(None)
                    elif value == mcc134.OVERRANGE_TC_VALUE:
                        logging.warning(f"Channel {channel}: Over-range condition.")
                        temperature_data.append(None)
                    elif value == mcc134.COMMON_MODE_TC_VALUE:
                        logging.warning(f"Channel {channel}: Common mode error.")
                        temperature_data.append(None)
                    else:
                        temperature_data.append(value)

                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                # Print collected data
                print(f"{timestamp} Sample {sample_count}")
                for i, temp in enumerate(temperature_data):
                    print(f"  Channel {i}: {'N/A' if temp is None else f'{temp:.2f} °C'}")

                csv_log.append(timestamp, temperature_data)

            except Exception as e:
                logging.error(f"Error during data acquisition: {e}")

            # Wait the specified interval between reads
            sleep(DELAY_BETWEEN_READS)

    except KeyboardInterrupt:
        logging.info("Keyboard interrupt received. Stopping data acquisition.")
    finally:
        csv_log.close()
        logging.info("Resources cleaned up and program terminated.")

if __name__ == '__main__':
    main()
