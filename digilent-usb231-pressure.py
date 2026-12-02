#!/usr/bin/env python
# -*- coding: utf-8 -*-

from __future__ import print_function
from time import sleep
from datetime import datetime
from itertools import count
import csv
import argparse
import numpy as np
import logging
from pathlib import Path
from threading import Event, Lock, Thread
import time
import sys
import os

# --- USB-231-specific imports ---
from mcculw import ul
from mcculw.enums import ScanOptions, FunctionType, Status
from mcculw.device_info import DaqDeviceInfo
from ctypes import cast, POINTER, c_double

from libs.launch_history import record_launch

# Setup logging
file_handler = logging.FileHandler("daq_log.log")
file_handler.setLevel(logging.ERROR)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        file_handler,
        logging.StreamHandler()
    ]
)

DATA_DIR = Path.home() / "digilent" / "usb231" / "DAQ"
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


def start_acquisition(board_num, low_chan, high_chan, total_count, scan_rate, ai_range, memhandle):
    scan_options = ScanOptions.BACKGROUND | ScanOptions.SCALEDATA | ScanOptions.CONTINUOUS

    ul.a_in_scan(board_num, low_chan, high_chan, total_count, scan_rate, ai_range, memhandle, scan_options)

def stop_and_cleanup(board_num):
    ul.stop_background(board_num, FunctionType.AIFUNCTION)

def read_and_display_data(board_num, num_channels, csv_log,
                          resistor_value, pressure_lowest, pressure_highest,
                          memhandle, total_count, scan_rate, aggregation_seconds):

    buffer_size_per_channel = scan_rate * aggregation_seconds
    required_samples = buffer_size_per_channel * num_channels
    aggregation_buffer = np.empty((buffer_size_per_channel, num_channels))
    ctypes_array = cast(memhandle, POINTER(c_double))

    prev_count = 0  # total number of samples previously read

    while True:
        try:
            status, curr_count, curr_index = ul.get_status(board_num, FunctionType.AIFUNCTION)

            if (curr_count - prev_count) < required_samples:
                continue  # not enough new data yet

            # Aggregate 5 seconds' worth of data
            start_index = (curr_index - required_samples) % total_count
            for i in range(buffer_size_per_channel):
                for ch in range(num_channels):
                    idx = (start_index + i * num_channels + ch) % total_count
                    aggregation_buffer[i, ch] = ctypes_array[idx]

            # Average across time
            aggregated_values = np.mean(aggregation_buffer, axis=0)

            # Voltage → Current → Pressure
            currents = [(v / resistor_value) * 1000 for v in aggregated_values]
            pressures = [
                ((current - 4) * (pressure_highest - pressure_lowest) / 16) + pressure_lowest
                for current in currents
            ]

            total_values = buffer_size_per_channel * num_channels
            logging.info(f"Aggregated {buffer_size_per_channel} samples per channel ({total_values} total values)")

            timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            print(f"{timestamp}")
            for i, (voltage, current, pressure) in enumerate(zip(aggregated_values, currents, pressures)):
                print(f"  Channel {i+1}: Voltage={voltage:.2f} V, Current={current:.2f} mA, Pressure={pressure:.2f} bar")


            csv_log.append(timestamp, aggregated_values.tolist() + currents + pressures)

            prev_count += required_samples  # track how much data we've used

        except KeyboardInterrupt:
            logging.info("Keyboard interrupt received. Stopping DAQ.")
            stop_and_cleanup(board_num)
            break

def main():
    parser = argparse.ArgumentParser(description="DAQ Logging Script")
    parser.add_argument('--table', required=True, help="Name of the database table to log data to.")
    parser.add_argument('--resistor', type=float, required=True, help="Value of the resistor in Ohms (e.g., 458).")
    parser.add_argument('--pressure-lowest', type=float, required=True, help="Pressure corresponding to 4 mA (e.g., 0 bar).")
    parser.add_argument('--pressure-highest', type=float, required=True, help="Pressure corresponding to 20 mA (e.g., 7 bar).")
    args = parser.parse_args()
    record_launch()

    table_name = args.table
    resistor_value = args.resistor
    pressure_lowest = args.pressure_lowest
    pressure_highest = args.pressure_highest

    channels = [0, 1, 2, 3]
    num_channels = len(channels)
    low_chan = channels[0]
    high_chan = channels[-1]

    scan_rate = 12500
    aggregation_seconds = 1
    points_per_channel = scan_rate * aggregation_seconds  # 5000
    total_count = points_per_channel * num_channels
            
    board_num = 0

    from mcculw.device_info import DaqDeviceInfo
    daq_dev_info = DaqDeviceInfo(board_num)
    ai_range = daq_dev_info.get_ai_info().supported_ranges[0]

    fields = (["Timestamp"] + [f"Voltage_Ch{i}" for i in channels]
              + [f"Current_Ch{i} (mA)" for i in channels]
              + [f"Pressure_Ch{i} (bar)" for i in channels])
    csv_log = CsvLogger(table_name, fields, directory=DATA_DIR)

    try:
        daq_dev_info = DaqDeviceInfo(board_num)
        if not daq_dev_info.supports_analog_input:
            raise Exception("DAQ device does not support analog input.")

        logging.info(f"Detected device: {daq_dev_info.product_name} ({daq_dev_info.unique_id})")
        memhandle = ul.scaled_win_buf_alloc(total_count)
        if not memhandle:
            raise RuntimeError("Failed to allocate memory for scan buffer.")

        input("\nPress ENTER to continue ...")
        start_acquisition(board_num, low_chan, high_chan, total_count, scan_rate, ai_range, memhandle)
        logging.info("DAQ acquisition started. Press Ctrl-C to stop.")

        read_and_display_data(board_num, num_channels, csv_log, resistor_value, pressure_lowest,
                              pressure_highest, memhandle, total_count, scan_rate, aggregation_seconds)


    except Exception as e:
        logging.error(f"Error: {e}")
    finally:
        csv_log.close()
        logging.info("DAQ acquisition stopped. Resources cleaned up.")

if __name__ == '__main__':
    main()
