#!/usr/bin/env python
# -*- coding: utf-8 -*-

from __future__ import print_function
from time import sleep
from sys import argv
from datetime import datetime
from itertools import count
import csv
import argparse
import numpy as np
import logging
from pathlib import Path
from threading import Event, Lock, Thread
import time
from daqhats import mcc128, OptionFlags, HatIDs, HatError, AnalogInputMode, \
    AnalogInputRange
import sys
import os

# Add the parent directory (../) to the Python path
parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(parent_dir)

# Add the helper library path
sys.path.append(os.path.expanduser("~/daqhats/examples/python/mcc134"))
from daqhats_utils import select_hat_device, chan_list_to_mask

from libs.launch_history import record_launch

READ_ALL_AVAILABLE = -1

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

DATA_DIR = Path.home() / "digilent" / "mcc128" / "DAQ"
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
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description="DAQ Logging Script")
    parser.add_argument('--table', required=True, help="Name of the database table to log data to.")
    parser.add_argument('--resistor', type=float, required=True, help="Value of the resistor in Ohms (e.g., 458).")
    parser.add_argument('--pressure-lowest', type=float, required=True, help="Pressure corresponding to 4 mA (e.g., 0 bar).")
    parser.add_argument('--pressure-highest', type=float, required=True, help="Pressure corresponding to 20 mA (e.g., 7 bar).")
    parser.add_argument('--voltage', type=float, required=True, help="Voltage range for the pressure calculation (e.g., 5 V).")
    args = parser.parse_args()
    record_launch()

    table_name = args.table
    resistor_value = args.resistor
    pressure_lowest = args.pressure_lowest
    pressure_highest = args.pressure_highest
    voltage_range = args.voltage

    # Initial configurations
    channels = [0, 1, 2, 3]
    channel_mask = chan_list_to_mask(channels)
    num_channels = len(channels)
    input_mode = AnalogInputMode.DIFF
    input_range = AnalogInputRange.BIP_10V
    scan_rate = 1000.0  # Matches the old code's scan rate
    options = OptionFlags.CONTINUOUS

    fields = (["Timestamp"] + [f"Voltage_Ch{i}" for i in channels]
              + [f"Current_Ch{i} (mA)" for i in channels]
              + [f"Pressure_Ch{i} (bar)" for i in channels])
    csv_log = CsvLogger(table_name, fields, directory=DATA_DIR)

    try:
        address = select_hat_device(HatIDs.MCC_128)
        hat = mcc128(address)
        hat.a_in_mode_write(input_mode)
        hat.a_in_range_write(input_range)
        # save the correct mask for later restarts
        hat.channel_mask = channel_mask
        input('\nPress ENTER to continue ...')
        start_acquisition(hat, channel_mask, 0, scan_rate, options)
        logging.info("DAQ acquisition started. Press Ctrl-C to stop.")
        read_and_display_data(hat, num_channels, csv_log, resistor_value, pressure_lowest, pressure_highest, voltage_range=voltage_range)
    except (HatError, ValueError) as err:
        logging.error(f"Hardware error: {err}")
    finally:
        csv_log.close()
        logging.info("DAQ acquisition stopped. Resources cleaned up.")

def start_acquisition(hat, channel_mask, samples_per_channel, scan_rate, options):
    """
    Starts the DAQ process with the specified configuration.
    """
    hat.a_in_scan_start(channel_mask, samples_per_channel, scan_rate, options)

def stop_and_cleanup(hat):
    """
    Stops the DAQ and cleans up resources.
    """
    hat.a_in_scan_stop()
    hat.a_in_scan_cleanup()

def read_and_display_data(hat, num_channels, csv_log, resistor_value, pressure_lowest, pressure_highest, voltage_range=5.0):
    """
    Reads and processes data from the DAQ with aggregation.
    """
    timeout = 5.0
    buffer_size_per_channel = 1000  # Matches the old code's buffer size
    aggregation_buffer = np.empty((buffer_size_per_channel, num_channels))
    samples_collected = 0

    while True:
        try:
            read_result = hat.a_in_scan_read(READ_ALL_AVAILABLE, timeout)
            if read_result.hardware_overrun:
                logging.error("Hardware overrun detected.")
                sleep(1.0)
                continue
            if read_result.buffer_overrun:
                logging.warning("Buffer overrun detected. Restarting acquisition.")
                stop_and_cleanup(hat)
                # reuse the original mask we saved on hat
                start_acquisition(hat, hat.channel_mask, 0, 1000.0, OptionFlags.CONTINUOUS)
                continue

            new_samples = np.array(read_result.data).reshape(-1, num_channels)
            samples_to_copy = min(buffer_size_per_channel - samples_collected, new_samples.shape[0])
            aggregation_buffer[samples_collected:samples_collected+samples_to_copy, :] = new_samples[:samples_to_copy, :]
            samples_collected += samples_to_copy

            if samples_collected >= buffer_size_per_channel:
                aggregated_values = np.mean(aggregation_buffer, axis=0)
                samples_collected = 0  # Reset the sample count

                # Calculate currents and pressures
                if resistor_value == 0:
                    # Direct 0-5V to pressure mapping
                    currents = [0 for value in aggregated_values]
                    pressures = [
                        ((voltage - 0) * (pressure_highest - pressure_lowest) / voltage_range) + pressure_lowest
                        for voltage in aggregated_values
                    ]
                else:
                    # 4-20 mA conversion method
                    currents = [(value / resistor_value) * 1000 for value in aggregated_values]
                    pressures = [
                        ((current - 4) * (pressure_highest - pressure_lowest) / 16) + pressure_lowest
                        for current in currents
                    ]

                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                # Display output for each channel
                print(f"{timestamp}")
                for i, (voltage, current, pressure) in enumerate(zip(aggregated_values, currents, pressures)):
                    print(f"  Channel {i+1}: Voltage={voltage:.2f} V, Current={current:.2f} mA, Pressure={pressure:.4f} bar")

                csv_log.append(timestamp, aggregated_values.tolist() + currents + pressures)

        except KeyboardInterrupt:
            logging.info("Keyboard interrupt received. Stopping DAQ.")
            stop_and_cleanup(hat)
            break

if __name__ == '__main__':
    main()
