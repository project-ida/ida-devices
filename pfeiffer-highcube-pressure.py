#!/usr/bin/env python
# -*- coding: utf-8 -*-

import argparse
import asyncio
import csv
import logging
import os
import socket
import time
from datetime import datetime, timezone
from itertools import count
from pathlib import Path
from threading import Event, Lock, Thread

from asyncua import Client

from libs.launch_history import record_launch

HOST = "192.168.1.100"
PORT = 4840
URL = f"opc.tcp://{HOST}:{PORT}"
PRESSURE_NODE_ID = "ns=1;s=G3_740_Pressure"
TABLE_NAME = "hicube_pressure"

POLL_INTERVAL = 3.0
CONNECT_TIMEOUT = 30.0
WATCHDOG_INTERVAL = 20.0
RETRY_DELAY = 10.0

DATA_DIR = Path.home() / "pfeiffer" / "highcube" / "DAQ"
CSV_HEADER = ("Timestamp", "Pressure")
DB_RETRY_SECONDS = 5
DB_BATCH_ROWS = 1000
DB_SHUTDOWN_SECONDS = 5

# Choose:
#   "local"  -> timestamp when Python receives the value
#   "source" -> OPC UA SourceTimestamp (falls back to ServerTimestamp/local)
TIMESTAMP_MODE = "local"

file_handler = logging.FileHandler("hicube-neo-pressure.log")
file_handler.setLevel(logging.ERROR)
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    handlers=[
        file_handler,
        logging.StreamHandler(),
    ],
)

logging.getLogger("asyncua.client.client").setLevel(logging.CRITICAL)
logging.getLogger("asyncua.client.ua_client").setLevel(logging.WARNING)


class CsvLogger:
    """Save daily CSVs and upload this session's rows with one bookmark per file."""

    def __init__(self, table):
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
            logging.info("%s CSV logging started. File: %s", format_timestamp(None), path)
        self.file, self.writer, self.day = stream, writer, day

    def append(self, timestamp, pressure, *, day):
        if day != self.day:
            self.open_day(day)
        position = self.file.tell()
        try:
            self.writer.writerow([timestamp, pressure])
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
                timestamp, pressure = next(csv.reader([line.decode("utf-8")]))
                rows.append((timestamp, f"{{{pressure}}}"))
            return rows, stream.tell()

    def upload(self):
        database_errors = (ImportError, AttributeError)
        csv_errors = (OSError, ValueError, csv.Error)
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
                            import psycopg2
                            from psycopg2 import sql
                            from psycopg2.extras import execute_values
                            import psql_credentials as creds

                            database_errors = (psycopg2.Error, ImportError, AttributeError)
                            connection = psycopg2.connect(
                                host=creds.PGHOST, port=creds.PGPORT, dbname=creds.PGDATABASE,
                                user=creds.PGUSER, password=creds.PGPASSWORD,
                                connect_timeout=3, options="-c statement_timeout=5000",
                                keepalives=1, keepalives_idle=5, keepalives_interval=2, keepalives_count=2,
                            )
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
                        logging.info("%s Uploaded %s rows from %s. Bookmark is now %s.",
                                     format_timestamp(None), count, path.name, uploaded)
                    last_error = None
                except (database_errors + csv_errors) as error:
                    if isinstance(error, database_errors):
                        if connection is not None:
                            connection.close()
                            connection = None
                        source = "Database upload"
                    else:
                        source = "CSV upload progress"
                    if source != last_error:
                        logging.error("%s %s pending (%s). Retrying in %s seconds.",
                                      format_timestamp(None), source, error, DB_RETRY_SECONDS)
                    last_error = source
                    if self.finished.wait(DB_RETRY_SECONDS):
                        if committed is None:
                            break
                        time.sleep(.1)
        finally:
            if connection is not None:
                connection.close()
            if committed is not None:
                logging.error("%s A database commit succeeded and its CSV bookmark still needs saving.",
                              format_timestamp(None))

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
            logging.info("%s %s rows are still pending in this session's CSV files.",
                         format_timestamp(None), pending)


def tcp_probe(host, port, timeout=3.0):
    with socket.create_connection((host, port), timeout=timeout):
        return True


async def wait_for_port(host, port, attempts=5, timeout=3.0, delay=1.0):
    last_err = None
    for _ in range(attempts):
        try:
            await asyncio.to_thread(tcp_probe, host, port, timeout)
            return
        except Exception as exc:
            last_err = exc
            await asyncio.sleep(delay)
    raise last_err


def _to_local_aware(dt):
    if dt is None:
        return datetime.now().astimezone()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc).astimezone()
    return dt.astimezone()


def format_timestamp(dt):
    return _to_local_aware(dt).isoformat()


def format_db_timestamp(dt):
    local_dt = _to_local_aware(dt).replace(tzinfo=None)
    return local_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def choose_timestamp(data_value, received_at):
    if TIMESTAMP_MODE == "local":
        return received_at
    if TIMESTAMP_MODE == "source":
        return data_value.SourceTimestamp or data_value.ServerTimestamp or received_at
    raise ValueError("TIMESTAMP_MODE must be 'local' or 'source'")


async def monitor_pressure(table_name):
    csv_log = CsvLogger(table_name)
    try:
        while True:
            client = None
            try:
                await wait_for_port(HOST, PORT, attempts=5, timeout=3.0, delay=1.0)

                client = Client(
                    url=URL,
                    timeout=CONNECT_TIMEOUT,
                    watchdog_intervall=WATCHDOG_INTERVAL,
                )
                client.session_timeout = 600_000

                await client.connect()
                node = client.get_node(PRESSURE_NODE_ID)
                logging.info(f"{format_timestamp(None)} connected")

                while True:
                    data_value = await node.read_data_value()
                    received_at = datetime.now().astimezone()
                    raw_pressure = float(data_value.Value.Value)
                    pressure = float(f"{raw_pressure:.3g}")
                    ts = choose_timestamp(data_value, received_at)

                    logging.info(f"{format_timestamp(ts)} pressure={pressure:.3g}")
                    csv_log.append(format_db_timestamp(ts), pressure, day=received_at.date())
                    await asyncio.sleep(POLL_INTERVAL)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logging.error(f"{format_timestamp(None)} reconnecting after error: {exc!r}")
                await asyncio.sleep(RETRY_DELAY)
            finally:
                if client is not None:
                    try:
                        await client.disconnect()
                    except Exception:
                        pass
    finally:
        csv_log.close()


def parse_args():
    parser = argparse.ArgumentParser(description="Pfeiffer HiCube Neo OPC UA pressure logger")
    parser.add_argument(
        "--table",
        default=TABLE_NAME,
        help=f"Database table name for pressure logs (default: {TABLE_NAME})",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    if TIMESTAMP_MODE not in {"local", "source"}:
        raise ValueError("TIMESTAMP_MODE must be 'local' or 'source'")
    record_launch()

    try:
        asyncio.run(monitor_pressure(args.table))
    except KeyboardInterrupt:
        logging.info(f"{format_timestamp(None)} keyboard interrupt received; exiting")


if __name__ == "__main__":
    main()
