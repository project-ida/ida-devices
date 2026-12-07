#!/usr/bin/env python3
"""Record Ludlum 2350-1 Mode 8 CPS readings in daily CSVs.

The instrument reports raw CPS. Each timestamp is the PC's UTC receipt time.
Files rotate by local date under ~/ludlum/2350-1/DAQ by default.
Use --table to upload this invocation's saved rows to PostgreSQL in the background.

Examples:
    python ludlum-23501-gm.py --port COM3
    python ludlum-23501-gm.py --port COM3 --table public.ludlum_44_88
    python ludlum-23501-gm.py --simulate --duration 12
"""

import argparse
import csv
import logging
import math
import os
import queue
import random
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import count
from pathlib import Path
from threading import Event, Lock, Thread

from libs.launch_history import record_launch


DATA_DIR = Path.home() / "ludlum" / "2350-1" / "DAQ"
CSV_HEADER = ("Timestamp (UTC)", "CPS")
DB_BATCH_ROWS = 1000
DB_SHUTDOWN_SECONDS = 5
LOG = logging.getLogger("ludlum-ida")
PATTERN = re.compile(r"^[+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
TABLE_PART = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
MAX_FRAME = 4096


def decode(raw):
    try:
        text = raw.decode("ascii").strip()
        if PATTERN.fullmatch(text):
            cps = float(text)
            if math.isfinite(cps) and 0 <= cps <= 1e8:
                return cps
    except (ValueError, UnicodeDecodeError, OverflowError):
        pass
    return None


class Framer:
    def __init__(self):
        self.buf = bytearray()
        self.discarding = False

    def feed(self, chunk):
        frames = []
        for byte in chunk:
            if byte in (10, 13):
                if self.buf:
                    frames.append((bytes(self.buf), "complete"))
                    self.buf.clear()
                self.discarding = False
            elif not self.discarding:
                self.buf.append(byte)
                if len(self.buf) >= MAX_FRAME:
                    frames.append((bytes(self.buf), "oversize"))
                    self.buf.clear()
                    self.discarding = True
        return frames


@dataclass
class Chunk:
    segment: int
    received_at: datetime
    receive_mono_ns: int
    payload: bytes


def table_name(name):
    parts = name.split(".")
    if len(parts) not in (1, 2) or not all(TABLE_PART.fullmatch(part) for part in parts):
        raise ValueError("Use a table name like public.ludlum_44_88 with letters, digits, and underscores")
    return ("public", parts[0]) if len(parts) == 1 else tuple(parts)


def pg_options():
    try:
        import psql_credentials as creds
    except ImportError:
        required = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
        missing = [name for name in required if not os.environ.get(name)]
        if missing:
            raise RuntimeError("Provide psql_credentials.py or set " + ", ".join(missing))
        values = os.environ
    else:
        values = vars(creds)

    return dict(
        host=values["PGHOST"], port=values["PGPORT"], dbname=values["PGDATABASE"],
        user=values["PGUSER"], password=values["PGPASSWORD"], connect_timeout=4,
        options="-c statement_timeout=5000",
        keepalives=1, keepalives_idle=5, keepalives_interval=2, keepalives_count=2,
    )


class CsvLogger:
    """Save each reading before publishing it to this invocation's uploader."""

    def __init__(self, directory, table, retry):
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self.table = table
        self.retry = retry
        self.file = self.writer = self.day = None
        self.days = {}
        self.lock = Lock()
        self.wake = Event()
        self.finished = Event()
        self.shutdown_at = float("inf")
        self.worker = None
        if table is not None:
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
                writer.writerow(CSV_HEADER)
                stream.flush()
                os.fsync(stream.fileno())
                offset = os.fstat(stream.fileno()).st_size
                if self.worker is not None:
                    self.save_bookmark(path, 0)
            except OSError:
                stream.close()
                path.unlink()
                raise
            with self.lock:
                self.days[day] = dict(path=path, saved=0, uploaded=0, offset=offset)
            LOG.info("CSV logging started in %s", path)
        self.file, self.writer, self.day = stream, writer, day

    def append(self, received_at, cps):
        day = received_at.astimezone().date().isoformat()
        if day != self.day:
            self.open_day(day)
        position = self.file.tell()
        try:
            self.writer.writerow([received_at.isoformat(timespec="microseconds"), cps])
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
                timestamp, cps = next(csv.reader([line.decode("utf-8")]))
                rows.append((datetime.fromisoformat(timestamp), [float(cps)]))
            return rows, stream.tell()

    def upload(self):
        try:
            import psycopg2
            from psycopg2 import sql
            from psycopg2.extras import execute_values

            options = pg_options()
        except Exception as error:
            LOG.error("PostgreSQL setup failed (%s). CSV recording continues.", error)
            return

        insert = sql.SQL("INSERT INTO {} (time, channels) VALUES %s").format(sql.Identifier(*self.table))
        connection = committed = last_error = None
        try:
            while time.monotonic() < self.shutdown_at:
                self.wake.clear()
                if committed is None:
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
                            connection = psycopg2.connect(**options)
                        with connection.cursor() as cursor:
                            execute_values(cursor, insert, rows, page_size=DB_BATCH_ROWS)
                        connection.commit()
                        committed = (day, info["path"], info["uploaded"] + len(rows), offset, len(rows))

                    # Retain the committed batch until its bookmark is saved.
                    day, path, uploaded, offset, batch_count = committed
                    self.save_bookmark(path, uploaded)
                    with self.lock:
                        self.days[day].update(uploaded=uploaded, offset=offset)
                    committed = None
                    if batch_count > 1 or last_error:
                        LOG.info("Uploaded %d rows from %s. Bookmark is now %d.", batch_count, path.name, uploaded)
                    last_error = None
                except (psycopg2.Error, OSError, ValueError, csv.Error) as error:
                    if isinstance(error, psycopg2.Error):
                        if connection is not None:
                            connection.close()
                            connection = None
                        source = "Database upload"
                    else:
                        source = "CSV upload progress"
                    if source != last_error:
                        LOG.error("%s pending (%s). Retrying in %g seconds.", source, error, self.retry)
                    last_error = source
                    if self.finished.wait(self.retry):
                        if committed is None:
                            break
                        time.sleep(0.1)
        finally:
            if connection is not None:
                connection.close()
            if committed is not None:
                LOG.error("A database commit succeeded and its CSV bookmark still needs saving.")

    def close(self):
        try:
            if self.file is not None:
                self.file.close()
        finally:
            if self.worker is not None:
                self.shutdown_at = time.monotonic() + DB_SHUTDOWN_SECONDS
                self.finished.set()
                self.wake.set()
                self.worker.join(DB_SHUTDOWN_SECONDS)
        if self.worker is not None:
            with self.lock:
                pending = sum(info["saved"] - info["uploaded"] for info in self.days.values())
            if pending:
                LOG.info("%d PostgreSQL rows remain pending in this session's CSVs.", pending)


class Recorder(Thread):
    """Frame serial reads and write CSVs outside the serial capture loop."""

    def __init__(self, csv_log, inbox, stop):
        super().__init__(name="csv-recorder", daemon=False)
        self.csv_log = csv_log
        self.inbox = inbox
        self.stop = stop
        self.framer = Framer()
        self.segment = None
        self.last_frame_ns = None
        self.valid = 0
        self.failed = None

    def finish_segment(self):
        if self.framer.buf:
            LOG.warning("Discarded an incomplete serial frame at the end of segment %s.", self.segment)

    def write_chunk(self, chunk):
        if chunk.segment != self.segment:
            self.finish_segment()
            self.framer = Framer()
            self.segment = chunk.segment
            self.last_frame_ns = None
        for raw, status in self.framer.feed(chunk.payload):
            if self.last_frame_ns is not None:
                delta = (chunk.receive_mono_ns - self.last_frame_ns) / 1e9
                if delta > 1.8:
                    LOG.warning("Possible receive gap of %.2f seconds (~%d frames).", delta, round(delta) - 1)
            self.last_frame_ns = chunk.receive_mono_ns

            cps = decode(raw) if status == "complete" else None
            if cps is None:
                reason = "unparsed" if status == "complete" else status
                LOG.warning("Discarded serial frame (%s).", reason)
                continue
            self.csv_log.append(chunk.received_at, cps)
            self.valid += 1
            if self.valid <= 5 or self.valid % 30 == 0:
                LOG.info("Sample %d | CPS %.3f | received %s", self.valid, cps, chunk.received_at.isoformat())

    def run(self):
        try:
            while True:
                try:
                    chunk = self.inbox.get(timeout=0.4)
                except queue.Empty:
                    if self.stop.is_set():
                        break
                    continue
                self.write_chunk(chunk)
            self.finish_segment()
        except Exception as error:
            self.failed = error
            self.stop.set()
            LOG.exception("Local CSV recording failed.")
        finally:
            try:
                self.csv_log.close()
            except OSError as error:
                self.failed = error
                self.stop.set()
                LOG.exception("Could not close the CSV log.")


def send_cmd(ser, cmd):
    ser.write((cmd + "\r\n").encode("ascii"))
    ser.flush()


class TemporaryCommunicationError(RuntimeError):
    """The instrument did not respond with a complete stream."""


def open_serial(port):
    """Match the measured startup timing and hardware handshake."""
    try:
        import serial
    except ImportError as error:
        raise RuntimeError("Install pyserial with python -m pip install pyserial") from error
    ser = serial.Serial(port=port, baudrate=9600, bytesize=8, parity="N", stopbits=1,
                        timeout=0.1, write_timeout=2, rtscts=True, xonxoff=False,
                        dsrdtr=False)
    time.sleep(0.3)
    if not ser.cts:
        ser.close()
        raise TemporaryCommunicationError("CTS inactive at startup. Check Ludlum power, handshake, and cable.")
    return ser


def enqueue(inbox, chunk, stop):
    try:
        inbox.put(chunk, timeout=0.25)
    except queue.Full:
        stop.set()
        raise RuntimeError("The CSV recording queue is full. Acquisition stopped.") from None


def simulate(args, inbox, stop):
    LOG.warning("Simulation is producing synthetic CPS readings.")
    started = time.monotonic()
    next_sample = started
    while not stop.is_set() and (not args.duration or next_sample < started + args.duration):
        delay = next_sample - time.monotonic()
        if delay > 0 and stop.wait(delay):
            break
        product = 1.0
        pulses = 0
        while product > math.exp(-1):
            product *= random.random()
            if product > math.exp(-1):
                pulses += 1
        payload = f"{pulses}\r\n".encode("ascii")
        enqueue(inbox, Chunk(1, datetime.now(timezone.utc), time.monotonic_ns(), payload), stop)
        next_sample += 1.0


def acquire(args, inbox, stop):
    """Keep the measured serial startup and hand received bytes to the recorder."""
    if args.simulate:
        simulate(args, inbox, stop)
        return

    segment = 0
    stream_end_ns = None
    startup_limit = time.monotonic() + args.startup_timeout
    received_bytes = False
    while not stop.is_set():
        if stream_end_ns is not None and time.monotonic_ns() >= stream_end_ns:
            break
        if not received_bytes and time.monotonic() >= startup_limit:
            LOG.error("No streaming established within %.0f seconds.", args.startup_timeout)
            break
        ser = None
        try:
            ser = open_serial(args.port)
            send_cmd(ser, "SAD0 9 1")
            time.sleep(0.3)
            ser.reset_input_buffer()
            send_cmd(ser, "SAD1 8 1")
            segment += 1
            if stream_end_ns is None and args.duration:
                stream_end_ns = time.monotonic_ns() + int(args.duration * 1e9)
            LOG.info("Mode 8 stream started in segment %d.", segment)
            last_rx = time.monotonic()
            while not stop.is_set() and (stream_end_ns is None or time.monotonic_ns() < stream_end_ns):
                available = ser.in_waiting
                payload = ser.read(max(1, min(available, 4096)))
                if payload:
                    chunk = Chunk(segment, datetime.now(timezone.utc), time.monotonic_ns(), payload)
                    enqueue(inbox, chunk, stop)
                    last_rx = time.monotonic()
                    received_bytes = True
                elif time.monotonic() - last_rx > args.silence_timeout:
                    raise TemporaryCommunicationError(f"No serial bytes for {args.silence_timeout:g}s")
            break
        except Exception as error:
            if stop.is_set():
                raise
            LOG.error("Serial capture interrupted (%s). Retrying in %g seconds.", error, args.retry)
            stop.wait(args.retry)
        finally:
            if ser is not None:
                try:
                    send_cmd(ser, "SAD0 8 1")
                except Exception as error:
                    LOG.error("Unable to stop auto-dump on disconnect (%s).", error)
                try:
                    ser.close()
                except Exception as error:
                    LOG.error("Unable to close the serial port (%s).", error)
    if not received_bytes:
        LOG.error("No Mode 8 bytes were received. Check CTS and instrument power.")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Ludlum 2350-1 Mode 8 CPS logger")
    parser.add_argument("--port", default="COM3", help="Ludlum serial port")
    parser.add_argument("--directory", type=Path, default=DATA_DIR, help="CSV destination (default %(default)s)")
    parser.add_argument("--table", help="Enable PostgreSQL upload to an IDA table, e.g. public.ludlum_44_88")
    parser.add_argument("--duration", type=float, default=0, help="Seconds to record. 0 means until Ctrl+C.")
    parser.add_argument("--simulate", action="store_true", help="Save synthetic readings to a separate local folder")
    parser.add_argument("--silence-timeout", type=float, default=5)
    parser.add_argument("--retry", type=float, default=5)
    parser.add_argument("--startup-timeout", type=float, default=120, help="Seconds to allow for startup attempts")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--min-coverage", type=float, default=0.90,
                        help="Minimum valid samples per second for a finite real acquisition")
    args = parser.parse_args(argv)
    if args.duration < 0:
        parser.error("--duration must be >= 0")
    if args.startup_timeout <= 0:
        parser.error("--startup-timeout must be > 0")
    if not 0 <= args.min_coverage <= 1:
        parser.error("--min-coverage must be between 0 and 1")
    if args.simulate and args.table:
        parser.error("--simulate is local-only")
    try:
        table = table_name(args.table) if args.table else None
    except ValueError as error:
        parser.error(str(error))

    errors = logging.FileHandler("ludlum-2350-1-mode8.log", encoding="utf-8", delay=True)
    errors.setLevel(logging.ERROR)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[errors, logging.StreamHandler()],
    )
    record_launch()
    directory = args.directory.expanduser()
    if args.simulate:
        directory = directory / "simulation"
    try:
        csv_log = CsvLogger(directory, table, args.retry)
    except OSError as error:
        LOG.error("Could not start CSV logging in %s (%s).", directory, error)
        return 2
    stop = Event()
    inbox = queue.Queue(maxsize=10000)
    recorder = Recorder(csv_log, inbox, stop)
    recorder.start()
    LOG.info("Ludlum Mode 8 | port %s | CSV directory %s | PostgreSQL %s",
             args.port, directory, args.table or "off")
    try:
        acquire(args, inbox, stop)
    except KeyboardInterrupt:
        LOG.info("Ctrl+C received. Finishing local recording.")
    except Exception:
        LOG.exception("Acquisition failed.")
        return 2
    finally:
        stop.set()
        recorder.join(timeout=15)
        if recorder.is_alive():
            LOG.error("The CSV recorder is still draining. Allow it to finish before poweroff.")

    LOG.info("Finished with %d valid readings.", recorder.valid)
    if recorder.failed or recorder.is_alive():
        return 2
    if not args.simulate and args.duration and recorder.valid < args.duration * args.min_coverage:
        LOG.error("Coverage below target (%d valid readings in %.1f seconds, target %.0f%%).",
                  recorder.valid, args.duration, args.min_coverage * 100)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
