#!/usr/bin/env python3
"""Read-only Heinzinger EVO acquisition for Windows and Ubuntu (Python 3.10+).

Examples
--------
    python heinzinger-evo-powersupply.py
    python heinzinger-evo-powersupply.py --evo-host 192.168.0.100 --run-name scan-1
    python heinzinger-evo-powersupply.py --evo-host 192.168.0.100 --run-name scan-2 --gui
    python heinzinger-evo-powersupply.py --run-name gui-check --demo --gui

With no arguments, interactive setup asks for the required run name, EVO host
(Enter uses 192.168.0.100), and GUI choice (yes/no; Enter means no). Use --help
to see all command-line options.

To continue a run, stop acquisition with Ctrl+C and wait for saving to finish.
Restart EVO with the same run name and confirm when prompted.

Optional arguments: --evo-port (6000), --evo-serial (464222713), --qps (250
TOTAL queries/s, alternating voltage/current), --root-file-mb (10 decimal MB).
--gui starts a localhost web server on a free port and opens the browser. Pause
freezes ONLY the viewer; Play returns to the latest 120-second window. Ctrl+C
finishes local saving. No supply settings or HV switching commands are sent.

Dependencies: numpy, uproot; real database uploads also require psycopg2.
These are already in requirements.txt. The optional existing Telegram notifier
uses requests. Keep evo_live.html next to this script; evo_demo.py is needed
only for --demo. On Windows, psycopg2-binary provides the psycopg2 import if
building psycopg2 locally is inconvenient. Device communication lives in
libs/evo_device.py; storage, averaging, database work and the viewer remain here.

For real runs, set COMPUTER_NAME and provide psql_credentials.py as in the other
device scripts. Optional telegram_credentials.py enables notifications. The
PostgreSQL tables must already exist: evo(time, channels) with channels ordered
[mean_voltage_V, mean_current_mA], and the existing root_files table. The evo
time column should be timestamp without time zone. All saved/displayed dates
and times use the acquisition computer's local clock, with no timezone suffix
or conversion on upload. This includes CSVs, database values, RAW data,
filenames, run metadata and terminal logging.
Missing PostgreSQL credentials or the psycopg2 driver prevent a real run from
starting. This local configuration check does not connect to the database:
network/database outages still allow acquisition and queue data for retry.
Database operations and alerts run in background threads, with bounded network
waits and rate-limited notifications. Telegram credentials remain optional.

For optional Healthchecks monitoring, put healthchecks_credentials.py beside
this script with the computer's UUID, as for CAEN. During real runs EVO sends
a heartbeat about once a minute, even while database uploads are retrying.

EVO sends one Telegram alert when database or local file errors delay uploads
for 30 minutes. Database alerts require passing internet checks throughout
that time. Recording continues locally and uploads retry automatically.
Recovery and catch-up are reported in the log.
Failed ROOT/CSV writes and discarded readings prompt immediate alerts, with
repeats limited to once every five minutes per type.

Files and timings
-----------------
    ~/evo/DAQ/<run-name>/run.json, run.log
    ~/evo/DAQ/<run-name>/averages/YYYY-MM-DD.csv, YYYY-MM-DD.bookmark
    ~/evo/DAQ/<run-name>/RAW/<run-name>_000001.writing.root

Each raw TTree (voltage or current) has its own string `time`
(local YYYY-MM-DD HH:MM:SS.ffffff) and float64 value
branch (`voltage` in V, `current` in signed mA). `time` is the PC request time,
not an instrument ADC timestamp. Each quantity retains its separate request
time, including microseconds. Only successful replies enter the trees.
The terminal shows connection-time settings. run.log records warnings, errors
and recovery messages.
Raw values and one-second averages are rounded to four decimal places. CSV and
terminal values show exactly four places; ROOT/PostgreSQL numeric floats do not
retain trailing zeros. Daily CSV filenames follow the computer's local date.

Completed one-second intervals are averaged independently per quantity and printed.
Partial startup/shutdown seconds stay in the raw data. Missing quantities are
empty CSV fields / SQL NULL. Each average is appended and fsynced to its daily
CSV BEFORE it is eligible for upload. A bookmark is the number of data rows
(excluding the header) committed to PostgreSQL. It advances after commit via
temporary-file replacement; CSVs remain local backups. Backlog inserts use
batches; healthy operation sends each second as soon as possible.
Catch-up messages report how many rows were uploaded and how many remain.
If a local file delays uploads, EVO logs the error and retries. After a
confirmed database commit it retries the bookmark or rename.

Raw writing uses chunks (1,000 readings or five seconds), independent of the
averages. Actual file size is checked after each write; closing metadata and
chunks can slightly exceed the requested threshold. On rotation or Ctrl+C,
finish and close the file, then rename .writing.root to a timestamped .root.
Only AFTER root_files registration commits is it renamed .root2, making it
eligible for the separate cloud uploader. root_files paths are relative to
the computer's home folder, e.g. evo/DAQ/scan-1/RAW. Point the existing uploader
at ~/evo, using the same COMPUTER_NAME; it already excludes *.root files.

Only the selected run's pending CSV rows and closed ROOT files are retried.
Use heinzinger-evo-postprocessing.py to send pending data without starting
acquisition. Unfinished .writing.root files are kept as they are. An uncertain
database commit may be replayed. Demo runs use evo_demo.py and save locally.

CPU/RAM/free-disk thresholds never stop acquisition. Actual storage failures
are reported and retried; acquisition and the viewer continue. Memory queues
are bounded, so prolonged inability to save can lose readings, explicitly
counted/reported. Flush/fsync requests do not guarantee survival of every power
failure. In particular, the open ROOT file may be incomplete after a crash.
"""

from __future__ import annotations

import argparse
from collections import deque
import csv
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import os
from pathlib import Path
import queue
import re
import signal
import socket
import sys
import threading
import time
import webbrowser

import numpy as np
import uproot

from libs.evo_device import (
    CHANNELS, DEFAULT_PORT, DEFAULT_SERIAL, EvoDevice, InstrumentLease, Reading, RunFolderLease,
)
from libs.launch_history import record_launch


# Acquisition/storage settings; device defaults are imported from libs/evo_device.
DATA_ROOT = Path.home() / "evo"
TABLE = DEVICE = "evo"
ROOT_CHUNK_READINGS = 1000
ROOT_FLUSH_SECONDS = 5.0
DB_RETRY_SECONDS = 5.0
DB_BATCH_ROWS = 1000
DB_SHUTDOWN_SECONDS = 5.0
UPLOAD_ALERT_SECONDS = 30 * 60
HEARTBEAT_INTERVAL_SECONDS = 60.0
NETWORK_STATUS_MAX_AGE_SECONDS = 120.0
FILE_REPLACE_ATTEMPTS = 6
HISTORY_SECONDS = 120.0
MAX_PENDING_READINGS = 30000
CSV_FIELDS = ("time", "voltage_V", "current_mA")
UNSAVED_UPLOAD_PROGRESS = "Database accepted data, but a local bookmark/rename is still pending."


def local_now():
    return datetime.now().isoformat(sep=" ", timespec="microseconds")


def local_from_us(stamp):
    """Format an internal request-clock counter using the computer's local time."""
    seconds, micros = divmod(int(stamp), 1_000_000)
    return datetime.fromtimestamp(seconds).replace(microsecond=micros)


def atomic_text(path, text):
    """Close before replace on Windows; never overwrite a bookmark in place."""
    path = Path(path)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        stream.write(text)
        stream.flush()
        os.fsync(stream.fileno())
    for attempt in range(FILE_REPLACE_ATTEMPTS):
        try:
            os.replace(temporary, path)
            return
        except OSError as error:
            # Another Windows process may briefly hold a handle without
            # delete sharing. Keep both files intact and retry the replace.
            if getattr(error, "winerror", None) not in {5, 32, 33} or attempt == FILE_REPLACE_ATTEMPTS - 1:
                raise
            time.sleep(.05 * 2 ** attempt)


def validate_run_name(value):
    # Preserve the supplied name rather than silently sanitising it.
    reserved = {"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"}
    reserved.update(f"{prefix}{n}" for prefix in ("COM", "LPT") for n in range(1, 10))
    if (not value or value in {".", ".."} or value[-1:] in {" ", "."}
            or re.search(r'[<>:"/\\|?*\x00-\x1f]', value)
            or value.split(".")[0].upper() in reserved):
        raise argparse.ArgumentTypeError("Use one Windows/Ubuntu-compatible folder name (no path separators).")
    return value


def read_run_metadata(folder, args, computer):
    info = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    if (not isinstance(info, dict) or info.get("schema_version") != 2
            or info.get("device") != DEVICE or info.get("table") != TABLE
            or info.get("time_zone") != "computer local time" or not isinstance(info.get("created_time"), str)):
        raise ValueError("Expected an EVO run saved in the current local-time format")
    if info.get("run_name") != args.run_name or info.get("root_directory") != f"evo/DAQ/{args.run_name}/RAW":
        raise ValueError("This run folder does not match the run name and RAW directory in run.json")
    if info.get("synthetic") is not args.demo:
        raise ValueError("Continue the run in its original mode (real acquisition or --demo)")
    if not args.demo and (info.get("computer") != computer or info.get("evo_serial") != args.evo_serial):
        raise ValueError("Use the original COMPUTER_NAME and EVO serial to continue this run")
    for name in ("averages", "RAW"):
        if not (folder / name).is_dir():
            raise ValueError(f"Missing {name} folder in {folder}")
    return info


def read_average_header(stream, path):
    header = stream.readline()
    if not header.endswith(b"\n") or tuple(next(csv.reader([header.decode("utf-8")]), [])) != CSV_FIELDS:
        raise ValueError(f"Unexpected averages CSV header in {path}")


def saved_average_progress(folder):
    """Restore the number of complete rows and the byte offset after each bookmark."""
    days = {}
    for path in sorted((folder / "averages").glob("*.csv")):
        day = path.stem
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            continue
        bookmark = path.with_suffix(".bookmark")
        try:
            uploaded = int(bookmark.read_text(encoding="utf-8").strip())
        except (OSError, ValueError) as error:
            raise ValueError(f"Cannot read the upload bookmark {bookmark}: {error}") from None
        with path.open("rb") as stream:
            read_average_header(stream, path)
            offset = stream.tell()
            available = 0
            for available, line in enumerate(stream, start=1):
                if not line.endswith(b"\n"):
                    raise ValueError(f"Incomplete final CSV row in {path}; review this file before continuing")
                if available == uploaded:
                    offset = stream.tell()
        if not 0 <= uploaded <= available:
            raise ValueError(f"Bookmark {bookmark} says {uploaded} rows, but {path.name} has {available} data rows")
        days[day] = dict(path=path, available=available, uploaded=uploaded, offset=offset)
    return days


def saved_root_progress(folder, run_name):
    prefix = re.escape(run_name) + "_"
    writing_name = re.compile(prefix + r"(\d{6,})\.writing\.root")
    closed_name = re.compile(prefix + r"\d{8}_\d{6}-(\d{8}_\d{6})_(\d{6,})\.root2?")
    pending = []
    last_part = unfinished = 0
    for path in (folder / "RAW").iterdir():
        if match := writing_name.fullmatch(path.name):
            last_part = max(last_part, int(match[1]))
            unfinished += 1
        elif match := closed_name.fullmatch(path.name):
            part = int(match[2])
            last_part = max(last_part, part)
            if path.suffix == ".root":
                if path.with_suffix(".root2").exists():
                    raise ValueError(f"Both .root and .root2 exist for {path.stem}; review these files before continuing")
                pending.append((part, path, match[1]))
    return last_part, deque((path, end) for _, path, end in sorted(pending)), unfinished


class RootRecorder:
    """Owned exclusively by the recording thread, never by the DB worker."""
    def __init__(self, session):
        self.session = session
        self.file = self.path = None
        self.part = session.last_root_part
        self.first_us = self.last_us = None
        self.buffer = {name: [] for name in CHANNELS.values()}
        self.count = 0
        self.last_flush = time.monotonic()

    def add(self, reading: Reading):
        if self.count >= MAX_PENDING_READINGS:
            self.session.lost_readings(1, "ROOT recording buffer is full after a storage failure")
            return
        self.buffer[reading.channel].append((reading.time, round(reading.value, 4)))
        self.count += 1

    def flush(self, force=False):
        if not self.count or (not force and self.count < ROOT_CHUNK_READINGS
                              and time.monotonic() - self.last_flush < ROOT_FLUSH_SECONDS):
            return
        if self.file is None:
            self.part += 1
            self.path = self.session.folder / "RAW" / f"{self.session.args.run_name}_{self.part:06d}.writing.root"
            self.file = uproot.create(self.path, compression=uproot.ZLIB(1))
            for name in self.buffer:
                self.file.mktree(name, {"time": "string", name: "float64"})
            self.first_us = self.last_us = None
        stamps = []
        for name, readings in self.buffer.items():
            if readings:
                self.file[name].extend({"time": [local_from_us(r[0]).isoformat(sep=" ", timespec="microseconds")
                                               for r in readings],
                                        name: np.array([r[1] for r in readings], dtype=np.float64)})
                stamps.extend(r[0] for r in readings)
        self.file.file.sink.flush()
        # Windows' _commit/FlushFileBuffers requires a writable handle. A
        # read-only handle works on POSIX but raises EBADF on Windows.
        with self.path.open("r+b") as stream:
            os.fsync(stream.fileno())
        self.first_us = min(stamps) if self.first_us is None else min(self.first_us, min(stamps))
        self.last_us = max(stamps) if self.last_us is None else max(self.last_us, max(stamps))
        with self.session.lock:
            self.session.stats["records_written"] += self.count
            self.session.stats["records_synced"] = self.session.stats["records_written"]
            self.session.stats["current_file"] = self.path.name
            self.session.stats["last_sync_time"] = local_now()
        for readings in self.buffer.values():
            readings.clear()
        self.count = 0
        self.last_flush = time.monotonic()
        if self.path.stat().st_size >= self.session.args.root_file_mb * 1_000_000:
            self.close_part()

    def close_part(self):
        if self.file is None:
            return
        self.file.close()
        self.file = None
        if self.first_us is None:
            return
        # Include any closing metadata in the sync before publishing the file
        # as complete to the registration worker.
        with self.path.open("r+b") as stream:
            os.fsync(stream.fileno())
        first = local_from_us(self.first_us).strftime("%Y%m%d_%H%M%S")
        last = local_from_us(self.last_us).strftime("%Y%m%d_%H%M%S")
        closed = self.path.with_name(f"{self.session.args.run_name}_{first}-{last}_{self.part:06d}.root")
        self.path.rename(closed)
        with self.session.lock:
            self.session.pending_roots.append((closed, last))
            self.session.stats["current_file"] = closed.name
            self.session.stats["pending_root_files"] = len(self.session.pending_roots)
        self.session.log.info("Closed ROOT file: %s (%s bytes)", closed.name, closed.stat().st_size)
        self.session.db_wake.set()
        self.path = None

    def abandon_failed_file(self):
        # Preserve an uncertain file as .writing.root; retry the buffered chunk
        # in a NEW file rather than appending into a potentially partial write.
        if self.file is not None:
            try:
                self.file.close()
            except Exception:
                pass
        self.file = self.path = None
        self.first_us = self.last_us = None
        self.last_flush = time.monotonic()

    def close(self):
        self.flush(force=True)
        self.close_part()


class AveragesRecorder:
    def __init__(self, session):
        self.session = session
        self.file = self.day = None
        self.writer = None

    def append(self, second, values):
        stamp = datetime.fromtimestamp(second)
        day = stamp.strftime("%Y-%m-%d")
        if day != self.day:
            self.close()
            path = self.session.folder / "averages" / (day + ".csv")
            with self.session.lock:
                known_day = day in self.session.csv_days
            # This run owns its folder. A file not yet published in csv_days
            # can contain only a failed initial header, so retry its creation.
            # A previously published day is always appended, never overwritten.
            try:
                self.file = path.open("a" if known_day else "w", newline="", encoding="utf-8")
                self.writer = csv.writer(self.file, lineterminator="\n")
                if not known_day:
                    self.writer.writerow(CSV_FIELDS)
                    self.file.flush()
                    os.fsync(self.file.fileno())
                    atomic_text(path.with_suffix(".bookmark"), "0\n")
                    with self.session.lock:
                        self.session.csv_days[day] = dict(path=path, available=0, uploaded=0, offset=None)
                self.day = day
            except Exception:
                self.close()
                raise
        # A failed append is truncated back to the last synchronised position.
        # No row is exposed to the DB worker until flush + fsync both succeed.
        position = self.file.tell()
        try:
            self.writer.writerow([stamp.isoformat(sep=" ", timespec="seconds")] +
                                 [f"{value:.4f}" if value is not None else "" for value in values])
            self.file.flush()
            os.fsync(self.file.fileno())
        except Exception:
            try:
                self.file.seek(position)
                self.file.truncate()
                self.file.flush()
            except Exception:
                pass
            raise
        with self.session.lock:
            self.session.csv_days[day]["available"] += 1
            self.session.stats["averages_saved"] += 1
        self.session.db_wake.set()

    def close(self):
        if self.file is not None:
            self.file.close()
        self.file = self.writer = self.day = None


class OneSecondAverages:
    def __init__(self, start_us, emit):
        self.second = (start_us + 999999) // 1_000_000
        self.emit = emit
        self.values = {name: [] for name in CHANNELS.values()}

    def advance(self, watermark_us):
        # The reader sends ordered watermarks only when a query has completed
        # or while idle. A reply requested before a boundary is never prematurely
        # assigned to the following second, even when it arrives after it.
        while watermark_us // 1_000_000 > self.second:
            counts = [len(self.values[name]) for name in ("voltage", "current")]
            means = [round(math.fsum(self.values[name]) / len(self.values[name]), 4)
                     if self.values[name] else None for name in ("voltage", "current")]
            self.emit(self.second, means, counts)
            self.second += 1
            self.values = {name: [] for name in CHANNELS.values()}

    def add(self, reading: Reading):
        self.advance(reading.time)
        if reading.time // 1_000_000 == self.second:
            self.values[reading.channel].append(round(reading.value, 4))
        self.advance(reading.completed_us)


def load_database_config():
    """Validate local setup without requiring the database to be reachable."""
    try:
        import psql_credentials as creds
    except ImportError as error:
        raise ValueError("Cannot load psql_credentials.py. Copy the database credentials "
                         "file beside this script before starting a real run.") from error
    required = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
    missing = [name for name in required if getattr(creds, name, None) is None]
    if missing:
        raise ValueError("psql_credentials.py is missing: " + ", ".join(missing))
    for name in ("PGHOST", "PGDATABASE", "PGUSER"):
        value = getattr(creds, name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} in psql_credentials.py must be a non-empty string")
    if not isinstance(creds.PGPASSWORD, str):
        raise ValueError("PGPASSWORD in psql_credentials.py must be a string")
    try:
        port = int(creds.PGPORT)
    except (TypeError, ValueError) as error:
        raise ValueError("PGPORT in psql_credentials.py must be an integer") from error
    if not 1 <= port <= 65535:
        raise ValueError("PGPORT in psql_credentials.py must be between 1 and 65535")
    try:
        import psycopg2
    except ImportError as error:
        raise ValueError("The psycopg2 database driver is missing. Install psycopg2 "
                         "(or psycopg2-binary on Windows) before starting a real run.") from error
    return dict(host=creds.PGHOST.strip(), port=port, dbname=creds.PGDATABASE,
                user=creds.PGUSER, password=creds.PGPASSWORD)


class DatabaseWorker:
    """Current-run retry only. CSV files and closed ROOT files are the backlog."""
    def __init__(self, session, connect_factory=None):
        self.session = session
        self.connect_factory = connect_factory or self.connect
        self.connection = None
        self.shutdown_deadline = None
        self.pending_average = None  # Confirmed commit awaiting its local bookmark.
        self.pending_root = None  # Confirmed registration awaiting its rename.
        self.upload_alerted = False

    @staticmethod
    def connect():
        config = load_database_config()
        import psycopg2
        conn = psycopg2.connect(**config, connect_timeout=3,
                                options="-c statement_timeout=5000",
                                keepalives=1, keepalives_idle=5,
                                keepalives_interval=2, keepalives_count=2)
        return conn

    def close_connection(self):
        if self.connection is not None:
            try:
                self.connection.close()
            except Exception:
                pass
        self.connection = None

    def maybe_alert_upload_stall(self, stalled_since, local_error):
        now = time.monotonic()
        if self.upload_alerted or self.session.stop.is_set() or now - stalled_since < UPLOAD_ALERT_SECONDS:
            return
        minutes = UPLOAD_ALERT_SECONDS / 60
        if local_error:
            self.session.alert(
                "database-files",
                f"EVO uploads have been delayed for at least {minutes:g} minutes. A local file is blocking "
                "uploads. Recording continues. Leave EVO running and check run.log on the acquisition computer.")
        else:
            with self.session.lock:
                online = self.session.network_online
                checked = self.session.network_checked_at
                online_since = self.session.network_online_since
            if not online or checked is None or online_since is None or now - checked > NETWORK_STATUS_MAX_AGE_SECONDS:
                return
            # A general connectivity outage restarts the database-only delay.
            if now - online_since < UPLOAD_ALERT_SECONDS:
                return
            remaining = self.session.snapshot()["averages_pending"]
            self.session.alert(
                "database",
                f"EVO uploads have been delayed for at least {minutes:g} minutes while internet checks are passing. "
                f"The latest database upload failed. Recording continues locally with {remaining} one-second rows "
                "pending. Leave EVO running to retry and catch up automatically.")
        self.upload_alerted = True

    def upload_averages(self):
        if self.pending_average is not None:
            return self.save_average_progress()
        with self.session.lock:
            days = [(day, dict(info)) for day, info in self.session.csv_days.items()
                    if info["available"] > info["uploaded"]]
        if not days:
            return False
        day, info = min(days)
        path = info["path"]
        rows = []
        with path.open("rb") as stream:
            if info["offset"] is not None:
                stream.seek(info["offset"])
            else:
                read_average_header(stream, path)
            for _ in range(min(DB_BATCH_ROWS, info["available"] - info["uploaded"])):
                line = stream.readline()
                if not line.endswith(b"\n"):
                    raise ValueError("A synchronised CSV row is missing or incomplete")
                record = next(csv.reader([line.decode("utf-8")]))
                if len(record) != 3:
                    raise ValueError("Invalid averages CSV row")
                # The CSV already contains the acquisition computer's local
                # wall-clock time. Send it unchanged, without timezone conversion.
                stamp = datetime.fromisoformat(record[0])
                channels = [float(value) if value else None for value in record[1:]]
                if any(value is not None and not math.isfinite(value) for value in channels):
                    raise ValueError("Non-finite CSV average")
                rows.append((stamp, channels))
            end_offset = stream.tell()
        with self.connection.cursor() as cursor:
            # A single INSERT also handles catch-up batches efficiently. Bind
            # every value; the table name is the fixed constant `evo`.
            placeholders = ",".join(["(%s, %s::double precision[])"] * len(rows))
            parameters = [value for row in rows for value in row]
            cursor.execute("INSERT INTO evo (time, channels) VALUES " + placeholders, parameters)
        self.connection.commit()
        uploaded = info["uploaded"] + len(rows)
        # Retain the successful commit BEFORE touching the filesystem. A
        # failed bookmark replacement must not cause this batch to be resent.
        self.pending_average = (day, path, uploaded, end_offset, len(rows))
        return self.save_average_progress()

    def save_average_progress(self):
        day, path, uploaded, end_offset, count = self.pending_average
        atomic_text(path.with_suffix(".bookmark"), f"{uploaded}\n")
        with self.session.lock:
            self.session.csv_days[day].update(uploaded=uploaded, offset=end_offset)
            self.session.stats["averages_uploaded"] += count
            remaining = self.session.stats["averages_saved"] - self.session.stats["averages_uploaded"]
        self.pending_average = None
        if count > 1:
            self.session.log.info("Database catch-up: uploaded %s queued one-second rows; %s still pending",
                                  count, remaining, extra={"recovery": True})
        return True

    def register_root(self):
        pending = self.pending_root
        if pending is None:
            with self.session.lock:
                pending = self.session.pending_roots[0] if self.session.pending_roots else None
        if pending is None:
            return False
        path, end_time = pending
        final = path.with_suffix(".root2")
        relative_dir = f"evo/DAQ/{self.session.args.run_name}/RAW"
        if self.pending_root is None:
            with self.connection.cursor() as cursor:
                cursor.execute("INSERT INTO root_files (time, computer, daq_folder, dir, file, device) "
                               "VALUES (%s, %s, %s, %s, %s, %s)",
                               (end_time, self.session.computer, self.session.args.run_name,
                                relative_dir, final.name, DEVICE))
            self.connection.commit()
            self.pending_root = pending
        # The cache covers retries in this process, not recovery after a crash.
        path.rename(final)
        with self.session.lock:
            self.session.pending_roots.popleft()
            self.session.stats["pending_root_files"] = len(self.session.pending_roots)
        self.pending_root = None
        self.session.log.info("Registered ROOT file and renamed to %s", final.name)
        return True

    def run(self):
        stalled_since = None
        offline_since = None
        local_update_pending = False
        try:
            while True:
                if self.session.recording_done.is_set():
                    if self.shutdown_deadline is None:
                        self.shutdown_deadline = time.monotonic() + DB_SHUTDOWN_SECONDS
                    if not self.session.has_pending_database_work() or time.monotonic() >= self.shutdown_deadline:
                        break
                if not self.session.has_pending_database_work():
                    self.session.db_wake.wait(.2)
                    self.session.db_wake.clear()
                    continue
                try:
                    if self.connection is None:
                        self.connection = self.connect_factory()
                    self.upload_averages()
                    self.register_root()
                    if local_update_pending:
                        self.session.log.info("Local upload progress update completed; processing pending work",
                                              extra={"recovery": True})
                        local_update_pending = False
                    if offline_since is not None:
                        elapsed = time.monotonic() - offline_since
                        remaining = self.session.snapshot()["averages_pending"]
                        self.session.log.info("Database connection restored after %.1fs of retries; %s one-second rows pending",
                                              elapsed, remaining, extra={"recovery": True})
                        offline_since = None
                    stalled_since = None
                    self.upload_alerted = False
                    self.session.set_status(database_state="connected")
                except Exception as error:
                    now = time.monotonic()
                    if stalled_since is None:
                        stalled_since = now
                    local_error = isinstance(error, OSError) and not isinstance(error, (ConnectionError, TimeoutError))
                    if local_error:
                        self.session.set_status(database_state="connected (local file update pending)"
                                                if self.connection is not None else "local file access error")
                        if not local_update_pending:
                            self.session.log.warning(
                                "Local upload progress update pending: %s. Acquisition continues; retrying local work "
                                "every %.0fs without resending confirmed commits.", error, DB_RETRY_SECONDS)
                        local_update_pending = True
                    else:
                        local_update_pending = False
                        self.close_connection()
                        self.session.set_status(database_state="offline")
                        if offline_since is None:
                            offline_since = now
                            self.session.log.warning("Database work pending: %s. Acquisition continues; retrying every %.0fs.",
                                                     error, DB_RETRY_SECONDS)
                    self.maybe_alert_upload_stall(stalled_since, local_error)
                    # Unsubmitted work can wait for postprocessing. Give a
                    # confirmed commit its shutdown grace to save local progress.
                    if self.session.recording_done.wait(DB_RETRY_SECONDS):
                        if self.pending_average is None and self.pending_root is None:
                            break
                        time.sleep(.1)
        finally:
            self.close_connection()
            if self.pending_average is not None or self.pending_root is not None:
                message = (f"{UNSAVED_UPLOAD_PROGRESS} "
                           "Review this run's upload progress before resuming or postprocessing to avoid replaying accepted data.")
                self.session.log.error(message)
                self.session.set_status(error=message)
                self.session.alert(
                    "database-files-on-stop",
                    "EVO stopped before it could save its upload progress. Check run.log before restarting "
                    "or running post-processing to avoid uploading data twice.")


def reduce_points(points, start, end, buckets=300):
    """Preserve endpoints, extrema and gaps; never average the raw plot."""
    bins, segment = {}, 0
    for index, (stamp, value) in enumerate(points):
        if value is None:
            segment += 1
            continue
        key = (segment, min(buckets - 1, max(0, int((stamp - start) / max(end - start, .001) * buckets))))
        point = (index, stamp, value, segment)
        if key not in bins:
            bins[key] = [point, point, point, point]
        else:
            group = bins[key]
            group[1] = point
            if value < group[2][2]:
                group[2] = point
            if value > group[3][2]:
                group[3] = point
    selected = sorted({point for group in bins.values() for point in group})
    xs, ys, previous_segment = [], [], None
    for _, stamp, value, segment in selected:
        if previous_segment is not None and segment != previous_segment:
            xs.append(stamp)
            ys.append(None)
        xs.append(stamp)
        ys.append(value)
        previous_segment = segment
    return {"time_s": xs, "values": ys}


class Session:
    def __init__(self, args, computer, previous_run=None):
        self.args, self.computer = args, computer
        self.folder = DATA_ROOT / "DAQ" / args.run_name
        self.csv_days = {}
        self.pending_roots = deque()
        self.last_root_part = unfinished = 0
        if previous_run is None:
            self.folder.parent.mkdir(parents=True, exist_ok=True)
            self.folder.mkdir(exist_ok=False)
            (self.folder / "RAW").mkdir()
            (self.folder / "averages").mkdir()
        else:
            self.csv_days = saved_average_progress(self.folder)
            self.last_root_part, self.pending_roots, unfinished = saved_root_progress(self.folder, args.run_name)
        saved = sum(info["available"] for info in self.csv_days.values())
        uploaded = sum(info["uploaded"] for info in self.csv_days.values())
        if previous_run is not None and (saved > uploaded or self.pending_roots):
            statistics = previous_run.get("statistics")
            error = statistics.get("error") if isinstance(statistics, dict) else None
            if isinstance(error, str) and error.startswith(UNSAVED_UPLOAD_PROGRESS):
                raise ValueError(f"{UNSAVED_UPLOAD_PROGRESS} Review the previous session's upload progress before continuing")

        self.log = logging.getLogger(f"evo.{id(self)}")
        self.log.setLevel(logging.INFO)
        self.log.propagate = False
        formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
        formatter.converter = time.localtime
        file_handler = logging.FileHandler(self.folder / "run.log", encoding="utf-8")
        file_handler.addFilter(lambda record: record.levelno >= logging.WARNING or getattr(record, "recovery", False))
        for handler in (file_handler, logging.StreamHandler()):
            handler.setFormatter(formatter)
            self.log.addHandler(handler)
        self.created_us = time.time_ns() // 1000
        self.start_ns = time.perf_counter_ns()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.reader_done = threading.Event()
        self.recording_done = threading.Event()
        self.db_wake = threading.Event()
        self.notification_stop = threading.Event()
        self.notifications = queue.Queue(maxsize=32)
        self.alert_times = {}
        self.network_online = None
        self.network_checked_at = None
        self.network_online_since = None
        self.messages = queue.Queue(maxsize=MAX_PENDING_READINGS)
        self.history = deque(maxlen=math.ceil(args.qps * HISTORY_SECONDS * 2) + 64)
        self.recent = deque(maxlen=2501)
        self.latest_ns = {}
        self.last_channel_send = {}
        self.stats = dict(state="connecting", synthetic=args.demo, error=None, stop_reason=None,
                          elapsed_s=0, target_qps=args.qps, achieved_qps=0, measurements_received=0,
                          records_written=0, records_synced=0, current_file=None, last_sync_time=None,
                          connection_id=0, reconnect_attempts=0, latest={"voltage": None, "current": None},
                          identity=None, settings_snapshot={}, settings_captured_time=None,
                          last_notification=None, sequence=0, output_dir=str(self.folder),
                          averages_saved=saved, averages_uploaded=uploaded, pending_root_files=len(self.pending_roots),
                          lost_readings=0, lost_averages=0,
                          internet_state="unknown", last_heartbeat_time=None,
                          heartbeat_state="disabled (demo)" if args.demo else "waiting",
                          database_state="disabled (demo)" if args.demo else "waiting")
        session_started = local_now()
        created_time = session_started if previous_run is None else previous_run["created_time"]
        self.run_info = dict(schema_version=2, run_name=args.run_name, created_time=created_time,
                             computer=computer, device=DEVICE, table=TABLE, synthetic=args.demo,
                             evo_host=args.evo_host, evo_port=args.evo_port, evo_serial=args.evo_serial,
                             qps=args.qps, root_file_mb=args.root_file_mb,
                             raw_time_format="YYYY-MM-DD HH:MM:SS.ffffff", timestamp_semantics="PC request time",
                             voltage_unit="V", current_unit="mA", average_interval_seconds=1,
                             value_decimal_places=4, time_zone="computer local time",
                             average_channels=["mean_voltage_V", "mean_current_mA"],
                             root_directory=f"evo/DAQ/{args.run_name}/RAW", state="recording")
        if previous_run is not None:
            self.run_info["resumed_time"] = session_started
        atomic_text(self.folder / "run.json", json.dumps(self.run_info, indent=2) + "\n")
        if previous_run is not None:
            self.log.info("Continuing %s with %s saved averages (%s pending) and %s ROOT files pending registration. "
                          "Next ROOT part is %06d.", args.run_name, saved, saved - uploaded,
                          len(self.pending_roots), self.last_root_part + 1)
            if unfinished:
                self.log.warning("Kept %s unfinished .writing.root file(s) from earlier sessions", unfinished)

    def set_status(self, **values):
        with self.lock:
            self.stats.update(values)

    def alert(self, key, message):
        if self.args.demo:
            return
        with self.lock:
            now = time.monotonic()
            if now - self.alert_times.get(key, -math.inf) < 300:
                return
            self.alert_times[key] = now
        try:
            self.notifications.put_nowait(f"{self.computer} / {self.args.run_name}: {message}")
        except queue.Full:
            pass

    def notify(self):
        # Import only when needed; a missing Telegram configuration is optional.
        while not self.notification_stop.is_set():
            try:
                message = self.notifications.get(timeout=.2)
            except queue.Empty:
                continue
            try:
                from libs.telegram_notifier import send_telegram_alert
                send_telegram_alert(message)
            except Exception as error:
                self.log.warning("Telegram alert could not be sent: %s", error)

    def update_network_status(self, online, heartbeat_ok):
        now = time.monotonic()
        with self.lock:
            previous = self.network_online
            stale = self.network_checked_at is None or now - self.network_checked_at > NETWORK_STATUS_MAX_AGE_SECONDS
            if online and (previous is not True or stale):
                self.network_online_since = now
            elif not online:
                self.network_online_since = None
            self.network_online = online
            self.network_checked_at = now
            self.stats["internet_state"] = "online" if online else "unavailable"
            if heartbeat_ok:
                self.stats["last_heartbeat_time"] = local_now()
        if not online and previous is not False:
            self.log.warning("Internet check failed; database-only Telegram alerts deferred. Recording and retries continue.")
        elif online and previous is False:
            self.log.info("Internet check passed again; recording and database retries continue", extra={"recovery": True})

    def monitor(self):
        """Keep heartbeat/probes separate from acquisition, saving and DB retries."""
        if self.args.demo:
            return
        from libs.network import internet_available
        try:
            from libs import heartbeat
        except (ImportError, OSError, SyntaxError, ValueError, TypeError, AttributeError):
            heartbeat = None
        if heartbeat is not None and heartbeat.UUID:
            self.log.info("EVO heartbeat enabled; sending about every %.0fs", HEARTBEAT_INTERVAL_SECONDS)
        else:
            heartbeat = None
            self.set_status(heartbeat_state="disabled")
            self.log.warning("EVO heartbeat disabled. Check that requests and healthchecks_credentials.py with UUID are available.")
        heartbeat_failed = False
        while not self.stop.is_set():
            heartbeat_ok = False
            try:
                if heartbeat is not None:
                    heartbeat_ok = heartbeat.send_heartbeat()
                    self.set_status(heartbeat_state="sent" if heartbeat_ok else "failed")
                    if not heartbeat_ok and not heartbeat_failed:
                        self.log.warning("EVO heartbeat failed; it will retry in the background")
                    elif heartbeat_ok and heartbeat_failed:
                        self.log.info("EVO heartbeat sending resumed", extra={"recovery": True})
                    heartbeat_failed = not heartbeat_ok
                online = heartbeat_ok or internet_available()
            except Exception as error:
                # Do not print a URL or credential from an unexpected error.
                self.log.warning("Monitoring check failed (%s); it will retry", type(error).__name__)
                online = False
            self.update_network_status(online, heartbeat_ok)
            if self.stop.wait(HEARTBEAT_INTERVAL_SECONDS):
                break

    def lost_readings(self, count, reason):
        with self.lock:
            self.stats["lost_readings"] += count
            total = self.stats["lost_readings"]
            self.stats["error"] = reason
        if total == count or total % 1000 == 0:
            self.log.error("%s; %s raw readings lost so far", reason, total)
        self.alert("recording-loss", reason)

    def clock(self):
        try:
            self.messages.put_nowait(("clock", time.time_ns() // 1000))
        except queue.Full:
            pass

    def publish(self, reading: Reading):
        with self.lock:
            elapsed = (reading.send_ns - self.start_ns) / 1e9
            previous = self.last_channel_send.get(reading.channel)
            if previous is not None and reading.send_ns - previous > 3e9 / self.args.qps:
                self.history.append((elapsed, reading.channel, None))
            self.last_channel_send[reading.channel] = reading.send_ns
            self.history.append((elapsed, reading.channel, reading.value))
            self.stats["latest"][reading.channel] = dict(value=reading.value,
                                                        unit="V" if reading.channel == "voltage" else "mA")
            self.latest_ns[reading.channel] = reading.receive_ns
            self.recent.append(reading.receive_ns)
            self.stats["sequence"] += 1
            self.stats["measurements_received"] += 1
        try:
            self.messages.put_nowait(("reading", reading))
        except queue.Full:
            self.lost_readings(1, "Recording worker cannot keep up; its input queue is full")

    def has_pending_database_work(self):
        with self.lock:
            return bool(self.pending_roots) or any(info["available"] > info["uploaded"]
                                                   for info in self.csv_days.values())

    def snapshot(self):
        now = time.perf_counter_ns()
        with self.lock:
            result = dict(self.stats)
            result["latest"] = {name: dict(value, age_s=max(0, (now - self.latest_ns[name]) / 1e9))
                                if value is not None else None for name, value in self.stats["latest"].items()}
            while self.recent and now - self.recent[0] > 10_000_000_000:
                self.recent.popleft()
            elapsed = (now - self.start_ns) / 1e9
            result["elapsed_s"] = result.get("finished_elapsed_s", elapsed)
            result["achieved_qps"] = len(self.recent) / max(.001, min(10, elapsed))
            result["averages_pending"] = result["averages_saved"] - result["averages_uploaded"]
        return result

    def frame_snapshot(self):
        status = self.snapshot()
        end = status["elapsed_s"]
        start = max(0, end - HISTORY_SECONDS)
        with self.lock:
            while self.history and self.history[0][0] < start:
                self.history.popleft()
            history = list(self.history)
        frame = dict(status=status, elapsed_s=end, window_s=HISTORY_SECONDS, sequence=status["sequence"])
        for name in ("voltage", "current"):
            frame[name] = reduce_points([(stamp, value) for stamp, channel, value in history if channel == name], start, end)
        return frame

    def supply_notification(self, command, notification):
        with self.lock:
            changed = self.stats["last_notification"] != notification
        self.set_status(last_notification=notification)
        if changed:
            self.log.warning("Supply notification %s after %s", notification, command)
            self.alert("supply-notification", f"Supply notification: {notification}")

    def read(self):
        retries = 0
        try:
            device = EvoDevice(self.args.evo_host, port=self.args.evo_port,
                               serial=self.args.evo_serial, qps=self.args.qps,
                               stop=self.stop, on_idle=self.clock,
                               on_notification=self.supply_notification)
            while not self.stop.is_set():
                try:
                    self.set_status(state="connecting" if not retries else "retrying")
                    with device:
                        with self.lock:
                            self.stats["connection_id"] += 1
                            self.stats.update(identity=device.identity,
                                              settings_snapshot=device.settings_snapshot,
                                              settings_captured_time=device.settings_captured_time)
                        self.log.info("Connected: %s; connection-time settings: %s",
                                      device.identity, device.settings_snapshot)
                        while not self.stop.is_set():
                            for reading in device.measurements():
                                self.publish(reading)
                                if retries:
                                    self.log.info("EVO measurement replies resumed", extra={"recovery": True})
                                retries = 0
                                self.set_status(state="recording")
                except InterruptedError:
                    if self.stop.is_set():
                        break
                    raise
                except (OSError, ValueError) as error:
                    if self.stop.is_set():
                        break
                    self.log.warning("EVO connection/read failed: %s; reconnecting", error)
                    self.alert("device", f"EVO connection/read failed: {error}")
                    self.set_status(state="retrying")
                    with self.lock:
                        stamp = (time.perf_counter_ns() - self.start_ns) / 1e9
                        self.history.extend(((stamp, "voltage", None), (stamp, "current", None)))
                        self.stats["reconnect_attempts"] += 1
                    delay = (2, 5, 10, 30)[min(retries, 3)]
                    retries += 1
                    until = time.monotonic() + delay
                    while not self.stop.is_set() and time.monotonic() < until:
                        self.clock()
                        self.stop.wait(min(.1, max(0, until - time.monotonic())))
        except Exception as error:
            self.set_status(error=f"Reader failed: {error}")
            self.log.exception("Unexpected acquisition failure")
            self.stop.set()
        finally:
            self.clock()
            self.reader_done.set()

    def record(self):
        root = RootRecorder(self)
        csv_output = AveragesRecorder(self)
        pending_averages = deque()
        last_csv_retry = last_root_retry = 0.0

        def emit(second, means, counts):
            voltage = "N/A" if means[0] is None else f"{means[0]:.4f} V"
            current = "N/A" if means[1] is None else f"{means[1]:.4f} mA"
            with self.lock:
                pending = self.stats["averages_saved"] - self.stats["averages_uploaded"]
            self.log.info("%s | V=%s (n=%s) | I=%s (n=%s) | DB=%s, pending=%s",
                          datetime.fromtimestamp(second).isoformat(sep=" ", timespec="seconds"), voltage,
                          counts[0], current, counts[1], self.snapshot()["database_state"], pending)
            if len(pending_averages) < MAX_PENDING_READINGS:
                pending_averages.append((second, means))
            else:
                with self.lock:
                    self.stats["lost_averages"] += 1
                    self.stats["error"] = "Averages retry buffer is full; some averages were lost"
                self.log.error("Averages could not be saved: local retry buffer is full")
                self.alert("averages-loss", "Averages could not be saved: local retry buffer is full")

        averages = OneSecondAverages(self.created_us, emit)
        try:
            while not self.reader_done.is_set() or not self.messages.empty():
                try:
                    kind, value = self.messages.get(timeout=.1)
                    if kind == "reading":
                        root.add(value)
                        averages.add(value)
                    else:
                        averages.advance(value)
                except queue.Empty:
                    pass
                now = time.monotonic()
                if now >= last_csv_retry:
                    while pending_averages:
                        try:
                            second, means = pending_averages[0]
                            csv_output.append(second, means)
                            pending_averages.popleft()
                        except Exception as error:
                            self.storage_error("CSV", error)
                            last_csv_retry = now + 5
                            break
                if now >= last_root_retry:
                    try:
                        root.flush()
                    except Exception as error:
                        self.storage_error("ROOT", error)
                        root.abandon_failed_file()
                        last_root_retry = now + 5
        except Exception as error:
            self.storage_error("Recording worker", error)
            self.log.exception("Recording worker failed; device reader and viewer remain running")
            # Keep draining to avoid unlimited memory growth after a fatal bug.
            while not self.reader_done.is_set() or not self.messages.empty():
                try:
                    kind, _ = self.messages.get(timeout=.1)
                    if kind == "reading":
                        self.lost_readings(1, "Recording worker failed")
                except queue.Empty:
                    pass
        finally:
            try:
                while pending_averages:
                    second, means = pending_averages[0]
                    csv_output.append(second, means)
                    pending_averages.popleft()
                csv_output.close()
            except Exception as error:
                self.storage_error("Final CSV saving", error)
            try:
                root.close()
            except Exception as error:
                self.storage_error("Final ROOT saving", error)
                root.abandon_failed_file()
            self.recording_done.set()
            self.db_wake.set()

    def storage_error(self, label, error):
        activity = "Acquisition has stopped" if self.stop.is_set() else "Acquisition continues"
        message = f"{label} storage error: {error}. {activity}; saving may be incomplete."
        self.log.error(message, exc_info=True)
        self.set_status(error=message)
        self.alert("storage", message)


def start_viewer(session):
    html = Path(__file__).with_name("evo_live.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            if self.headers.get("Host") not in {f"127.0.0.1:{self.server.server_port}",
                                                f"localhost:{self.server.server_port}"}:
                self.send_error(403)
                return
            if self.path in {"/", "/index.html"}:
                body, content_type = html, "text/html; charset=utf-8"
            elif self.path in {"/api/status", "/api/frame"}:
                value = session.snapshot() if self.path == "/api/status" else session.frame_snapshot()
                body = json.dumps(value, allow_nan=False).encode("utf-8")
                content_type = "application/json"
            else:
                self.send_error(404)
                return
            try:
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                # A browser can cancel a poll or close the tab while a reply
                # is being sent. This request ending does not stop recording.
                pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, name="evo-viewer", daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    session.log.info("Viewer: %s", url)
    threading.Thread(target=webbrowser.open, args=(url,), daemon=True).start()
    return server


def prompt_for_args():
    print("No command-line arguments supplied. Starting interactive setup.\n"
          "To see the available command-line options, run this script with --help.\n")
    try:
        while True:
            run_name = input("Run name (required): ").strip()
            if not run_name:
                print("A run name is required.")
                continue
            try:
                validate_run_name(run_name)
            except argparse.ArgumentTypeError as error:
                print(error)
            else:
                break
        evo_host = input("EVO host (press Enter to use 192.168.0.100): ").strip() or "192.168.0.100"
        while True:
            gui = input("Open web GUI? (yes/no; press Enter for no): ").strip().lower()
            if gui in {"", "yes", "y", "no", "n"}:
                break
            print("Please enter yes or no, or press Enter for no.")
    except EOFError:
        raise SystemExit("\nInteractive setup cancelled: no input available.") from None
    except KeyboardInterrupt:
        print("\nInteractive setup cancelled.", file=sys.stderr)
        raise SystemExit(130) from None
    # Use the same argument parser and validation as a command-line run.
    argv = [f"--run-name={run_name}", f"--evo-host={evo_host}"]
    if gui in {"yes", "y"}:
        argv.append("--gui")
    return argv


def parse_args(argv=None):
    argv = sys.argv[1:] if argv is None else list(argv)
    parser = argparse.ArgumentParser(
        description="Read-only EVO acquisition: raw ROOT and one-second CSV/PostgreSQL averages.",
        epilog="Run without arguments for interactive setup. An existing run name asks for confirmation.")
    parser.add_argument("--run-name", required=True, type=validate_run_name, help="Exact run folder name under ~/evo/DAQ")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--evo-host", help="EVO IP address or hostname")
    target.add_argument("--demo", action="store_true", help="Use evo_demo.py; disable PostgreSQL and Telegram")
    parser.add_argument("--evo-port", type=int, default=DEFAULT_PORT, help="EVO TCP port (default: 6000)")
    parser.add_argument("--evo-serial", default=DEFAULT_SERIAL, help="Expected EVO serial (default: 464222713)")
    parser.add_argument("--qps", type=float, default=250, help="Total queries/s, shared by V and I (default/max: 250)")
    parser.add_argument("--root-file-mb", type=float, default=10, help="Approximate ROOT rotation threshold in decimal MB (default: 10)")
    parser.add_argument("--gui", action="store_true", help="Start the local web viewer and open the browser")
    args = parser.parse_args(argv if argv else prompt_for_args())
    if not math.isfinite(args.qps) or not 0 < args.qps <= 250:
        parser.error("--qps must be positive and no greater than 250 (4 ms minimum spacing)")
    if not math.isfinite(args.root_file_mb) or args.root_file_mb <= 0:
        parser.error("--root-file-mb must be positive and finite")
    if not 1 <= args.evo_port <= 65535 or not args.evo_serial.strip():
        parser.error("Provide a valid EVO port and non-empty serial")
    if args.evo_host is not None and not args.evo_host.strip():
        parser.error("--evo-host cannot be empty")
    if args.evo_host is not None:
        args.evo_host = args.evo_host.strip()
    if args.gui and not Path(__file__).with_name("evo_live.html").is_file():
        parser.error("evo_live.html must be next to this script when using --gui")
    args.evo_serial = args.evo_serial.strip()
    return args


def confirm_resume(folder):
    print(f"Run folder {folder} already exists. New data will be added to this run.")
    try:
        while True:
            answer = input("Continue this run? (yes/no; press Enter for no): ").strip().lower()
            if answer in {"yes", "y"}:
                return True
            if answer in {"", "no", "n"}:
                return False
            print("Please enter yes or no.")
    except EOFError:
        raise SystemExit("Continuing an existing run requires confirmation in the terminal.") from None
    except KeyboardInterrupt:
        print("\nRun cancelled.", file=sys.stderr)
        raise SystemExit(130) from None


def main(argv=None):
    args = parse_args(argv)
    record_launch()
    computer = os.getenv("COMPUTER_NAME", "").strip()
    if not args.demo and not computer:
        raise SystemExit("Set COMPUTER_NAME before a real run, as for the existing ROOT scripts.")
    computer = computer or socket.gethostname()
    folder = DATA_ROOT / "DAQ" / args.run_name
    simulator = lease = run_lease = session = viewer = None
    threads = []
    previous_handlers = {}
    try:
        try:
            run_lease = RunFolderLease(folder)
            run_lease.acquire()
            previous_run = None
            if folder.exists():
                if not confirm_resume(folder):
                    print("Run cancelled.")
                    return 0
                previous_run = read_run_metadata(folder, args, computer)
            if not args.demo:
                load_database_config()
                lease = InstrumentLease(args.evo_host, args.evo_port, args.evo_serial)
                lease.acquire()
        except (OSError, RuntimeError, ValueError) as error:
            raise SystemExit(f"Cannot start EVO acquisition: {error}") from None
        if args.demo:
            from evo_demo import start_simulator, DEMO_SERIAL
            simulator = start_simulator()
            args.evo_host, args.evo_port = simulator.server_address
            args.evo_serial = DEMO_SERIAL
        try:
            session = Session(args, computer, previous_run=previous_run)
        except (OSError, ValueError, csv.Error) as error:
            raise SystemExit(f"Cannot start EVO acquisition: {error}") from None

        def request_stop(_signal, _frame):
            # A repeated Ctrl+C must not interrupt or re-enter final file saving.
            if session.stop.is_set():
                return
            session.stop.set()
            session.log.info("Stopping: finishing local files; pending database work remains available for postprocessing.")
            session.set_status(state="stopping", stop_reason="terminal")

        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            number = getattr(signal, name, None)
            if number is not None:
                previous_handlers[number] = signal.signal(number, request_stop)
        session.log.info("%s | run=%s | files=%s", "SIMULATED DATA; PostgreSQL disabled" if args.demo else "Read-only evo acquisition", args.run_name, folder)
        session.log.info("Ctrl+C finishes saving. V/I queries alternate; no supply settings are changed.")
        if args.gui:
            viewer = start_viewer(session)
        threads = [threading.Thread(target=session.record, name="evo-recording"),
                   threading.Thread(target=session.read, name="evo-acquisition")]
        if not args.demo:
            threads.append(threading.Thread(target=DatabaseWorker(session).run, name="evo-database"))
            threading.Thread(target=session.notify, name="evo-notifications", daemon=True).start()
            threading.Thread(target=session.monitor, name="evo-monitoring", daemon=True).start()
        for thread in threads:
            thread.start()
        while not session.stop.wait(.2):
            pass
        for thread in threads:
            while thread.is_alive():
                thread.join(.2)
        status = session.snapshot()
        session.set_status(state="error" if status["error"] else "saved",
                           finished_elapsed_s=(time.perf_counter_ns() - session.start_ns) / 1e9)
        session.run_info.update(state="error" if status["error"] else "stopped", finished_time=local_now(),
                                statistics=session.snapshot())
        atomic_text(folder / "run.json", json.dumps(session.run_info, indent=2, allow_nan=False) + "\n")
        status = session.snapshot()
        session.log.info("Local recording finished: %s raw readings saved this session; %s averages saved in this run, "
                         "%s pending; %s ROOT files pending registration.",
                         status["records_written"], status["averages_saved"], status["averages_pending"], status["pending_root_files"])
        return int(bool(status["error"]))
    finally:
        if session is not None:
            session.stop.set()
            if not any(thread.name == "evo-acquisition" and thread.ident is not None for thread in threads):
                session.reader_done.set()
            for thread in threads:
                if thread.ident is not None:
                    while thread.is_alive():
                        thread.join(.2)
            session.notification_stop.set()
        if viewer is not None:
            viewer.shutdown()
            viewer.server_close()
        if simulator is not None:
            simulator.shutdown()
            simulator.server_close()
        if lease is not None:
            lease.close()
        for number, handler in previous_handlers.items():
            signal.signal(number, handler)
        if session is not None:
            for handler in list(session.log.handlers):
                handler.close()
                session.log.removeHandler(handler)
        if run_lease is not None:
            run_lease.close()


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="backslashreplace")
    sys.exit(main())
