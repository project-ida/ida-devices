"""Record the command line used to start an acquisition script."""

import logging
import os
import shlex
import sys
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from subprocess import list2cmdline


LAUNCH_LOG = Path(__file__).resolve().parents[1] / "launch-commands.log"


@contextmanager
def _open_launch_log():
    with LAUNCH_LOG.open("ab", buffering=0) as stream:
        if os.name == "nt":
            from msvcrt import LK_LOCK, LK_UNLCK, locking

            stream.seek(0)
            locking(stream.fileno(), LK_LOCK, 1)
            try:
                yield stream
            finally:
                stream.seek(0)
                locking(stream.fileno(), LK_UNLCK, 1)
        else:
            from fcntl import LOCK_EX, flock

            flock(stream, LOCK_EX)
            yield stream


def record_launch():
    original_args = getattr(sys, "orig_argv", None)
    arguments = original_args[1:] if original_args else sys.argv
    argv = [sys.executable, *arguments]
    command = list2cmdline(argv) if os.name == "nt" else shlex.join(argv)
    command = command.replace("\r", r"\r").replace("\n", r"\n")
    timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
    entry = f"{timestamp}\t{command}\n".encode("utf-8", errors="backslashreplace")
    try:
        with _open_launch_log() as stream:
            start = stream.seek(0, os.SEEK_END)
            if stream.write(entry) != len(entry):
                stream.truncate(start)
                raise OSError("Incomplete launch log write")
            os.fsync(stream.fileno())
    except OSError as error:
        logging.error("Could not write the launch log (%s).", error)
