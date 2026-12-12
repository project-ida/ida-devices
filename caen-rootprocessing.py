import os
import argparse
import sys
import re
import numpy as np
import uproot
import psycopg2
import pandas as pd
import time
from datetime import datetime, timedelta
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from psycopg2.extras import execute_values
from libs.telegram_notifier import send_telegram_alert
from libs.network import internet_available, reset_wifi
from libs.heartbeat import send_heartbeat
from libs.launch_history import record_launch

def _configure_stdio():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="backslashreplace")
        except Exception:
            pass


_configure_stdio()

# Add the parent directory (../) to the Python path
parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(parent_dir)

# Get computer name from environment variable or user input
computer_name = os.getenv("COMPUTER_NAME")
if not computer_name:
    print("COMPUTER_NAME environment variable not set.")
    print("You must run 'bash ida-devices/scripts/set-computer-name.sh' to set it.")
    exit(1)

# PostgreSQL connection details
from psql_credentials import PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD

# Connect to PostgreSQL database
def connect_to_db():
    alert_after_retries = 10
    max_retries = 1_000_000

    for attempt in range(max_retries):
        try:
            conn = psycopg2.connect(
                dbname=PGDATABASE,
                user=PGUSER,
                password=PGPASSWORD,
                host=PGHOST,
                port=PGPORT,
                connect_timeout=10
            )
            return conn

        except psycopg2.OperationalError as e:
            if not internet_available():
                print("No internet detected. Attempting to reset Wi-Fi...")
                reset_wifi()

            if attempt == alert_after_retries:
                print(f"Sending alert after failing to connect to database {alert_after_retries} times: {e}")
                send_telegram_alert(
                    f"*rootprocessing failed on {computer_name}:*\n"
                    f"Cannot connect to the database after `{alert_after_retries}` attempts. Continuing to retry.\n\n"
                    f"⚠️ *Do not restart rootprocessing.* It will automatically resume processing any queued files once the connection is restored."
                    f"Try manually resetting the WiFi connection to speed up recovery.\n"
                )

            print(f"Connection attempt {attempt + 1} failed: {e}. Retrying in 5s...")
            time.sleep(5)

    print("Exceeded maximum number of retries. Exiting.")
    sys.exit(1)


# Function to insert event timestamps with picosecond precision
def insert_timestamps_to_db(conn, table_name, time_value, channels, ps):
    with conn.cursor() as cur:
        query = f"""
            INSERT INTO {table_name} (time, channels, ps)
            VALUES (%s, %s::double precision[], %s)
        """
        cur.execute(query, (time_value, channels, ps))
    conn.commit()

# Batched insert many timestamp events with picosecond precision
def insert_many_timestamps_to_db(conn, table_name, rows, batch_size=1000):
    with conn.cursor() as cur:
        query = f"""
            INSERT INTO {table_name} (time, channels, ps)
            VALUES %s
        """
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i+batch_size]
            execute_values(cur, query, batch)
    conn.commit()

# Function to insert event timestamps with picosecond precision
def insert_root_file_to_db(conn, time_value, computer, daq_folder, rel_dir, file, device):
    with conn.cursor() as cur:
        query = f"""
            INSERT INTO root_files (time, computer, daq_folder, dir, file, device)
            VALUES (%s, %s, %s, %s, %s, %s)
        """
        cur.execute(query, (time_value, computer, daq_folder, rel_dir, file, device))
    conn.commit()

# Function to estimate the acquisition start time from settings.xml (preferred) or settings.txt (fallback)
def estimate_acquisition_start(file_path):
    try:
        folder = os.path.dirname(file_path)
        parent_folder = os.path.dirname(folder)

        possible_files = [
            os.path.join(parent_folder, "settings.xml"),
            os.path.join(parent_folder, "settings.txt"),
        ]

        settings_file = None
        for f in possible_files:
            if os.path.exists(f):
                settings_file = f
                break

        if not settings_file:
            print(f"Error: neither settings.xml nor settings.txt found in {parent_folder}")
            return None, None, None  # (datetime, seconds(float), nanoseconds(int))

        st = os.stat(settings_file)
        # Exact ns if available (Py 3.7+); otherwise fall back from float seconds
        acquisition_start_mtime_ns = getattr(st, "st_mtime_ns", int(st.st_mtime * 1_000_000_000))
        acquisition_start_datetime = datetime.fromtimestamp(acquisition_start_mtime_ns // 1_000_000_000)
        acquisition_start_timestamp = st.st_mtime  # keep float seconds for existing prints/logic

        print(f"Last modified time of {os.path.basename(settings_file)}: {acquisition_start_datetime}")
        return acquisition_start_datetime, acquisition_start_timestamp, acquisition_start_mtime_ns

    except Exception as e:
        print(f"Error accessing settings file for {file_path}: {e}")
        return None, None, None




# Function to check if the ROOT file is ready
def is_root_file_ready(file_path, tree_name='Data_R'):
    try:
        with uproot.open(file_path) as file:
            return tree_name in file
    except Exception as e:
        print(f"File {file_path} not ready: {e}")
        return False

# Function to get the table name based on channel number
def get_table_name_from_channel(channel_number, table_prefix):
    return f"{table_prefix}_ch{channel_number}"

# Function to get channel "number" from file name
def get_channel_number_from_filename(file_path):
    match = re.search(r'CH([0-9A-Z])', file_path)
    if match:
        return match.group(1)
    else:
        raise ValueError(f"Could not extract channel number from file name: {file_path}")

# Function to process the ROOT file
def process_root_file(file_path, table_prefix):
    if not is_root_file_ready(file_path):
        return False, None, None
    
    # Extract the channel number
    channel_number = get_channel_number_from_filename(file_path)
    table_name = get_table_name_from_channel(channel_number, table_prefix)
    
    try:
        print("----------START-------------")
        print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Processing {os.path.basename(file_path)}")

        # NOTE: now returns a 3rd value: acquisition_start_mtime_ns
        acquisition_start_datetime, acquisition_start_timestamp, acquisition_start_mtime_ns = estimate_acquisition_start(file_path)
        print(f"--> acquisition_start_datetime: {acquisition_start_datetime}")
        if acquisition_start_mtime_ns is None:
            print(f"Skipping file {file_path} due to missing settings.xml to extract experiment start time.")
            return False, None, None

        with uproot.open(file_path) as file:
            tree = file["Data_R"]

            # Detect whether EnergyShort exists and import accordingly (PSP-only change)
            has_energy_short = "EnergyShort" in set(tree.keys())
            branches_to_import = ["Timestamp", "Energy"] + (["EnergyShort"] if has_energy_short else [])
            df = tree.arrays(branches_to_import, library="pd")
            
            if len(df["Timestamp"]) == 0:
                print(f"No data found in {file_path}")
                return False, None, None

            # ---- Preserve integer picoseconds for exact timing ----
            # Timestamp is already integer picoseconds since experiment start
            ts_rel_ps = df["Timestamp"].copy()
            # -------------------------------------------------------

            # PSP logic (only change requested)
            if has_energy_short:
                with np.errstate(divide='ignore', invalid='ignore'):
                    E  = df["Energy"].astype(np.float64)
                    Es = df["EnergyShort"].astype(np.float64)
                    df["PSP"] = np.where(E != 0, (E - Es) / E, 0.0)
            else:
                df["PSP"] = None  # EnergyShort absent → PSP should be NULL in DB

            # Keep existing float-based path for start/end naming and prints (unchanged look)
            df["Timestamp"] = df["Timestamp"] / 1e12                      # ps → s (float)
            abs_times = df["Timestamp"] + acquisition_start_timestamp      # s (float)
            start_time = min(abs_times)
            end_time   = max(abs_times)
            start_time_str = datetime.fromtimestamp(start_time).strftime('%Y%m%d_%H%M%S')
            end_time_str   = datetime.fromtimestamp(end_time).strftime('%Y%m%d_%H%M%S')

            # Build event rows with exact integer picoseconds
            acq_start_ps = acquisition_start_mtime_ns * 1_000  # ns → ps
            event_rows = []
            for rel_ps, psp, energy in zip(ts_rel_ps, df["PSP"], df["Energy"]):
                abs_ps_total = acq_start_ps + int(rel_ps)  # epoch picoseconds (integer math only)

                # Split into whole seconds + picosecond remainder for DB
                sec = abs_ps_total // 1_000_000_000_000
                subsecond_ps = abs_ps_total %  1_000_000_000_000

                # Construct SQL 'time' with microseconds (same format as before)
                time_value = datetime.fromtimestamp(int(sec)) + timedelta(microseconds=subsecond_ps // 1_000_000)

                # PSP None-safe
                if psp is None or (isinstance(psp, float) and np.isnan(psp)):
                    psp_out = None
                else:
                    psp_out = float(psp)

                event_rows.append((time_value, [psp_out, float(energy)], int(subsecond_ps)))

            # DB insert (unchanged)
            conn = connect_to_db()
            try:
                insert_many_timestamps_to_db(conn, table_name, event_rows, batch_size=1000)
                print(f"🎉 Done: inserted {len(event_rows)} events from {os.path.basename(file_path)}")
                print(f"current file start time: {datetime.fromtimestamp(start_time).strftime('%Y-%m-%d %H:%M:%S')}")
                print(f"current file end time: {datetime.fromtimestamp(end_time).strftime('%Y-%m-%d %H:%M:%S')}")
                return True, start_time_str, end_time_str
            finally:
                conn.close()
    except Exception as e:
        print(f"Failed to process {file_path}: {e}")
        return False, None, None
    

def handle_root_file(file_path, table_prefix):
    if not file_path.endswith(".root"):
        return
    if file_path in processed_files:
        print(f"Skipping {file_path} because it has already been processed.")
        return  # Skip processing this file
    try:
        # Attempt to process the file
        file_processed, start_time_str, end_time_str = process_root_file(file_path, table_prefix)
        if file_processed:
            # Mark the file as processed
            processed_files[file_path] = True
            # Rename the file with start and end times and changed from root to root2
            original_filename = os.path.basename(file_path)
            new_filename = f"{start_time_str}-{end_time_str}_{original_filename[:-5]}.root2"
            new_file_path = os.path.join(os.path.dirname(file_path), new_filename)
            os.rename(file_path, new_file_path)
            print(f"File renamed to: {new_file_path}")

            # Create new connection for metadata insertion
            conn = connect_to_db()
            try:
                # Insert root file metadata into the database
                filename = os.path.basename(new_file_path)
                directory = os.path.dirname(new_file_path) # /home/cf/caen/daq/test/RAW
                dir_components = directory.split(os.sep) # ['', 'home', 'cf', 'caen', 'daq', 'test', 'RAW']
                rel_dir = "/".join(dir_components[3:])
                daq_folder = os.path.basename(os.path.dirname(os.path.dirname(new_file_path))) # test
                insert_root_file_to_db(conn, end_time_str, computer_name, daq_folder, rel_dir, filename, table_prefix)
                print(f"Inserted root file meta data into the database")
            finally:
                conn.close()
            
            print("-----------END------------")
    except Exception as e:
        print(f"Error processing file {file_path}: {e}")



# Dictionary to track processed files
processed_files = {}

def _parse_args():
    parser = argparse.ArgumentParser(description="Monitor a folder for ROOT files and insert their events into Postgres.")
    parser.add_argument(
        "data_folder",
        nargs="?",
        help=(
            "Full path to the top-level CAEN data folder containing DAQ "
            "(e.g., /home/user/caen-master-project). All subfolders are monitored "
            "for ROOT files. If omitted, you'll be prompted."
        ),
    )
    parser.add_argument(
        "table_prefix",
        nargs="?",
        help="Table prefix for database tables (e.g., caen8ch). If omitted, you'll be prompted.",
    )
    return parser.parse_args()


# Monitor folder for modified ROOT files
class ModifiedFileHandler(FileSystemEventHandler):
    def __init__(self, table_prefix):
        super().__init__()
        self.table_prefix = table_prefix

    def on_modified(self, event):
        if not event.is_directory:
            handle_root_file(event.src_path, self.table_prefix)

    def on_moved(self, event):
        if not event.is_directory:
            handle_root_file(event.dest_path, self.table_prefix)


def main():
    args = _parse_args()
    record_launch()

    if args.data_folder:
        data_folder = args.data_folder.strip()
    else:
        print("All subfolders will be monitored for ROOT files.")
        print("Example: /home/user/caen-master-project")
        data_folder = input(
            "Enter the full path to the top-level CAEN data folder (containing DAQ): "
        ).strip()

    if not os.path.isdir(data_folder):
        print(f"Error: {data_folder} is not a valid directory")
        raise SystemExit(1)

    if args.table_prefix:
        table_prefix = args.table_prefix.strip()
    else:
        table_prefix = input("Enter the table prefix for database tables (e.g., caen8ch): ").strip()

    if not table_prefix:
        print("Error: Table prefix cannot be empty")
        raise SystemExit(1)

    event_handler = ModifiedFileHandler(table_prefix)
    observer = Observer()
    observer.schedule(event_handler, path=data_folder, recursive=True)

    print(f"Monitoring directory and all subfolders: {data_folder}")
    observer.start()

    try:
        while True:
            # Report connectivity even when no ROOT files are ready to process.
            send_heartbeat()
            time.sleep(60)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()


if __name__ == "__main__":
    main()
