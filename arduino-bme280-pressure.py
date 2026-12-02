import time
import serial
import logging
import argparse
import numpy as np
import csv
import sys
import os
from collections import namedtuple
from datetime import datetime
import re

BME_PATTERN = re.compile(
    r"^temperature:(-?\d+\.\d+)\*C\s+pressure:(\d+\.\d+)hPa\s+humidity:(\d+\.\d+)%\s+altitude:(-?\d+\.\d+)m$"
)

# Add the parent directory (../) to the Python path
parent_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
sys.path.append(parent_dir)

# Logging Setup
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler("bme280_log.log"),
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

def init_db():
    from ida_db import pglogger
    import psql_credentials as creds_cloud
    try:
        db_cloud = pglogger(creds_cloud)
        logging.info("Database connection initialized.")
        return db_cloud
    except Exception as e:
        logging.error(f"Failed to initialize database connection: {e}")
        return None

def reconnect_db():
    logging.warning("Attempting to reconnect to the database...")
    try:
        return init_db()
    except Exception as e:
        logging.error(f"Reconnection failed: {e}")
        return None

def setup_csv():
    CsvHandle = namedtuple('CsvHandle', ['writer', 'file'])
    start_time = datetime.now()
    timestamp = start_time.strftime("%Y%m%d_%H%M%S")
    filename = f"{timestamp}_bme280_data.csv"
    csv_file = open(filename, 'w', newline='')
    csv_writer = csv.writer(csv_file)
    csv_writer.writerow(["Timestamp", "Temperature (°C)", "Pressure (hPa)", "Humidity (%)", "Altitude (m)"])
    logging.info(f"CSV logging started. File: {filename}")
    return CsvHandle(writer=csv_writer, file=csv_file)
    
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

    table_name = args.table
    com_port = args.com

    db_cloud = init_db()
    csv_handle = setup_csv()

    try:
        bme_reader = ArduinoBME280Reader(com_port)
    except Exception:
        logging.error("Failed to initialize Arduino reader. Exiting.")
        sys.exit(1)

    try:
        while True:
            line = bme_reader.read_line()
            if not line:
                continue

            logging.info(line)
            parsed = parse_bme280_line(line)

            if parsed:
                temp, pressure, humidity, altitude = parsed
                timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                # Write to CSV
                csv_handle.writer.writerow([timestamp, temp, pressure, humidity, altitude])
                csv_handle.file.flush()

                # Log to DB
                data_array = np.array([temp, pressure, humidity, altitude])
                success_cloud = db_cloud.log(table=table_name, channels=data_array)
                if not success_cloud:
                    logging.warning(f"Failed to log data to table '{table_name}'.")
                    db_cloud = reconnect_db()

            time.sleep(1)

    except KeyboardInterrupt:
        logging.info("Keyboard interrupt received. Stopping data acquisition.")
    finally:
        csv_handle.file.close()
        if db_cloud:
            db_cloud.close()
        logging.info("Resources cleaned up and program terminated.")

if __name__ == "__main__":
    main()
