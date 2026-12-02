# Acquisition upgrade backlog

When upgrading a script in this backlog, call `record_launch()` after parsing its command-line arguments. The shared recorder appends the local timestamp and command to `launch-commands.log` in the repository directory. [Launch recorder](libs/launch_history.py#L36)

## CSV loggers with working directory output

These six scripts flush each measurement to a CSV in the working directory and then call PostgreSQL from the acquisition loop. Slow database calls and reconnects can delay sampling. If the database write fails, the row stays in the CSV for backfill.

| Script | Current CSV | Detail for the upgrade |
| --- | --- | --- |
| [glassman-ek-voltage.py](glassman-ek-voltage.py#L132) | `*_glassman_ek_voltage.csv` | Map the CSV to the seven existing PostgreSQL channels. The CSV also contains status text and raw response fields. |
| [keithley-read-currentsource.py](keithley-read-currentsource.py#L46) | `*_gpib_power_data.csv` | Preserve the five-channel array and the optional TCP command server. |
| [korad-read-powersupply.py](korad-read-powersupply.py#L54) | `*_power_supply_data.csv` | Preserve the five-channel array and the optional TCP command server. |
| [mks-925-vacuum.py](mks-925-vacuum.py#L102) | `*_vacuumgauge_data.csv` | Preserve the single pressure channel in mbar. The acquisition loop attempts reconnects inline. |
| [unit-ut61e-voltage.py](unit-ut61e-voltage.py#L39) | `*_multimeter_data.csv` | If database setup or reconnect returns `None`, the next valid reading is saved and then the database call ends the run with an exception. |
| [wendi-neutrons.py](wendi-neutrons.py#L51) | `*_detector_data.csv` | Preserve the single detector value and the five-second loop delay. The acquisition loop attempts reconnects inline. |

Use the [Digilent CSV logger](digilent-mcc118-pressure.py#L48) as the example. Save daily, session-specific CSVs and their bookmarks directly under `~/<manufacturer>/<device>/DAQ/`. Sync each row before the background uploader reads it, and upload using the saved acquisition timestamp. Keep live readings on the console and reserve file logs for errors. Verify recovery across local midnight and a bookmark write failure after a successful commit.

## PostgreSQL retries for watched files

These scripts read files from a supplied folder. The original files can serve as the inputs for a retry queue. Keep failed files pending and record completion when the relevant database writes commit.

| Script | Input | Outage behavior to address |
| --- | --- | --- |
| [amptek-x123-spectra.py](amptek-x123-spectra.py#L88) | `.mca` files in `--folder` | A failed insert can still mark a file processed in memory, causing later events for it to be skipped. |
| [ortec-maestro-gammas.py](ortec-maestro-gammas.py#L70) | `.spe` files in `--folder` | The handler reconnects after a failed insert and reports success. The failed file needs its own retry. |
| [maximus-neutrons.py](maximus-neutrons.py#L122) | History and spectrum CSVs in `--folder` | The watcher remembers the last filename before upload succeeds. Retry failed files with their original time basis, since history timestamps currently depend on the processing time. |
| [caen-rootprocessing.py](caen-rootprocessing.py#L260) | ROOT files in the supplied CAEN data tree | Failed event inserts are tried again only on a subsequent file event. The separate metadata insert after the `.root2` rename also needs a retry path. |
