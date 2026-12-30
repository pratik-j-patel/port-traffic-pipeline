"""Load the files Spark has finished into Snowflake, then check that everything arrived.

Runs on the laptop, from the repo folder, after both Spark jobs (see README):
    python scripts/load_snowflake.py             # load what is new
    python scripts/load_snowflake.py --replace   # empty the tables first, then load everything

For each table:
    1. List    ask Spark's own log which files are finished, and the table which files it has.
    2. Upload  send the missing files to LANDING, a storage area inside Snowflake (PUT).
    3. Copy    load them into the table in one command (COPY INTO).
    4. Check   compare row count, first time and last time with the files on the laptop.

The zone outlines go into a small ZONES table, and the counts written by run_period.py into RUN_LOG.
Both are replaced on every run.

Each row keeps the name of its file, so running the script twice does not load anything twice.
"""

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote

import pyarrow.compute as pc
import pyarrow.parquet as pq
import snowflake.connector
from dotenv import load_dotenv

REPO = Path(__file__).resolve().parent.parent
SILVER = REPO / "data" / "silver"
ZONES_FILE = REPO / "zones" / "zones.geojson"
RUN_LOG_FILE = REPO / "data" / "checkpoints" / "run_log.jsonl"
RUN_LOG_COLUMNS = ["first_day", "last_day", "sent", "duplicates", "bad_ship_id", "too_late", "saved", "seconds"]

# Snowflake table -> (Spark output folder, part of it that belongs in the table)
TABLES = {
    "POSITIONS": ("positions", ""),
    "STATE_CHANGES": ("ship_events", "event_type=state_change/"),
    "BAD_POSITIONS": ("ship_events", "event_type=bad_position/"),
}
FILES_PER_COPY = 1000  # Snowflake's limit for a list of file names
UPLOADS_AT_ONCE = 8


def connect():
    """Sign in with the key file. The account name and key location come from .env."""
    load_dotenv(REPO / ".env")
    missing = [n for n in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_PRIVATE_KEY_FILE") if not os.environ.get(n)]
    if missing:
        raise SystemExit(f"Missing in .env: {', '.join(missing)}. See .env.example.")
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user="PORT_TRAFFIC_USER",
        private_key_file=os.path.expanduser(os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]),
        role="PORT_TRAFFIC_ROLE",
        warehouse="PORT_TRAFFIC_WH",
        database="PORT_TRAFFIC",
        schema="RAW",
        session_parameters={"TIMEZONE": "UTC"},  # ship times are UTC
        enable_server_session_keep_alive_auto_detection=False,  # sign out when done (avoids a warning)
    )


def finished_files(folder: str, part: str) -> dict[str, Path]:
    """The files Spark has finished writing: name -> path.

    Spark lists them in _spark_metadata, one log file per batch. Every tenth log file is named
    like "9.compact" and repeats everything before it. A job that was killed can leave extra
    Parquet files behind. Those are not in the log, so they are not loaded.
    """
    root = SILVER / folder
    logs = {int(p.name.split(".")[0]): p for p in (root / "_spark_metadata").glob("[0-9]*")}
    if not logs:
        raise SystemExit(f"No finished Spark output in {root}. Run the Spark jobs first.")
    start = max((n for n, p in logs.items() if p.suffix == ".compact"), default=0)

    files = {}
    for number in sorted(n for n in logs if n >= start):
        for line in logs[number].read_text().splitlines()[1:]:  # the first line is a version number
            # Spark saw the files at /app/data/silver/..., so keep only the part after the folder.
            inside = unquote(json.loads(line)["path"]).split(f"/silver/{folder}/")[1]
            path = root / inside
            if inside.startswith(part) and pq.read_metadata(path).num_rows > 0:
                files[path.name] = path
    return files


def loaded_files(cursor, table: str) -> set[str]:
    """The names of the files whose rows are already in the table."""
    rows = cursor.execute(f"SELECT DISTINCT source_file FROM {table}").fetchall()
    return {name.split("/")[-1] for (name,) in rows}


def upload(connection, table: str, paths: list[Path]) -> None:
    """Send files to the table's folder in LANDING, a few at a time."""

    def put(path: Path) -> None:
        with connection.cursor() as cursor:
            cursor.execute(f"PUT 'file://{path}' @LANDING/{table}/ AUTO_COMPRESS = FALSE OVERWRITE = TRUE")

    with ThreadPoolExecutor(UPLOADS_AT_ONCE) as pool:
        list(pool.map(put, paths))  # list() waits for all of them and raises any error


def copy(cursor, table: str, names: list[str]) -> None:
    """Load uploaded files into the table. Each COPY loads all of its files or none of them."""
    for i in range(0, len(names), FILES_PER_COPY):
        name_list = ", ".join(f"'{name}'" for name in names[i : i + FILES_PER_COPY])
        cursor.execute(f"""
            COPY INTO {table} FROM @LANDING/{table}/
            FILES = ({name_list})
            FILE_FORMAT = (FORMAT_NAME = 'SPARK_PARQUET')
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            INCLUDE_METADATA = (source_file = METADATA$FILENAME, loaded_at = METADATA$START_SCAN_TIME)
            ON_ERROR = ABORT_STATEMENT
            PURGE = TRUE
        """)


def load_zones(cursor) -> None:
    """Replace the ZONES table with the outlines in zones.geojson: one row per zone."""
    features = json.loads(ZONES_FILE.read_text())["features"]
    rows = [(f["properties"]["zone_name"], json.dumps(f["geometry"])) for f in features]
    cursor.execute("CREATE OR REPLACE TABLE ZONES (zone_name VARCHAR, boundary_geojson VARCHAR)")
    cursor.executemany("INSERT INTO ZONES VALUES (%s, %s)", rows)
    print(f"ZONES: {len(rows)} zones")


def load_run_log(cursor) -> None:
    """Replace the RUN_LOG table with the counts of run_period.py: one row per week. Empty without them."""
    lines = RUN_LOG_FILE.read_text().splitlines() if RUN_LOG_FILE.exists() else []
    rows = [[json.loads(line)[name] for name in RUN_LOG_COLUMNS] for line in lines]
    numbers = ", ".join(f"{name} INTEGER" for name in RUN_LOG_COLUMNS[2:])
    cursor.execute(f"CREATE OR REPLACE TABLE RUN_LOG (first_day DATE, last_day DATE, {numbers})")
    if rows:
        cursor.executemany(f"INSERT INTO RUN_LOG VALUES ({', '.join(['%s'] * len(RUN_LOG_COLUMNS))})", rows)
    print(f"RUN_LOG: {len(rows)} weeks")


def measure_files(paths: list[Path]) -> tuple:
    """Row count, first time and last time, straight from the files."""
    rows, firsts, lasts = 0, [], []
    for path in paths:
        times = pq.read_table(path, columns=["event_time"], partitioning=None)["event_time"].cast("timestamp[us]")
        span = pc.min_max(times).as_py()
        rows += len(times)
        firsts.append(span["min"])
        lasts.append(span["max"])
    return rows, min(firsts, default=None), max(lasts, default=None)


def is_correct(cursor, table: str, files: dict[str, Path]) -> bool:
    """Print the files' numbers next to the table's numbers, and say whether they are equal."""
    expected = measure_files(list(files.values()))
    actual = cursor.execute(f"SELECT COUNT(*), MIN(event_time), MAX(event_time) FROM {table}").fetchone()
    same = tuple(actual) == expected
    print(f"\n{table}: {'OK' if same else 'DOES NOT MATCH'}")
    for label, (rows, first, last) in (("files", expected), ("Snowflake", actual)):
        print(f"  {label:<10}{rows:>10,} rows   {first} to {last}")
    return same


def main() -> None:
    parser = argparse.ArgumentParser(description="Load Spark's finished files into Snowflake.")
    parser.add_argument("--replace", action="store_true", help="empty the tables first, then load everything")
    args = parser.parse_args()

    finished = {table: finished_files(*source) for table, source in TABLES.items()}

    with connect() as connection, connection.cursor() as cursor:
        if args.replace:
            for table in TABLES:
                cursor.execute(f"TRUNCATE TABLE {table}")  # also clears COPY's memory of loaded files
        loaded = {table: loaded_files(cursor, table) for table in TABLES}

        # If Spark's output was deleted and made again, the same positions are now in files with
        # new names. Loading those on top of the old rows would count everything twice.
        for table in TABLES:
            if gone := loaded[table] - finished[table].keys():
                raise SystemExit(
                    f"{table} has rows from {len(gone)} files that are no longer in data/silver. Nothing was loaded.\n"
                    "If Spark's output was made again, run this with --replace."
                )

        for table in TABLES:
            new = [name for name in finished[table] if name not in loaded[table]]
            print(f"{table}: {len(new)} new files, {len(loaded[table])} already loaded", flush=True)
            upload(connection, table, [finished[table][name] for name in new])
            copy(cursor, table, new)

        load_zones(cursor)
        load_run_log(cursor)

        results = [is_correct(cursor, table, finished[table]) for table in TABLES]

    if not all(results):
        raise SystemExit("\nSnowflake and the files do not match.")


if __name__ == "__main__":
    main()
