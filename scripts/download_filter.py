"""Download daily US AIS files, keep only the Southern California box, save as Parquet.

Run from the repo folder:
    python scripts/download_filter.py 2021-10-15             # one day
    python scripts/download_filter.py 2021-08-02 2021-12-31  # a range

Each day lands in data/bronze/date=YYYY-MM-DD/positions.parquet, and one line per day
goes into data/manifest.csv (rows read, rows kept, ships, seconds).
Days that are already saved are skipped, so the same command continues a stopped run.
"""

import sys
import time
from datetime import date, timedelta
from pathlib import Path
from urllib.request import urlretrieve

import pandas as pd

BASE_URL = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021"
BRONZE = Path("data/bronze")
TMP = Path("data/tmp")
# Kept outside data/bronze so that folder holds only Parquet when Spark reads it.
MANIFEST = Path("data/manifest.csv")

# Southern California box: San Pedro Bay plus ~200 nm of ocean, so ships
# waiting offshore stay in the data (see notebooks/01_explore.ipynb).
LAT_MIN, LAT_MAX = 30.5, 34.5
LON_MIN, LON_MAX = -125.0, -117.5

# Fixed types, so every day's file has the same columns and types.
COLUMN_TYPES = {
    "MMSI": "int64",
    "BaseDateTime": "str",
    "LAT": "float64",
    "LON": "float64",
    "SOG": "float64",
    "COG": "float64",
    "Heading": "float64",
    "VesselName": "str",
    "IMO": "str",
    "CallSign": "str",
    "VesselType": "float64",
    "Status": "float64",
    "Length": "float64",
    "Width": "float64",
    "Draft": "float64",
    "Cargo": "float64",
    "TransceiverClass": "str",
}


def day_url(d: date) -> str:
    """Return the download URL for one day, e.g. .../AIS_2021_10_15.zip"""
    return f"{BASE_URL}/AIS_{d.year}_{d.month:02d}_{d.day:02d}.zip"


def download(d: date) -> Path:
    """Download the day's zip into data/tmp/ and return its path."""
    TMP.mkdir(parents=True, exist_ok=True)
    zip_path = TMP / f"AIS_{d:%Y_%m_%d}.zip"
    urlretrieve(day_url(d), zip_path)
    return zip_path


def filter_box(zip_path: Path) -> tuple[pd.DataFrame, int]:
    """Read the CSV inside the zip in pieces, keep rows inside the box.
    Return (kept rows, total rows read)."""
    kept = []
    rows_read = 0
    for chunk in pd.read_csv(zip_path, dtype=COLUMN_TYPES, chunksize=1_000_000):
        rows_read += len(chunk)
        in_box = chunk["LAT"].between(LAT_MIN, LAT_MAX) & chunk["LON"].between(LON_MIN, LON_MAX)
        kept.append(chunk[in_box])
    return pd.concat(kept, ignore_index=True), rows_read


def process_day(d: date) -> bool:
    """Download, filter, write Parquet, add a manifest line, delete the zip.
    Return True if the day was processed, False if it was already saved."""
    out_path = BRONZE / f"date={d}" / "positions.parquet"
    if out_path.exists():
        print(f"{d}: already saved, skipping")
        return False

    start = time.time()
    zip_path = download(d)
    df, rows_read = filter_box(zip_path)
    if df.empty:
        raise ValueError(f"read {rows_read:,} rows but none were inside the box")

    # Write to data/tmp first, then move: a file in bronze is always a complete one.
    tmp_path = TMP / f"{d}.parquet"
    df.to_parquet(tmp_path, index=False)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path.replace(out_path)

    ships = df["MMSI"].nunique()
    seconds = round(time.time() - start)
    if not MANIFEST.exists():
        MANIFEST.write_text("date,rows_read,rows_kept,ships,seconds\n")
    with MANIFEST.open("a") as f:
        f.write(f"{d},{rows_read},{len(df)},{ships},{seconds}\n")

    zip_path.unlink()
    print(f"{d}: read {rows_read:,} rows, kept {len(df):,}, {ships:,} ships, {seconds} s")
    return True


def main() -> None:
    first = date.fromisoformat(sys.argv[1])
    last = date.fromisoformat(sys.argv[-1])  # the same argument when only one date is given

    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]

    failed = []
    processed = 0
    start = time.time()
    for number, d in enumerate(days, start=1):
        try:
            if process_day(d):
                processed += 1
        except Exception as error:
            print(f"{d}: FAILED ({error})")
            failed.append(str(d))

        days_left = len(days) - number
        if processed and days_left:
            seconds_per_day = (time.time() - start) / processed
            minutes_left = seconds_per_day * days_left / 60
            print(f"    {number}/{len(days)} days, about {minutes_left:.0f} min left")

    if failed:
        sys.exit(f"{len(failed)} day(s) failed: {', '.join(failed)}. Run the same command to retry them.")


if __name__ == "__main__":
    main()
