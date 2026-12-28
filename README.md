# port-traffic-pipeline

A streaming pipeline that replays the 2021 LA / Long Beach port congestion from US AIS ship-position data.

**Status:** under construction (step 3 of 12: data download).

Planned flow: replay producer → Redpanda (Kafka) → Spark Structured Streaming → Snowflake → dbt → Streamlit + vector search.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp scripts/check_secrets.sh .git/hooks/pre-commit && chmod +x .git/hooks/pre-commit
```

Data files go in `data/` and are never committed.

## Get the data

```bash
python scripts/download_filter.py 2021-08-02 2021-12-31
```

This downloads the daily [MarineCadastre AIS files](https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021/index.html), keeps a box around Southern California, and writes one Parquet file per day to `data/bronze/`. Row counts go to `data/manifest.csv`. The download is about 50 GB; about 1.4 GB is kept.

### Known gaps in the source data

NOAA's files have hours with few or no positions for this area. Times are UTC and approximate.

| From | To |
|---|---|
| Aug 1 00:00 (possibly earlier) | Aug 2 12:30 |
| Aug 3 21:00 | Aug 4 00:00 |
| Aug 5 11:00 | Aug 5 16:00 |
| Sep 9 11:00 | Sep 9 19:00 |
| Oct 1 10:30 | Oct 1 12:30 |
| Oct 8 00:00 | Oct 8 12:00 |
| Oct 13 19:15 | Oct 14 12:30 |
| Nov 28 08:00 | Nov 29 13:30 |
| Dec 16 14:00 | Dec 16 19:00 |

August 1 has no rows in the box at all, so the replay starts on August 2. This list comes from checking the days with unusually low row counts, so shorter gaps may exist on other days. A ship that goes silent during a gap has not necessarily left.
