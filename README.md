# port-traffic-pipeline

A streaming pipeline that replays the 2021 LA / Long Beach port congestion from US AIS ship-position data.

**Status:** under construction (step 5 of 12: fault injection in the replay).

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

## Replay the data

Redpanda is a message broker that speaks the Kafka protocol. It runs in Docker:

```bash
docker compose up -d --wait
docker compose exec redpanda rpk topic create ais.positions -p 3 -c retention.bytes=1000000000
python scripts/replay_producer.py 2021-10-15 --speed 60
```

The producer sorts each day by time and sends one JSON message per ship position to the topic `ais.positions`. At speed 60, one real second covers one minute of 2021; `--speed 0` sends without waiting. The message key is the ship's ID (MMSI), so each ship's positions stay in order.

Messages can be browsed at http://localhost:8090. Replaying a day twice puts its positions in the topic twice; to start clean, delete the topic and create it again:

```bash
docker compose exec redpanda rpk topic delete ais.positions
docker compose exec redpanda rpk topic create ais.positions -p 3 -c retention.bytes=1000000000
```

### Add faults on purpose

NOAA's files are already cleaned, so they don't show the mess of a live feed. The producer can add it:

```bash
python scripts/replay_producer.py 2021-10-15 --speed 0 --drop 0.05 --duplicate 0.05 --late 0.05
```

| Setting | What it does |
|---|---|
| `--drop 0.05` | about 5% of positions are never sent |
| `--duplicate 0.05` | about 5% are sent twice |
| `--late 0.05` | about 5% are sent late, by up to `--max-delay` minutes of ship time (default 10) |
| `--seed 1` | the same seed picks the same faults again |

All faults are off by default. A late position keeps its original timestamp, so it arrives after newer ones. The run ends by printing how many of each fault it caused, which gives the Spark job exact numbers to be checked against. Faults are picked at random, one position at a time, so this does not imitate a radio outage that silences a whole area.
