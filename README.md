# port-traffic-pipeline

A streaming pipeline that replays the 2021 LA / Long Beach port congestion from US AIS ship-position data.

**Status:** under construction (step 6 of 12: cleaning positions with Spark).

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

## Clean the positions

Spark reads the topic, cleans the positions and saves them as Parquet in `data/silver/positions/`, one folder per day of ship time. It runs in Docker, so Java and Spark don't need to be installed:

```bash
docker compose run --rm spark scripts/clean_positions.py --catch-up   # clean what is there, then stop
docker compose run --rm spark scripts/clean_positions.py              # keep running, Ctrl+C to stop
```

The first run downloads the Spark image and the Kafka reader. The run ends by printing what happened to every message:

| Line | Meaning |
|---|---|
| `unreadable` | not valid JSON, or no ship ID, time or location |
| `bad_ship_id` | the ship ID (MMSI) is not nine digits starting with 2 to 7 |
| `bad_location` | latitude or longitude outside the globe |
| `future_time` | dated more than 5 minutes after it was sent |
| `duplicates` | same ship, second and place as a position already seen |
| `too_late` | more than 30 minutes of ship time behind the newest position (the watermark), so Spark no longer remembers whether it was a duplicate |
| `saved` | written to `data/silver/positions/` |

AIS uses codes such as speed 102.3 or heading 511 for "not available". Those values are blanked and the position is kept.

For October 15 with the 5% faults above, 409,236 messages go in, 19,619 duplicates and 295 bad ship IDs are removed, and 389,322 positions are saved. A separate count in pandas gives the same numbers. The producer reports 19,623 duplicates. Another 12 came from repeats already in NOAA's file, and 16 were removed for their bad ship ID instead, which leaves 19,619.

Spark's progress is kept in `data/checkpoints/`, so a restarted job continues where it stopped. If the topic is deleted and created again, delete the saved output and the progress with it:

```bash
rm -r data/silver data/checkpoints
```
