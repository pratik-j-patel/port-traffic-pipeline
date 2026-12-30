# port-traffic-pipeline

A streaming pipeline that replays the 2021 LA / Long Beach port congestion from US AIS ship-position data.

**Status:** under construction (step 8 of 12: loading into Snowflake).

In late 2021, dozens of cargo ships waited off Los Angeles and Long Beach for a place to unload. This project replays the recorded positions of those ships as if they were arriving live, and works out which ships were moving, waiting at anchor or docked.

The data is replayed because no free live feed of ship positions was available for this project. The producer stands in for the live feed and can add late, duplicate and missing messages. Going live would mean replacing that one part.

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

The first run builds the Spark image (`docker/Dockerfile`) and downloads the Kafka reader. The run ends by printing what happened to every message:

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

Spark's progress is kept in `data/checkpoints/`, so a restarted job continues where it stopped. If the topic is deleted and created again, delete the saved output and the progress with it, including those of the next job:

```bash
rm -r data/silver data/checkpoints
```

## Track the ships

A second Spark job reads the clean positions and works out what each ship is doing. It saves one row per change of state in `data/silver/ship_events/`:

```bash
docker compose run --rm spark scripts/track_ships.py --catch-up   # process what is there, then stop
docker compose run --rm spark scripts/track_ships.py              # keep running, Ctrl+C to stop
docker compose run --rm spark scripts/test_track_ships.py         # check the rules on made-up voyages
```

| State | Meaning |
|---|---|
| `moving` | 1 knot or faster |
| `waiting` | slower than 1 knot in the anchorage |
| `docked` | slower than 1 knot in the harbor |
| `offshore` | slower than 1 knot anywhere else |
| `unknown` | no usable position for 60 minutes: the ship left the area, switched off its radio, or the source data has a gap |

- **Speed and location only.** The status typed in by the crew is not used, because it is often out of date.
- **30 minutes to count.** A new state is saved once it has lasted 30 minutes, dated back to when it began (`event_time`). `confirmed_at` is when the 30 minutes were up.
- **3 knots to leave.** A stopped ship must reach 3 knots to count as moving again. Ships waiting at sea drift at 1 to 2 knots, and without this rule they switch state every hour or two.
- **Impossible jumps.** A position that would need more than 50 knots from the last good one is ignored and saved as a `bad_position` event. If three in a row agree with each other, the ship is taken to be there after all.
- **Late positions.** Each ship's positions are held until the 30-minute watermark has passed them, then processed in time order. The last 30 minutes of a replay therefore stay in memory until newer data arrives.

`offshore` includes ships docked at other ports in the box, such as Port Hueneme, so it should not be read as a queue without a further filter.

For October 15 with the 5% faults, the job saves 2,001 state changes and 1,108 bad positions. At the end of the day, 51 cargo ships and tankers are waiting and 40 are docked. The crews of all 51 had set "at anchor" and of all 40 "moored", which is an independent check on the rules. Processing the same positions sorted, without Spark, gives the same 3,109 rows, and so does killing the job partway and restarting it.

Many of the bad positions are not random errors. For cargo ships and tankers, about half match where the same ship was roughly 5 hours 45 minutes earlier, as if old positions were stored with a new time.

## Load into Snowflake

A Python script copies Spark's output into three Snowflake tables in the schema `PORT_TRAFFIC.RAW`:

| Table | One row per |
|---|---|
| `POSITIONS` | clean ship position |
| `STATE_CHANGES` | change of state |
| `BAD_POSITIONS` | position a ship could not have reached (these are also in `POSITIONS`) |

### Set up Snowflake once

1. Run [`snowflake/setup.sql`](snowflake/setup.sql) in a Snowsight worksheet as `ACCOUNTADMIN`. It creates a spending limit of 5 credits a month, the smallest warehouse, a role limited to this project, and the tables.
2. Make a key pair. The script signs in with the private key instead of a password. The last command prints a line of SQL with the public key; run that line in Snowsight too.

    ```bash
    mkdir -p ~/.snowflake
    openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -out ~/.snowflake/port_traffic_key.p8
    chmod 600 ~/.snowflake/port_traffic_key.p8
    echo "USE ROLE ACCOUNTADMIN; ALTER USER PORT_TRAFFIC_USER SET RSA_PUBLIC_KEY='$(openssl pkey -in ~/.snowflake/port_traffic_key.p8 -pubout | grep -v '^---' | tr -d '\n')';"
    ```

3. Copy `.env.example` to `.env` and fill in the account identifier.

### Load

```bash
python scripts/load_snowflake.py             # load what is new
python scripts/load_snowflake.py --replace   # empty the tables first, then load everything
```

The script uploads files to a storage area inside Snowflake, then loads them with `COPY INTO`. It loads batches of finished files when it is run, not continuously.

- **Only finished files.** Spark keeps a log of the files it has finished. A job that was killed can leave extra files behind, and those are not loaded.
- **Safe to run twice.** Each row stores the name of the file it came from, and files that are already in the table are skipped.
- **Remade output is caught.** If Spark's output was deleted and made again, the file names change and a normal load would count everything twice. The script stops and asks for `--replace`.
- **Checked at the end.** The row count, first time and last time in Snowflake must equal those in the files, or the script ends with an error.

For October 15 with the 5% faults, the tables hold 389,322 positions, 2,001 state changes and 1,108 bad positions.
