# port-traffic-pipeline

In late 2021, more than a hundred ships waited off Los Angeles and Long Beach for a place to unload. In December the queue seemed to vanish. This project replays the radio signals of those ships through a streaming pipeline, rebuilds the queue hour by hour, and shows what really happened to it.

**[Open the live dashboard](https://la-ship-queue.streamlit.app)** (if it is asleep, one click wakes it up)

[![Animated map of the ship queue on October 23, 2021: 50 ships at anchor, 43 drifting at sea](docs/dashboard_overflow.png)](https://la-ship-queue.streamlit.app)

## What the data shows

- **The anchorage was full all autumn, at about 50 ships.** The rest of the queue drifted at sea: about 2 ships in early August, about 58 on November 16. At the peak, counting only the anchorage would have missed half of the queue.
- **The queue peaked at 113 cargo ships and tankers on November 16.** That day the ports changed the rules, and arriving ships were asked to wait about 150 miles out.
- **Then the problem seemed solved.** The typical wait of a large cargo ship before docking fell from 11 days in November to almost nothing in late December.
- **It was not.** The [official count](https://www.freightwaves.com/?p=388398) of waiting container ships kept rising, to a record 105 on January 6. They were waiting too far out for this data to see. The dashboard shows both side by side.

The dashboard can also [find days that looked alike](#find-similar-days): pick a date and it shows the three days most like it.

## How it works

```mermaid
flowchart LR
    A[NOAA ship positions<br>152 days] --> B[Replay producer<br>Python]
    B --> C[Redpanda<br>Kafka protocol]
    C --> D[Spark Structured Streaming<br>clean, then track each ship]
    D --> E[Snowflake<br>raw tables]
    E --> F[dbt<br>analysis tables and tests]
    F --> G[Streamlit<br>dashboard]
```

The positions are recorded, not live, because no free live feed was available for this project. The producer stands in for the feed: it sends them in time order, at any speed, and can add late, duplicate and missing messages on purpose. Going live would mean replacing that one part.

| Step | Code | What it does |
|---|---|---|
| Explore | [`notebooks/`](notebooks) | checks that the data shows the queue, measures how messy it is, draws the port zones |
| Download | [`scripts/download_filter.py`](scripts/download_filter.py) | keeps the Southern California part of NOAA's daily files |
| Replay | [`scripts/replay_producer.py`](scripts/replay_producer.py) | sends the positions to Redpanda, with faults if asked |
| Clean | [`scripts/clean_positions.py`](scripts/clean_positions.py) | Spark job: removes duplicates and unusable positions |
| Track | [`scripts/track_ships.py`](scripts/track_ships.py) | Spark job with memory per ship: moving, waiting, docked, offshore or unknown |
| Run it all | [`scripts/run_period.py`](scripts/run_period.py) | runs the three steps above for the whole period, week by week |
| Load | [`scripts/load_snowflake.py`](scripts/load_snowflake.py) | copies the results into Snowflake and checks that nothing is missing |
| Model | [`dbt/`](dbt) | builds the queue per hour and the port visits, with 64 tests, and finds similar days |
| Show | [`dashboard/`](dashboard) | animated map and charts |

For August 2 to December 31, 2021, that is 65.3 million messages in (5% of them duplicates added on purpose), 62.1 million clean positions, and 1,683 port visits.

### Why August to December 2021

The period covers the whole story: the overflow building up, the peak, the new waiting rule on November 16 and the queue "vanishing". It was first planned to end in November, but the [exploration notebook](notebooks/01_explore.ipynb) showed that the anchorage had barely changed a week after the new rule and only emptied in December. It starts on August 2 because NOAA's file for August 1 has no positions in this area.

Two things are missing. The anchorage was already almost full in August, so there is no normal month to compare with. And the official queue was still at its record in early January, so the data ends before the queue really cleared.

### Problems solved along the way

- **A replay that silently lost 1.2 million positions.** With three partitions, Spark read a saved week unevenly, and positions from the slower partitions counted as too late. [Details](#run-the-whole-period)
- **Ships that seem to jump.** Some positions would need more than 50 knots to reach. About half of those from cargo ships and tankers match where the same ship was nearly six hours earlier. [Details](#track-the-ships)
- **Hours with no data.** A ship that goes silent during a hole in the source has not left. [Known gaps](#known-gaps-in-the-source-data)

## Run it yourself

It needs Python 3.12, Docker with about 4 GB of memory, a Snowflake account and about 15 GB of free disk space. It was built on a Mac with 16 GB of memory. The steps below run one day first, then the whole period.

### Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp scripts/check_secrets.sh .git/hooks/pre-commit && chmod +x .git/hooks/pre-commit
```

The last line installs a check that stops a commit if it contains a secret or a data file. Data files go in `data/` and are never committed. The only exception is `dashboard/saved/`, the results behind the dashboard.

### Get the data

```bash
python scripts/download_filter.py 2021-08-02 2021-12-31
```

This downloads the daily [MarineCadastre AIS files](https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021/index.html), keeps a box around Southern California, and writes one Parquet file per day to `data/bronze/`. Row counts go to `data/manifest.csv`. The download is about 50 GB; about 1.4 GB is kept.

#### Known gaps in the source data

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

### Replay one day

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

#### Add faults on purpose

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

### Clean the positions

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

### Track the ships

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

### Run the whole period

The steps above handle one day. This script runs all 152 days through the replay and both Spark jobs, one week at a time. It starts with an empty topic and deletes the results of the single day:

```bash
docker compose exec redpanda rpk topic delete ais.positions
docker compose exec redpanda rpk topic create ais.positions -p 1 -c retention.bytes=3000000000
rm -r data/silver data/checkpoints
python scripts/run_period.py 2021-08-02 2021-12-31
```

The full run took 34 minutes on the laptop it was built on. About 5% of the messages are sent twice and 5% late, on purpose. The counts of every week are kept in `data/checkpoints/run_log.jsonl`.

- **Week by week.** The topic keeps only the newest 3 GB of messages, so Spark has to read a week before the next one pushes it out.
- **One partition instead of three.** When Spark catches up on a saved week, it reads three partitions unevenly, and one can get hours of ship time ahead of the others. The watermark follows the fastest one, so positions from the slower ones arrive "too late" and are dropped. A first run with three partitions lost 1.2 million of 62 million positions this way.
- **No silent losses.** The script checks the number of partitions before it starts, and stops with an error if Spark drops anything as too late. The tradeoff is that one partition cannot be read by several workers at once. A live feed fills all partitions at the same moment, so it can keep three, as long as Spark does not fall far behind.
- **Interruptions.** The same command skips the finished weeks and continues the unfinished one. Only a week that was cut off while it was being sent has to start clean, with the commands above.

### Load into Snowflake

A Python script copies Spark's output into Snowflake tables in the schema `PORT_TRAFFIC.RAW`:

| Table | One row per |
|---|---|
| `POSITIONS` | clean ship position |
| `STATE_CHANGES` | change of state |
| `BAD_POSITIONS` | position a ship could not have reached (these are also in `POSITIONS`) |
| `ZONES` | zone, with its outline from `zones/zones.geojson` |
| `RUN_LOG` | week of `run_period.py`, with its message counts |

#### Set up Snowflake once

1. Run [`snowflake/setup.sql`](snowflake/setup.sql) in a Snowsight worksheet as `ACCOUNTADMIN`. It creates a spending limit of 5 credits a month, the smallest warehouse, a role limited to this project, and the tables.
2. Make a key pair. The script signs in with the private key instead of a password. The last command prints a line of SQL with the public key; run that line in Snowsight too.

    ```bash
    mkdir -p ~/.snowflake
    openssl genrsa 2048 | openssl pkcs8 -topk8 -nocrypt -out ~/.snowflake/port_traffic_key.p8
    chmod 600 ~/.snowflake/port_traffic_key.p8
    echo "USE ROLE ACCOUNTADMIN; ALTER USER PORT_TRAFFIC_USER SET RSA_PUBLIC_KEY='$(openssl pkey -in ~/.snowflake/port_traffic_key.p8 -pubout | grep -v '^---' | tr -d '\n')';"
    ```

3. Copy `.env.example` to `.env` and fill in the account identifier.

#### Load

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

### Build the analysis tables with dbt

[dbt](https://docs.getdbt.com/) turns the raw tables into tables that answer questions. Each table is one SQL file in `dbt/models/`, and dbt runs them in the right order and tests them. The results go to the schema `PORT_TRAFFIC.ANALYTICS`.

```bash
cd dbt
dbt debug   # check the connection
dbt build   # build and test everything
```

dbt signs in with the same key file and `.env` as the load script. It must be run from the `dbt/` folder.

| Table | One row per |
|---|---|
| `stg_positions` | believable position: clean positions minus the impossible jumps |
| `stg_state_changes` | change of state |
| `int_stops` | stop of a ship, with start, end and place: anchorage, harbor, open sea or other port |
| `int_data_window` | (one row) the period in which every ship's state is settled |
| `dim_vessel` | ship, with its latest known name, type and size |
| `dim_zone` | zone, with its outline |
| `fct_port_call` | visit of a cargo ship or tanker: arrived, docked, departed, hours at anchor, hours adrift, hours docked |
| `fct_queue_snapshot` | hour: how many cargo ships and tankers were at anchor, drifting at sea or docked |
| `fct_day_profile` | day: six numbers that describe it, also stored as a vector |
| `fct_similar_days` | day and one of the three days most like it |
| `fct_ship_track` | position the dashboard map draws: a thinned copy of `stg_positions` with what the ship was doing |

- **Drifting counts as waiting.** The anchorage was full at about 50 ships, and the rest of the queue stood still at sea. Stops at Port Hueneme and the El Segundo oil moorings are left out, because those ships are not in this queue.
- **Silences are closed.** A ship that goes silent while waiting and is next heard still waiting made one stop, not two. This matters because NOAA's files have holes of up to 30 hours.
- **36 hours separate two visits.** Stops less than 36 hours apart belong to the same visit. The limit has to be longer than the longest hole in the data. It is set in `dbt_project.yml`.
- **Unseen arrivals are marked.** If a ship was already there when it was first heard, `saw_arrival` is false. Its waiting time is too short, so it should be left out of averages.
- **The last hour is left out.** A change of state can take an hour to be confirmed, so the hourly counts stop one hour before the newest position.
- **Holes stay visible.** `ships_heard` counts the ships that sent a position in the hour before. Near zero means the source has a hole, not that the port was empty.
- **No history of ship details.** `dim_vessel` keeps only the latest values. On October 15, the only detail that changed during the day was the draft, for 6 of 1,030 ships.

For August 2 to December 31, the tables hold about 62 million positions, 1,683 port calls (1,345 of them reached a dock, and 1,491 have an arrival that is in the data) and 345,442 positions for the map. The most ships waiting at one time was 113, on November 16.

#### Find similar days

Which other days looked like November 16? This is a vector search: each day becomes a short list of numbers (a vector), and the closest lists are the most similar days.

1. `fct_day_profile` describes each day with six averages: ships at anchor, drifting near the port, drifting far out, docked, moving near the port and moving far out. "Near" is within 40 nautical miles.
2. Each number is turned into "how far from an average day", in standard deviations, so that no number counts more just because it varies more. The six results are stored in one column of Snowflake's `VECTOR` type.
3. `fct_similar_days` compares every pair of days with `VECTOR_L2_DISTANCE` and keeps the three closest for each day.

- **The numbers are chosen, not learned.** No AI model makes these vectors. Six known numbers can be checked and explained, which text-style embeddings of a day could not.
- **Neighboring days do not count.** Yesterday always looks like today, so days within a week are skipped, and the three matches come from different calendar weeks.
- **Weak matches are labeled.** There is always a closest day, even for a day like no other. Each match is compared with all pairs of days: the closest 10% are called close, the next 20% fair, and the rest weak. For the storm of December 14, only one of the three matches is better than weak.
- **Four days are left out:** October 8, October 14, November 28 and November 29 miss more than six hours of data.
- **No separate vector database.** Comparing 147 days with each other takes about 21,000 distances, which Snowflake does at once. A tool such as Qdrant, with an index that avoids comparing everything, starts to pay off at a much larger scale.
- **It describes, it does not predict.** Days that look alike did not reliably continue alike.

One of the tests works out every distance again with plain arithmetic and compares it with Snowflake's answer.

#### Tests

`dbt build` runs 62 checks on the data and 2 on the logic. The logic checks feed made-up voyages to a model and compare the result with a known answer. If a check fails, dbt stops and does not rebuild the tables that depend on it, so they keep their last good contents.

To see that happen, plant a fault in Snowsight and build again:

```sql
USE ROLE PORT_TRAFFIC_ROLE;
USE WAREHOUSE PORT_TRAFFIC_WH;
INSERT INTO PORT_TRAFFIC.RAW.POSITIONS SELECT * FROM PORT_TRAFFIC.RAW.POSITIONS LIMIT 1000;
```

The check for doubled positions fails with 1,000 results and the tables built from positions are skipped. `python scripts/load_snowflake.py --replace`, run from the repo folder, puts the raw tables back.

### Dashboard

The dashboard is online at [la-ship-queue.streamlit.app](https://la-ship-queue.streamlit.app), hosted by Streamlit Community Cloud. The results behind the dashboard are saved in this repo, so it runs without Snowflake or any of the steps above:

```bash
pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py
```

The page opens at http://localhost:8501. It shows an animated map of the ships and the charts that explain what happened to the queue. After loading new data into Snowflake, save the results again:

```bash
python dashboard/data.py
```

| File | What it does |
|---|---|
| `dashboard/app.py` | the page: text, numbers and the order of things |
| `dashboard/data.py` | queries on the dbt tables, saving their results, and the packing of ship positions for the map |
| `dashboard/saved/` | the saved results, about 5 MB |
| `dashboard/charts.py` | the charts, made with Altair |
| `dashboard/ship_map/` | the map: plain JavaScript on a canvas, no libraries |

- **The map runs in the browser.** Python sends every ship's positions once, as a compact block of about 3.5 MB. After that no server is involved, so it can redraw 60 times a second.
- **Positions are thinned in dbt.** A moving ship keeps one position every 30 minutes, or every 10 near the port, and a stopped ship one every 6 hours. The map draws straight lines in between, so a path can cut a corner.
- **Saved results instead of live queries.** The period is over and the data does not change, so the page reads files. It opens faster, costs nothing to run, and keeps working when the warehouse is off. The tradeoff is that new data only shows after saving again.
- **The official queue** is typed in from news articles that quote the Marine Exchange of Southern California. The sources are linked on the page.

## Sources

Ship positions: [MarineCadastre AIS data](https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021/index.html), published by NOAA. The coastline in `dashboard/ship_map/coast.json` comes from [Overture Maps](https://overturemaps.org/) (© OpenStreetMap contributors, ODbL) and [Natural Earth](https://www.naturalearthdata.com/). The official queue counts are quoted from news articles, linked on the dashboard.
