"""Work out when each ship is moving, waiting or docked, and save every change of state.

Runs in Docker, from the repo folder, after clean_positions.py (see README):
    docker compose run --rm spark scripts/track_ships.py --catch-up   # process what is there, then stop
    docker compose run --rm spark scripts/track_ships.py              # keep running, Ctrl+C to stop

States, taken from speed and location only (the status typed in by the crew is not used):
    moving    1 knot or faster (a ship that has stopped must reach 3 knots to count as moving again)
    waiting   slower than 1 knot in the anchorage
    docked    slower than 1 knot in the harbor
    offshore  slower than 1 knot anywhere else
    unknown   no usable position for 60 minutes. The ship may have left, or the data has a gap.

A new state counts once it has lasted 30 minutes, and is then dated back to when it began.

Output: data/silver/ship_events/, in two folders:
    event_type=state_change   one row per change of state
    event_type=bad_position   positions the ship could not have reached, ignored here
"""

import argparse
import json
import math
import time
from collections.abc import Iterator

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout

INPUT = "data/silver/positions"
OUTPUT = "data/silver/ship_events"
CHECKPOINT = "data/checkpoints/track_ships"
ZONES_FILE = "zones/zones.geojson"

STOP_KNOTS = 1.0  # a ship has stopped when it goes slower than this
LEAVE_KNOTS = 3.0  # a stopped ship has left when it goes at least this fast, so slow drifting is not leaving
HOLD = 30 * 60  # seconds a new state must last before it counts
SILENCE = 60 * 60  # seconds without a usable position before a ship is "unknown"
MAX_KNOTS = 50.0  # faster than this between two positions is impossible for a ship
GPS_ERROR_NM = 0.1  # small jitter allowed even between positions in the same second
JUMPS_TO_ACCEPT = 3  # this many "impossible" positions in a row that agree: the ship really is there

WATERMARK = "30 minutes"  # same as clean_positions.py
FILES_PER_BATCH = 12

EVENT_SCHEMA = """
    mmsi BIGINT, event_type STRING, state STRING, previous_state STRING,
    event_time TIMESTAMP, confirmed_at TIMESTAMP, lat DOUBLE, lon DOUBLE
"""


# ---------------------------------------------------------------- the rules (plain Python)


def load_zones(path: str = ZONES_FILE) -> dict[str, list]:
    """Read the zone outlines: name -> list of [lon, lat] corners."""
    with open(path) as file:
        features = json.load(file)["features"]
    return {f["properties"]["zone_name"]: f["geometry"]["coordinates"][0] for f in features}


def is_inside(lat: float, lon: float, corners: list) -> bool:
    """Draw a line east from the point. An odd number of border crossings means it is inside."""
    inside = False
    for (lon1, lat1), (lon2, lat2) in zip(corners, corners[1:]):
        if (lat1 > lat) != (lat2 > lat) and lon < lon1 + (lat - lat1) * (lon2 - lon1) / (lat2 - lat1):
            inside = not inside
    return inside


def distance_nm(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distance over the globe in nautical miles (haversine formula)."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 3440.065 * math.asin(math.sqrt(a))


def is_reachable(start: dict, ping: dict) -> bool:
    """Could a ship get from one position to the other in the time between them?"""
    hours = (ping["time"] - start["time"]) / 3600
    return distance_nm(start["lat"], start["lon"], ping["lat"], ping["lon"]) <= GPS_ERROR_NM + MAX_KNOTS * hours


def state_of(ping: dict, current: str, zones: dict[str, list]) -> str:
    """The state one position suggests, before the 30-minute rule."""
    limit = STOP_KNOTS if current in ("moving", "unknown") else LEAVE_KNOTS
    if ping["sog"] >= limit:
        return "moving"
    if is_inside(ping["lat"], ping["lon"], zones["harbor"]):
        return "docked"
    if is_inside(ping["lat"], ping["lon"], zones["anchorage"]):
        return "waiting"
    return "offshore"


def new_ship() -> dict:
    """What is remembered about a ship. Times are in seconds since 1970.

    state      last confirmed state
    candidate  a different state that has started but not lasted 30 minutes yet
    last       last usable position
    jumps      positions just rejected as impossible, in case they turn out to be right
    pending    positions newer than the watermark, not processed yet
    """
    return {"state": "unknown", "candidate": None, "last": None, "jumps": [], "pending": []}


def change_state(ship: dict, state: str, start: dict, confirmed_at: int) -> dict:
    """Update the ship and describe the change as one output row."""
    event = {
        "event_type": "state_change",
        "state": state,
        "previous_state": ship["state"],
        "event_time": start["time"],
        "confirmed_at": confirmed_at,
        "lat": start["lat"],
        "lon": start["lon"],
    }
    ship["state"] = state
    ship["candidate"] = None
    return event


def check_silence(ship: dict, now: int) -> list[dict]:
    """After 60 minutes without a usable position, set the ship to unknown and start over."""
    last = ship["last"]
    if last is None or now - last["time"] < SILENCE:
        return []
    events = []
    if ship["state"] != "unknown":
        events.append(change_state(ship, "unknown", last, last["time"] + SILENCE))
    ship["candidate"] = None
    ship["last"] = None
    ship["jumps"] = []
    return events


def add_position(ship: dict, ping: dict, zones: dict[str, list]) -> list[dict]:
    """Process one position. Must be called in time order. Returns zero or more output rows."""
    events = check_silence(ship, ping["time"])

    here = {"time": ping["time"], "lat": ping["lat"], "lon": ping["lon"]}
    if ship["last"] is not None and not is_reachable(ship["last"], here):
        jumps = ship["jumps"]
        ship["jumps"] = [*jumps, here] if jumps and is_reachable(jumps[-1], here) else [here]
        if len(ship["jumps"]) < JUMPS_TO_ACCEPT:
            bad = {"event_type": "bad_position", "event_time": here["time"], "lat": here["lat"], "lon": here["lon"]}
            return [*events, bad]
    ship["last"] = here
    ship["jumps"] = []

    if ping["sog"] is None:  # no speed: the position is good, but says nothing about the state
        return events

    state = state_of(ping, ship["state"], zones)
    if state == ship["state"]:
        ship["candidate"] = None
    elif ship["candidate"] is None or ship["candidate"]["state"] != state:
        ship["candidate"] = {"state": state, **here}
    elif ping["time"] - ship["candidate"]["time"] >= HOLD:
        events.append(change_state(ship, state, ship["candidate"], ping["time"]))
    return events


def catch_up_to(ship: dict, new: list[dict], now: int, zones: dict[str, list]) -> list[dict]:
    """Process a ship's positions in time order, but only up to `now` (the watermark).

    Positions arrive out of order. Anything newer than the watermark waits in `pending`,
    because an earlier position may still turn up. Anything older is safe to process.
    """
    waiting = sorted(ship["pending"] + new, key=lambda p: (p["time"], p["lat"], p["lon"]))
    ship["pending"] = [p for p in waiting if p["time"] > now]
    events = []
    for ping in waiting:
        if ping["time"] <= now:
            events += add_position(ship, ping, zones)
    return events + check_silence(ship, now)


# ---------------------------------------------------------------- Spark


def make_tracker(zones: dict[str, list]):
    """Build the function that Spark calls once per ship in every batch."""

    def track(key: tuple, batches: Iterator[pd.DataFrame], memory: GroupState) -> Iterator[pd.DataFrame]:
        # 1. Bring back what we know about this ship. Spark stores it as one JSON string.
        ship = json.loads(memory.get[0]) if memory.exists else new_ship()

        # 2. Collect its new positions. There are none if Spark called because of the alarm in step 4.
        new = []
        for rows in batches:
            seconds = rows["event_time"].astype("datetime64[s]").astype("int64")
            for when, lat, lon, sog in zip(seconds.tolist(), rows["lat"], rows["lon"], rows["sog"]):
                new.append({"time": when, "lat": lat, "lon": lon, "sog": None if pd.isna(sog) else sog})

        # 3. Apply the rules.
        now = memory.getCurrentWatermarkMs() // 1000
        events = catch_up_to(ship, new, now, zones)

        # 4. Save the memory, and set an alarm so Spark calls again even if the ship stays silent.
        alarms = [p["time"] for p in ship["pending"]]
        if ship["last"]:
            alarms.append(ship["last"]["time"] + SILENCE)
        if alarms:
            memory.update((json.dumps(ship),))
            memory.setTimeoutTimestamp(min(alarms) * 1000)
        elif memory.exists:
            memory.remove()  # silent ship, nothing left to remember

        # 5. Hand the changes back to Spark.
        if events:
            table = pd.DataFrame(events, columns=[c.split()[0] for c in EVENT_SCHEMA.split(",")])
            table["mmsi"] = key[0]
            for column in ("event_time", "confirmed_at"):
                table[column] = pd.to_datetime(table[column], unit="s")
            yield table

    return track


def read_positions(spark: SparkSession) -> DataFrame:
    """Follow the folder of clean positions as an endless table."""
    schema = spark.read.parquet(INPUT).schema
    return spark.readStream.schema(schema).option("maxFilesPerTrigger", FILES_PER_BATCH).parquet(INPUT)


def track_ships(positions: DataFrame, zones: dict[str, list]) -> DataFrame:
    """Group the positions by ship and run the tracker on each group."""
    return (
        positions.select("mmsi", "event_time", "lat", "lon", "sog")
        .withWatermark("event_time", WATERMARK)
        .groupBy("mmsi")
        .applyInPandasWithState(
            make_tracker(zones),
            outputStructType=EVENT_SCHEMA,
            stateStructType="ship STRING",
            outputMode="append",
            timeoutConf=GroupStateTimeout.EventTimeTimeout,
        )
    )


def write(events: DataFrame, catch_up: bool):
    """Start the stream and save the events, one folder per event type."""
    trigger = {"availableNow": True} if catch_up else {"processingTime": "10 seconds"}
    return (
        events.writeStream.format("parquet")
        .partitionBy("event_type")
        .option("path", OUTPUT)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )


def follow(query) -> None:
    """Print one line per batch until the stream ends or Ctrl+C."""
    last_batch = -1

    def report_new_batches():
        nonlocal last_batch
        for progress in query.recentProgress:
            if progress.batchId <= last_batch or not progress.stateOperators:
                continue
            last_batch = progress.batchId
            memory = progress.stateOperators[0]
            print(
                f"batch {progress.batchId}  watermark {progress.eventTime.get('watermark', '-')[:19]}  "
                f"read {progress.numInputRows:,}  too late {memory.numRowsDroppedByWatermark:,}  "
                f"ships in memory {memory.numRowsTotal:,}",
                flush=True,
            )

    try:
        while query.isActive:
            report_new_batches()
            time.sleep(1)
        query.awaitTermination()  # raises the error if the stream failed
    except KeyboardInterrupt:
        print("\nstopping")
        query.stop()
    report_new_batches()


def print_summary(spark: SparkSession) -> None:
    """Count everything saved so far, and the latest state of the big ships."""
    events = spark.read.schema(EVENT_SCHEMA).parquet(OUTPUT)
    print("\nSaved so far")
    for row in events.groupBy("event_type").count().orderBy("event_type").collect():
        print(f"  {row['event_type']:<13}{row['count']:>8,}")

    ship_types = spark.read.parquet(INPUT).groupBy("mmsi").agg(F.max("vessel_type").alias("vessel_type"))
    big_ships = ship_types.where(F.col("vessel_type").between(70, 89))  # cargo ships and tankers
    changes = events.where("event_type = 'state_change'").join(big_ships, "mmsi")
    # confirmed_at decides ties: the later decision is the current one.
    latest = changes.groupBy("mmsi").agg(F.max_by("state", F.struct("event_time", "confirmed_at")).alias("state"))
    print("\nLatest state of cargo ships and tankers")
    for row in latest.groupBy("state").count().orderBy(F.desc("count")).collect():
        print(f"  {row['state']:<13}{row['count']:>8,}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Track the state of each ship with Spark.")
    parser.add_argument("--catch-up", action="store_true", help="process what is there, then stop")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("track_ships")
        .config("spark.sql.session.timeZone", "UTC")  # AIS times are UTC
        .config("spark.sql.shuffle.partitions", 3)  # the default of 200 is for clusters
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    follow(write(track_ships(read_positions(spark), load_zones()), args.catch_up))
    print_summary(spark)


if __name__ == "__main__":
    main()
