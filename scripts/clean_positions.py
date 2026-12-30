"""Read ship positions from Redpanda with Spark, clean them, save them as Parquet.

Runs in Docker, from the repo folder (see README):
    docker compose run --rm spark scripts/clean_positions.py --catch-up   # clean what is there, then stop
    docker compose run --rm spark scripts/clean_positions.py              # keep running, Ctrl+C to stop

What it does to each message:
    1. Parse   JSON text becomes typed columns.
    2. Filter  positions that cannot be used are removed and counted by reason.
    3. Dedup   the same ship at the same second and place is kept once.

Clean positions go to data/silver/positions/date=YYYY-MM-DD/. The checkpoint folder remembers
how far Spark has read, so a restarted job continues where it stopped.
"""

import argparse
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BROKER = "redpanda:9092"  # the address other containers use
TOPIC = "ais.positions"
OUTPUT = "data/silver/positions"
CHECKPOINT = "data/checkpoints/clean_positions"

# How far behind the newest position a message may be and still be accepted. The producer
# delays messages by up to 10 minutes, but the three partitions are also not read in step.
# Measured on part of Oct 15 in batches of 1,000: 10 minutes lost 511 of 85,828, 30 lost none.
# For replays of a week or more even 30 is not enough: run_period.py uses a single partition.
WATERMARK = "30 minutes"
MESSAGES_PER_BATCH = 50_000

MESSAGE_SCHEMA = """
    MMSI BIGINT, BaseDateTime TIMESTAMP, LAT DOUBLE, LON DOUBLE, SOG DOUBLE, COG DOUBLE,
    Heading DOUBLE, VesselName STRING, IMO STRING, CallSign STRING, VesselType DOUBLE,
    Status DOUBLE, Length DOUBLE, Width DOUBLE, Draft DOUBLE, Cargo DOUBLE, TransceiverClass STRING
"""

REASONS = ["unreadable", "bad_ship_id", "bad_location", "future_time"]


def read_topic(spark: SparkSession) -> DataFrame:
    """Read the topic as a stream, one row per message."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # only used when there is no checkpoint yet
        .option("maxOffsetsPerTrigger", MESSAGES_PER_BATCH)
        .load()
    )


def parse(messages: DataFrame) -> DataFrame:
    """Turn JSON text into typed columns. Text that cannot be read becomes nulls."""
    ping = F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("ping")
    return messages.select(ping, F.col("timestamp").alias("sent_at")).select(
        F.col("ping.MMSI").alias("mmsi"),
        F.col("ping.BaseDateTime").alias("event_time"),
        F.col("ping.LAT").alias("lat"),
        F.col("ping.LON").alias("lon"),
        # AIS has codes for "not available": speed 102.3, course 360, heading 511.
        # The position is still good, so only the value is blanked.
        F.expr("CASE WHEN ping.SOG >= 0 AND ping.SOG < 102 THEN ping.SOG END").alias("sog"),
        F.expr("CASE WHEN ping.COG >= 0 AND ping.COG < 360 THEN ping.COG END").alias("cog"),
        F.expr("CASE WHEN ping.Heading >= 0 AND ping.Heading < 360 THEN ping.Heading END").alias("heading"),
        F.col("ping.VesselName").alias("vessel_name"),
        F.col("ping.IMO").alias("imo"),
        F.col("ping.CallSign").alias("call_sign"),
        F.col("ping.VesselType").cast("int").alias("vessel_type"),
        F.col("ping.Status").cast("int").alias("status"),
        F.col("ping.Length").alias("length"),
        F.col("ping.Width").alias("width"),
        F.col("ping.Draft").alias("draft"),
        F.col("ping.Cargo").cast("int").alias("cargo"),
        F.col("ping.TransceiverClass").alias("transceiver_class"),
        "sent_at",
    )


def add_reject_reason(pings: DataFrame) -> DataFrame:
    """Label each position that cannot be used. Good positions get no label (null)."""
    reason = (
        F.when(F.expr("mmsi IS NULL OR event_time IS NULL OR lat IS NULL OR lon IS NULL"), "unreadable")
        # Real ship IDs have nine digits and start with 2 to 7 (the country part).
        .when(~F.col("mmsi").between(200_000_000, 799_999_999), "bad_ship_id")
        .when(~(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180)), "bad_location")
        # One wrong date far in the future would push the watermark forward,
        # and every normal position after it would be thrown away as late.
        .when(F.expr("event_time > sent_at + INTERVAL 5 MINUTES"), "future_time")
    )
    return pings.withColumn("reject_reason", reason)


def count_rows(pings: DataFrame) -> DataFrame:
    """Attach counters that Spark reports after every batch. The rows do not change."""
    counters = [F.count(F.lit(1)).alias("read")]
    counters += [F.count(F.when(F.col("reject_reason") == r, 1)).alias(r) for r in REASONS]
    return pings.observe("rows", *counters)


def drop_duplicates(pings: DataFrame) -> DataFrame:
    """Keep the first copy of each ship + second + place.

    The watermark limits how much Spark must remember. Anything older than (newest time seen
    - 30 minutes) is cleared from memory, and a message that arrives that late is dropped.
    """
    return pings.withWatermark("event_time", WATERMARK).dropDuplicates(["mmsi", "event_time", "lat", "lon"])


def write(pings: DataFrame, catch_up: bool):
    """Start the stream and save clean positions, one folder per day of ship time."""
    trigger = {"availableNow": True} if catch_up else {"processingTime": "10 seconds"}
    return (
        pings.withColumn("date", F.to_date("event_time"))
        .writeStream.format("parquet")
        .partitionBy("date")
        .option("path", OUTPUT)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append")
        .trigger(**trigger)
        .start()
    )


def batch_counts(progress) -> dict[str, int]:
    """The counts of one batch, from Spark's progress report."""
    counts = dict.fromkeys(["read", *REASONS, "duplicates", "too_late"], 0)
    if "rows" in progress.observedMetrics:
        counts.update(progress.observedMetrics["rows"].asDict())
    for operator in progress.stateOperators:
        counts["duplicates"] += operator.customMetrics.get("numDroppedDuplicateRows", 0)
        counts["too_late"] += operator.numRowsDroppedByWatermark
    counts["saved"] = counts["read"] - sum(v for k, v in counts.items() if k != "read")
    return counts


def follow(query) -> None:
    """Print one line per batch until the stream ends or Ctrl+C, then the totals."""
    totals: dict[str, int] = {}
    last_batch = -1

    def report_new_batches():
        nonlocal last_batch
        for progress in query.recentProgress:
            if progress.batchId <= last_batch or progress.numInputRows == 0:
                continue
            last_batch = progress.batchId
            counts = batch_counts(progress)
            for name, value in counts.items():
                totals[name] = totals.get(name, 0) + value
            newest = progress.eventTime.get("max", "-")[:19]
            print(
                f"batch {progress.batchId}  ship time {newest}  read {counts['read']:,}  "
                f"duplicates {counts['duplicates']:,}  too late {counts['too_late']:,}  saved {counts['saved']:,}",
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

    print("\nTotals for this run")
    for name, value in totals.items():
        print(f"  {name:<13}{value:>10,}")
    if not totals:
        print("  no new messages")


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean ship positions with Spark.")
    parser.add_argument("--catch-up", action="store_true", help="process what is in the topic, then stop")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("clean_positions")
        .config("spark.sql.session.timeZone", "UTC")  # AIS times are UTC
        .config("spark.sql.shuffle.partitions", 3)  # the default of 200 is for clusters
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    pings = add_reject_reason(parse(read_topic(spark)))
    good = count_rows(pings).where("reject_reason IS NULL").drop("reject_reason", "sent_at")
    follow(write(drop_duplicates(good), args.catch_up))


if __name__ == "__main__":
    main()
