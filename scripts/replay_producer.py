"""Replay saved AIS pings into Redpanda in time order, at a chosen speed.

Start Redpanda and create the topic first (see README), then run from the repo folder:
    python scripts/replay_producer.py 2021-10-15                         # one day, 60x
    python scripts/replay_producer.py 2021-10-15 2021-10-17 --speed 600  # a range, 600x
    python scripts/replay_producer.py 2021-10-15 --speed 0               # no waiting

At speed 60, one real second covers one minute of 2021, so a day takes 24 minutes.
Running the same day twice puts its pings in the topic twice.
"""

import argparse
import sys
import time
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer

BRONZE = Path("data/bronze")
BROKER = "localhost:19092"
TOPIC = "ais.positions"
PROGRESS_EVERY = 5  # real seconds between progress lines


def load_day(d: date) -> pd.DataFrame:
    """Read one day of pings and put them in time order."""
    df = pd.read_parquet(BRONZE / f"date={d}" / "positions.parquet")
    df = df.sort_values("BaseDateTime")
    return df


def to_messages(df: pd.DataFrame) -> list[tuple[float, str, str]]:
    """Turn each row into (ping time in seconds, key, JSON text)."""
    times = [t.timestamp() for t in pd.to_datetime(df["BaseDateTime"], utc=True)]
    keys = df["MMSI"].astype(str)
    values = df.to_json(orient="records", lines=True).splitlines()
    return list(zip(times, keys, values))


def read_days(days: list[date]) -> Iterator[tuple[float, str, str]]:
    """Give out the messages of each day in turn, holding only one day in memory."""
    for d in days:
        yield from to_messages(load_day(d))


def wait_until_due(ping_time: float, first_ping: float, start: float, speed: float) -> None:
    """Sleep until it is this ping's turn to be sent."""
    if speed == 0:
        return
    due = start + (ping_time - first_ping) / speed
    wait = due - time.time()
    if wait > 0:
        time.sleep(wait)


def send_all(messages: Iterator[tuple[float, str, str]], speed: float) -> bool:
    """Send every message at its moment. Return True if Redpanda confirmed them all."""
    # Redpanda listens on IPv4 only, so skip the IPv6 attempt.
    producer = Producer({"bootstrap.servers": BROKER, "broker.address.family": "v4"})
    counts = {"confirmed": 0, "failed": 0}

    def on_delivery(error, message):
        """Runs once per message. error is None when Redpanda stored it."""
        if error:
            counts["failed"] += 1
        else:
            counts["confirmed"] += 1

    sent = 0
    first_ping = None
    start = last_progress = time.time()
    try:
        for ping_time, key, value in messages:
            if first_ping is None:
                first_ping = ping_time
                start = time.time()
            wait_until_due(ping_time, first_ping, start, speed)

            while True:
                try:
                    producer.produce(TOPIC, key=key, value=value, on_delivery=on_delivery)
                    break
                except BufferError:  # the outgoing queue is full, so let it drain a little
                    producer.poll(0.5)
            sent += 1
            producer.poll(0)  # runs on_delivery for messages confirmed so far

            if time.time() - last_progress >= PROGRESS_EVERY:
                last_progress = time.time()
                print(f"{pd.Timestamp(ping_time, unit='s'):%Y-%m-%d %H:%M:%S}  sent {sent:,}")
    except KeyboardInterrupt:
        print("\nstopped early")

    producer.flush()  # wait for the last confirmations
    print(f"sent {sent:,}, confirmed {counts['confirmed']:,}, failed {counts['failed']:,}")
    return sent > 0 and counts["confirmed"] == sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay saved AIS pings into Redpanda.")
    parser.add_argument("first", type=date.fromisoformat, help="first day, YYYY-MM-DD")
    parser.add_argument("last", type=date.fromisoformat, nargs="?", help="last day (default: same)")
    parser.add_argument("--speed", type=float, default=60, help="60 = 60x real time, 0 = no waiting")
    args = parser.parse_args()
    last = args.last or args.first
    if last < args.first or args.speed < 0:
        parser.error("the last day must not be before the first, and speed cannot be negative")

    days = [args.first + timedelta(days=i) for i in range((last - args.first).days + 1)]
    missing = [str(d) for d in days if not (BRONZE / f"date={d}" / "positions.parquet").exists()]
    if missing:
        sys.exit(f"no saved data for {', '.join(missing)}. Run scripts/download_filter.py first.")

    if not send_all(read_days(days), args.speed):
        sys.exit("some messages were not confirmed by Redpanda")


if __name__ == "__main__":
    main()
