"""Replay saved AIS pings into Redpanda in time order, at a chosen speed.

Start Redpanda and create the topic first (see README), then run from the repo folder:
    python scripts/replay_producer.py 2021-10-15                         # one day, 60x
    python scripts/replay_producer.py 2021-10-15 2021-10-17 --speed 600  # a range, 600x
    python scripts/replay_producer.py 2021-10-15 --speed 0               # no waiting
    python scripts/replay_producer.py 2021-10-15 --drop 0.05 --duplicate 0.05 --late 0.05

At speed 60, one real second covers one minute of 2021, so a day takes 24 minutes.
Replaying the same day twice puts its pings in the topic twice.

NOAA's files are already cleaned, so --drop, --duplicate and --late add the mess of a live
feed on purpose. All are off by default, and the same --seed picks the same pings again.
"""

import argparse
import heapq
import random
import sys
import time
from collections import Counter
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


def drop_some(messages, rate, rng, faults):
    """Skip a random share of messages. rate 0.05 = about 5% go missing."""
    for message in messages:
        if rng.random() < rate:
            faults["dropped"] += 1
            continue
        yield message


def duplicate_some(messages, rate, rng, faults):
    """Send a random share of messages twice."""
    for message in messages:
        yield message
        if rng.random() < rate:
            faults["duplicated"] += 1
            yield message


def delay_some(messages, rate, max_delay, rng, faults):
    """Hold back a random share of messages by up to max_delay seconds of ship time.

    Only the send time changes. BaseDateTime inside the message stays the original.
    """
    held = []  # the waiting list, soonest send time first
    for ping_time, key, value in messages:
        while held and held[0][0] <= ping_time:
            yield heapq.heappop(held)
        if rng.random() < rate:
            faults["late"] += 1
            send_time = ping_time + rng.uniform(0, max_delay)
            heapq.heappush(held, (send_time, key, value))
        else:
            yield ping_time, key, value
    while held:  # the day is over, so send whatever is still waiting
        yield heapq.heappop(held)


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
    """Sleep until this ping is due at the chosen speed."""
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
        """Count the outcome of one message. error is None when Redpanda stored it."""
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
    parser.add_argument("--drop", type=float, default=0, help="share of pings to skip, 0 to 1")
    parser.add_argument("--duplicate", type=float, default=0, help="share of pings to send twice")
    parser.add_argument("--late", type=float, default=0, help="share of pings to send late")
    parser.add_argument("--max-delay", type=float, default=10, help="longest delay, in minutes of ship time")
    parser.add_argument("--seed", type=int, default=1, help="same seed = same faults")
    args = parser.parse_args()
    last = args.last or args.first
    if last < args.first or args.speed < 0:
        parser.error("the last day must not be before the first, and speed cannot be negative")
    if not all(0 <= rate <= 1 for rate in (args.drop, args.duplicate, args.late)) or args.max_delay < 0:
        parser.error("--drop, --duplicate and --late must be 0 to 1, and --max-delay cannot be negative")

    days = [args.first + timedelta(days=i) for i in range((last - args.first).days + 1)]
    missing = [str(d) for d in days if not (BRONZE / f"date={d}" / "positions.parquet").exists()]
    if missing:
        sys.exit(f"no saved data for {', '.join(missing)}. Run scripts/download_filter.py first.")

    # Each step passes pings to the next one at a time. A rate of 0 changes nothing.
    rng = random.Random(args.seed)
    faults = Counter()
    messages = read_days(days)
    messages = drop_some(messages, args.drop, rng, faults)
    messages = duplicate_some(messages, args.duplicate, rng, faults)
    messages = delay_some(messages, args.late, args.max_delay * 60, rng, faults)

    all_confirmed = send_all(messages, args.speed)
    print(f"faults: dropped {faults['dropped']:,}, duplicated {faults['duplicated']:,}, late {faults['late']:,}")
    if not all_confirmed:
        sys.exit("some messages were not confirmed by Redpanda")


if __name__ == "__main__":
    main()
