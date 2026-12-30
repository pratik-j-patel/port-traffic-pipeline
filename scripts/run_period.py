"""Run a long period through the pipeline, one week at a time: replay, clean, track.

Runs on the laptop, from the repo folder, with Redpanda started and the topic created (see README):
    python scripts/run_period.py 2021-08-02 2021-12-31

One week at a time, because the topic keeps only the newest 3 GB of messages: Spark has to read a
week before the next one pushes it out.

The topic must have one partition. With three, Spark reads a saved week unevenly: one partition can get
hours of ship time ahead of the others. The watermark follows the fastest one, and Spark then drops the
rest as too late. In a first run that lost 1.2 million positions. A live feed fills all partitions at
the same moment, so the problem only appears when Spark has a long backlog to catch up on.

The replay adds duplicate and late messages on purpose. If Spark drops any position as too late, the run
stops with an error.

Every finished week adds one line of counts to data/checkpoints/run_log.jsonl. After an interruption, the
same command skips the finished weeks and continues the unfinished one: a week that was sent completely
is not sent again, and Spark's checkpoints remember how far it had read. Only a week that was cut off
while it was being sent cannot be continued, because sending it again would put part of it in the topic twice.
"""

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import date, timedelta
from pathlib import Path

from confluent_kafka.admin import AdminClient

BROKER = "localhost:19092"
TOPIC = "ais.positions"
# Both are kept next to Spark's checkpoints, so that they are deleted together.
RUN_LOG = Path("data/checkpoints/run_log.jsonl")
UNFINISHED = Path("data/checkpoints/unfinished_week.json")  # counts of the current week so far
FAULTS = ["--duplicate", "0.05", "--late", "0.05"]
SPARK = ["docker", "compose", "run", "--rm", "spark"]


def weeks(first: date, last: date) -> list[tuple[date, date]]:
    """Cut the period into pieces of seven days. The last piece may be shorter."""
    starts = [first + timedelta(days=i) for i in range(0, (last - first).days + 1, 7)]
    return [(start, min(start + timedelta(days=6), last)) for start in starts]


def run(command: list[str]) -> str:
    """Run one step and return what it printed. If it fails, show the output and stop."""
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if result.returncode != 0:
        sys.exit(f"{result.stdout[-3000:]}\nThis step failed: {' '.join(command)}")
    return result.stdout


def read_count(name: str, output: str) -> int:
    """Find "name 1,234" in the output of a step. Uses the last match: the totals come last. 0 if there is none."""
    matches = re.findall(rf"\b{name}\s+([\d,]+)", output)
    return int(matches[-1].replace(",", "")) if matches else 0


def check_topic() -> None:
    """Stop before any work is done if the topic is missing or has more than one partition."""
    topics = AdminClient({"bootstrap.servers": BROKER, "broker.address.family": "v4"}).list_topics(timeout=10).topics
    partitions = len(topics[TOPIC].partitions) if TOPIC in topics else 0
    if partitions != 1:
        sys.exit(f"The topic {TOPIC} has {partitions} partitions and needs exactly 1. Create it again (see README).")


def run_week(first: date, last: date) -> dict:
    """Send one week through the pipeline and return its counts. Steps that are already done are skipped."""
    start = time.time()
    week = json.loads(UNFINISHED.read_text()) if UNFINISHED.exists() else {}
    if week and week["first_day"] != str(first):
        sys.exit(f"The week of {week['first_day']} is unfinished. Use the same dates as before.")
    if week and "sent" not in week:
        sys.exit(f"The week of {first} was cut off while it was being sent. Start clean (see README).")

    def save(**counts) -> None:
        week.update(counts)
        UNFINISHED.write_text(json.dumps(week))

    def stop_if_late() -> None:
        if week["too_late"] > 0:
            sys.exit(f"{first} to {last}: Spark dropped {week['too_late']:,} positions as too late. Start clean (see README).")

    if not week:
        save(first_day=str(first), last_day=str(last))
        replay = run([sys.executable, "scripts/replay_producer.py", str(first), str(last), "--speed", "0", *FAULTS])
        save(sent=read_count("sent", replay))

    if "saved" not in week:
        cleaned = run([*SPARK, "scripts/clean_positions.py", "--catch-up"])
        counts = {name: read_count(name, cleaned) for name in ("duplicates", "bad_ship_id", "too_late", "saved")}
        save(**counts)
        if sum(counts.values()) != week["sent"]:
            print(f"The counts for the week of {first} are incomplete, because this step was interrupted earlier.")
    stop_if_late()

    tracked = run([*SPARK, "scripts/track_ships.py", "--catch-up"])
    late_batches = re.findall(r"too late ([\d,]+)", tracked)  # printed per batch, not as a total
    save(too_late=sum(int(number.replace(",", "")) for number in late_batches))
    stop_if_late()
    return {**week, "seconds": round(time.time() - start)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a long period through the pipeline, week by week.")
    parser.add_argument("first", type=date.fromisoformat, help="first day, YYYY-MM-DD")
    parser.add_argument("last", type=date.fromisoformat, help="last day")
    args = parser.parse_args()

    check_topic()
    if RUN_LOG.parent.exists() and not RUN_LOG.exists():
        sys.exit("Spark has progress from an earlier run. Start clean first (see README).")
    RUN_LOG.parent.mkdir(parents=True, exist_ok=True)
    RUN_LOG.touch()
    done = {json.loads(line)["first_day"] for line in RUN_LOG.read_text().splitlines()}

    todo = [week for week in weeks(args.first, args.last) if str(week[0]) not in done]
    print(f"{len(todo)} weeks to do, {len(done)} already done", flush=True)
    for number, (first, last) in enumerate(todo, 1):
        counts = run_week(first, last)
        with RUN_LOG.open("a") as file:
            file.write(json.dumps(counts) + "\n")
        UNFINISHED.unlink()
        print(
            f"{number}/{len(todo)}  {first} to {last}  sent {counts['sent']:,}  duplicates {counts['duplicates']:,}  "
            f"too late {counts['too_late']:,}  saved {counts['saved']:,}  ({counts['seconds']} s)",
            flush=True,
        )
    print("done")


if __name__ == "__main__":
    main()
