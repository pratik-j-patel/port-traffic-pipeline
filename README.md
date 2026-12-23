# port-traffic-pipeline

A streaming pipeline that replays the 2021 LA / Long Beach port congestion from US AIS ship-position data.

**Status:** under construction (step 1 of 12: repo setup).

Planned flow: replay producer → Redpanda (Kafka) → Spark Structured Streaming → Snowflake → dbt → Streamlit + vector search.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp scripts/check_secrets.sh .git/hooks/pre-commit && chmod +x .git/hooks/pre-commit
```

Raw data files go in `data/` and are never committed.
