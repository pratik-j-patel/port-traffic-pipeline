"""Everything the dashboard reads: queries on the dbt tables, and the data for the map.

The period is over (Aug 2 to Dec 31, 2021), so the results do not change. They are saved in dashboard/saved/,
and the dashboard reads those files. It needs no Snowflake account, and works when the warehouse is off.

After loading new data, save the results again, from the repo folder:
    python dashboard/data.py
"""

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import streamlit as st

REPO = Path(__file__).resolve().parent.parent
SAVED = Path(__file__).resolve().parent / "saved"

BOX = [-125.0, 30.5, -117.5, 34.5]  # west, south, east, north: the area kept by download_filter.py
ACTIVITIES = {"moving": 0, "anchorage": 1, "harbor": 2, "open sea": 3, "other port": 4}  # same order in map.js
RULE_CHANGE = pd.Timestamp("2021-11-16")

# Container ships in the official queue, counted by the Marine Exchange of Southern California.
# "near" is within 40 miles of the ports (for Dec 13: "inside Southern California waters"), and is
# empty where the article gives only the total. The Dec 13 article is from Dec 14, so that day is approximate.
OFFICIAL_COUNTS = pd.DataFrame(
    [
        ("2021-11-16", 86, None, "https://www.freightwaves.com/news/its-official-96-container-ships-are-waiting-to-dock-at-socal-ports"),
        ("2021-11-23", 93, 61, "https://www.freightwaves.com/news/california-port-pileup-still-piling-up-but-out-of-sight-over-horizon"),
        ("2021-12-03", 96, 40, "https://www.freightwaves.com/news/its-official-96-container-ships-are-waiting-to-dock-at-socal-ports"),
        ("2021-12-13", 101, 30, "https://splash247.com/101-ships-spread-across-1000-miles-waiting-for-berth-space-at-la-and-long-beach/"),
        ("2022-01-06", 105, 16, "https://www.freightwaves.com/?p=388398"),
    ],
    columns=["day", "total", "near", "source"],
).astype({"day": "datetime64[us]"})


# ---------------------------------------------------------------- Queries

QUERIES = {
    # Ships in each kind of stop, per hour. The first day is left out: it has only half its hours.
    "queue": """
        select snapshot_at, ships_waiting, ships_drifting, ships_docked, ships_heard
        from fct_queue_snapshot
        where snapshot_at >= '2021-08-03'
        order by snapshot_at
    """,
    # Visits that reached a dock and whose arrival is in the data, so the wait is complete.
    "port_calls": """
        select calls.mmsi, vessels.vessel_name, vessels.category, vessels.length_m,
               calls.arrived_at, calls.docked_at, calls.anchor_hours, calls.drift_hours,
               calls.wait_hours, calls.berth_hours, calls.is_finished
        from fct_port_call as calls
        join dim_vessel as vessels on vessels.mmsi = calls.mmsi
        where calls.saw_arrival and calls.docked_at is not null
        order by calls.docked_at
    """,
    # Where ships were standing still at sea: one point per ship every 6 hours.
    "drifting_spots": """
        select mmsi, event_time, round(lat, 4) as lat, round(lon, 4) as lon
        from fct_ship_track
        where activity = 'open sea'
        order by mmsi, event_time
    """,
    # How many rows each part of the pipeline handled.
    "pipeline_counts": """
        select
            (select sum(sent) from raw.run_log) as sent,
            (select sum(duplicates) from raw.run_log) as duplicates,
            (select sum(bad_ship_id) from raw.run_log) as bad_ship_id,
            (select count(*) from raw.positions) as positions,
            (select count(*) from raw.bad_positions) as jumps,
            (select count(*) from raw.state_changes) as state_changes,
            (select count(*) from fct_port_call) as port_calls,
            (select count(*) from fct_ship_track) as track_points
    """,
    # What the map draws. Four decimals are about 10 meters.
    "ship_track": """
        select mmsi, event_time, round(lat, 4) as lat, round(lon, 4) as lon, heading_degrees, activity
        from fct_ship_track
        order by mmsi, event_time
    """,
    # Six numbers per day, and for every day the three days that looked most like it.
    "day_profile": """
        select day, at_anchor, drifting_near, drifting_far, docked, moving_near, moving_far
        from fct_day_profile
        order by day
    """,
    "similar_days": """
        select day, match_number, similar_day, distance, closer_than
        from fct_similar_days
        order by day, match_number
    """,
    "vessels": """
        select mmsi, vessel_name, category, length_m, width_m
        from dim_vessel
        where is_big_ship
        order by mmsi
    """,
}


@st.cache_data(show_spinner=False)
def read(name: str) -> pd.DataFrame:
    """One saved result."""
    return pd.read_parquet(SAVED / f"{name}.parquet")


def ships_at_noon(day: pd.Timestamp) -> pd.DataFrame:
    """Where every ship was at 12:00 UTC on a day: its last known position before that."""
    noon = day + pd.Timedelta(hours=12)
    track = read("ship_track")
    recent = track[track["event_time"].between(noon - pd.Timedelta(hours=6), noon)]
    last = recent.sort_values("event_time").drop_duplicates("mmsi", keep="last")
    # A stopped ship keeps one position every 6 hours. A moving one that is silent for an hour has left.
    gone = (last["activity"] == "moving") & (last["event_time"] < noon - pd.Timedelta(hours=1))
    return last.loc[~gone & (last["activity"] != "other port"), ["lat", "lon", "activity"]].astype({"lat": float, "lon": float})


def save_all() -> None:
    """Run every query on Snowflake and save the results."""
    import snowflake.connector  # only needed here, not to show the dashboard
    from dotenv import load_dotenv

    load_dotenv(REPO / ".env")
    SAVED.mkdir(exist_ok=True)
    with snowflake.connector.connect(  # the same user as the load script and dbt
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user="PORT_TRAFFIC_USER",
        private_key_file=os.path.expanduser(os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]),
        role="PORT_TRAFFIC_ROLE",
        warehouse="PORT_TRAFFIC_WH",
        database="PORT_TRAFFIC",
        schema="ANALYTICS",
        session_parameters={"TIMEZONE": "UTC"},
        enable_server_session_keep_alive_auto_detection=False,
    ) as connection, connection.cursor() as cursor:
        for name, sql in QUERIES.items():
            rows = cursor.execute(sql).fetchall()
            table = pd.DataFrame(rows, columns=[column[0].lower() for column in cursor.description])
            for column in table.columns:  # Snowflake's exact numbers arrive as Decimal objects
                if table[column].dtype == object and column.endswith(("hours", "_m", "lat", "lon")):
                    table[column] = table[column].astype(float)
            path = SAVED / f"{name}.parquet"
            table.to_parquet(path, index=False, compression="zstd")
            print(f"{name}: {len(table):,} rows, {path.stat().st_size / 1e6:.1f} MB")


# ---------------------------------------------------------------- The map


def to_steps(values: pd.Series, low: float, high: float) -> np.ndarray:
    """Squeeze coordinates into whole numbers from 0 to 65535 (2 bytes instead of 8)."""
    return ((values.clip(low, high) - low) / (high - low) * 65535).round().astype("uint16").to_numpy()


def minutes_since(times: pd.Series, start: pd.Timestamp) -> pd.Series:
    return (times - start) // pd.Timedelta(minutes=1)


def source_holes(hours: pd.DataFrame) -> list[tuple[int, int]]:
    """Periods in which almost no ship was heard, as (from, to) in minutes since the start."""
    silent = hours["ships_heard"] < 20  # a normal hour has more than 100
    start = hours["snapshot_at"].iloc[0]
    groups = (silent != silent.shift()).cumsum()[silent]
    holes = []
    for _, part in hours[silent].groupby(groups):
        first = int(minutes_since(part["snapshot_at"].iloc[[0]], start).iloc[0])
        last = int(minutes_since(part["snapshot_at"].iloc[[-1]], start).iloc[0])
        holes.append((first - 60, last))  # ships_heard covers the hour before each snapshot
    return holes


@st.cache_data(show_spinner="Preparing the map…")
def pack_track() -> dict:
    """The positions of every ship as one compact block of bytes, 10 bytes per position.

    As text (JSON) the same data would be about five times larger. map.js unpacks it.
    """
    hours = read("queue")
    start = hours["snapshot_at"].iloc[0]
    track = read("ship_track")
    track = track[track["event_time"] >= start].reset_index(drop=True)
    vessels = read("vessels").set_index("mmsi")

    heading = pd.to_numeric(track["heading_degrees"]) // 2  # 0 to 179 fits in one byte
    columns = [
        minutes_since(track["event_time"], start).astype("uint32").to_numpy(),
        to_steps(track["lon"].astype(float), BOX[0], BOX[2]),
        to_steps(track["lat"].astype(float), BOX[1], BOX[3]),
        heading.fillna(255).astype("uint8").to_numpy(),
        track["activity"].map(ACTIVITIES).astype("uint8").to_numpy(),
    ]

    ships = []
    for mmsi, rows in track.groupby("mmsi").indices.items():
        ship = vessels.loc[mmsi]
        ships.append(
            {
                "from": int(rows[0]),
                "to": int(rows[-1]) + 1,
                "name": ship["vessel_name"],
                "category": ship["category"],
                "length": None if pd.isna(ship["length_m"]) else float(ship["length_m"]),
                "width": None if pd.isna(ship["width_m"]) else float(ship["width_m"]),
            }
        )

    zones = json.loads((REPO / "zones" / "zones.geojson").read_text())["features"]
    outlines = {zone["properties"]["zone_name"]: zone["geometry"]["coordinates"][0] for zone in zones}
    return {
        "track": b"".join(column.tobytes() for column in columns),
        "count": len(track),
        "box": BOX,
        "ships": ships,
        "start": int(start.timestamp()),
        "rule": int((RULE_CHANGE - start) / pd.Timedelta(minutes=1)),
        "anchorage": outlines["anchorage"],
        "holes": source_holes(hours),
        "queue": {
            "anchored": hours["ships_waiting"].astype(int).tolist(),
            "drifting": hours["ships_drifting"].astype(int).tolist(),
            "docked": hours["ships_docked"].astype(int).tolist(),
        },
    }


if __name__ == "__main__":
    save_all()
