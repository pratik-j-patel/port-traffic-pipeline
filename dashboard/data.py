"""Everything the dashboard reads: queries on the dbt tables, and the data for the map.

The period is fixed (Aug 2 to Dec 31, 2021), so each query runs once and its result is kept on disk.
Opening the dashboard again does not start the Snowflake warehouse.
"""

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import snowflake.connector
import streamlit as st
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv

REPO = Path(__file__).resolve().parent.parent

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


# ---------------------------------------------------------------- Snowflake


def private_key() -> bytes:
    """The sign-in key: from Streamlit's secret store when hosted, otherwise from the file named in .env."""
    if "SNOWFLAKE_PRIVATE_KEY" in os.environ:
        pem = os.environ["SNOWFLAKE_PRIVATE_KEY"].encode()
    else:
        pem = Path(os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]).expanduser().read_bytes()
    key = serialization.load_pem_private_key(pem, None)  # None: the key file has no passphrase
    return key.private_bytes(
        serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def connect():
    """Sign in with the same user as the load script and dbt."""
    load_dotenv(REPO / ".env")
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user="PORT_TRAFFIC_USER",
        private_key=private_key(),
        role="PORT_TRAFFIC_ROLE",
        warehouse="PORT_TRAFFIC_WH",
        database="PORT_TRAFFIC",
        schema="ANALYTICS",
        session_parameters={"TIMEZONE": "UTC"},
        enable_server_session_keep_alive_auto_detection=False,
    )


@st.cache_data(persist="disk", show_spinner="Reading from Snowflake…")
def query(sql: str) -> pd.DataFrame:
    """Run one query. The same query is only sent to Snowflake once."""
    with connect() as connection, connection.cursor() as cursor:
        rows = cursor.execute(sql).fetchall()
        table = pd.DataFrame(rows, columns=[column[0].lower() for column in cursor.description])
    for name in table.columns:  # Snowflake's exact numbers arrive as Decimal objects
        if table[name].dtype == object and name.endswith(("hours", "_m", "lat", "lon", "days")):
            table[name] = table[name].astype(float)
    return table


def queue() -> pd.DataFrame:
    """Ships in each kind of stop, per hour."""
    return query("""
        select snapshot_at, ships_waiting, ships_drifting, ships_docked, ships_heard
        from fct_queue_snapshot
        where snapshot_at >= '2021-08-03'  -- the first day has only half its hours
        order by snapshot_at
    """)


def port_calls() -> pd.DataFrame:
    """Visits that reached a dock and whose arrival is in the data, so the wait is complete."""
    return query("""
        select calls.mmsi, vessels.vessel_name, vessels.category, vessels.length_m,
               calls.arrived_at, calls.docked_at, calls.anchor_hours, calls.drift_hours,
               calls.wait_hours, calls.berth_hours, calls.is_finished
        from fct_port_call as calls
        join dim_vessel as vessels on vessels.mmsi = calls.mmsi
        where calls.saw_arrival and calls.docked_at is not null
        order by calls.docked_at
    """)


def drifting_spots() -> pd.DataFrame:
    """Where ships were standing still at sea: one point per ship every 6 hours."""
    return query("""
        select mmsi, event_time, lat, lon
        from fct_ship_track
        where activity = 'open sea'
        order by mmsi, event_time
    """)


def pipeline_counts() -> pd.Series:
    """How many rows each part of the pipeline handled."""
    return query("""
        select
            (select sum(sent) from raw.run_log) as sent,
            (select sum(duplicates) from raw.run_log) as duplicates,
            (select sum(bad_ship_id) from raw.run_log) as bad_ship_id,
            (select count(*) from raw.positions) as positions,
            (select count(*) from raw.bad_positions) as jumps,
            (select count(*) from raw.state_changes) as state_changes,
            (select count(*) from fct_port_call) as port_calls,
            (select count(*) from fct_ship_track) as track_points
    """).iloc[0]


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
    hours = queue()
    start = hours["snapshot_at"].iloc[0]
    track = query("""
        select mmsi, event_time, lat, lon, heading_degrees, activity
        from fct_ship_track
        order by mmsi, event_time
    """)
    track = track[track["event_time"] >= start].reset_index(drop=True)
    vessels = query("select mmsi, vessel_name, category, length_m, width_m from dim_vessel where is_big_ship")
    vessels = vessels.set_index("mmsi")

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
