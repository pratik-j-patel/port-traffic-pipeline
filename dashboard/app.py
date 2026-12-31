"""The dashboard: an animated map of the 2021 ship queue, and the charts that explain it.

Run from the repo folder:
    python -m streamlit run dashboard/app.py
"""

import json
from pathlib import Path

import pandas as pd
import streamlit as st
from streamlit.components.v1 import declare_component

import charts
import data

MAP_FOLDER = Path(__file__).parent / "ship_map"
REPO_URL = "https://github.com/pratik-j-patel/port-traffic-pipeline"

ship_map = declare_component("ship_map", path=str(MAP_FOLDER))


def chapters(hours: pd.DataFrame) -> list[dict]:
    """The moments with a button under the map. Every number in the captions comes from the data."""
    start = hours["snapshot_at"].iloc[0]
    table = hours.set_index("snapshot_at")
    table["total"] = table["ships_waiting"] + table["ships_drifting"]
    peak = table["total"].idxmax()

    def chapter(title: str, when: str | pd.Timestamp, view: str, text: str) -> dict:
        when = pd.Timestamp(when)
        row = table.loc[when]
        text = text.format(anchored=row["ships_waiting"], drifting=row["ships_drifting"], total=row["total"])
        return {"title": title, "time": int((when - start) / pd.Timedelta(minutes=1)), "view": view, "text": text}

    return [
        chapter("1 · August: a full anchorage", "2021-08-10 12:00", "bay",
                "August 10: {anchored} ships wait at anchor outside the port. The anchorage is almost full."),
        chapter("2 · The overflow", "2021-10-23 12:00", "bay",
                "October 23: no more room. {drifting} ships now drift at sea, on top of {anchored} at anchor."),
        chapter("3 · The peak", peak, "bay",
                f"{peak:%B} {peak.day}: the peak. {{total}} ships are waiting for a berth."),
        chapter("4 · The rule change", "2021-11-16 12:00", "coast",
                "November 16: arriving ships are asked to wait about 150 miles out, mostly outside the area this data covers."),
        chapter("5 · The storm", "2021-12-14 18:00", "coast",
                "December 14: a winter storm. Ships lift anchor and head out to sea. Only {anchored} stay in the anchorage."),
        chapter("6 · Problem solved?", "2021-12-30 12:00", "bay",
                "December 30: only {total} ships are left. The queue looks almost gone. It was not: see below."),
        chapter("At the docks", "2021-10-15 12:00", "port",
                "The docks up close. Every hull is drawn in its real length and width."),
    ]


def median_days(calls: pd.DataFrame, first: str, last: str) -> float:
    """Median days from arrival to dock, for large cargo ships that docked in a period."""
    large = charts.large_cargo(calls)
    return large.loc[large["docked_at"].between(first, last), "wait_hours"].median() / 24


DAY_NUMBERS = {  # the columns of day_profile, as shown on the page
    "at_anchor": "At anchor", "drifting_near": "Drifting near the port", "drifting_far": "Drifting far out",
    "docked": "Docked", "moving_near": "Moving near the port", "moving_far": "Moving far out",
}


def match_words(closer_than: float) -> str:
    """How alike two days are, compared with all other pairs of days."""
    if closer_than >= 0.9:
        return "close match"
    return "fair match" if closer_than >= 0.7 else "weak match"


@st.fragment  # picking a day redraws only this part of the page, not the big map
def similar_days_section() -> None:
    """Pick a day, see the three days that looked most like it."""
    profile = data.read("day_profile").assign(day=lambda t: pd.to_datetime(t["day"])).set_index("day")
    matches = data.read("similar_days").assign(similar_day=lambda t: pd.to_datetime(t["similar_day"]))

    picked = st.date_input("Pick a day", pd.Timestamp("2021-11-16"), width=220,
                           min_value=profile.index.min(), max_value=profile.index.max())
    day = pd.Timestamp(picked)
    if day not in profile.index:
        st.info(f"NOAA's files miss too many hours of {day:%B} {day.day}. Please pick another day.")
        return

    found = matches[pd.to_datetime(matches["day"]) == day].sort_values("match_number")
    days = [day, *found["similar_day"]]
    notes = ["the day you picked", *found["closer_than"].map(match_words)]
    coast = json.loads((MAP_FOLDER / "coast.json").read_text())
    for column, each, note in zip(st.columns(4), days, notes):
        column.altair_chart(charts.day_map(data.ships_at_noon(each), coast, f"{each:%B} {each.day}", note), theme=None)

    table = profile.loc[days, list(DAY_NUMBERS)].round().astype(int).rename(columns=DAY_NUMBERS)
    table.index = [f"{each:%b} {each.day}" for each in days]
    st.table(table.T)
    if found["closer_than"].iloc[0] < 0.7:
        st.markdown("**No other day in these five months looked much like this one.**")
    st.caption(
        "Ships in an average hour of each day. The maps show 12:00 UTC: yellow is at anchor, pink drifting, gray docked, blue moving. "
        "Days within a week of the picked one are left out, because neighboring days always look alike."
    )


st.set_page_config("The queue that seemed to vanish", "🚢", layout="wide")
st.html("""<style>
    .block-container { max-width: 1240px; padding-top: 3rem; }
    h1 { font-size: clamp(2rem, 4.5vw, 3.1rem) !important; letter-spacing: -.02em; }
    [data-testid="stMetricValue"] { font-variant-numeric: tabular-nums; }
</style>""")

hours, calls = data.read("queue"), data.read("port_calls")
total = hours["ships_waiting"] + hours["ships_drifting"]
peak_time = hours.loc[total.idxmax(), "snapshot_at"]
before, after = median_days(calls, "2021-11-01", "2021-12-01"), median_days(calls, "2021-12-13", "2022-01-01")
official = data.OFFICIAL_COUNTS

st.title("The queue that seemed to vanish")
st.markdown(
    "In late 2021 so many ships were waiting off Los Angeles and Long Beach that it made the news. "
    "This is every cargo ship and tanker there from August to December, rebuilt from the radio signals they sent. "
    "**Press play, drag the timeline, or point at a ship.**"
)
ship_map(**data.pack_track(), chapters=chapters(hours), key="ship_map", default=None)

one, two, three, four = st.columns(4)
one.metric("Most ships waiting at once", int(total.max()), f"{peak_time:%b} {peak_time.day}", delta_color="off", delta_arrow="off")
two.metric("Typical wait, November", f"{before:.1f} days", "large cargo ships", delta_color="off", delta_arrow="off")
three.metric("Typical wait, late December", f"{after:.1f} days", "large cargo ships", delta_color="off", delta_arrow="off")
four.metric("Official queue, January 6", int(official["total"].iloc[-1]), "container ships, a record", delta_color="off", delta_arrow="off")

st.header("The data said the queue was over", divider="gray")
st.markdown(
    "From this data alone, the crisis ends in December. The number of waiting ships falls by more than half. "
    "But the official count of the Marine Exchange, the white dots, kept rising to a record."
)
st.altair_chart(charts.queue_chart(hours, official), theme=None)
st.markdown(
    "**What happened:** on November 16 the ports changed how ships line up. A ship now got its place in line "
    "when it left its last port, and was asked to wait about 150 miles out instead of near the coast. "
    "The new arrivals waited off Mexico, across the open Pacific and as far as Asia, outside the area this "
    "data covers. The queue did not end. It moved out of sight."
)
with st.expander("Can the two be compared? And where do the official numbers come from?"):
    st.markdown(
        "Compare the direction, not the exact numbers. The official count has only container ships, near and far. "
        "The colored area has every cargo ship and tanker, but only within reach of the data. "
        "Ship signals do not say whether a cargo ship carries containers."
    )
    st.dataframe(
        official, hide_index=True,
        column_config={
            "day": st.column_config.DateColumn("Day", format="MMM D, YYYY"),
            "total": "Official queue", "near": "Of which near the ports",
            "source": st.column_config.LinkColumn("Source", display_text="Article"),
        },
    )

left, right = st.columns(2, gap="large")
with left:
    st.subheader("The wait seemed to disappear")
    st.markdown("Days between arriving and docking, for cargo ships of 250 meters or more. The line is the middle ship, the band the middle half.")
    st.altair_chart(charts.wait_chart(calls), theme=None)
    st.caption("In December most of these ships sailed almost straight to a dock. With the official queue near its record, they must have waited somewhere else.")
with right:
    st.subheader("The docks were busy all along")
    st.markdown("Ships docked at the two ports. If the queue had been cleared by faster work, more ships would have passed through here.")
    st.altair_chart(charts.docked_chart(hours), theme=None)
    st.caption("The number hardly moves in five months, while the queue doubles and then drops.")

st.header("Where the overflow went", divider="gray")
st.markdown("The anchorage filled up at about 50 ships. The others had to drift at sea, first near the port, and by December much farther out. Each dot is one ship on one day.")
months = charts.drift_maps(data.read("drifting_spots"), json.loads((MAP_FOLDER / "coast.json").read_text()))
for column, month in zip(st.columns(4), months):
    column.altair_chart(month, theme=None)

st.header("The longest waits", divider="gray")
st.altair_chart(charts.longest_waits(calls), theme=None)

st.header("Find days like this one", divider="gray")
st.markdown(
    "Each day is described by six numbers, such as ships at anchor and ships drifting. The search finds the days whose numbers are closest. "
    "**Try December 14, the day of the storm.**"
)
similar_days_section()

st.header("How it works", divider="gray")
st.markdown(
    "Recorded ship positions are replayed as if they were live. **Redpanda** (Kafka) carries them, **Spark** cleans them "
    "and works out what each ship is doing, **Snowflake** stores them, and **dbt** builds and tests the tables behind this page. "
    f"The code is on [GitHub]({REPO_URL})."
)
counts = data.read("pipeline_counts").iloc[0]
steps = st.columns(4)
steps[0].metric("Messages replayed", f"{counts['sent'] / 1e6:.1f} million")
steps[1].metric("Duplicates removed", f"{counts['duplicates'] / 1e6:.1f} million", help="About 5% of messages are sent twice on purpose, to imitate a live feed.")
steps[2].metric("Impossible jumps ignored", f"{counts['jumps']:,.0f}", help="Positions the ship could only have reached at more than 50 knots.")
steps[3].metric("Port visits found", f"{counts['port_calls']:,.0f}")

st.subheader("What the data cannot show")
st.markdown("Ships heard in every hour of the period. The dark gaps are hours missing from NOAA's files. A ship that goes silent in a gap is not counted as gone.")
st.altair_chart(charts.coverage_chart(hours), theme=None)
st.markdown(
    "- **Reach.** The saved area ends about 340 nautical miles west and 190 south of the ports. Ships waiting farther out are not in it.\n"
    "- **Waiting is measured, not reported.** A ship counts as waiting when it goes slower than 1 knot for 30 minutes, "
    "in the anchorage or at sea. Ships circling slowly are missed.\n"
    "- **First weeks.** Ships that were already there on August 2 are left out of the waiting times, because their arrival was not seen."
)
