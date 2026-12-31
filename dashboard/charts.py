"""The charts under the map. Each function takes a table and returns one Altair chart."""

import altair as alt
import pandas as pd

ANCHORED, DRIFTING, DOCKED, OFFICIAL = "#d28e05", "#e24d8b", "#338ced", "#e6edf5"
INK, MUTED, GRID, SURFACE = "#e6edf5", "#8fa1b5", "#1c2c40", "#050b14"
RULE_DAY = pd.DataFrame({"day": [pd.Timestamp("2021-11-16")], "label": ["Nov 16: new waiting rule"]})


def styled(chart: alt.Chart, height: int = 320) -> alt.Chart:
    """The same quiet axes on every chart."""
    return (
        chart.properties(height=height, width="container", background="transparent")
        .configure_view(strokeWidth=0)
        .configure_axis(gridColor=GRID, domainColor=GRID, tickColor=GRID, labelColor=MUTED, titleColor=MUTED,
                        labelFontSize=12, titleFontSize=12, titleFontWeight="normal")
        .configure_legend(labelColor=INK, titleColor=MUTED, labelFontSize=12, orient="top", title=None)
    )


def rule_line(y: int = 8) -> alt.LayerChart:
    """A vertical line on the day the waiting rule changed."""
    base = alt.Chart(RULE_DAY).encode(x="day:T")
    line = base.mark_rule(color=INK, strokeDash=[4, 4], opacity=0.7)
    text = base.mark_text(align="right", dx=-7, color=INK, fontSize=12).encode(text="label:N", y=alt.value(y))
    return line + text


def queue_chart(hours: pd.DataFrame, official: pd.DataFrame) -> alt.Chart:
    """Ships this pipeline can see waiting, against the official count that includes ships far away."""
    daily = hours.set_index("snapshot_at")[["ships_waiting", "ships_drifting"]].astype(float).resample("D").mean()
    daily = daily.rename(columns={"ships_waiting": "At anchor", "ships_drifting": "Drifting at sea"}).round(1)
    daily["total"] = daily.sum(axis=1)
    long = daily.reset_index(names="day").melt(["day", "total"], var_name="kind", value_name="ships")
    long["order"] = (long["kind"] == "Drifting at sea").astype(int)

    colors = alt.Scale(domain=["At anchor", "Drifting at sea"], range=[ANCHORED, DRIFTING])
    x = alt.X("day:T", title=None, axis=alt.Axis(format="%b %-d", grid=False, tickCount=8))
    areas = alt.Chart(long).mark_area(opacity=0.9, stroke=SURFACE, strokeWidth=1.5).encode(
        x=x,
        y=alt.Y("ships:Q", title="Ships waiting", stack=True, scale=alt.Scale(domain=[0, 125])),
        color=alt.Color("kind:N", scale=colors),
        order="order:Q",
        tooltip=[alt.Tooltip("day:T", format="%b %-d"), "kind:N", alt.Tooltip("ships:Q", format=".0f"),
                 alt.Tooltip("total:Q", title="both together", format=".0f")],
    )
    dots = alt.Chart(official).encode(x="day:T", y="total:Q")
    line = dots.mark_line(color=OFFICIAL, strokeWidth=2, strokeDash=[2, 4])
    marks = dots.mark_point(color=OFFICIAL, filled=True, size=90, opacity=1).encode(
        tooltip=[alt.Tooltip("day:T", format="%b %-d"), alt.Tooltip("total:Q", title="official count"),
                 alt.Tooltip("near:Q", title="of which near the ports")]
    )
    names = dots.mark_text(color=OFFICIAL, dx=-17, dy=-9, fontSize=13, fontWeight="bold").encode(text="total:Q")
    storm = pd.DataFrame({"day": [pd.Timestamp("2021-12-14")], "label": ["Dec 14: storm"]})
    storm_text = alt.Chart(storm).mark_text(color=MUTED, fontSize=12).encode(x="day:T", y=alt.datum(72), text="label:N")
    return styled(areas + line + marks + names + storm_text + rule_line(y=300), 380)


def large_cargo(calls: pd.DataFrame) -> pd.DataFrame:
    """Cargo ships of 250 meters or more. At these ports most of them carry containers."""
    return calls[(calls["category"] == "cargo") & (calls["length_m"] >= 250)]


def wait_chart(calls: pd.DataFrame) -> alt.Chart:
    """Days between arriving and docking, per week of docking: the middle ship and the middle half."""
    calls = large_cargo(calls).assign(days=lambda t: t["wait_hours"] / 24)
    calls = calls[calls["docked_at"] >= "2021-08-16"]  # earlier waits began before the data does
    week = calls["docked_at"].dt.to_period("W").dt.start_time.rename("week")
    weekly = calls.groupby(week)["days"].describe().reset_index()
    weekly = weekly.rename(columns={"25%": "low", "50%": "middle", "75%": "high"})
    tooltip = [alt.Tooltip("week:T", title="week of", format="%b %-d"), alt.Tooltip("count:Q", title="ships docked"),
               alt.Tooltip("middle:Q", title="median days", format=".1f"),
               alt.Tooltip("low:Q", title="a quarter waited less than", format=".1f"),
               alt.Tooltip("high:Q", title="a quarter waited more than", format=".1f")]
    base = alt.Chart(weekly).encode(x=alt.X("week:T", title=None, axis=alt.Axis(format="%b %-d", grid=False)))
    band = base.mark_area(color=ANCHORED, opacity=0.22).encode(y=alt.Y("low:Q", title="Days from arrival to dock"), y2="high:Q")
    line = base.mark_line(color=ANCHORED, strokeWidth=2.5).encode(y="middle:Q")
    points = base.mark_point(color=ANCHORED, filled=True, size=70, opacity=1).encode(y="middle:Q", tooltip=tooltip)
    return styled(band + line + points + rule_line())


def docked_chart(hours: pd.DataFrame) -> alt.Chart:
    """Ships at the docks per day."""
    daily = hours.set_index("snapshot_at")["ships_docked"].astype(float).resample("D").mean().round(1)
    daily = daily.reset_index(name="ships").rename(columns={"snapshot_at": "day"})
    chart = alt.Chart(daily).mark_line(color=DOCKED, strokeWidth=2).encode(
        x=alt.X("day:T", title=None, axis=alt.Axis(format="%b %-d", grid=False)),
        y=alt.Y("ships:Q", title="Ships docked", scale=alt.Scale(domain=[0, 60])),
        tooltip=[alt.Tooltip("day:T", format="%b %-d"), alt.Tooltip("ships:Q", format=".0f")],
    )
    return styled(chart)


MAP_WIDTH, MAP_HEIGHT = 255, 215
MAP_VIEW = dict(type="mercator", scale=1800, center=[-120.9, 32.55], translate=[MAP_WIDTH / 2, MAP_HEIGHT / 2])


def small_map(dots: alt.Chart, coast: dict, title: alt.Title) -> alt.LayerChart:
    """Dots on top of the coastline."""
    land = alt.Data(
        values=[{"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": rings[:1]}}
                for rings in coast["far"]]
    )
    base = alt.Chart(land).mark_geoshape(fill="#16263a", stroke="#35597a", strokeWidth=0.6, clip=True)
    return (base + dots).project(**MAP_VIEW).properties(width=MAP_WIDTH, height=MAP_HEIGHT, title=title)


def drift_maps(spots: pd.DataFrame, coast: dict) -> alt.Chart:
    """Where ships stood still at sea, one small map per month."""
    spots = spots.assign(month=spots["event_time"].dt.month_name(), day=spots["event_time"].dt.floor("D"))
    spots = spots.drop_duplicates(["mmsi", "day"])  # one point per ship per day
    panels = []
    for month in ["September", "October", "November", "December"]:
        points = spots.loc[spots["month"] == month, ["lat", "lon"]].round(3)
        dots = alt.Chart(points).mark_circle(color=DRIFTING, size=9, opacity=0.45, clip=True).encode(
            longitude="lon:Q", latitude="lat:Q"
        )
        title = alt.Title(month, subtitle=f"{len(points):,} ship-days", color=INK, subtitleColor=MUTED, anchor="start")
        panels.append(small_map(dots, coast, title))
    return (
        alt.concat(*panels, columns=4, spacing=18)
        .configure_view(stroke=GRID, fill="#081322")
        .properties(background="transparent")
    )


def day_map(ships: pd.DataFrame, coast: dict, title: str, subtitle: str) -> alt.Chart:
    """Every ship at noon on one day, in the colors of the animated map."""
    kinds = {"anchorage": "At anchor", "open sea": "Drifting at sea", "harbor": "Docked", "moving": "Moving"}
    points = ships.assign(kind=ships["activity"].map(kinds)).round(3)
    dots = alt.Chart(points).mark_circle(size=16, opacity=0.8, clip=True).encode(
        longitude="lon:Q", latitude="lat:Q",
        color=alt.Color("kind:N", legend=None,
                        scale=alt.Scale(domain=list(kinds.values()), range=[ANCHORED, DRIFTING, "#aab8c8", "#338ced"])),
    )
    title = alt.Title(title, subtitle=subtitle, color=INK, subtitleColor=MUTED, anchor="start")
    return (
        small_map(dots, coast, title)
        .configure_view(stroke=GRID, fill="#081322")
        .properties(background="transparent")
    )


def longest_waits(calls: pd.DataFrame, top: int = 12) -> alt.Chart:
    """The ships that waited longest before docking."""
    worst = calls.nlargest(top, "wait_hours")
    long = worst.melt(["vessel_name", "docked_at", "wait_hours"], ["anchor_hours", "drift_hours"], "kind", "hours")
    long["kind"] = long["kind"].map({"anchor_hours": "At anchor", "drift_hours": "Drifting at sea"})
    long["days"], long["total"] = long["hours"] / 24, long["wait_hours"] / 24
    y = alt.Y("vessel_name:N", title=None, sort=worst["vessel_name"].tolist())
    bars = alt.Chart(long).mark_bar(stroke=SURFACE, strokeWidth=2, cornerRadiusEnd=4, size=17).encode(
        y=y,
        x=alt.X("days:Q", title="Days waiting before docking"),
        color=alt.Color("kind:N", scale=alt.Scale(domain=["At anchor", "Drifting at sea"], range=[ANCHORED, DRIFTING])),
        tooltip=["vessel_name:N", "kind:N", alt.Tooltip("days:Q", format=".1f"),
                 alt.Tooltip("docked_at:T", title="docked", format="%b %-d")],
    )
    return styled(bars, 30 * top)


def coverage_chart(hours: pd.DataFrame) -> alt.Chart:
    """Ships heard in every hour of the period. Dark gaps are hours missing from NOAA's files."""
    table = pd.DataFrame({
        "day": hours["snapshot_at"].dt.floor("D"),
        "hour": hours["snapshot_at"].dt.hour,
        "ships": hours["ships_heard"].astype(int),
    })
    chart = alt.Chart(table).mark_rect().encode(
        x=alt.X("yearmonthdate(day):T", title=None, axis=alt.Axis(format="%b %-d", grid=False)),
        y=alt.Y("hour:O", title="Hour (UTC)", axis=alt.Axis(values=[0, 6, 12, 18], grid=False)),
        color=alt.Color("ships:Q", title="Ships heard",
                        scale=alt.Scale(range=["#0b1524", "#0e3d7e", "#338ced", "#cce3fd"], domainMin=0),
                        legend=alt.Legend(orient="right", gradientLength=140)),
        tooltip=[alt.Tooltip("day:T", format="%b %-d"), "hour:O", alt.Tooltip("ships:Q", title="ships heard")],
    )
    return styled(chart, 230)
