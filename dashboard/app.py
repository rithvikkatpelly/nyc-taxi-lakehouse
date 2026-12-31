"""Data quality dashboard. Reads the dq_results table directly, without Spark.

Open http://127.0.0.1:8501 after `docker compose up -d`.
"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from config import DQ_RESULTS, FAILED, NO_HISTORY, PASSED

BLUE, CRITICAL = "#2370cd", "#dc3c3d"
GOOD_TINT, NEUTRAL_TINT = "#cdeed2", "#ececec"
INK, MUTED, GRID = "#1f1f1f", "#666666", "#e7e7e7"


@st.cache_data(ttl=30)
def load(table: str) -> pd.DataFrame:
    try:
        results = DeltaTable(table).to_pandas()
    except TableNotFoundError:
        return pd.DataFrame()
    results["month"] = [f"{y}-{m:02d}" for y, m in zip(results["year"], results["month"])]
    return results.sort_values(["month", "layer", "check"], ignore_index=True)


def style(chart: alt.Chart, title: str, height: int = 260) -> alt.Chart:
    return (
        chart.properties(title=title, height=height)
        .configure_title(anchor="start", fontSize=15, fontWeight=600, offset=12)
        .configure_axis(gridColor=GRID, domain=False, ticks=False, labelColor=MUTED, titleColor=MUTED,
                        labelFontSize=12, titleFontSize=12, titleFontWeight="normal")
        .configure_legend(orient="top", title=None, labelColor=MUTED, labelFontSize=12)
        .configure_view(stroke=None)
    )


def month_axis(field: str = "month:O") -> alt.X:
    return alt.X(field, title=None, axis=alt.Axis(labelAngle=0, grid=False, labelOverlap=True))


def outcome_grid(results: pd.DataFrame) -> alt.Chart:
    """One cell per month and layer. A single failed check turns the whole cell red."""
    cells = results.groupby(["month", "layer"], as_index=False).agg(
        total=("status", "size"),
        passed=("status", lambda s: int((s == PASSED).sum())),
        failed=("status", lambda s: int((s == FAILED).sum())),
        no_history=("status", lambda s: int((s == NO_HISTORY).sum())),
    )
    cells["outcome"] = "all passed"
    cells.loc[cells["no_history"] > 0, "outcome"] = NO_HISTORY
    cells.loc[cells["failed"] > 0, "outcome"] = FAILED
    cells["label"] = cells["passed"].astype(str) + "/" + cells["total"].astype(str)
    cells.loc[cells["failed"] > 0, "label"] = "✕ " + cells["label"]

    base = alt.Chart(cells).encode(x=month_axis(), y=alt.Y("layer:N", title=None))
    boxes = base.mark_rect(stroke="white", strokeWidth=3, cornerRadius=4).encode(
        color=alt.Color("outcome:N", scale=alt.Scale(domain=["all passed", NO_HISTORY, FAILED],
                                                     range=[GOOD_TINT, NEUTRAL_TINT, CRITICAL])),
        tooltip=[alt.Tooltip("month:O", title="Month"), alt.Tooltip("layer:N", title="Layer"),
                 alt.Tooltip("passed:Q", title="Passed"), alt.Tooltip("failed:Q", title="Failed"),
                 alt.Tooltip("no_history:Q", title="Not enough history")])
    labels = base.mark_text(fontSize=12).encode(
        text="label:N", color=alt.condition(alt.datum.failed > 0, alt.value("white"), alt.value(INK)))
    return boxes + labels


def range_chart(rows: pd.DataFrame, unit: str, number: str) -> alt.Chart:
    """A line of measured values over a band of what was expected. Red points failed."""
    rows = rows.assign(series="measured", band="expected range")
    base = alt.Chart(rows).encode(x=month_axis())
    tooltip = [alt.Tooltip("month:O", title="Month"), alt.Tooltip("observed:N", title="Found"),
               alt.Tooltip("expected:N", title="Expected"), alt.Tooltip("status:N", title="Outcome")]
    names = alt.Scale(domain=["measured", "expected range"], range=[BLUE, "#cce3fd"])
    band = base.transform_filter("isValid(datum.low)").mark_area(opacity=0.7).encode(
        y=alt.Y("low:Q", title=unit, axis=alt.Axis(format=number), scale=alt.Scale(zero=True)),
        y2="high:Q", color=alt.Color("band:N", scale=names))
    line = base.mark_line(strokeWidth=2).encode(y="value:Q", color=alt.Color("series:N", scale=names))
    points = base.mark_circle(size=80, opacity=1, stroke="white", strokeWidth=2).encode(
        y="value:Q", tooltip=tooltip,
        color=alt.condition(alt.datum.status == FAILED, alt.value(CRITICAL), alt.value(BLUE)))
    return band + line + points


def newest_load(results: pd.DataFrame) -> tuple[datetime, float] | None:
    """When any month was last loaded, and the age at which that counts as stale."""
    rows = results[results["check"] == "load freshness"].dropna(subset=["value"])
    if rows.empty:
        return None
    loaded = rows["checked_at"] - pd.to_timedelta(rows["value"], unit="D")
    return loaded.max().to_pydatetime(), float(rows.loc[loaded.idxmax(), "high"])


def age_text(age: timedelta) -> str:
    hours = int(age.total_seconds() // 3600)
    if hours < 1:
        return "under an hour"
    if hours < 48:
        return f"{hours} hour{'s' if hours > 1 else ''}"
    return f"{hours // 24} days"


def main() -> None:
    st.set_page_config(page_title="Taxi data quality", layout="wide")
    st.title("NYC taxi data quality")
    results = load(str(DQ_RESULTS))
    if results.empty:
        st.info("No check results yet. Load a month first: scripts/backfill.sh 2024-01 2024-01")
        return

    failed = results[results["status"] == FAILED]
    tiles = st.columns(4)
    tiles[0].metric("Months checked", results["month"].nunique())
    tiles[1].metric("Checks passed", f"{(results['status'] == PASSED).sum():,} of {len(results):,}")
    tiles[2].metric("Checks failing now", len(failed))
    load_info = newest_load(results)
    if load_info:
        loaded_at, limit = load_info
        age = datetime.now(timezone.utc) - loaded_at
        # Judged now, not when the check ran. A pipeline that has stopped runs no checks.
        state = "Stale" if age > timedelta(days=limit) else "Fresh"
        tiles[3].metric("Newest load", f"{state}, {age_text(age)} old",
                        help=f"Loaded {loaded_at:%Y-%m-%d %H:%M} UTC. Stale after {limit:.0f} days.")

    if failed.empty:
        st.success("No check is failing.")
    else:
        months = ", ".join(sorted(failed["month"].unique()))
        st.error(f"{len(failed)} failing in {months}. Gold keeps its last good version of a failed month.")
        st.dataframe(failed[["month", "layer", "check", "column", "expected", "observed"]],
                     hide_index=True, width="stretch")

    left, right = st.columns(2)
    volume = results[results["check"] == "monthly volume"]
    left.altair_chart(style(range_chart(volume, "Rows", "~s"), "Rows per month"), width="stretch")
    drift = results[results["check"] == "quarantine rate drift"]
    right.altair_chart(style(range_chart(drift, "Rejected rows, %", "~g"), "Quarantine rate"),
                       width="stretch")
    st.altair_chart(style(outcome_grid(results), "Checks passed, by month and layer", 190), width="stretch")

    with st.expander("All checks of one month"):
        month = st.selectbox("Month", sorted(results["month"].unique(), reverse=True))
        st.dataframe(results.loc[results["month"] == month,
                                 ["layer", "check", "column", "status", "expected", "observed"]],
                     hide_index=True, width="stretch")


main()
