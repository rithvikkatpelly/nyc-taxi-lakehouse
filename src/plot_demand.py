"""Draw the hourly demand heatmap from gold.

    python src/plot_demand.py

Writes docs/demand_heatmap.png. Each cell is the average number of trips that start
in that hour on that weekday, over every month loaded.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config import GOLD, ROOT
from spark_session import get_spark

OUTPUT = ROOT / "docs" / "demand_heatmap.png"
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
# One hue from light to dark, because the color shows an amount.
BLUES = LinearSegmentedColormap.from_list("blues", ["#cce3fd", "#6aabf1", "#2370cd", "#1757ac", "#0e3d7e"])
INK, MUTED = "#0b0b0b", "#52514e"


def typical_week(demand: DataFrame) -> list[list[float]]:
    """Average trips per hour as 7 rows (Monday first) of 24 hours."""
    rows = (
        demand.groupBy("weekday", "pickup_hour")
        .agg((F.sum("trips") / F.sum("days")).alias("average"))
        .collect()
    )
    grid = [[0.0] * 24 for _ in WEEKDAYS]
    for row in rows:
        grid[row["weekday"] - 1][row["pickup_hour"]] = row["average"]
    return grid


def draw(grid: list[list[float]], output: Path) -> None:
    figure, axes = plt.subplots(figsize=(12.5, 4.4), dpi=150, facecolor="white")
    # The white edges are the gaps between cells.
    mesh = axes.pcolormesh(grid, cmap=BLUES, vmin=0, edgecolors="white", linewidth=2)
    axes.invert_yaxis()
    axes.set_yticks([i + 0.5 for i in range(7)], WEEKDAYS)
    axes.set_xticks([h + 0.5 for h in range(0, 24, 3)],
                    ["12 am", "3 am", "6 am", "9 am", "12 pm", "3 pm", "6 pm", "9 pm"])
    axes.tick_params(length=0, colors=MUTED, labelsize=10)
    for side in axes.spines.values():
        side.set_visible(False)

    # Name only the two extremes; the color carries the rest.
    cells = [(value, day, hour) for day, row in enumerate(grid) for hour, value in enumerate(row)]
    for value, day, hour in (max(cells), min(cells)):
        color = "white" if value > max(cells)[0] / 2 else INK
        axes.text(hour + 0.5, day + 0.5, f"{value:,.0f}", ha="center", va="center", fontsize=7, color=color)

    axes.set_title("Average taxi pickups per hour", loc="left", fontsize=13, color=INK, pad=12)
    bar = figure.colorbar(mesh, ax=axes, pad=0.02, aspect=18)
    bar.outline.set_visible(False)
    bar.ax.tick_params(length=0, colors=MUTED, labelsize=9)
    bar.ax.yaxis.set_major_formatter(lambda value, _: f"{value:,.0f}")
    output.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output, bbox_inches="tight")
    plt.close(figure)


def main() -> None:
    argparse.ArgumentParser(description="Draw the hourly demand heatmap.").parse_args()
    spark = get_spark("plot-demand")
    draw(typical_week(spark.read.format("delta").load(str(GOLD / "hourly_demand"))), OUTPUT)
    spark.stop()
    print(f"Saved {OUTPUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
