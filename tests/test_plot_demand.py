from plot_demand import draw, typical_week


def test_months_are_combined_by_number_of_days(spark, tmp_path):
    demand = spark.createDataFrame(
        [(1, 8, 4, 40), (1, 8, 5, 140), (7, 23, 4, 8)],
        "weekday INT, pickup_hour INT, days LONG, trips LONG",
    )
    grid = typical_week(demand)
    assert grid[0][8] == 20  # 180 trips over 9 Mondays, not the average of 10 and 28
    assert grid[6][23] == 2
    assert sum(map(sum, grid)) == 22

    draw(grid, tmp_path / "chart.png")
    assert (tmp_path / "chart.png").stat().st_size > 0
