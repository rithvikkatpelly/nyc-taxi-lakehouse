"""The dashboard shows what is in the results table. Needs no Spark."""
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
from deltalake import write_deltalake
from streamlit.testing.v1 import AppTest

import config
from config import FAILED, NO_HISTORY, PASSED, ROOT


@pytest.fixture
def show(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DQ_RESULTS", tmp_path / "dq_results")

    def run(rows=(), loaded_days_ago=0.0):
        if rows:
            now = datetime.now(timezone.utc)
            freshness = ("bronze", "load freshness", PASSED, loaded_days_ago, None, 35.0)
            table = pd.DataFrame([*rows, freshness],
                                 columns=["layer", "check", "status", "value", "low", "high"])
            table = table.assign(column="", expected="1 to 2", observed="3", failed_rows=0,
                                 checked_at=now - timedelta(minutes=1), year=2024, month=7)
            table["low"] = table["low"].astype("float64")
            write_deltalake(str(config.DQ_RESULTS), table, partition_by=["year", "month"])
        app = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60).run()
        assert not app.exception
        return app

    return run


def tiles(app):
    return {metric.label: metric.value for metric in app.metric}


GOOD = [("bronze", "monthly volume", PASSED, 3.0, 1.0, 5.0),
        ("silver", "quarantine rate drift", NO_HISTORY, 3.0, None, None)]


def test_before_the_first_run_it_explains_what_to_do(show):
    assert "Load a month first" in show().info[0].value


def test_good_results(show):
    app = show(GOOD)
    assert tiles(app)["Checks passed"] == "2 of 3"
    assert tiles(app)["Checks failing now"] == "0"
    assert app.success[0].value == "No check is failing."


def test_failure_is_named(show):
    app = show([*GOOD, ("silver", "unique", FAILED, None, None, None)])
    assert "1 failing in 2024-07" in app.error[0].value
    assert list(app.dataframe[0].value["check"]) == ["unique"]


@pytest.mark.parametrize("days, expected", [(1, "Fresh, 24 hours old"), (40, "Stale, 40 days old")])
def test_age_is_judged_now_and_not_when_the_check_ran(show, days, expected):
    assert tiles(show(GOOD, loaded_days_ago=float(days)))["Newest load"] == expected
