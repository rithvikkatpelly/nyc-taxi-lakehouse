import json
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import pytest

from config import Month
from dq_results import FAILED, NO_HISTORY, PASSED, CheckResult, save_results
from slack_alert import failure_message, read_results, send, success_message

FEB = Month(2024, 2)
NOW = datetime(2026, 12, 30, tzinfo=timezone.utc)


def result(check, status, layer="silver", column=None, observed="5", age=timedelta(0)):
    return {"layer": layer, "check": check, "column": column, "status": status,
            "expected": "x < 3", "observed": observed, "checked_at": NOW - age}


def test_failure_names_the_failed_checks_of_that_layer_only():
    text = failure_message(FEB, "quality_check_silver", [
        result("range", FAILED, column="fare_amount"), result("unique", PASSED),
        result("daily volume", FAILED, layer="bronze")], NOW)
    assert "failed: 2024-02" in text and "1 silver check failed" in text
    assert "• range of fare_amount: expected x &lt; 3, found 5" in text
    assert "unique" not in text and "daily volume" not in text


def test_results_of_an_earlier_run_are_not_reported():
    old = [result("range", FAILED, age=timedelta(days=1))]
    assert "could not finish" in failure_message(FEB, "quality_check_silver", old, NOW)


def test_other_steps_point_to_the_log():
    assert "Step `silver` stopped with an error" in failure_message(FEB, "silver", [], NOW)


def test_long_lists_are_cut():
    text = failure_message(FEB, "quality_check_silver", [result(f"c{i}", FAILED) for i in range(13)], NOW)
    assert text.count("•") == 11 and text.endswith("and 3 more")


def test_success_summary():
    text = success_message(FEB, [
        result("row count", PASSED, observed="2,899,361"), result("quarantine rate", PASSED, observed="3.60%"),
        result("monthly volume", NO_HISTORY, layer="bronze")])
    assert "2,899,361 trips in silver, 3.60% quarantined, 2 of 3 checks passed (1 without" in text


def test_results_on_a_delta_table_are_read_without_spark(spark, tmp_path):
    table = tmp_path / "results"
    assert read_results(FEB, table) == []
    save_results(spark, [CheckResult("range", "fare_amount", FAILED, "a", "b", 2)], "silver", FEB, table)
    save_results(spark, [CheckResult("other", None, PASSED, "a", "b")], "silver", Month(2024, 3), table)
    row, = read_results(FEB, table)
    assert (row["check"], row["failed_rows"]) == ("range", 2)
    assert "1 silver check failed" in failure_message(
        FEB, "quality_check_silver", [row], datetime.now(timezone.utc) - timedelta(minutes=5))


@pytest.fixture
def slack():
    """A stand-in for Slack that keeps what it receives and answers with a chosen code."""
    class Handler(BaseHTTPRequestHandler):
        received, code = [], 200

        def do_POST(self):
            self.received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(self.code)
            self.end_headers()

        def log_message(self, *_):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    Thread(target=server.serve_forever, daemon=True).start()
    Handler.url = f"http://127.0.0.1:{server.server_port}/secret-path"
    yield Handler
    server.shutdown()


def test_message_reaches_slack(slack):
    assert send("hello", slack.url)
    assert slack.received == [{"text": "hello"}]


def test_refused_message_is_reported_without_showing_the_address(slack, capsys):
    slack.code = 403
    assert not send("hello", slack.url)
    assert not send("hello", "http://127.0.0.1:1/secret-path")
    output = capsys.readouterr().out
    assert "HTTP 403" in output and "could not be reached" in output
    assert "secret-path" not in output


def test_without_an_address_the_message_is_only_printed(capsys):
    assert send("hello", None)
    assert "not sent" in capsys.readouterr().out
