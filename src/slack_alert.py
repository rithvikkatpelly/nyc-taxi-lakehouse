"""Tell Slack how a pipeline run ended. Started by Airflow, see the DAG.

    python src/slack_alert.py --outcome failure --step quality_check_bronze --month 2024-01

Reads the check results without starting Spark, so an alert takes about a second. The
address of the Slack channel comes from SLACK_WEBHOOK_URL. Without one, the message is
only printed.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from config import DQ_RESULTS, Month
from dq_results import FAILED, NO_HISTORY, PASSED

CHECK_STEPS = {"quality_check_bronze": "bronze", "quality_check_silver": "silver"}
MAX_LISTED = 10


def read_results(month: Month, table: Path = DQ_RESULTS) -> list[dict]:
    try:
        delta = DeltaTable(str(table))
    except TableNotFoundError:
        return []
    partition = [("year", "=", str(month.year)), ("month", "=", str(month.month))]
    return delta.to_pyarrow_table(partitions=partition).to_pylist()


def escape(text: str) -> str:
    """Slack reads these three characters as formatting."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def failure_message(month: Month, step: str, results: list[dict], since: datetime | None) -> str:
    """since is when the step started. Older results belong to an earlier run."""
    title = f":red_circle: *Taxi pipeline failed: {month}*"
    layer = CHECK_STEPS.get(step)
    if layer is None:
        return f"{title}\nStep `{step}` stopped with an error. Its log has the details."

    failed = [r for r in results if r["layer"] == layer and r["status"] == FAILED
              and (since is None or r["checked_at"] >= since)]
    if not failed:
        return f"{title}\nThe {layer} checks could not finish. The log of `{step}` has the details."

    lines = [f"{title}", f"{len(failed)} {layer} check{'s' if len(failed) > 1 else ''} failed, "
                         "so later steps did not run:"]
    for r in failed[:MAX_LISTED]:
        name = f"{r['check']} of {r['column']}" if r["column"] else r["check"]
        lines.append(escape(f"• {name}: expected {r['expected']}, found {r['observed']}"))
    if len(failed) > MAX_LISTED:
        lines.append(f"• and {len(failed) - MAX_LISTED} more")
    return "\n".join(lines)


def success_message(month: Month, results: list[dict]) -> str:
    def observed(layer: str, check: str) -> str:
        return next((r["observed"] for r in results if (r["layer"], r["check"]) == (layer, check)), "unknown")

    checks = [r for r in results if r["layer"] in CHECK_STEPS.values()]
    passed = sum(r["status"] == PASSED for r in checks)
    no_history = sum(r["status"] == NO_HISTORY for r in checks)
    note = f" ({no_history} without enough history)" if no_history else ""
    return (f":large_green_circle: *Taxi pipeline finished: {month}*\n"
            f"{observed('silver', 'row count')} trips in silver, "
            f"{observed('silver', 'quarantine rate')} quarantined, "
            f"{passed} of {len(checks)} checks passed{note}")


def send(text: str, webhook: str | None) -> bool:
    """Post to Slack. The address is a secret, so it never appears in the output."""
    print(text)
    if not webhook:
        print("SLACK_WEBHOOK_URL is not set, so this was not sent.")
        return True
    request = urllib.request.Request(webhook, json.dumps({"text": text}).encode(),
                                     {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=10):
            print("Sent to Slack.")
            return True
    except urllib.error.HTTPError as error:
        print(f"Slack refused the message: HTTP {error.code}")
    except (OSError, ValueError) as error:
        print(f"Slack could not be reached: {type(error).__name__}")
    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Tell Slack how a pipeline run ended.")
    parser.add_argument("--outcome", choices=("success", "failure"), required=True)
    parser.add_argument("--month", type=Month.parse, required=True, metavar="YYYY-MM")
    parser.add_argument("--step", default="", help="the Airflow task that failed")
    parser.add_argument("--since", type=datetime.fromisoformat, help="when that task started")
    parser.add_argument("--link", help="address of the run in Airflow")
    args = parser.parse_args()

    results = read_results(args.month)
    text = (success_message(args.month, results) if args.outcome == "success"
            else failure_message(args.month, args.step, results, args.since))
    if args.link:
        text += f"\n<{args.link}|Open the run in Airflow>"
    sys.exit(0 if send(text, os.getenv("SLACK_WEBHOOK_URL")) else 1)


if __name__ == "__main__":
    main()
