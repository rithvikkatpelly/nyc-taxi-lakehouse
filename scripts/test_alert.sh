#!/bin/bash
# Prove that a partial file is caught: cut a month short, run it, then repair it.
#
#   scripts/test_alert.sh 2024-02
#
# Slack should get a red message and then a green one. The complete file is always put
# back, and the second run loads it again.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ "${1:-}" =~ ^[0-9]{4}-[0-9]{2}$ ]] || { echo "Usage: scripts/test_alert.sh MONTH   (like 2024-02)" >&2; exit 2; }
month=$1
file="data/landing/yellow_tripdata_$month.parquet"
pipeline() { docker compose exec -T -w /app airflow-scheduler /opt/pipeline/bin/python "$@"; }

pipeline src/download.py --month "$month"
restore() { if [[ -f "$file.complete" ]]; then mv -f "$file.complete" "$file"; fi; }
trap restore EXIT
mv "$file" "$file.complete"

echo "Keeping only the trips before the 20th..."
pipeline - "$file" "$month" <<'PYTHON'
import sys
from datetime import datetime
import pyarrow.compute as pc
import pyarrow.parquet as pq

file, month = sys.argv[1:]
trips = pq.read_table(file + ".complete")
kept = trips.filter(pc.less(trips["tpep_pickup_datetime"], datetime.fromisoformat(f"{month}-20")))
pq.write_table(kept, file)
print(f"{kept.num_rows:,} of {trips.num_rows:,} rows left")
PYTHON

if scripts/backfill.sh "$month" "$month" --rerun; then
  echo "PROBLEM: the partial file was not caught" >&2
  exit 1
fi
echo "The partial file was caught. Loading the complete file again..."
restore
scripts/backfill.sh "$month" "$month" --rerun
echo "Passed: $month failed with the partial file and succeeded with the complete one."
