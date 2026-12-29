#!/bin/bash
# Load a range of months through Airflow and wait for the result.
#
#   scripts/backfill.sh 2024-01 2024-12     load the months that have not run yet
#   scripts/backfill.sh 2024-06 2024-06 --rerun     run them again
set -euo pipefail
cd "$(dirname "$0")/.."

[[ $# -ge 2 && "$1" =~ ^[0-9]{4}-[0-9]{2}$ && "$2" =~ ^[0-9]{4}-[0-9]{2}$ ]] || {
  echo "Usage: scripts/backfill.sh FIRST_MONTH LAST_MONTH [--rerun]   (months like 2024-01)" >&2; exit 2; }
behavior=none
[[ "${3:-}" == "--rerun" ]] && behavior=completed

airflow() { docker compose exec -T airflow-scheduler airflow "$@"; }

airflow dags unpause taxi_lakehouse --yes > /dev/null
start=$SECONDS
# Airflow allows one backfill at a time and takes a moment to close a finished one.
for attempt in 1 2 3 4 5 6; do
  if output=$(airflow backfill create --dag-id taxi_lakehouse --from-date "$1-01" --to-date "$2-01" \
      --max-active-runs 1 --reprocess-behavior "$behavior" 2>&1); then break; fi
  if [[ "$output" != *AlreadyRunningBackfill* || $attempt == 6 ]]; then echo "$output" | tail -5 >&2; exit 1; fi
  sleep 15
done

echo "Backfill started. Watch it at http://localhost:8080/dags/taxi_lakehouse"
last=""
while true; do
  sleep 10
  states=$(docker compose exec -T postgres psql -U airflow -At -c "
    SELECT state, count(*) FROM dag_run
    WHERE dag_id = 'taxi_lakehouse' AND logical_date BETWEEN '$1-01' AND '$2-01'
    GROUP BY state ORDER BY state" | tr '|\n' ': ')
  [[ "$states" != "$last" ]] && echo "$(( SECONDS - start ))s  $states" && last=$states
  [[ "$states" == *running* || "$states" == *queued* ]] || break
done
[[ "$states" != *failed* ]] || { echo "Some months failed. See the logs in Airflow." >&2; exit 1; }
echo "Done in $(( (SECONDS - start) / 60 )) min $(( (SECONDS - start) % 60 )) s"
