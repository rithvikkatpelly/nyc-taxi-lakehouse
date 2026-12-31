# NYC taxi lakehouse

[![Tests](https://github.com/rithvikkatpelly/nyc-taxi-lakehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/rithvikkatpelly/nyc-taxi-lakehouse/actions/workflows/tests.yml)

A batch pipeline that turns New York City's monthly yellow taxi files into clean, query-ready Delta Lake tables. It uses PySpark and a medallion design: raw data in bronze, cleaned data in silver, business tables in gold. Airflow runs it month by month, with quality gates between the layers.

```mermaid
flowchart LR
    tlc["NYC TLC<br/>monthly Parquet files"] --> landing["Landing<br/>files as downloaded"]
    landing --> bronze[("Bronze<br/>every row, one schema")]
    bronze -->|quality gate| silver[("Silver<br/>clean, deduplicated")]
    bronze -->|bad rows| quarantine[("Quarantine<br/>with a reason")]
    silver -->|quality gate| gold[("Gold<br/>business tables")]
    bronze & silver -.->|check results| results[("Check results")]
    results -.-> dashboard["Streamlit dashboard"]
    results -.-> slack["Slack alerts"]
```

## Results for 2024

| | Rows |
|---|---|
| Bronze, matching the source files | 41,169,720 |
| Silver | 39,681,556 |
| Quarantine | 1,488,164 (3.6%) |

- **Full year in about 25 minutes** through Airflow on a MacBook Air (Apple M4), one month at a time, with every quality check included.
- **No rows lost.** Silver and quarantine add up to bronze exactly.
- **Re-runs change nothing.** After the full-year load, June was loaded again and compared with the previous table versions through Delta time travel. All six tables were identical.

![Airflow grid: ten monthly runs, all six steps green in each](docs/airflow_grid.png)

*The latest 10 of the 12 monthly runs.*

**Faster queries for one pickup zone**

Grouping the silver files by zone with `ZORDER` lets Delta skip most of them. Median of 7 runs on the same laptop:

| Query over silver | Files opened | Time |
|---|---|---|
| JFK, all 12 months | 96 → 12 | 0.36 s → 0.18 s |
| Bay Ridge, all 12 months | 96 → 12 | 0.34 s → 0.15 s |
| One month, all zones | 8 → 5 | 0.11 s → 0.10 s |

Part of the gain comes from having fewer, larger files. The last query can't skip by zone, so it barely changes.

**What the gold tables show**

![Heatmap of average taxi pickups by weekday and hour. Thursday at 6 pm is highest with 8,881; Tuesday at 3 am is lowest with 186](docs/demand_heatmap.png)

- Demand peaks at 6 pm on weekdays, highest on Thursday. After midnight, weekends are far busier than weekdays.
- JFK is the pickup zone with the most revenue: $150.7 million, from 1.9 million trips. Rides from JFK average a $64 fare and 44 minutes.
- Card tips come to 23% of the fare for trips that start in Manhattan and 6% in Brooklyn.

## Data quality

Every load is checked twice: 16 checks on bronze and 43 on silver. A failed check stops the run before the next layer, sends a Slack alert and is saved for the dashboard.

| Check | Layer | Fails when |
|---|---|---|
| Schema, row count, empty values | both | The data breaks its contract ([bronze](contracts/bronze_yellow_trips.yaml), [silver](contracts/silver_yellow_trips.yaml)) |
| Ranges, allowed values, duplicates | silver | The data breaks its contract. Bronze keeps bad rows on purpose |
| Load freshness | bronze | The month was loaded more than 35 days ago |
| Right month | bronze | Less than 99% of pickups are in the file's month |
| Daily volume | bronze | A day has less than 25% of the month's typical trips |
| Monthly volume | bronze | The row count is more than 3 standard deviations from the 6 months before |
| Quarantine rate | silver | More than 5% of rows are rejected |
| Drift | silver | The quarantine rate, average fare or card tip rate moves away from the 6 months before |

The contract checks run in Great Expectations. The rest are custom, because they compare a month with its own history. The first 6 months have too little history for that, and are marked so instead of counted as passed.

![Dashboard for 2024: 12 months checked, 684 of 708 checks passed, none failing](docs/dashboard.png)

*All of 2024. The 24 checks that did not pass are the ones without enough history.*

When the October file is cut off after the 19th, two checks fail:

![Dashboard with October in red: daily volume and monthly volume failed](docs/dashboard_failure.png)

Both pictures show results from the full-year run on GitHub.

**Does it catch real problems?** `src/break_on_purpose.py` damages copies of July 2024 in 10 ways and runs the pipeline's own checks on each. The expected checks failed every time, and no others did:

| Problem | Caught by | Found |
|---|---|---|
| The file ends after the 19th | Daily volume | 12 days with too few trips |
| The file holds another month | Right month, daily volume | 0% of pickups in July |
| Half of all rows are missing | Monthly volume | 1,537,646 rows |
| The month was last loaded 60 days ago | Load freshness | 60 days |
| 1,000 trips appear twice | Unique | 2,000 rows |
| A column changes its type | Schema | `fare_amount` is a double, not a decimal |
| 1% of distances are negative | Range | 30,100 rows |
| 1% of trips have no pickup borough | Not empty | 30,100 rows |
| Fares and tips are 30% too high | Average fare drift | $26.19 |
| Half of all tips are not recorded | Card tip rate drift | 10.77% |

In the last two, every single row is valid. Only the averages give the problem away. GitHub runs the seven cases that need no history on every push, and all ten in the full-year workflow.

## Quick start

Needs only Docker, with 8 GB of memory available to it. Java, Spark, Delta Lake and Airflow are inside the images.

**With Airflow**

```bash
docker compose up -d --build
scripts/backfill.sh 2024-01 2024-03             # load three months and wait
scripts/backfill.sh 2024-02 2024-02 --rerun     # load one of them again
```

Watch it at http://localhost:8080/dags/taxi_lakehouse. There is no login, because the page is only reachable from your own computer. Airflow names each run after the day its month ended, so January's run is dated February 1.

The data quality dashboard is at http://localhost:8501.

Then show that the re-run changed nothing:

```bash
docker compose run --rm --build spark python src/compare_versions.py --month 2024-02
```

**One step at a time, without Airflow**

```bash
docker compose build spark
docker compose run --rm spark python src/download.py --month 2024-01
docker compose run --rm spark python src/ingest_bronze.py --month 2024-01
docker compose run --rm spark python src/quality.py --layer bronze --month 2024-01
docker compose run --rm spark python src/transform_silver.py --month 2024-01
docker compose run --rm spark python src/quality.py --layer silver --month 2024-01
docker compose run --rm spark python src/build_gold.py --month 2024-01
```

Every step can be run again for any month. It replaces that month and leaves the others alone.

**Other commands**, all run with `docker compose run --rm spark`:

- `python src/quality.py --layer silver --month 2024-07 --verbose`: list every check with what it expected and found
- `python src/break_on_purpose.py --month 2024-07`: damage copies of a month and show which checks catch it
- `python src/profile_bronze.py`: how common each data problem is per month
- `python src/optimize_silver.py`: group silver files by pickup zone and compare query times
- `python src/plot_demand.py`: redraw the demand heatmap
- `pytest`: the tests

## Slack alerts

Optional. Copy `.env.example` to `.env`, add the address of a [Slack incoming webhook](https://api.slack.com/messaging/webhooks), and run `docker compose up -d` again. A failed run posts the month, the failed checks and a link to Airflow. A good run posts one summary line. This is what a February file that ends after the 19th leads to:

> 🔴 **Taxi pipeline failed: 2024-02**<br>
> 1 bronze check failed, so later steps did not run:<br>
> • daily volume: expected more than 23,022 trips every day, found 10 days below that: 2024-02-20, 2024-02-21, 2024-02-22, 2024-02-23, 2024-02-24, ...<br>
> Open the run in Airflow

To see both, `scripts/test_alert.sh 2024-02` cuts a month short, waits for the pipeline to reject it, and then loads the complete file again.

## Tables

| Table | One row per |
|---|---|
| `bronze/yellow_trips` | Row in the source file, with its file name and load time |
| `silver/yellow_trips` | Clean trip, with zone names, duration, speed and tip percentage |
| `quarantine/yellow_trips` | Rejected row, with a list of reasons |
| `observability/dq_results` | Data quality check, layer and month: passed or failed, expected and found |
| `gold/daily_zone_stats` | Day and pickup zone: trips, revenue, fares, card tips |
| `gold/hourly_demand` | Month, weekday and hour: trips, and how many of those weekdays there were |
| `gold/airport_trips` | Day, airport and direction: trips, revenue, fare, duration |

## Why rows are quarantined

A row can have more than one reason, so these overlap.

| Reason | Rows in 2024 |
|---|---|
| Distance of 0 or less | 776,305 |
| Negative fare | 731,024 |
| Longer than 12 hours | 19,720 |
| Dropoff not after pickup | 13,510 |
| Faster than 100 mph | 12,171 |
| Duplicate trip | 1,933 |
| Farther than 200 miles | 1,142 |
| Pickup outside the file's month | 420 |
| Fare over $1,000 | 36 |

Trips with a missing or zero passenger count stay in silver, marked by `has_passenger_count`. They make up 6% to 14% of each month and are otherwise normal.

## Design decisions

- **One month is one batch.** `replaceWhere` overwrites exactly one `year`/`month` partition in a single transaction. A re-run can't create duplicates, and a failed run leaves the previous version in place.
- **Partitions follow the file, not the pickup time.** Some trips have wrong dates. If they went to the partition of their pickup date, reloading the file would not replace them.
- **Bronze keeps bad rows.** Cleaning rules change, and with every row in bronze, silver can be rebuilt without downloading anything.
- **Schema changes are explicit.** The 2023-01 file and the 2024 files differ in the type or name of six columns, so every file is cast to one schema. An unknown or missing column stops the load instead of being dropped quietly.
- **Rows are never dropped silently.** Bronze must match the source file, silver plus quarantine must equal bronze, and gold trip totals must equal silver. If not, the run fails.
- **`replaceWhere` instead of `MERGE` in silver.** If a cleaning rule gets stricter, a re-run has to remove rows that no longer pass. `MERGE` would leave them behind.
- **Averages can be combined.** Gold stores counts and sums next to averages, so months can be added up correctly. The tip rate is total tips divided by total fares, because one-cent fares distort an average of percentages.
- **Empty files are rejected.** Otherwise one would replace a good month with nothing.
- **Pickup times have no time zone.** The files hold New York wall-clock times, so they are stored as `TIMESTAMP_NTZ` and never shifted.
- **Refunds are taken out of revenue.** TLC records a refund as a second row with a negative fare. In 2024, 486,688 trips were cancelled this way. They still count as trips, but their $13.9 million is left out of revenue.
- **Quality gates stop bad data from spreading.** After bronze and after silver, Great Expectations checks the month against a [data contract](contracts/silver_yellow_trips.yaml), and custom checks compare its freshness, volume and averages with the 6 months before. If a check fails, the run stops and gold keeps its last good version.
- **Alerts come from callbacks, not from an alert task.** An alert task at the end of the DAG would succeed and turn a failed run green in Airflow.
- **One Spark job at a time.** All Spark tasks share an Airflow pool with a single slot, because two at once would not fit in a laptop's memory.
- **Separate Python environments.** PySpark runs in its own virtual environment inside the Airflow image, so their dependencies can't conflict.
- **Files grouped by pickup zone.** `ZORDER` needs several files per month to be useful, so the target file size is 16 MB instead of Delta's default of 1 GB.

## Known limitations

- **A failed silver check comes after the write.** Gold is protected, but silver itself holds the bad month until it is fixed or restored.
- **The end of daylight saving time.** 1,001 trips on November 3, 2024 between 1 and 2 am seem to end before they start, because the clock was set back. They are real trips, but are quarantined.

## Next steps

- Check silver before it is published, so that a failed check never leaves a bad month in the table
- Handle the clock change in November instead of quarantining those trips
- Cloud storage and a managed Spark service, for the full history since 2009
- dbt for the gold tables

Data: [NYC Taxi and Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
