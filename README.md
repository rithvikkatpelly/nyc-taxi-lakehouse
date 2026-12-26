# NYC taxi lakehouse

A batch pipeline that turns New York City's monthly yellow taxi files into clean, query-ready Delta Lake tables. It uses PySpark and a medallion design: raw data in bronze, cleaned data in silver, business tables in gold.

**Status: in progress.** Bronze is done and has been checked against all of 2024 (41,169,720 trips). Silver, gold and Airflow are next; see the [roadmap](#roadmap).

```mermaid
flowchart LR
    tlc["NYC TLC<br/>monthly Parquet files"] --> landing["Landing<br/>files as downloaded"]
    landing --> bronze[("Bronze<br/>every row, one schema")]
    bronze -.-> silver[("Silver<br/>clean, deduplicated")]
    bronze -.->|bad rows| quarantine[("Quarantine<br/>with a reason")]
    silver -.-> gold[("Gold<br/>business tables")]
```

Dotted arrows are planned.

## Quick start

Needs only Docker, with about 6 GB of memory available to it. Java, Spark and Delta Lake are inside the image.

```bash
docker compose build
docker compose run --rm spark python src/download.py --month 2024-01 2024-02 2024-03
docker compose run --rm spark python src/ingest_bronze.py --month 2024-01 2024-02 2024-03
docker compose run --rm spark python src/profile_bronze.py
```

Run the tests with `docker compose run --rm spark pytest`.

Loading a month again is safe: it replaces that month and leaves the others alone.

## What is in the data

`profile_bronze.py` measures each problem per month. Across the 12 months of 2024:

| Problem | Share of a month's rows |
|---|---|
| No passenger count | 4.7% to 13.3% |
| 0 passengers | 0.8% to 1.1% |
| Distance of 0 or less | 1.3% to 2.4% |
| Negative fare | 1.3% to 2.1% |
| Dropoff before pickup | up to 0.03% |
| Pickup outside the file's month | up to 0.002% |

## Design decisions

- **One month is one batch.** `replaceWhere` overwrites exactly one `year`/`month` partition in a single transaction. A re-run can't create duplicates, and a failed run leaves the previous version in place.
- **Partitions follow the file, not the pickup time.** Some trips have wrong dates. If they went to the partition of their pickup date, reloading the file would not replace them.
- **Bronze keeps bad rows.** Cleaning rules change, and with every row in bronze, silver can be rebuilt without downloading anything.
- **Schema changes are explicit.** The 2023-01 file and the 2024 files differ in the type or name of six columns, so every file is cast to one schema. An unknown or missing column stops the load instead of being dropped quietly.
- **Every load is checked.** The row count in bronze must match the source file. An empty file is rejected, because it would otherwise replace a good month with nothing.
- **Pickup times have no time zone.** The files hold New York wall-clock times, so they are stored as `TIMESTAMP_NTZ` and never shifted.

## Roadmap

- [x] Spark and Delta Lake in Docker
- [x] Download and idempotent bronze load
- [ ] Silver: cleaning rules, quarantine, deduplication, zone names
- [ ] Gold: daily zone stats, hourly demand, airport trips
- [ ] Airflow: monthly schedule, quality gates, backfill
- [ ] Measured results

Data: [NYC Taxi and Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
