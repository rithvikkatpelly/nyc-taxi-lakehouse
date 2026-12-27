# NYC taxi lakehouse

A batch pipeline that turns New York City's monthly yellow taxi files into clean, query-ready Delta Lake tables. It uses PySpark and a medallion design: raw data in bronze, cleaned data in silver, business tables in gold.

**Status: in progress.** All three layers work and have run on every 2024 trip. Airflow is next; see the [roadmap](#roadmap).

```mermaid
flowchart LR
    tlc["NYC TLC<br/>monthly Parquet files"] --> landing["Landing<br/>files as downloaded"]
    landing --> bronze[("Bronze<br/>every row, one schema")]
    bronze --> silver[("Silver<br/>clean, deduplicated")]
    bronze -->|bad rows| quarantine[("Quarantine<br/>with a reason")]
    silver --> gold[("Gold<br/>business tables")]
```

## Results for 2024

| | Rows |
|---|---|
| Bronze, matching the source files | 41,169,720 |
| Silver | 39,681,556 |
| Quarantine | 1,488,164 (3.6%) |

Silver and quarantine add up to bronze exactly. By month, between 2.9% and 4.2% of rows are quarantined.

**What the gold tables show**

- The busiest hour is Thursday at 6 pm, with about 8,900 trips in a typical week. The quietest is Tuesday at 3 am, with about 190.
- JFK is the pickup zone with the most revenue: $154.7 million, from 1.9 million trips.
- Card tips come to 23% of the fare for trips that start in Manhattan and 6% in Brooklyn.

## Quick start

Needs only Docker, with about 6 GB of memory available to it. Java, Spark and Delta Lake are inside the image.

```bash
docker compose build
docker compose run --rm spark python src/download.py --month 2024-01 2024-02 2024-03
docker compose run --rm spark python src/ingest_bronze.py --month 2024-01 2024-02 2024-03
docker compose run --rm spark python src/transform_silver.py --month 2024-01 2024-02 2024-03
docker compose run --rm spark python src/build_gold.py --month 2024-01 2024-02 2024-03
```

`src/profile_bronze.py` shows how common each data problem is per month. Run the tests with `docker compose run --rm spark pytest`.

Every step can be run again for any month. It replaces that month and leaves the others alone.

## Tables

| Table | One row per |
|---|---|
| `bronze/yellow_trips` | Row in the source file, with its file name and load time |
| `silver/yellow_trips` | Clean trip, with zone names, duration, speed and tip percentage |
| `quarantine/yellow_trips` | Rejected row, with a list of reasons |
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

## Known limitations

- **Reversed charges.** 76% of negative fares cancel an earlier trip with the same times, zone and amount. The negative row is quarantined but the original stays, so gold revenue is about 1.4% too high.
- **The end of daylight saving time.** 1,001 trips on November 3, 2024 between 1 and 2 am seem to end before they start, because the clock was set back. They are real trips, but are quarantined.

## Roadmap

- [x] Spark and Delta Lake in Docker
- [x] Download and idempotent bronze load
- [x] Silver: cleaning rules, quarantine, deduplication, zone names
- [x] Gold: daily zone stats, hourly demand, airport trips
- [ ] Airflow: monthly schedule, quality gates, backfill
- [ ] Table layout and query times

Data: [NYC Taxi and Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
