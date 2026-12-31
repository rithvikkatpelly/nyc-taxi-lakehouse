# Failure tests

Each problem was put into a copy of 2024-07, and the pipeline's own checks were run on it.

| Problem | Layer | Caught by | What the check found |
|---|---|---|---|
| The file ends after the 19th | bronze | daily volume | 12 days below that: 2024-07-20, 2024-07-21, 2024-07-22, 2024-07-23, 2024-07-24, ... |
| The file holds another month | bronze | right month, daily volume | 0.00%; 31 days below that: 2024-07-01, 2024-07-02, 2024-07-03, 2024-07-04, 2024-07-05, ... |
| Half of all rows are missing | bronze | monthly volume | 1,537,646 rows |
| The month was last loaded 60 days ago | bronze | load freshness | loaded 60 days ago, on 2026-11-01 |
| 1,000 trips appear twice | silver | unique | 2,000 failing rows |
| A column changes its type | silver | schema | fare_amount is double, not decimal(10,2) |
| 1% of distances are negative | silver | range | 30,100 failing rows, such as -1.93, -0.8, -1.65 |
| 1% of trips have no pickup borough | silver | not empty | 30,100 failing rows |
| Fares and tips are 30% too high | silver | average fare drift | $26.19 |
| Half of all tips are not recorded | silver | card tip rate drift | 10.77% |
