# DATASETS.md — datasets used in the paper experiments (D39)

All facts below were verified on the official sites on 2026-12-16 (access date). Nothing here is
from memory; quotes are verbatim where marked.

## TPC-H SF1 / SF10 (synthetic benchmark data)

- Generated deterministically by the pinned Trino 484 `tpch` connector (`tpch.sf1`,
  `tpch.sf10`) and materialized via Trino CTAS into Iceberg v2/Parquet with the column aliases
  of `bench/tpch-sf1-quick/seed-tables.conf` (`make bench-seed`; `make paper-sf10`). No external
  download is involved for the TPC-H tables.
- Measured row counts: SF1 `lineitem` 6,001,215 rows; SF10 `lineitem` 59,986,052 rows
  (`table_rows` in `paper/data/sweep-summary.csv` and `paper/data/sf10-metadata-potential.csv`).

## NYC TLC Yellow Taxi trip records (real dataset)

**Official source** — NYC Taxi & Limousine Commission, "TLC Trip Record Data":
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page (accessed 2026-12-16).

- The page states the trip data is "published monthly on this website" and that "the trip
  record files have been stored in the PARQUET format".
- File URL pattern shown on the TLC page:
  `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`.
- Files used: `yellow_tripdata_2024-01.parquet`, `yellow_tripdata_2024-02.parquet` (downloaded
  2026-12-16 by `scripts/paper-taxi.sh` into gitignored `paper/data/raw/taxi-download/`).
- Data dictionary:
  https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
  (linked from the same TLC page).

**License / terms** — recorded as found; not legal advice:

- The TLC data page contains no explicit license or open-data status statement. It disclaims
  accuracy: "The trip data was not created by the TLC, and TLC makes no representations as to
  the accuracy of these data." It refers readers to NYC Open Data for other formats.
- NYC Open Data — "What is Open Data"
  (https://www.nyc.gov/opendata/get-started/what-is-open-data-, accessed 2026-12-16; redirected
  from opendata.cityofnewyork.us): "New York City's Open Data Law requires that data created by
  government agencies be 'open by default.'"
- The City's general Terms of Use (https://www.nyc.gov/main/terms-of-use, accessed 2026-12-16)
  reserves City intellectual property generally and states no explicit open-data license for
  the trip records.
- Honest conclusion: the dataset is officially published for public download under NYC's
  open-data framework, but no explicit per-dataset license text could be verified. It is used
  for research with attribution; if a strict license statement is required, treat this as a
  limitation.

**Loading**: `scripts/paper-taxi.sh` materializes both monthly files via Spark CTAS from the
Parquet files into `paper_taxi.yellow` (unsorted) and `paper_taxi_sorted.yellow` (sorted by
`tpep_pickup_datetime`; 16 MiB target files), then runs `TaxiSweepMain` (same correctness and
accounting gates as the SF1 sweep; results in `paper/data/taxi-sweep.csv`).
