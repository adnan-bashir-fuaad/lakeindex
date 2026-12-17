# TPC-H query files

The TPC-H query text is not distributed with this repository: TPC's public terms grant no
license for it. If you have accepted TPC's terms, obtain the six TPC-H queries from TPC and
place them here as `q01.sql`, `q03.sql`, `q06.sql`, `q12.sql`, `q14.sql` and `q19.sql`.

The files are ignored by git and are required only for `make bench-quick`. The validation
parameters expected by `workload.yaml` are recorded there. Unit tests use first-party fixtures
under `modules/lakeindex-workload/src/test/resources/sql`.
