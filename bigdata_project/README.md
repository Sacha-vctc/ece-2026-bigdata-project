# Upsets in ATP tennis by surface — Big Data project, ECE 2026, Gr03

**Authors:** DOUS Tao, VUCETIC Sacha

**Prerequisites:** Onyxia `vscode-pyspark` service (namespace `user-s-vucetic-ece`) with `kubectl`, `helm`, `aws`, `uv` and
Spark 4.1; Polaris and Trino deployed in the namespace with the charts of `k8s/` (course modules 9 and 10); fresh S3
credentials of the Onyxia `default` profile (they expire after ~12 h).

**Dataset:** ATP tour-level match results 2019–2024 (`atp_matches_2019.csv` … `atp_matches_2024.csv`), compiled by
Jeff Sackmann / Tennis Abstract, mirrored at <https://github.com/Aneeshers/tennis-sackmann-archive/tree/main/atp>.
License CC BY-NC-SA 4.0. Downloaded on 2026-11-27. 6 CSV files, 15 980 matches, 49 columns, **3 350 670 bytes (3.2 MiB)**.

**Problem:** In professional tennis, does the surface change how often the favourite loses? We measure the share of
completed ATP matches won by the lower-ranked player on clay, hard and grass courts between 2019 and 2024. The result is
checked by recomputing it from the raw files with a second engine.

**S3 paths** (bucket `user-s-vucetic-ece`):

| Layer | Path | Content |
|---|---|---|
| Raw | `s3://user-s-vucetic-ece/bigdata_project/raw/atp/` | 6 CSV files, unchanged, and `SHA256SUMS` |
| Silver | `s3://user-s-vucetic-ece/warehouse/tennis/silver_matches/` | Iceberg table `tennis.silver_matches` (Polaris) |
| Gold | `s3://user-s-vucetic-ece/warehouse/tennis/gold_upsets_by_*/` | Iceberg tables `tennis.gold_upsets_by_*` (Polaris) |
| Reports | `s3://user-s-vucetic-ece/bigdata_project/processed/` | `quality_report/`, `verification/` (CSV) |

**Reproduction** (from the `bigdata_project/` directory of the vscode terminal):

```bash
# 0. Credentials: paste the S3 profile script of Onyxia (Data storage > default > gear), then
source src/config.sh                       # exports the AWS_*, Polaris and Trino settings
uv sync                                    # duckdb, pandas, trino
# 1. Raw layer: download the 6 seasons and copy them to S3
bash src/01_ingest_raw.sh
# 2. Silver layer: Spark cleans the data and writes the Iceberg table in Polaris
spark-submit --driver-memory 1g --packages "$ICEBERG_PACKAGE" src/02_silver_spark.py
# 3. Gold layer: Trino aggregates the silver table
uv run python src/03_gold_trino.py
# 4. Independent verification with DuckDB on the raw files, compared with the gold table
uv run python src/04_verify_duckdb.py
# 5. Measurements of the report (CSV vs Parquet, query times)
uv run python src/05_benchmark.py
```

Every step is idempotent: the raw files are overwritten with identical content, and the Iceberg tables are recreated
(`createOrReplace`, `DROP` + `CREATE TABLE AS`). To restart after a failure, refresh the credentials, `source
src/config.sh` and rerun the failed step and the following ones. If the S3 credentials of Polaris expired, update the
`polaris-s3` secret and restart Polaris (`kubectl rollout restart deployment/polaris`). Execution traces are in
`evidence/`.

**Results** (14 361 completed matches, 2019-2024): upset rate clay 38.0 % (± 1.4), hard 36.3 % (± 1.0), grass 35.2 % (± 2.4), 95 % confidence intervals. Recomputed independently from the raw CSV files by `src/04_verify_duckdb.py`.
