# Evidence

Numbered screenshots referenced in the report. Each one shows the Onyxia namespace `user-s-vucetic-ece` (terminal
prompt or Onyxia header) and the date and time (`date` printed in the terminal, or the system clock).

| File | Content |
|---|---|
| `01_raw_bucket.png` | `aws s3 ls` of the raw layer: the 6 CSV files and their total size |
| `02_ingest_trace.png` | Output of `src/01_ingest_raw.sh` |
| `03_polaris_trino_pods.png` | `kubectl get pods`: Polaris, PostgreSQL and Trino running |
| `04_spark_silver_trace.png` | Output of `src/02_silver_spark.py`: rows removed by rule, silver rows written |
| `05_trino_gold_trace.png` | Output of `src/03_gold_trino.py`: the gold tables |
| `06_processed_bucket.png` | `aws s3 ls --recursive` of `warehouse/tennis/` and `bigdata_project/processed/` |
| `07_duckdb_verification.png` | Output of `src/04_verify_duckdb.py`: `VERIFICATION PASSED` |
| `08_benchmark.png` | Output of `src/05_benchmark.py` |
