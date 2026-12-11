"""Step 5 - measurements behind the technical choices of the report.

    uv run python src/05_benchmark.py

1. File format: size of the raw CSV files against the same data in Parquet (zstd).
2. Query time of the upset aggregation in DuckDB on CSV and on Parquet (median of 5 runs).
The Spark and Trino durations are printed at the end of steps 2 and 3.
"""

import glob
import os
import statistics
import time

import duckdb

QUERY = """
    SELECT surface, count(*) AS matches,
           count_if(TRY_CAST(winner_rank AS INT) > TRY_CAST(loser_rank AS INT)) AS upsets
    FROM {source}
    WHERE surface IS NOT NULL AND tourney_level <> 'D'
      AND NOT (score ILIKE '%W/O%' OR score ILIKE '%RET%' OR score ILIKE '%DEF%')
      AND winner_rank IS NOT NULL AND loser_rank IS NOT NULL
    GROUP BY surface
"""

con = duckdb.connect()
csv_files = sorted(glob.glob("data/raw/atp_matches_*.csv"))
csv_bytes = sum(os.path.getsize(f) for f in csv_files)
os.makedirs("data/benchmark", exist_ok=True)
con.sql("COPY (SELECT * FROM read_csv('data/raw/atp_matches_*.csv', all_varchar = true)) "
        "TO 'data/benchmark/matches.parquet' (FORMAT parquet, COMPRESSION zstd)")
parquet_bytes = os.path.getsize("data/benchmark/matches.parquet")
print(f"CSV:     {csv_bytes:>9} bytes in {len(csv_files)} files")
print(f"Parquet: {parquet_bytes:>9} bytes (zstd), {100 * parquet_bytes / csv_bytes:.0f} % of the CSV size")


def median_ms(source, runs=5):
    timings = []
    for _ in range(runs):
        started = time.perf_counter()
        con.sql(QUERY.format(source=source)).fetchall()
        timings.append((time.perf_counter() - started) * 1000)
    return statistics.median(timings)


csv_ms = median_ms("read_csv('data/raw/atp_matches_*.csv', all_varchar = true)")
parquet_ms = median_ms("'data/benchmark/matches.parquet'")
print(f"DuckDB on CSV:     {csv_ms:.1f} ms (median of 5)")
print(f"DuckDB on Parquet: {parquet_ms:.1f} ms (median of 5)")
