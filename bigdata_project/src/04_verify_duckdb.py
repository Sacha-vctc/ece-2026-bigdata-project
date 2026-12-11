"""Step 4 - independent verification of the result with DuckDB.

    uv run python src/04_verify_duckdb.py            # reads the raw CSV files in S3
    uv run python src/04_verify_duckdb.py --local    # reads data/raw/ (no Trino comparison)

The upset rates are recomputed from the raw CSV files with a second engine (DuckDB) and a second
implementation of the cleaning rules (SQL instead of the Spark DataFrame API), without using the
silver or gold tables. They are then compared with the gold table produced by Spark + Trino.
"""

import os
import sys

import duckdb

LOCAL = "--local" in sys.argv
BUCKET = os.environ.get("LAB_BUCKET_NAME", "")
SOURCE = "data/raw/atp_matches_*.csv" if LOCAL else f"s3://{BUCKET}/bigdata_project/raw/atp/atp_matches_*.csv"

con = duckdb.connect()
if not LOCAL:
    con.sql("INSTALL httpfs; LOAD httpfs;")
    con.sql(f"""
        CREATE SECRET raw_s3 (
            TYPE s3,
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
            SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
            ENDPOINT '{os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")}',
            URL_STYLE 'path',
            REGION 'us-east-1'
        )
    """)

con.sql(f"CREATE TABLE raw AS SELECT * FROM read_csv('{SOURCE}', all_varchar = true, filename = true)")
print("Raw rows:", con.sql("SELECT count(*) FROM raw").fetchall()[0][0])

# Data quality: each issue counted on the raw rows (one row can have several issues)
print("\nData quality issues in the raw files:")
print(con.sql("""
    SELECT
        count_if(surface IS NULL)                         AS missing_surface,
        count_if(tourney_level = 'D')                     AS davis_cup,
        count_if(score ILIKE '%W/O%')                     AS walkover,
        count_if(score ILIKE '%RET%')                     AS retirement,
        count_if(score ILIKE '%DEF%')                     AS "default",
        count_if(winner_rank IS NULL OR loser_rank IS NULL) AS missing_rank,
        count_if(w_ace IS NULL)                           AS missing_match_stats,
        count_if(left(tourney_date, 4) <> regexp_extract(filename, 'atp_matches_(\\d{4})', 1)) AS date_outside_season
    FROM raw
"""))

# Second implementation of the cleaning rules, written independently from the Spark job
con.sql("""
    CREATE TABLE clean AS
    SELECT surface, CAST(winner_rank AS INTEGER) AS winner_rank, CAST(loser_rank AS INTEGER) AS loser_rank
    FROM raw
    WHERE surface IS NOT NULL
      AND tourney_level <> 'D'
      AND NOT (score ILIKE '%W/O%' OR score ILIKE '%RET%' OR score ILIKE '%DEF%')
      AND winner_rank IS NOT NULL AND loser_rank IS NOT NULL
""")
expected = con.sql("""
    SELECT surface, count(*) AS matches, CAST(count_if(winner_rank > loser_rank) AS INTEGER) AS upsets,
           round(100.0 * count_if(winner_rank > loser_rank) / count(*), 2) AS upset_rate_pct
    FROM clean GROUP BY surface ORDER BY upset_rate_pct DESC
""").df()
print("\nUpset rate by surface, recomputed with DuckDB from the raw files:")
print(expected.to_string(index=False))

if LOCAL:
    sys.exit(0)

import trino  # noqa: E402

cur = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"), port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", "student"), http_scheme="http", catalog="lakehouse",
).cursor()
cur.execute("SELECT surface, matches, upsets, upset_rate_pct FROM lakehouse.tennis.gold_upsets_by_surface")
gold = {row[0]: row[1:] for row in cur.fetchall()}

print("\nComparison with lakehouse.tennis.gold_upsets_by_surface (Spark + Trino):")
mismatches = 0
for row in expected.itertuples(index=False):
    g = gold.get(row.surface)
    same = g is not None and (int(g[0]), int(g[1])) == (row.matches, row.upsets) and abs(float(g[2]) - row.upset_rate_pct) < 0.005
    mismatches += not same
    print(f"  {row.surface:<6} DuckDB {row.matches} matches / {row.upsets} upsets / {row.upset_rate_pct}%"
          f"  | gold {g}  -> {'OK' if same else 'MISMATCH'}")
assert mismatches == 0 and len(gold) == len(expected), "the gold table differs from the independent computation"
print("VERIFICATION PASSED: both pipelines give the same result")

con.sql("CREATE TABLE verification AS SELECT *, 'OK' AS status FROM expected")
con.sql(f"COPY verification TO 's3://{BUCKET}/bigdata_project/processed/verification/upsets_by_surface_duckdb.csv' (HEADER)")
print(f"Written: s3://{BUCKET}/bigdata_project/processed/verification/upsets_by_surface_duckdb.csv")
