"""Step 3 - run the gold SQL file on Trino and print the gold tables.

    uv run python src/03_gold_trino.py
"""

import os
import time
from pathlib import Path

import pandas as pd
import trino

pd.set_option("display.width", 200)
SQL_FILE = Path(__file__).with_name("03_gold_trino.sql")

conn = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", "student"),
    http_scheme="http",
    catalog="lakehouse",
)


def sql(statement):
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()  # a Trino statement only completes when its result is fetched
    return pd.DataFrame(rows, columns=[c[0] for c in cur.description] if cur.description else [])


def statements(text):
    lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split("\n;") if s.strip()]


started = time.perf_counter()
print(sql("SELECT version()"))
print(sql("SELECT count(*) AS silver_rows FROM lakehouse.tennis.silver_matches"))
for statement in statements(SQL_FILE.read_text()):
    result = sql(statement)
    print(f"\n>>> {' '.join(statement.split())[:110]}\n{result.to_string(index=False)}")

for table, order in [
    ("gold_upsets_by_surface", "upset_rate_pct DESC"),
    ("gold_upsets_by_surface_season", "surface, season"),
    ("gold_upsets_by_surface_level", "level, surface"),
]:
    print(f"\n=== lakehouse.tennis.{table}")
    print(sql(f"SELECT * FROM lakehouse.tennis.{table} ORDER BY {order}").to_string(index=False))
print(sql('SELECT file_path, record_count FROM lakehouse.tennis."gold_upsets_by_surface$files"').to_string(index=False))
print(f"\nTrino gold step: {time.perf_counter() - started:.1f} s")
