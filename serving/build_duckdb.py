import duckdb
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOCAL_GOLD_LANDING = Path(__file__).parent / "snapshots"
DEFAULT_DATABASE = Path(__file__).resolve().parent / "airlens.duckdb"

print(DEFAULT_DATABASE)
# con = duckdb.connect(f"serving/{DEFAULT_DATABASE}")

rows = duckdb.execute(f"""
SELECT *
FROM read_parquet(
    '{LOCAL_GOLD_LANDING}/2026-12-22/mart_city_air_quality.parquet'
)
""").fetchall()

print(rows)