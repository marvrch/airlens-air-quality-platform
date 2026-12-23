import duckdb
from pathlib import Path
from datetime import datetime
from typing import Any
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOCAL_GOLD_LANDING = Path(__file__).parent / "snapshots"


def get_latest_snapshot_path() -> Path:
    latest_snapshot_path = Path()

    for snapshot_path in LOCAL_GOLD_LANDING.glob("*"):
        # Check if it's a folder and it contains files
        if snapshot_path.is_dir() and any(snapshot_path.iterdir()) and snapshot_path.name == str(datetime.strptime(snapshot_path.name, "%Y-%m-%d").date()):
            latest_snapshot_path = max(latest_snapshot_path, snapshot_path, key= lambda path: path.name)

    return latest_snapshot_path


def read_data(latest_snapshot_path, file_name) -> pd.DataFrame:
    return duckdb.execute(f"""
        SELECT *
        FROM read_parquet(
            '{latest_snapshot_path}/{file_name}'
        )
        """).fetchdf()

if __name__ == "__main__":
    pass
