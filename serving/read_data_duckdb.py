import duckdb
from pathlib import Path
from datetime import datetime
from typing import Any
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOCAL_GOLD_LANDING = Path(__file__).parent / "snapshots"


def get_latest_snapshot_path() -> Path | None:
    """Return the newest nonempty folder named YYYY-MM-DD.

    Ignore invalid folder names and return None when no snapshot exists.
    """
    latest_snapshot_path: Path | None = None

    for snapshot_path in LOCAL_GOLD_LANDING.glob("*"):
        if not snapshot_path.is_dir() or not any(snapshot_path.iterdir()):
            continue

        try:
            snapshot_date = datetime.strptime(snapshot_path.name, "%Y-%m-%d").date()
        except ValueError:
            continue

        if snapshot_path.name != snapshot_date.isoformat():
            continue

        if latest_snapshot_path is None or snapshot_path.name > latest_snapshot_path.name:
            latest_snapshot_path = snapshot_path

    return latest_snapshot_path


def read_data(latest_snapshot_path: Path, file_name: str) -> pd.DataFrame:
    """Read one snapshot Parquet file into a pandas DataFrame through DuckDB.

    File and query errors propagate to the caller.
    """
    return duckdb.execute(f"""
        SELECT *
        FROM read_parquet(
            '{latest_snapshot_path}/{file_name}'
        )
        """).fetchdf()


if __name__ == "__main__":
    pass
