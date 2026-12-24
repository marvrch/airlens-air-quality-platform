from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from databricks.sql.client import Cursor

from databricks import sql
import os
from dotenv import load_dotenv
from pathlib import Path
import uuid
from datetime import datetime, timezone, timedelta
import pyarrow.parquet as pq
import shutil



load_dotenv()

# Databricks Config
DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST", "")
GOLD_DATABRICKS_HTTP_PATH = os.environ.get("GOLD_DATABRICKS_HTTP_PATH", "")
GOLD_DATABRICKS_ACCESS_TOKEN = os.environ.get("GOLD_DATABRICKS_ACCESS_TOKEN", "")

# Gold Layer Config
GOLD_LAYER_CATALOG_SCHEMA = "airlens.analytics"
LOCAL_GOLD_LANDING = Path(__file__).parent / "snapshots"


def list_mart_tables(cursor: Cursor) -> list[str]:
    """Return mart_* relation names from the configured Gold catalog and schema."""
    cursor.execute(f"SHOW TABLES FROM {GOLD_LAYER_CATALOG_SCHEMA} LIKE ?",
                parameters=['mart_*'])
    return [row.tableName for row in cursor.fetchall()]
    

def export_table_to_parquet(
    cursor: Cursor,
    table_name: str,
) -> tuple[str, Path, int]:
    """Write one Gold table to today's UTC snapshot in batches of 10,000 rows.

    Return the table name, Parquet path, and total rows written.
    An existing file for the same table and date is overwritten.
    """
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    file_path = LOCAL_GOLD_LANDING / day / f"{table_name}.parquet"
    file_path.parent.mkdir(parents=True, exist_ok=True)


    cursor.execute(f"SELECT * FROM {GOLD_LAYER_CATALOG_SCHEMA}.`{table_name}`")
    batch = cursor.fetchmany_arrow(10_000)

    total_rows = 0
    with pq.ParquetWriter(file_path, batch.schema) as writer:
        while batch.num_rows > 0:
            writer.write_table(batch)
            total_rows += batch.num_rows
            print(f"{table_name}: wrote {total_rows} rows")
            batch = cursor.fetchmany_arrow(10_000)

    return table_name, file_path, total_rows    


def fetch_gold_layer() -> None:
    """Export all Gold marts using one Databricks connection.

    Let connection, query, and file errors propagate so Airflow can fail
    and retry the task.
    """
    with sql.connect(server_hostname=DATABRICKS_HOST,
                    http_path=GOLD_DATABRICKS_HTTP_PATH,
                    access_token=GOLD_DATABRICKS_ACCESS_TOKEN) as connection:

        with connection.cursor() as cursor:
            table_names = list_mart_tables(cursor=cursor)

            for table_name in table_names:
                table_name, file_path, total_rows = export_table_to_parquet(cursor=cursor, table_name=table_name)

                rel = file_path.relative_to(Path(__file__).parent)

                print(f"Exporting gold layer {table_name} complete: {total_rows} rows downloaded to {rel}")


def delete_old_snapshots(keep_days: int = 14) -> None:
    """Remove snapshot folders older than the configured UTC retention window.

    Keep today and the previous keep_days - 1 dates. Ignore symlinks and
    folders whose names do not match YYYY-MM-DD.
    """
    if keep_days < 1:
        raise ValueError("keep_days must be at least 1")

    today = datetime.now(timezone.utc).date()
    cutoff = today - timedelta(days=keep_days - 1)

    for folder in LOCAL_GOLD_LANDING.glob("*"):
        if not folder.is_dir() or folder.is_symlink():
            continue

        try:
            snapshot_date = datetime.strptime(folder.name, "%Y-%m-%d").date()
        except ValueError:
            continue

        if folder.name != snapshot_date.isoformat():
            continue

        if snapshot_date < cutoff:
            shutil.rmtree(folder)
            print(f"Deleted old snapshot: {folder.name}")


if __name__ == "__main__":
    fetch_gold_layer()
    delete_old_snapshots(keep_days=14)

