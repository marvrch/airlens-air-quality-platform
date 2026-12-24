# AirLens

Air quality, weather, and monitoring-station data for 20 cities, collected from OpenWeather, WAQI, and OpenAQ.

I built AirLens to work through the steps between collecting API responses and publishing a dashboard: preserving raw data, reconciling different AQI scales, building tested analytical models, and scheduling the refresh.

![AirLens dashboard](diagrams/streamlit-dashboard-1.png)

[Dashboard view 2](diagrams/streamlit-dashboard-2.png) · [Dashboard view 3](diagrams/streamlit-dashboard-3.png)

## Data flow

Python fetchers collect API responses and save JSON envelopes with a run ID, source, city, and fetch timestamp. Airflow uploads the new files from each ingestion attempt to a Unity Catalog Volume.

Databricks Auto Loader ingests the files into Bronze Delta tables. The Silver notebook extracts readings, normalizes timestamps, and separates weather observations from station metadata. Local dbt builds the Gold models in `airlens.analytics`.

After dbt completes, the exporter queries the Gold marts through a Databricks SQL warehouse and writes Parquet snapshots. DuckDB reads these files for Streamlit, so dashboard interactions do not send queries to Databricks.

| Layer | Location |
| --- | --- |
| Raw API responses | `resources/landing/` and `/Volumes/airlens/core/landing` |
| Bronze and Silver | `airlens.core` |
| dbt staging views and Gold marts | `airlens.analytics` |
| Dashboard extracts | `serving/snapshots/YYYY-MM-DD/` |

### Keeping the measurements comparable

OpenWeather supplies pollutant concentrations in µg/m³ and an AQI on a 1–5 scale. WAQI supplies a station AQI on the US EPA scale; its pollutant sub-indices are not mass concentrations. The OpenAQ locations endpoint supplies station metadata.

The models retain `source` and `aqi_scale`, and the dashboard compares one scale at a time. WAQI concentration fields remain null. PM2.5 categories describe the available observations; they do not establish a regulatory 24-hour AQI.

## Gold models

![dbt model lineage](diagrams/dbt-lineage.png)

| Model | Purpose |
| --- | --- |
| `mart_city_air_quality` | Hourly city/source summaries with pollutant concentrations, weather, and city coordinates |
| `mart_city_daily` | Daily averages of available hourly records, maintained with an incremental merge |
| `mart_stations` | Latest station metadata per query city and station ID |
| `mart_station_coverage` | Distinct station and provider counts per query city |

The dbt project includes key uniqueness, null, and accepted-value tests, plus SQL checks for source/scale consistency and a configured PM2.5 range. The daily merge uses a city/source/date key and reprocesses the newest loaded date.

An hourly bucket can contain a single observation. Daily averages reflect the hours collected, and OpenAQ coverage reflects the configured search of up to five locations within 25 km of each city.

## Daily orchestration

![Airflow DAG](diagrams/airflow-dags.png)

The `airlens_daily_pipeline` DAG runs ingestion, Volume upload, the Databricks Bronze/Silver job, `dbt build`, and Gold export in sequence. It waits for the Databricks job to succeed before starting dbt.

The schedule is **02:00 UTC / 10:00 WITA**. Tasks have retries and execution timeouts, with one active DAG run at a time. Airflow runs in a local Docker container using standalone mode; scheduled execution depends on the host and Docker staying running.

Gold exports use Arrow batches of 10,000 rows. The cleanup step retains snapshots from today and the previous 13 UTC dates after a successful export. This retention applies to local export folders, not Databricks history.

## Run locally

Use Python 3.13+, `uv`, a Databricks workspace and SQL warehouse, and API credentials for the three providers. Docker Desktop with WSL integration is needed for the Airflow setup on Windows.

Create `.env` in the project root with the variables used by the scripts:

| Purpose | Variables |
| --- | --- |
| API ingestion | `OPENWEATHER_KEY`, `WAQI_TOKEN`, `OPENAQ_KEY` |
| Workspace | `DATABRICKS_HOST` |
| Scheduled upload and notebook job | `DATABRICKS_INGEST_LOCAL_TOKEN`, `DATABRICKS_JOB_ID` |
| Gold export | `GOLD_DATABRICKS_HTTP_PATH`, `GOLD_DATABRICKS_ACCESS_TOKEN` |

Keep credentials out of version control. Configure the `airlens` profile in `~/.dbt/profiles.yml` to use catalog `airlens` and schema `analytics`.

Create the landing Volume and import the notebooks from `notebooks/`. Configure a Databricks job to run Bronze before Silver, then put its ID in `DATABRICKS_JOB_ID`.

For a manual first run, start from the project root:

```bash
uv sync
uv run python resources/airlens_ingest_local.py
```

Run the Bronze notebook and then the Silver notebook in Databricks. Build and export the results:

```bash
cd dbt/airlens
uv run dbt deps
uv run dbt build
cd ../..
uv run python serving/export_gold.py
uv run python -m streamlit run app/streamlit_app.py
```

For scheduled runs:

```bash
cd airflow
docker compose up --build -d
docker compose exec airflow airflow dags unpause airlens_daily_pipeline
```

Open Airflow at `http://localhost:8081`. The dashboard reads the latest available snapshot; clear Streamlit's cache or restart it after replacing an export within the same date folder.

## Acknowledgment

Based on the AirLens project from [Data Vidhya](https://github.com/darshilparmar/DataVidhya-Data-Engineering-Course-Resources). This version uses local dbt execution and exports the Gold marts to Parquet for DuckDB serving, keeping the transformation logic in the lakehouse.