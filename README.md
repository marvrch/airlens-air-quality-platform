# AirLens

AirLens is a scheduled data pipeline for air quality, weather, and monitoring-station data across 20 cities. Python collects three public APIs, Databricks and dbt build the analytical tables, and Airflow coordinates the refresh through to Parquet exports. DuckDB queries those exports for a Streamlit dashboard. Source-specific AQI scales and pollutant units stay explicit throughout the pipeline so users can compare readings on the same scale.

## Architecture

```mermaid
flowchart TB
    subgraph APIS["External API providers"]
        direction LR
        OW("OpenWeather")
        WQ("WAQI")
        OA("OpenAQ")
    end

    subgraph DOCKER["Docker container | Apache Airflow standalone"]
        direction TB
        AF("Scheduler + task execution")
        ING("Python ingestion + upload")
        DBT("dbt CLI")
        EX("Gold exporter")

        AF -.-> ING
        AF -.-> DBT
        AF -.-> EX
    end

    RAW[("Host: resources/landing")]

    subgraph CLOUD["Databricks workspace"]
        direction TB
        VOL[("Unity Catalog Volume")]
        BR("Bronze | Auto Loader")
        SI("Silver | Harmonized tables")
        GO("Gold | dbt marts")

        VOL --> BR --> SI --> GO
    end

    PQ[("Host: serving/snapshots")]

    subgraph SERVING["Host application"]
        direction LR
        DU("DuckDB")
        ST("Streamlit dashboard")
        DU -->|"DataFrames"| ST
    end

    APIS --> ING
    ING -->|"Bind mount"| RAW
    RAW -->|"Upload JSON"| VOL
    AF -.->|"Run notebook job"| BR
    DBT -.->|"Execute SQL + tests"| GO
    GO -->|"SQL Connector + Arrow"| EX
    EX -->|"Bind mount: write Parquet"| PQ
    PQ -->|"read_parquet"| DU

    classDef api fill:#182b44,stroke:#5594cb,color:#e6edf3
    classDef runtime fill:#153d48,stroke:#56d4dd,color:#e6edf3
    classDef storage fill:#1b2230,stroke:#8b949e,color:#e6edf3
    classDef bronze fill:#3a271b,stroke:#c99765,color:#f2d4b5
    classDef silver fill:#25303c,stroke:#9ba9ba,color:#e6edf3
    classDef gold fill:#3f3217,stroke:#d4b04c,color:#f6e3a3
    classDef app fill:#382955,stroke:#bc8cff,color:#e6edf3

    class OW,WQ,OA api
    class AF,ING,DBT,EX runtime
    class RAW,VOL,PQ storage
    class BR bronze
    class SI silver
    class GO gold
    class DU,ST app

    style APIS fill:#161b22,stroke:#484f58,color:#e6edf3,rx:14px,ry:14px
    style DOCKER fill:#102b3f,stroke:#58a6ff,stroke-width:2px,color:#e6edf3,rx:14px,ry:14px
    style CLOUD fill:#302719,stroke:#d29922,color:#e6edf3,rx:14px,ry:14px
    style SERVING fill:#251b38,stroke:#bc8cff,color:#e6edf3,rx:14px,ry:14px

    linkStyle default stroke:#8b949e,stroke-width:1.5px
```

Solid arrows show data movement; dashed arrows show task control or remote SQL execution. The Docker boundary contains Airflow, Python ingestion, the dbt CLI, and the Gold exporter. Databricks executes the lakehouse processing remotely, while DuckDB and Streamlit run on the host. Bind mounts share the landing JSON and exported Parquet folders between the container and host.

## Data pipeline

### 1. Collect observations from three APIs

| Source | Data used in AirLens |
| --- | --- |
| OpenWeather | Air pollution concentrations, its 1–5 AQI, and weather observations |
| WAQI | Station AQI on the US EPA scale, station name, and measurement time |
| OpenAQ | Monitoring-station identifiers, providers, coordinates, and time zones |

The three sources serve different purposes. WAQI pollutant sub-indices remain separate from mass concentrations, and the OpenAQ locations endpoint contributes station metadata.

### 2. Land raw JSON and upload to Unity Catalog

The [ingestion script](resources/airlens_ingest_local.py) fetches the APIs from the local machine or Airflow worker. It applies request timeouts and exponential backoff for transient failures.

Each JSON envelope includes `run_id`, `source`, `city`, `fetched_at_utc`, and the API payload. Files follow a source/date layout under `resources/landing/`.

During a DAG run, ingestion returns the newly created file paths through XCom. The upload task sends those files to `/Volumes/airlens/core/landing`, keeping API collection separate from lakehouse processing.

### 3. Process Bronze and Silver in Databricks

The [Bronze notebook](notebooks/airlens_bronze.ipynb) uses Auto Loader to ingest new JSON files into source-specific Delta tables. Its checkpoints track processed files, and `availableNow=True` lets each scheduled ingestion finish after consuming the available input.

The [Silver notebook](notebooks/airlens_silver.ipynb) extracts air quality readings, weather observations, and station metadata into `airlens.core`. It normalizes timestamps and filters unsuccessful WAQI responses.

Air quality rows retain `source` and `aqi_scale`. WAQI concentration columns stay null because its pollutant sub-indices do not represent µg/m³.

### 4. Build and test Gold models with dbt

The local dbt CLI builds staging views and Gold marts in `airlens.analytics`, with transformations executing in Databricks.

| Gold model | Grain and purpose |
| --- | --- |
| `mart_city_air_quality` | City, source, AQI scale, and hour; air quality enriched with weather and city attributes |
| `mart_city_daily` | City, source, AQI scale, and date; averages of available hourly records |
| `mart_stations` | Query city and station ID; latest station metadata |
| `mart_station_coverage` | Query city; distinct station and provider counts |

The daily model uses an incremental merge and reprocesses the newest loaded date. Station deduplication uses the latest fetch timestamp for each query-city/station pair.

The project includes uniqueness, null, and accepted-value tests, plus SQL checks for source/scale consistency and the configured PM2.5 range.

![dbt model lineage](images/dbt-lineage.png)

### 5. Export Gold tables to Parquet

The [Gold exporter](serving/export_gold.py) discovers `mart_*` relations in `airlens.analytics` and queries them through a Databricks SQL warehouse.

It fetches Arrow batches of 10,000 rows and writes one Parquet file per mart under `serving/snapshots/YYYY-MM-DD/`. Another export on the same UTC date replaces that day's files. After a successful export, cleanup retains today and the preceding 13 UTC dates.

This retention applies to export folders; historical records remain in Databricks.

### 6. Query the snapshots with DuckDB

The [serving module](serving/read_data_duckdb.py) selects the latest dated snapshot folder and queries its Parquet files with DuckDB's `read_parquet`.

DuckDB returns DataFrames for the dashboard. The serving layer consumes the Gold results, keeping the transformation rules in dbt and avoiding warehouse queries during dashboard interactions.

## Orchestration

The [Airflow DAG](airflow/dags/airlens_dag.py) runs five tasks in order:

| Task | Responsibility |
| --- | --- |
| `ingest_apis` | Fetch source responses and return new landing paths |
| `upload_to_volume` | Upload those paths to the Unity Catalog Volume |
| `run_bronze_silver` | Trigger the Databricks job and wait for a successful result |
| `run_dbt_build` | Build the dbt project and execute its tests |
| `export_gold` | Publish Parquet extracts and remove expired snapshot folders |

![Airflow task graph](images/airflow-dags.png)

The schedule is **02:00 UTC**. Tasks use retries with exponential backoff and execution timeouts. One active DAG run prevents overlapping pipeline runs, and a failed dbt build blocks the export task.

The included Docker Compose configuration runs Airflow standalone for local use. Scheduled execution requires the host and Docker engine to remain running.

The [Dockerfile](airflow/Dockerfile) packages the task dependencies, including the Databricks SDK, SQL Connector with Arrow, API clients, and dbt CLI. [Docker Compose](airflow/docker-compose.yml) loads configuration from `.env`, bind-mounts project code and data, mounts dbt profiles as read-only, and persists Airflow state in the `airflow_data` named volume.


## Dashboard

The Streamlit app provides a map with AQI-scale selection and hover details, pollutant trends, city comparisons, daily PM2.5 patterns, station coverage, and threshold-based alerts.

Run from the project root:

```bash
uv run python -m streamlit run app/streamlit_app.py
```

The app reads the latest available export. Clear Streamlit's cache or restart the app after replacing files within the same date folder.

![AirLens dashboard overview](images/streamlit-dashboard-1.png)

<details>
<summary>More dashboard views</summary>

![AirLens dashboard view 2](images/streamlit-dashboard-2.png)

![AirLens dashboard view 3](images/streamlit-dashboard-3.png)

</details>

## Engineering value

- **Comparable measurements:** explicit source scales and concentration units prevent misleading comparisons between providers.
- **Traceable input:** raw envelopes retain collection metadata so parsing changes can be checked against the responses that originally arrived.
- **One transformation layer:** Databricks and dbt prepare the analytical results; DuckDB serves their exports without maintaining a second set of transformation rules.
- **Coordinated refresh:** the DAG connects ingestion, notebook processing, tested models, and export, with task logs showing where a run stopped.
- **Containerized orchestration:** a custom Docker image supplies workflow dependencies; Compose manages environment configuration, shared project folders, and persistent Airflow state.

The data consists of periodic observations. Hourly buckets do not imply hourly collection, daily means may cover fewer than 24 hours, and PM2.5 categories describe the available concentrations rather than a regulatory 24-hour AQI. OpenAQ coverage reflects the configured searches of up to five locations within 25 km of each city.

## Running the project

<details>
<summary>Setup and commands</summary>

Use Python 3.13+, `uv`, a Databricks workspace and SQL warehouse, and credentials for the three APIs. The Airflow deployment also needs Docker; on Windows, enable WSL integration.

Create `.env` in the project root:

| Purpose | Variables |
| --- | --- |
| Source APIs | `OPENWEATHER_KEY`, `WAQI_TOKEN`, `OPENAQ_KEY` |
| Workspace | `DATABRICKS_HOST` |
| Scheduled upload and processing | `DATABRICKS_INGEST_LOCAL_TOKEN`, `DATABRICKS_JOB_ID` |
| Gold export | `GOLD_DATABRICKS_HTTP_PATH`, `GOLD_DATABRICKS_ACCESS_TOKEN` |

Keep credentials out of Git. Configure the `airlens` profile in `~/.dbt/profiles.yml` with catalog `airlens` and schema `analytics`.

Create the landing Volume, import the notebooks, and configure a Databricks job with Bronze followed by Silver. Save its ID in `DATABRICKS_JOB_ID`.

Start a manual run from the project root:

```bash
uv sync
uv run python resources/airlens_ingest_local.py
```

Run Bronze and Silver in Databricks, then build and export:

```bash
cd dbt/airlens
uv run dbt deps
uv run dbt build
cd ../..
uv run python serving/export_gold.py
```

Start the scheduled pipeline from the project root:

```bash
cd airflow
docker compose up --build -d
docker compose exec airflow airflow dags unpause airlens_daily_pipeline
```

Airflow is available at `http://localhost:8081`. Bind mounts let the container use the project's ingestion, dbt, and export files.

</details>

## Technology stack

| Area | Tools |
| --- | --- |
| API collection | Python, Requests, python-dotenv |
| Lakehouse | Databricks Community Edition, Apache Spark, Delta Lake, Unity Catalog |
| Transformation and tests | dbt, SQL |
| Orchestration | Apache Airflow, Databricks SDK, Docker Compose |
| Gold export | Databricks SQL Connector, PyArrow, Parquet |
| Local serving | DuckDB, pandas |
| Dashboard | Streamlit, Pydeck, Altair |
| Development | uv, Git, GitHub, WSL |

Based on the [Data Vidhya AirLens project](https://github.com/darshilparmar/DataVidhya-Data-Engineering-Course-Resources), adapted to use local dbt execution and serve exported Gold marts through DuckDB.


