FROM apache/airflow:3.4.1-python3.13

USER airflow

# Pin Airflow itself so pip cannot replace the version supplied by the image.
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "apache-airflow-providers-standard" \
    "databricks-sdk>=0.179.0" \
    "databricks-sql-connector[pyarrow]>=4.11.0" \
    "dbt>=2,<3" \
    "python-dotenv>=1.0" \
    "requests>=2.34.2"
    