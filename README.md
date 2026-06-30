# Instacart ETL Pipeline

This repository contains a local Airflow-based ETL pipeline for Instacart data. The project includes ingestion, landing, silver, and gold layers, plus Spark-based transformation logic for building warehouse datasets.

## Project Structure

- `airflow/`
  - `docker-compose.yaml` - Airflow stack definition with PostgreSQL, Redis, API server, scheduler, worker, and triggerer.
  - `dags/` - Airflow DAGs for ingestion and warehouse processing.
  - `config/` - Airflow config files.
  - `plugins/` - Custom Airflow plugins.
- `data/` - Raw Instacart CSV files used by the ingestion DAG.
- `landing_layer/` - Landing zone for batch data files produced by the ingestion pipeline.
- `silver/` - Silver-level Parquet datasets produced by the warehouse pipeline.
- `gold/` - Gold-level dimension and fact datasets.
- `warehouse/` - Spark transformation script and additional warehouse-related files.

## Key DAGs

### `extract_ingestion_pipeline`

Defined in `airflow/dags/instacart_ingestion_dag.py`.

- Reads raw CSV files from `data/` inside the Airflow container.
- Creates a landing batch directory under `landing_layer/run_date=YYYY-MM-DD`.
- Copies small files directly.
- Splits large files into chunked CSVs using a 5 MB threshold.
- Validates the landing directory contents.

### `instacart_warehouse_pipeline`

Defined in `airflow/dags/warehouse_dag.py`.

- Finds the latest batch in `landing_layer/`.
- Builds silver Parquet tables from landing CSVs using Spark.
- Validates silver tables.
- Builds gold dimension tables and fact tables from silver data.
- Validates gold tables and surrogate keys.

## Requirements

- Docker and Docker Compose
- Python only if you want to run files locally, but Airflow runs inside containers
- Dataset files present in `data/`

## Setup

1. Open a terminal in the repository root.
2. Change into the Airflow folder:
   ```powershell
   cd airflow
   ```
3. Create a `.env` file if needed. The compose file supports:
   - `FERNET_KEY`
   - `AIRFLOW__API_AUTH__JWT_SECRET`
   - `_PIP_ADDITIONAL_REQUIREMENTS`
   - `AIRFLOW_PROJ_DIR`

   Example `.env` values:
   ```env
   FERNET_KEY=YOUR_FERNET_KEY
   AIRFLOW__API_AUTH__JWT_SECRET=airflow_jwt_secret
   ```
4. Start the stack:
   ```powershell
   docker compose up --build
   ```

## Accessing Airflow

- Airflow web UI: `http://localhost:8080`
- Default credentials (if using standard Airflow defaults):
  - Username: `airflow`
  - Password: `airflow`

## Running the Pipelines

1. Ensure the raw CSV files are present in `data/`.
2. In Airflow UI, trigger the `extract_ingestion_pipeline` DAG to perform landing ingestion.
3. After landing data is available, trigger the `instacart_warehouse_pipeline` DAG to build silver/gold data.

## Data Layers

- `data/`: raw source CSV files.
- `landing_layer/`: ingested batch files organized by `run_date=YYYY-MM-DD`.
- `silver/`: cleaned and normalized Parquet tables.
- `gold/`: denormalized dimension and fact tables.

## Notes

- This setup is intended for local development and experimentation, not production.
- The Airflow Docker Compose setup builds images from the local `airflow/` directory.
- The warehouse DAG uses Spark inside Airflow tasks and writes Parquet output under `gold/` and `silver/`.
