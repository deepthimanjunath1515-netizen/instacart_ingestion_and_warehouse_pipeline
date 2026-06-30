from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from datetime import datetime
from pathlib import Path

import os
import shutil
import pandas as pd


SOURCE_DIR = "/opt/airflow/data"
LANDING_DIR = "/opt/airflow/landing_layer"

CHUNK_THRESHOLD_MB = 5
CHUNK_SIZE = 100000


@dag(
    dag_id="extract_ingestion_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["ingestion", "batch"],
)
def extract_ingestion_pipeline():

    @task
    def prepare_batch_directory():

        context = get_current_context()
        run_date = context["ds"]

        batch_dir = f"{LANDING_DIR}/run_date={run_date}"

        if os.path.exists(batch_dir):
            shutil.rmtree(batch_dir)

        os.makedirs(batch_dir, exist_ok=True)

        print(f"Created fresh batch directory: {batch_dir}")

        return batch_dir

    @task
    def discover_files():

        files = [
            str(Path(SOURCE_DIR) / f)
            for f in os.listdir(SOURCE_DIR)
            if f.endswith(".csv")
        ]

        print(f"Found {len(files)} files")

        return files

    @task
    def classify_files(files):

        chunked_files = []
        direct_files = []

        for file_path in files:

            size_mb = os.path.getsize(file_path) / (1024 * 1024)

            if size_mb > CHUNK_THRESHOLD_MB:
                chunked_files.append(file_path)
            else:
                direct_files.append(file_path)

        return {
            "chunked": chunked_files,
            "direct": direct_files,
        }

    @task
    def get_chunked_files(classified):
        return classified["chunked"]

    @task
    def get_direct_files(classified):
        return classified["direct"]

    @task(max_active_tis_per_dag=1)
    def chunk_file(file_path, batch_dir):

        file_name = Path(file_path).stem

        chunk_count = 0

        for idx, chunk in enumerate(
            pd.read_csv(
                file_path,
                chunksize=CHUNK_SIZE,
            )
        ):

            chunk_path = (
                f"{batch_dir}/"
                f"{file_name}_chunk_{idx}.csv"
            )

            chunk.to_csv(
                chunk_path,
                index=False,
            )

            chunk_count += 1

        print(
            f"Created {chunk_count} chunks "
            f"for {file_name}"
        )

        return chunk_count

    @task
    def ingest_direct(file_path, batch_dir):

        destination = (
            f"{batch_dir}/"
            f"{Path(file_path).name}"
        )

        shutil.copy2(
            file_path,
            destination,
        )

        return destination

    @task
    def landing_validation(batch_dir):

        files = [
            f
            for f in os.listdir(batch_dir)
            if f.endswith(".csv")
        ]

        if len(files) == 0:
            raise ValueError(
                "No files found in landing layer"
            )

        print(
            f"Landing validation successful. "
            f"Files found: {len(files)}"
        )

        total_size_mb = sum(
            os.path.getsize(
                os.path.join(batch_dir, f)
            )
            for f in files
        ) / (1024 * 1024)

        print(
            f"Total landing size: "
            f"{round(total_size_mb, 2)} MB"
        )

        return {
            "file_count": len(files),
            "size_mb": round(total_size_mb, 2),
        }

    batch_dir = prepare_batch_directory()

    files = discover_files()

    classified = classify_files(files)

    chunked_files = get_chunked_files(classified)

    direct_files = get_direct_files(classified)

    chunk_results = chunk_file.partial(
        batch_dir=batch_dir
    ).expand(
        file_path=chunked_files
    )

    direct_results = ingest_direct.partial(
        batch_dir=batch_dir
    ).expand(
        file_path=direct_files
    )

    validation = landing_validation(
        batch_dir
    )

    chunk_results >> validation
    direct_results >> validation


extract_ingestion_pipeline()