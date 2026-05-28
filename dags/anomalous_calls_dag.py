"""
anomalous_calls_dag.py
======================
Airflow DAG: anomalous_call_detection_dag
Submits the anomalous_calls PySpark job via spark-submit.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "cdr_pipeline",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="anomalous_call_detection_dag",
    default_args=default_args,
    description="Detect calls with duration > 3σ from per-user mean",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdr", "anomaly_detection"],
    params={"run_id": "manual"},
) as dag:

    submit_job = BashOperator(
        task_id="spark_submit_anomalous_calls",
        bash_command="""
            RUN_ID="{{ params.run_id }}"
            INPUT_PATH="${INPUT_PATH:-/data/cdr_data.csv}"
            OUTPUT_BASE="${OUTPUT_BASE:-/output}/anomalous_call_detection"

            echo "[DAG] Starting anomalous_calls job. run_id=${RUN_ID}"
            echo "[DAG] Input: ${INPUT_PATH}"
            echo "[DAG] Output: ${OUTPUT_BASE}/${RUN_ID}"

            spark-submit \
              --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
              --name "AnomalousCallDetection_${RUN_ID}" \
              --conf "spark.sql.shuffle.partitions=50" \
              --conf "spark.executor.memory=2g" \
              --conf "spark.driver.memory=1g" \
              /opt/airflow/jobs/anomalous_calls.py \
              "${INPUT_PATH}" \
              "${OUTPUT_BASE}" \
              "${RUN_ID}"

            echo "[DAG] anomalous_calls job complete."
        """,
        env={
            "INPUT_PATH": "/data/cdr_data.csv",
            "OUTPUT_BASE": "/output",
            "SPARK_MASTER_URL": "spark://spark-master:7077",
        },
    )

    submit_job
