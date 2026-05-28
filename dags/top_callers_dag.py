"""
top_callers_dag.py
==================
Airflow DAG: top_callers_by_spend_dag
Submits the top_callers PySpark job via spark-submit.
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
    dag_id="top_callers_by_spend_dag",
    default_args=default_args,
    description="Identify top 100 callers by total spend",
    schedule_interval=None,          # Triggered manually via run_pipeline.sh
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdr", "top_callers"],
    params={"run_id": "manual"},
) as dag:

    submit_job = BashOperator(
        task_id="spark_submit_top_callers",
        bash_command="""
            RUN_ID="{{ params.run_id }}"
            INPUT_PATH="${INPUT_PATH:-/data/cdr_data.csv}"
            OUTPUT_BASE="${OUTPUT_BASE:-/output}/top_callers_by_spend"

            echo "[DAG] Starting top_callers job. run_id=${RUN_ID}"
            echo "[DAG] Input: ${INPUT_PATH}"
            echo "[DAG] Output: ${OUTPUT_BASE}/${RUN_ID}"

            spark-submit \
              --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
              --name "TopCallersBySpend_${RUN_ID}" \
              --conf "spark.sql.shuffle.partitions=8" \
              --conf "spark.executor.memory=1g" \
              --conf "spark.driver.memory=1g" \
              /opt/airflow/jobs/top_callers.py \
              "${INPUT_PATH}" \
              "${OUTPUT_BASE}" \
              "${RUN_ID}"

            echo "[DAG] top_callers job complete."
        """,
        env={
            "INPUT_PATH": "/data/cdr_data.csv",
            "OUTPUT_BASE": "/output",
            "SPARK_MASTER_URL": "spark://spark-master:7077",
        },
    )

    submit_job
