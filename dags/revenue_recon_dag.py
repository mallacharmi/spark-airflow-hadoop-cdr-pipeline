"""
revenue_recon_dag.py
====================
Airflow DAG: revenue_reconciliation_dag
Submits the revenue_recon PySpark job via spark-submit.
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
    dag_id="revenue_reconciliation_dag",
    default_args=default_args,
    description="Sum all charge_amount values for revenue reconciliation",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdr", "revenue"],
    params={"run_id": "manual"},
) as dag:

    submit_job = BashOperator(
        task_id="spark_submit_revenue_recon",
        bash_command="""
            RUN_ID="{{ params.run_id }}"
            INPUT_PATH="${INPUT_PATH:-/data/cdr_data.csv}"
            OUTPUT_BASE="${OUTPUT_BASE:-/output}/revenue_reconciliation"

            echo "[DAG] Starting revenue_recon job. run_id=${RUN_ID}"
            echo "[DAG] Input: ${INPUT_PATH}"
            echo "[DAG] Output: ${OUTPUT_BASE}/${RUN_ID}"

            spark-submit \
              --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
              --name "RevenueReconciliation_${RUN_ID}" \
              --conf "spark.sql.shuffle.partitions=8" \
              --conf "spark.executor.memory=1g" \
              --conf "spark.driver.memory=1g" \
              /opt/airflow/jobs/revenue_recon.py \
              "${INPUT_PATH}" \
              "${OUTPUT_BASE}" \
              "${RUN_ID}"

            echo "[DAG] revenue_recon job complete."
        """,
        env={
            "INPUT_PATH": "/data/cdr_data.csv",
            "OUTPUT_BASE": "/output",
            "SPARK_MASTER_URL": "spark://spark-master:7077",
        },
    )

    submit_job
