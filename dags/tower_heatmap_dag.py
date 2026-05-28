"""
tower_heatmap_dag.py
====================
Airflow DAG: tower_utilization_heatmap_dag
Submits the tower_heatmap PySpark job via spark-submit.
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
    dag_id="tower_utilization_heatmap_dag",
    default_args=default_args,
    description="Calculate tower utilization heatmap (calls per tower per hour)",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["cdr", "tower_heatmap"],
    params={"run_id": "manual"},
) as dag:

    submit_job = BashOperator(
        task_id="spark_submit_tower_heatmap",
        bash_command="""
            RUN_ID="{{ params.run_id }}"
            INPUT_PATH="${INPUT_PATH:-/data/cdr_data.csv}"
            OUTPUT_BASE="${OUTPUT_BASE:-/output}/tower_utilization_heatmap"

            echo "[DAG] Starting tower_heatmap job. run_id=${RUN_ID}"
            echo "[DAG] Input: ${INPUT_PATH}"
            echo "[DAG] Output: ${OUTPUT_BASE}/${RUN_ID}"

            spark-submit \
              --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" \
              --name "TowerUtilizationHeatmap_${RUN_ID}" \
              --conf "spark.sql.shuffle.partitions=8" \
              --conf "spark.executor.memory=1g" \
              --conf "spark.driver.memory=1g" \
              /opt/airflow/jobs/tower_heatmap.py \
              "${INPUT_PATH}" \
              "${OUTPUT_BASE}" \
              "${RUN_ID}"

            echo "[DAG] tower_heatmap job complete."
        """,
        env={
            "INPUT_PATH": "/data/cdr_data.csv",
            "OUTPUT_BASE": "/output",
            "SPARK_MASTER_URL": "spark://spark-master:7077",
        },
    )

    submit_job
