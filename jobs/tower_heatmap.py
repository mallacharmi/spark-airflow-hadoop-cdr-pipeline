"""
tower_heatmap.py
================
Spark job: Calculate tower utilization heatmap.
For each (tower_id, hour_of_day) pair, count the number of calls.

Output schema: tower_id,hour_of_day,call_count
Output path  : /output/tower_utilization_heatmap/{run_id}/
"""

import sys
import os
import json
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ─── Bootstrap ──────────────────────────────────────────────────────────────

def get_args():
    if len(sys.argv) < 4:
        print("Usage: tower_heatmap.py <input_path> <output_path> <run_id>")
        sys.exit(1)
    return sys.argv[1], sys.argv[2], sys.argv[3]


def write_manifest(output_path, run_id, input_path, input_count, output_count, status="SUCCESS"):
    manifest = {
        "job_name": "tower_utilization_heatmap",
        "run_id": run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": input_count,
        "output_record_count": output_count,
        "status": status,
    }
    manifest_path = os.path.join(output_path, "_MANIFEST.json")
    os.makedirs(output_path, exist_ok=True)
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"[tower_heatmap] Manifest written to {manifest_path}")


def main():
    input_path, output_base, run_id = get_args()
    output_path = os.path.join(
       output_base,
       "tower_utilization_heatmap",
       run_id
    )
    spark = (
        SparkSession.builder
        .appName("TowerUtilizationHeatmap")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[tower_heatmap] Reading input from: {input_path}")

    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
    input_count = df.count()
    print(f"[tower_heatmap] Total input records: {input_count:,}")

    # Extract hour_of_day from ISO-8601 timestamp column
    heatmap = (
        df.withColumn(
            "hour_of_day",
            F.hour(F.to_timestamp("timestamp", "yyyy-MM-dd'T'HH:mm:ss")).cast("int")
        )
        .filter(F.col("tower_id").isNotNull())
        .groupBy("tower_id", "hour_of_day")
        .agg(F.count("*").alias("call_count"))
        .orderBy("tower_id", "hour_of_day")
    )

    output_count = heatmap.count()
    print(f"[tower_heatmap] Output records: {output_count}")

    os.makedirs(output_path, exist_ok=True)
    heatmap.coalesce(1).write.mode("overwrite").option("header", "false").csv(
        f"file://{output_path}"
    )

    print(f"[tower_heatmap] Output written to: {output_path}")
    write_manifest(output_path, run_id, input_path, input_count, output_count)

    spark.stop()


if __name__ == "__main__":
    main()
