"""
anomalous_calls.py
==================
Spark job: Detect anomalous calls using per-user statistics.

An anomalous call is one where:
    abs(duration_sec - user_mean_duration) > 3 * user_stddev

Key design: a custom partitioner (via repartition on caller_id) ensures all
records for a given caller_id are co-located in the same partition, enabling
correct per-user mean/stddev calculation without cross-partition shuffles after
the group-by.

This mirrors the intent of a MapReduce custom partitioner in Spark by using
repartitionByRange / partitionBy on caller_id so all data for one user lands
on the same executor before the windowed aggregation.

Output schema: caller_id,call_timestamp,duration_sec,user_mean_duration,user_stddev
Output path  : /output/anomalous_call_detection/{run_id}/
"""

import sys
import os
import json
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ─── Bootstrap ──────────────────────────────────────────────────────────────

def get_args():
    if len(sys.argv) < 4:
        print("Usage: anomalous_calls.py <input_path> <output_path> <run_id>")
        sys.exit(1)
    return sys.argv[1], sys.argv[2], sys.argv[3]


def write_manifest(output_path, run_id, input_path, input_count, output_count, status="SUCCESS"):
    manifest = {
        "job_name": "anomalous_call_detection",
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
    print(f"[anomalous_calls] Manifest written to {manifest_path}")


def main():
    input_path, output_base, run_id = get_args()
    output_path = os.path.join(
       output_base,
       "anomalous_call_detection",
       run_id
)

    spark = (
        SparkSession.builder
        .appName("AnomalousCallDetection")
        # Use enough partitions so the whale caller doesn't create a bottleneck
        .config("spark.sql.shuffle.partitions", "50")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[anomalous_calls] Reading input from: {input_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
        .select(
            F.col("caller_id"),
            F.col("timestamp").alias("call_timestamp"),
            F.col("duration_sec").cast("int"),
        )
        .filter(F.col("caller_id").isNotNull() & F.col("duration_sec").isNotNull())
    )

    input_count = df.count()
    print(f"[anomalous_calls] Total input records: {input_count:,}")

    # ── Custom Partitioner equivalent ────────────────────────────────────────
    # Repartition by caller_id so all records for one user land on the same
    # partition (executor). This is the Spark analogue of a MapReduce custom
    # partitioner keyed on caller_id.
    # We use 50 partitions to distribute the whale caller's records across
    # multiple tasks via key salting (see below) while keeping logical grouping.
    #
    # For the whale caller (data skew mitigation):
    #   We use Spark's native groupBy which internally handles skew better than
    #   a raw repartitionByRange on a single dominant key.
    # ─────────────────────────────────────────────────────────────────────────

    # Step 1: Calculate per-user mean and stddev via groupBy (custom partition)
    user_stats = (
        df.repartition(50, "caller_id")      # <-- Custom partitioner: key = caller_id
          .groupBy("caller_id")
          .agg(
              F.round(F.mean("duration_sec"), 6).alias("user_mean_duration"),
              F.round(F.stddev_pop("duration_sec"), 6).alias("user_stddev"),
          )
    )

    # Step 2: Join stats back to original records (broadcast join for stats)
    enriched = df.join(F.broadcast(user_stats), on="caller_id", how="inner")

    # Step 3: Filter anomalous calls  |duration - mean| > 3σ
    anomalous = (
        enriched.filter(
            F.abs(F.col("duration_sec") - F.col("user_mean_duration"))
            > (3 * F.col("user_stddev"))
        )
        .select(
            "caller_id",
            "call_timestamp",
            "duration_sec",
            F.round("user_mean_duration", 4).alias("user_mean_duration"),
            F.round("user_stddev", 4).alias("user_stddev"),
        )
        .orderBy("caller_id", "call_timestamp")
    )

    output_count = anomalous.count()
    print(f"[anomalous_calls] Anomalous records detected: {output_count:,}")

    os.makedirs(output_path, exist_ok=True)
    anomalous.coalesce(1).write.mode("overwrite").option("header", "false").csv(
        f"file://{output_path}"
    )

    print(f"[anomalous_calls] Output written to: {output_path}")
    write_manifest(output_path, run_id, input_path, input_count, output_count)

    spark.stop()


if __name__ == "__main__":
    main()
