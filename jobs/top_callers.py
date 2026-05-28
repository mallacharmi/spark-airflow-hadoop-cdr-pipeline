"""
top_callers.py
==============

Spark job:
Identify Top 100 callers by total charge amount.

Output:
caller_id,total_spend

Output path:
output/top_callers_by_spend/{run_id}/
"""

import sys
import os
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ─────────────────────────────────────────────
# Parse CLI Arguments
# ─────────────────────────────────────────────

def get_args():

    if len(sys.argv) < 4:
        print("Usage: top_callers.py <input_path> <output_base> <run_id>")
        sys.exit(1)

    return sys.argv[1], sys.argv[2], sys.argv[3]


# ─────────────────────────────────────────────
# Write Manifest
# ─────────────────────────────────────────────

def write_manifest(
    output_path,
    run_id,
    input_path,
    input_count,
    output_count,
    status="SUCCESS"
):

    manifest = {
        "job_name": "top_callers_by_spend",
        "run_id": run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": input_count,
        "output_record_count": output_count,
        "status": status
    }

    manifest_path = os.path.join(output_path, "_MANIFEST.json")

    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)

    print(f"[top_callers] Manifest written: {manifest_path}")


# ─────────────────────────────────────────────
# Main Spark Job
# ─────────────────────────────────────────────

def main():

    input_path, output_base, run_id = get_args()

    # FINAL OUTPUT DIRECTORY
    output_path = os.path.join(
        output_base,
        "top_callers_by_spend",
        run_id
    )

    print(f"[top_callers] Output path: {output_path}")

    # Create Spark Session
    spark = (
        SparkSession.builder
        .appName("TopCallersBySpend")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # ─────────────────────────────────────────
    # Read Input CSV
    # ─────────────────────────────────────────

    print(f"[top_callers] Reading input from: {input_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )

    input_count = df.count()

    print(f"[top_callers] Input records: {input_count:,}")

    # ─────────────────────────────────────────
    # Aggregate Top Callers
    # ─────────────────────────────────────────

    top100 = (
        df.groupBy("caller_id")
        .agg(
            F.round(
                F.sum("charge_amount"),
                4
            ).alias("total_spend")
        )
        .orderBy(F.desc("total_spend"))
        .limit(100)
    )

    output_count = top100.count()

    print(f"[top_callers] Output records: {output_count}")

    # ─────────────────────────────────────────
    # Remove Old Output If Exists
    # ─────────────────────────────────────────

    if os.path.exists(output_path):
        import shutil
        shutil.rmtree(output_path)

    # ─────────────────────────────────────────
    # Write Output CSV
    # ─────────────────────────────────────────

    print("[top_callers] Writing CSV output...")

    (
        top100
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(output_path)
    )

    print(f"[top_callers] Output written to: {output_path}")

    # ─────────────────────────────────────────
    # Write Manifest
    # ─────────────────────────────────────────

    write_manifest(
        output_path=output_path,
        run_id=run_id,
        input_path=input_path,
        input_count=input_count,
        output_count=output_count,
        status="SUCCESS"
    )

    # Stop Spark
    spark.stop()

    print("[top_callers] Job completed successfully.")


# ─────────────────────────────────────────────

if __name__ == "__main__":
    main()