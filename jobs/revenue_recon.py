"""
revenue_recon.py
================
Spark job: Revenue reconciliation — sum all charge_amount values.

Output schema: single floating-point number (total_revenue)
Output path  : /output/revenue_reconciliation/{run_id}/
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
        print("Usage: revenue_recon.py <input_path> <output_path> <run_id>")
        sys.exit(1)
    return sys.argv[1], sys.argv[2], sys.argv[3]


def write_manifest(output_path, run_id, input_path, input_count, output_count, status="SUCCESS"):
    manifest = {
        "job_name": "revenue_reconciliation",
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
    print(f"[revenue_recon] Manifest written to {manifest_path}")


def main():
    input_path, output_base, run_id = get_args()
    output_path = os.path.join(
       output_base,
       "revenue_reconciliation",
       run_id
)

    spark = (
        SparkSession.builder
        .appName("RevenueReconciliation")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[revenue_recon] Reading input from: {input_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )

    input_count = df.count()
    print(f"[revenue_recon] Total input records: {input_count:,}")

    # Sum all charge_amount values
    total_revenue = (
        df.filter(F.col("charge_amount").isNotNull())
          .agg(F.round(F.sum("charge_amount"), 4).alias("total_revenue"))
          .collect()[0]["total_revenue"]
    )

    print(f"[revenue_recon] Total revenue: {total_revenue}")

    os.makedirs(output_path, exist_ok=True)

    # Write single file with one value
    result_file = os.path.join(output_path, "total_revenue.txt")
    with open(result_file, "w") as f:
        f.write(str(total_revenue) + "\n")

    print(f"[revenue_recon] Output written to: {result_file}")
    write_manifest(output_path, run_id, input_path, input_count, 1)

    spark.stop()


if __name__ == "__main__":
    main()
