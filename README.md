# CDR Batch Analytics Pipeline

A production-style distributed batch analytics pipeline for processing **Call Detail Records (CDRs)** at scale. Built on Apache Spark, Hadoop HDFS, and Apache Airflow, fully containerized with Docker Compose.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Prerequisites](#prerequisites)
4. [Quick Start](#quick-start)
5. [Running the Pipeline](#running-the-pipeline)
6. [Job Descriptions](#job-descriptions)
7. [Design Decisions](#design-decisions)
8. [Verification](#verification)
9. [Troubleshooting](#troubleshooting)

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────┐
│                        Docker Network                             │
│                                                                  │
│  ┌──────────────┐    ┌─────────────────────────────────────┐    │
│  │ Data         │    │  HDFS Cluster                       │    │
│  │ Generator    │    │  ┌─────────────┐ ┌───────────────┐  │    │
│  │ (Python)     │    │  │  Namenode   │ │   Datanode    │  │    │
│  │              │    │  │  :9870      │ │               │  │    │
│  └──────┬───────┘    │  └─────────────┘ └───────────────┘  │    │
│         │ /data      └─────────────────────────────────────┘    │
│         ▼ (shared volume)                                        │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │  Apache Airflow :8080                                    │   │
│  │  ┌────────────────────┐  ┌────────────────────────────┐  │   │
│  │  │  top_callers_dag   │  │  tower_heatmap_dag         │  │   │
│  │  │  anomalous_calls   │  │  revenue_reconciliation    │  │   │
│  │  └─────────┬──────────┘  └────────────┬───────────────┘  │   │
│  └────────────┼────────────────────────────────────────────┘   │
│               │ spark-submit                                     │
│               ▼                                                   │
│  ┌───────────────────────────────────┐                          │
│  │  Spark Cluster                    │                          │
│  │  ┌─────────────┐ ┌─────────────┐ │                          │
│  │  │ spark-master│ │spark-worker │ │                          │
│  │  │ :7077 :8090 │ │             │ │                          │
│  │  └─────────────┘ └─────────────┘ │                          │
│  └───────────────────────────────────┘                          │
│                                                                  │
│  Output: /output/{job_name}/{run_id}/                            │
└──────────────────────────────────────────────────────────────────┘
```

### Service Startup Order

```
postgres (healthy)
    └── airflow-init (completes)
            └── airflow-webserver (healthy) ← run_pipeline.sh triggers DAGs
            └── airflow-scheduler

namenode (healthy)
    └── datanode
    └── spark-master (healthy)
            └── spark-worker

data-generator (healthy)  → /data/cdr_data.csv ready
    └── airflow-webserver
```

---

## Project Structure

```
cdr-pipeline/
├── docker-compose.yml          # All services, health checks, dependencies
├── Dockerfile                  # Spark/app image
├── Dockerfile.generator        # Data generator image
├── .env.example                # Environment variable template
├── run_pipeline.sh             # Query transformation + DAG trigger script
│
├── data/
│   ├── generate_records.sh     # Shell wrapper (entry point)
│   └── generate_records.py     # Python CDR generator (2M+ records)
│
├── jobs/                       # PySpark batch jobs
│   ├── top_callers.py          # Top 100 callers by total spend
│   ├── tower_heatmap.py        # Tower utilization heatmap
│   ├── anomalous_calls.py      # Per-user anomaly detection (> 3σ)
│   └── revenue_recon.py        # Revenue reconciliation (total sum)
│
├── dags/                       # Airflow DAGs (auto-discovered)
│   ├── top_callers_dag.py
│   ├── tower_heatmap_dag.py
│   ├── anomalous_calls_dag.py
│   └── revenue_recon_dag.py
│
└── output/                     # Created automatically by pipeline
    ├── top_callers_by_spend/
    ├── tower_utilization_heatmap/
    ├── anomalous_call_detection/
    └── revenue_reconciliation/
```

---

## Prerequisites

| Tool | Version |
|------|---------|
| Docker | ≥ 24.0 |
| Docker Compose | ≥ 2.20 |
| Available RAM | ≥ 8 GB recommended |
| Available Disk | ≥ 10 GB |

---

## Quick Start

### 1. Clone and configure

```bash
git clone <your-repo-url>
cd cdr-pipeline
cp .env.example .env
```

### 2. Launch all services

```bash
docker-compose up --build
```

This single command:
- Generates 2,100,000 CDR records (including a whale caller with 12% of records)
- Starts HDFS (namenode + datanode)
- Starts Spark cluster (master + worker)
- Initializes and starts Airflow (webserver + scheduler)

Wait until all containers report **healthy** status (~3-5 minutes).

### 3. Verify services are up

```bash
docker-compose ps
# All containers should show "healthy"
```

| Service | URL |
|---------|-----|
| Airflow UI | http://localhost:8080 (admin/admin) |
| Spark Master UI | http://localhost:8090 |
| HDFS Namenode UI | http://localhost:9870 |

---

## Running the Pipeline

Use `run_pipeline.sh` to trigger any analytical job:

```bash
# Syntax
./run_pipeline.sh <logical_query_name>
```

### Logical Query → DAG Mapping

| Logical Query | Airflow DAG | Output Directory |
|--------------|-------------|-----------------|
| `top_callers` | `top_callers_by_spend_dag` | `/output/top_callers_by_spend/{run_id}/` |
| `tower_heatmap` | `tower_utilization_heatmap_dag` | `/output/tower_utilization_heatmap/{run_id}/` |
| `anomalous_calls` | `anomalous_call_detection_dag` | `/output/anomalous_call_detection/{run_id}/` |
| `revenue_recon` | `revenue_reconciliation_dag` | `/output/revenue_reconciliation/{run_id}/` |

### Example Commands

```bash
# Run top callers analysis
./run_pipeline.sh top_callers
# → Triggers top_callers_by_spend_dag
# → Output: /output/top_callers_by_spend/20240101_120000/

# Run tower heatmap
./run_pipeline.sh tower_heatmap
# → Triggers tower_utilization_heatmap_dag
# → Output: /output/tower_utilization_heatmap/20240101_120005/

# Detect anomalous calls
./run_pipeline.sh anomalous_calls
# → Triggers anomalous_call_detection_dag
# → Output: /output/anomalous_call_detection/20240101_120010/

# Revenue reconciliation
./run_pipeline.sh revenue_recon
# → Triggers revenue_reconciliation_dag
# → Output: /output/revenue_reconciliation/20240101_120015/
```

Each run generates a unique `run_id` (format: `YYYYMMDD_HHMMSS`) and produces a `_MANIFEST.json` in the output directory.

---

## Job Descriptions

### 1. Top Callers by Spend (`top_callers.py`)

**Logic:** Groups all CDR records by `caller_id`, sums `charge_amount`, returns top 100 sorted descending.

**Output:** `caller_id,total_spend` — 100 lines, sorted by total_spend desc.

```
USER_0001234,45823.1200
USER_0002341,43102.9800
...
```

### 2. Tower Utilization Heatmap (`tower_heatmap.py`)

**Logic:** Extracts `hour_of_day` from ISO-8601 timestamp, groups by `(tower_id, hour_of_day)`, counts calls.

**Output:** `tower_id,hour_of_day,call_count`

```
TOWER_0001,0,5234
TOWER_0001,1,4891
...
TOWER_0200,23,6102
```

### 3. Anomalous Call Detection (`anomalous_calls.py`)

**Logic:** For each user, computes mean and standard deviation of `duration_sec`. Flags calls where `|duration - mean| > 3 * stddev`.

**Custom Partitioner:** Uses `df.repartition(50, "caller_id")` to ensure all records for a given `caller_id` are co-located in the same Spark partition before the aggregation step — the Spark equivalent of a MapReduce custom partitioner keyed on `caller_id`.

**Output:** `caller_id,call_timestamp,duration_sec,user_mean_duration,user_stddev`

```
USER_0001234,2024-03-15T14:23:11,8923,183.2341,145.6782
```

### 4. Revenue Reconciliation (`revenue_recon.py`)

**Logic:** Sums all `charge_amount` values across the entire dataset.

**Output:** Single floating-point value in `total_revenue.txt`

```
47829341.8234
```

---

## Design Decisions

### Custom Partitioner for Anomaly Detection

The anomalous call detection job requires per-user statistics (mean and stddev). The critical constraint is that **all records for a given `caller_id` must be processed together**.

In MapReduce, this is achieved via a custom partitioner that overrides the default hash partitioner to route all records with the same `caller_id` to the same reducer.

In Spark, we achieve the equivalent with:

```python
df.repartition(50, "caller_id")  # Custom partitioner: key = caller_id
  .groupBy("caller_id")
  .agg(mean("duration_sec"), stddev_pop("duration_sec"))
```

`repartition("caller_id")` uses a hash partitioner on `caller_id`, guaranteeing same-key co-location — exactly what a MapReduce custom partitioner does.

### Data Skew Mitigation

The dataset includes a "whale caller" with 12% of all records (~252,000 rows). This creates a data skew problem where naive partitioning sends all whale records to one reducer/partition.

Our mitigation strategy:
- Use **50 partitions** (instead of the default 200 or few) for the anomaly job, distributing load
- Spark's `groupBy` + aggregation uses **partial aggregation** (combiner-like) before the shuffle, reducing data movement
- The `repartition(50, "caller_id")` combined with Spark's internal hash ensures the whale's records are processed efficiently within one partition while other partitions handle many regular users

### Why PySpark over MapReduce

We use PySpark (Spark's Python API) instead of raw Hadoop MapReduce because:
1. **In-memory computation** — 10-100x faster than disk-based MapReduce
2. **DataFrame API** — SQL-like operations reduce boilerplate significantly
3. **Built-in optimizations** — Catalyst optimizer, Tungsten execution engine
4. **Same semantics** — repartition by key = custom partitioner; groupBy = reduce phase

### Airflow as Orchestration Layer

Each `run_pipeline.sh` call triggers an Airflow DAG rather than directly calling `spark-submit`. This provides:
- **Retry logic** — automatic retries on failure
- **Monitoring** — web UI for job status and logs
- **Audit trail** — full run history with timestamps
- **Parameterization** — `run_id` passed as DAG conf for output path isolation

---

## Manifest File

Every job produces a `_MANIFEST.json`:

```json
{
  "job_name": "top_callers_by_spend",
  "run_id": "20240101_120000",
  "execution_timestamp_utc": "2024-01-01T12:00:45.123456+00:00",
  "input_path": "/data/cdr_data.csv",
  "output_path": "/output/top_callers_by_spend/20240101_120000",
  "input_record_count": 2100000,
  "output_record_count": 100,
  "status": "SUCCESS"
}
```

---

## Verification

### Verify data generation
```bash
docker exec data-generator wc -l /data/cdr_data.csv
# Expect: 2,100,001 (header + 2.1M records)

docker exec data-generator grep -c "WHALE_USER_0001" /data/cdr_data.csv
# Expect: ~252,000 (≥10% of 2.1M)
```

### Verify top_callers output
```bash
# Count lines in output
ls output/top_callers_by_spend/
# cd into the run_id directory
cat output/top_callers_by_spend/<run_id>/part-*.csv | wc -l
# Expect: 100
```

### Verify tower_heatmap hours
```bash
cat output/tower_utilization_heatmap/<run_id>/part-*.csv | \
  awk -F',' '{print $2}' | sort -nu
# Expect: 0..23 only
```

### Verify anomaly condition
```bash
# Pick any line and verify: |duration - mean| > 3 * stddev
cat output/anomalous_call_detection/<run_id>/part-*.csv | head -1
# caller_id,timestamp,duration,mean,stddev
# Manually check: abs(duration - mean) > 3 * stddev
```

### Verify manifest
```bash
cat output/top_callers_by_spend/<run_id>/_MANIFEST.json | python3 -m json.tool
```

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| Airflow webserver not healthy | Wait 3-4 min for `airflow-init` to complete DB migration |
| Spark job fails with OOM | Increase `SPARK_WORKER_MEMORY` in `.env` to `4G` |
| Data generator slow | Normal — generating 2M rows takes ~2-3 min |
| `docker exec` fails on `airflow` | Container name is `airflow`; check with `docker ps` |
| Port 8080 conflict | Change Airflow port mapping in `docker-compose.yml` |
| Spark UI port conflict | Spark master UI is on `8090`, not `8080` |

## Screenshots

### Airflow DAG Dashboard

* DAG execution status and pipeline orchestration

### Spark Master UI

* Spark cluster overview and worker nodes

### Output Artifacts

* Generated CSV outputs
* `_SUCCESS`
* `_MANIFEST.json`

### Hadoop NameNode UI

* HDFS cluster monitoring

---

## Author

**Malla Charmi**
BTech — Aditya University
Domain: Data Engineering / Distributed Systems

