#!/usr/bin/env bash
# =============================================================================
# run_pipeline.sh
# ===============
# Query Transformation Layer: translates a logical query name into triggering
# the correct Airflow DAG, which submits the corresponding PySpark batch job.
#
# Usage:
#   ./run_pipeline.sh <logical_query_name>
#
# Supported logical query names:
#   top_callers      → top_callers_by_spend_dag
#   tower_heatmap    → tower_utilization_heatmap_dag
#   anomalous_calls  → anomalous_call_detection_dag
#   revenue_recon    → revenue_reconciliation_dag
#
# Example:
#   ./run_pipeline.sh top_callers
#   ./run_pipeline.sh anomalous_calls
# =============================================================================

set -euo pipefail

# ─── Configuration ────────────────────────────────────────────────────────────
AIRFLOW_CONTAINER="${AIRFLOW_CONTAINER:-airflow}"
AIRFLOW_USERNAME="${AIRFLOW_USERNAME:-admin}"
AIRFLOW_PASSWORD="${AIRFLOW_PASSWORD:-admin}"
AIRFLOW_URL="${AIRFLOW_URL:-http://localhost:8080}"

# ─── Validate argument ────────────────────────────────────────────────────────
if [[ $# -lt 1 ]]; then
  echo "ERROR: No query name provided."
  echo ""
  echo "Usage: $0 <logical_query_name>"
  echo ""
  echo "Supported queries:"
  echo "  top_callers      → top_callers_by_spend_dag"
  echo "  tower_heatmap    → tower_utilization_heatmap_dag"
  echo "  anomalous_calls  → anomalous_call_detection_dag"
  echo "  revenue_recon    → revenue_reconciliation_dag"
  exit 1
fi

QUERY_NAME="$1"

# ─── Query → DAG mapping ──────────────────────────────────────────────────────
case "${QUERY_NAME}" in
  top_callers)
    DAG_ID="top_callers_by_spend_dag"
    ;;
  tower_heatmap)
    DAG_ID="tower_utilization_heatmap_dag"
    ;;
  anomalous_calls)
    DAG_ID="anomalous_call_detection_dag"
    ;;
  revenue_recon)
    DAG_ID="revenue_reconciliation_dag"
    ;;
  *)
    echo "ERROR: Unknown query name '${QUERY_NAME}'"
    echo ""
    echo "Supported queries: top_callers | tower_heatmap | anomalous_calls | revenue_recon"
    exit 1
    ;;
esac

# ─── Generate run_id ──────────────────────────────────────────────────────────
RUN_ID=$(date -u +"%Y%m%d_%H%M%S")

echo "============================================================"
echo "  CDR Pipeline — Query Transformation Layer"
echo "============================================================"
echo "  Logical Query : ${QUERY_NAME}"
echo "  Airflow DAG   : ${DAG_ID}"
echo "  Run ID        : ${RUN_ID}"
echo "============================================================"

# ─── Trigger the DAG via Airflow CLI inside the container ─────────────────────
echo ""
echo "[run_pipeline] Triggering DAG: ${DAG_ID} with run_id=${RUN_ID}"

docker exec "${AIRFLOW_CONTAINER}" airflow dags trigger \
  -r "${RUN_ID}" \
  --conf "{\"run_id\":\"${RUN_ID}\"}" \
  "${DAG_ID}"

echo ""
echo "[run_pipeline] DAG triggered successfully!"
echo "[run_pipeline] Monitor at: ${AIRFLOW_URL}/dags/${DAG_ID}/grid"
echo ""

# ─── Poll for DAG run completion ──────────────────────────────────────────────
echo "[run_pipeline] Waiting for DAG run to complete..."
MAX_WAIT=600   # seconds
POLL_INTERVAL=15
elapsed=0
STATUS=""

while [[ ${elapsed} -lt ${MAX_WAIT} ]]; do
  STATUS=$(
    docker exec "${AIRFLOW_CONTAINER}" airflow dags list-runs \
      -d "${DAG_ID}" \
      --output json 2>/dev/null \
    | python3 -c "
import sys, json
runs = json.load(sys.stdin)
matching = [r for r in runs if r.get('run_id') == '${RUN_ID}']
if matching:
    print(matching[0].get('state', 'unknown'))
else:
    print('not_found')
" 2>/dev/null || echo "unknown"
  )

  echo "[run_pipeline] [${elapsed}s] DAG run status: ${STATUS}"

  if [[ "${STATUS}" == "success" ]]; then
    echo ""
    echo "[run_pipeline] ✅ DAG run completed successfully!"
    break
  elif [[ "${STATUS}" == "failed" ]]; then
    echo ""
    echo "[run_pipeline] ❌ DAG run FAILED. Check Airflow UI for details."
    exit 1
  fi

  sleep "${POLL_INTERVAL}"
  elapsed=$((elapsed + POLL_INTERVAL))
done

if [[ "${STATUS}" != "success" ]]; then
  echo "[run_pipeline] ⚠️  Timed out waiting for DAG completion after ${MAX_WAIT}s."
  echo "[run_pipeline] Check Airflow UI: ${AIRFLOW_URL}/dags/${DAG_ID}/grid"
  exit 2
fi

# ─── Show output location ─────────────────────────────────────────────────────
case "${QUERY_NAME}" in
  top_callers)      OUTPUT_DIR="/output/top_callers_by_spend/${RUN_ID}" ;;
  tower_heatmap)    OUTPUT_DIR="/output/tower_utilization_heatmap/${RUN_ID}" ;;
  anomalous_calls)  OUTPUT_DIR="/output/anomalous_call_detection/${RUN_ID}" ;;
  revenue_recon)    OUTPUT_DIR="/output/revenue_reconciliation/${RUN_ID}" ;;
esac

echo ""
echo "============================================================"
echo "  Pipeline Complete"
echo "  Output: ${OUTPUT_DIR}"
echo "  Manifest: ${OUTPUT_DIR}/_MANIFEST.json"
echo "============================================================"
