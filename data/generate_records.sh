#!/usr/bin/env bash
# =============================================================================
# generate_records.sh
# Wrapper that invokes the Python CDR data generator.
# Output: /data/cdr_data.csv (shared Docker volume)
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_FILE="/data/cdr_data.csv"

echo "[generate_records.sh] Starting CDR data generation..."

# Run Python generator
python3 "${SCRIPT_DIR}/generate_records.py"

# Verify output
if [[ ! -f "${OUTPUT_FILE}" ]]; then
  echo "[generate_records.sh] ERROR: Output file not found at ${OUTPUT_FILE}"
  exit 1
fi

LINE_COUNT=$(wc -l < "${OUTPUT_FILE}")
echo "[generate_records.sh] Line count (incl. header): ${LINE_COUNT}"

if [[ "${LINE_COUNT}" -lt 2000001 ]]; then
  echo "[generate_records.sh] ERROR: Expected at least 2,000,001 lines (header + 2M records), got ${LINE_COUNT}"
  exit 1
fi

echo "[generate_records.sh] Data generation complete. File ready at ${OUTPUT_FILE}"
