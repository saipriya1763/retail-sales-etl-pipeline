#!/usr/bin/env bash
set -euo pipefail
BATCH_DATE="${1:-2026_12_15}"
mkdir -p logs
JOB_LOG="logs/shell_orchestrator_${BATCH_DATE}.log"
echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] INFO: Starting ETL for ${BATCH_DATE}" | tee -a "$JOB_LOG"
python3 src/etl_pipeline.py --batch-date "$BATCH_DATE" --max-retries 2 >> "$JOB_LOG" 2>&1
