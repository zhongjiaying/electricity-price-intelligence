#!/usr/bin/env bash
# Submit to an EXISTING cluster. This script never creates/bills a new cluster.
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -lt 5 || $# -gt 6 ]]; then
  echo 'Usage: bash scripts/submit_dataproc.sh PROJECT REGION CLUSTER INPUT_GCS NEW_OUTPUT_GCS [--execute]' >&2
  exit 2
fi
PROJECT_ID="$1"; REGION="$2"; CLUSTER_NAME="$3"; INPUT_ROOT="$4"; OUTPUT_ROOT="$5"
[[ "$INPUT_ROOT" == gs://* && "$OUTPUT_ROOT" == gs://* ]] || { echo 'Cloud input/output must use gs://' >&2; exit 2; }
COMMAND=(gcloud dataproc jobs submit pyspark "$REPO_ROOT/jobs/batch_pipeline.py"
  --project "$PROJECT_ID" --region "$REGION" --cluster "$CLUSTER_NAME"
  --files "$REPO_ROOT/config/april_2025.json"
  -- --config april_2025.json --input-root "$INPUT_ROOT" --output-root "$OUTPUT_ROOT" --check-reference)
if [[ "${6:-}" == '--execute' ]]; then
  exec "${COMMAND[@]}"
elif [[ $# -eq 6 ]]; then
  echo 'Unknown option; use --execute only when ready to run the existing cluster.' >&2; exit 2
else
  printf 'Prepared command (not executed):\n'
  printf '%q ' "${COMMAND[@]}"
  printf '\n'
fi
