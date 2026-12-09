#!/usr/bin/env bash
# Submit to an existing cluster. Preview unless --execute is supplied.
set -euo pipefail
if [[ $# -lt 8 || $# -gt 10 ]]; then
  echo 'Usage: submit_price_flow.sh history|live|resume PROJECT REGION CLUSTER JOB_ID INPUT_URI OUTPUT_URI CHECKPOINT_URI_OR_DASH [DURATION_SECONDS] [--execute]' >&2
  exit 2
fi
FLOW="$1"; PROJECT_ID="$2"; REGION="$3"; CLUSTER_NAME="$4"; JOB_ID="$5"
INPUT_URI="$6"; OUTPUT_URI="$7"; CHECKPOINT_URI="$8"; shift 8
DURATION=1200; EXECUTE=false
for ARG in "$@"; do
  if [[ "$ARG" == --execute ]]; then EXECUTE=true
  elif [[ "$ARG" =~ ^[0-9]+$ ]]; then DURATION="$ARG"
  else echo "Unknown argument: $ARG" >&2; exit 2; fi
done
cd "$(dirname "$0")/.."
FLOW_ARGS=(--input-root "$INPUT_URI" --output-root "$OUTPUT_URI")
case "$FLOW" in
  history)
    ENTRY=jobs/history_prices.py
    SQL_FILES=$(printf '%s,' sql/*.sql); SQL_FILES=${SQL_FILES%,}
    ;;
  live|resume)
    ENTRY=jobs/stream_prices.py
    [[ "$CHECKPOINT_URI" != - ]] || { echo 'Checkpoint required' >&2; exit 2; }
    FLOW_ARGS+=(--checkpoint "$CHECKPOINT_URI" --duration-seconds "$DURATION")
    if [[ "$FLOW" == resume ]]; then FLOW_ARGS+=(--available-now); fi
    ;;
  *) echo 'Choose history, live or resume' >&2; exit 2;;
esac
COMMAND=(gcloud dataproc jobs submit pyspark "$ENTRY"
  --py-files=jobs/batch_pipeline.py,jobs/price_common.py
  --id "$JOB_ID" --project "$PROJECT_ID" --region "$REGION" --cluster "$CLUSTER_NAME"
  --properties=spark.dynamicAllocation.enabled=false,spark.executor.instances=2,spark.executor.cores=2,spark.executor.memory=3g,spark.driver.memory=2g
  --async)
if [[ "$FLOW" == history ]]; then COMMAND+=(--files="$SQL_FILES"); fi
COMMAND+=(-- "${FLOW_ARGS[@]}")
printf '%q ' "${COMMAND[@]}"; printf '\n'
if "$EXECUTE"; then exec "${COMMAND[@]}"; fi
