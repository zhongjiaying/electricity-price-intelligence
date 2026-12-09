#!/usr/bin/env bash
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ $# -ne 2 ]]; then
  echo 'Usage: JAVA_HOME=... PYTHON_BIN=... bash scripts/run_local.sh INPUT_ROOT NEW_OUTPUT_ROOT' >&2
  exit 2
fi
: "${JAVA_HOME:?Set JAVA_HOME to an installed Java 17 or 21 home}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYSPARK_PYTHON="$PYTHON_BIN"
exec "$PYTHON_BIN" "$REPO_ROOT/jobs/batch_pipeline.py" \
  --config "$REPO_ROOT/config/april_2025.json" \
  --input-root "$1" --output-root "$2" --master 'local[2]' --check-reference
