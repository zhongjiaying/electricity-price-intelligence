#!/usr/bin/env bash
# A bounded three-node cluster for the retained April snapshot; not a scale benchmark.
set -euo pipefail
if [[ $# -lt 4 || $# -gt 5 ]]; then
  echo 'Usage: bash scripts/provision_trial_cluster.sh PROJECT REGION CLUSTER BUCKET [--execute]' >&2
  exit 2
fi
PROJECT_ID="$1"; REGION="$2"; CLUSTER_NAME="$3"; BUCKET_NAME="${4#gs://}"
COMMAND=(gcloud dataproc clusters create "$CLUSTER_NAME"
  --project "$PROJECT_ID" --region "$REGION" --image-version=2.3-debian12
  --master-machine-type=e2-standard-2 --worker-machine-type=e2-standard-2 --num-workers=2
  --master-boot-disk-size=100GB --worker-boot-disk-size=100GB
  --master-boot-disk-type=pd-standard --worker-boot-disk-type=pd-standard
  --no-address --subnet=default --bucket "$BUCKET_NAME" --temp-bucket "$BUCKET_NAME"
  --delete-max-age=90m --delete-max-idle=30m
  --labels=project=electricity-price,purpose=april-validation --async)
if [[ "${5:-}" == '--execute' ]]; then
  exec "${COMMAND[@]}"
elif [[ $# -eq 5 ]]; then
  echo 'Unknown option; use --execute only for the prepared configuration.' >&2
  exit 2
else
  echo 'Prepared only. Verify quotas, existing IAM, internal network access and estimated cost first.'
  echo 'This temporary cluster automatically deletes after 90 minutes or 30 idle minutes. Keep all outputs in GCS.'
  printf '%q ' "${COMMAND[@]}"
  printf '\n'
fi
