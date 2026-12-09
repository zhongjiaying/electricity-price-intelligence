#!/usr/bin/env bash
# Preview only. No resources are created by this script.
set -euo pipefail
if [[ $# -ne 4 ]]; then
  echo 'Usage: prepare_notebook_cluster.sh PROJECT REGION NEW_CLUSTER EXISTING_BUCKET' >&2
  exit 2
fi
PROJECT_ID="$1"; REGION="$2"; CLUSTER_NAME="$3"; BUCKET_NAME="${4#gs://}"
COMMAND=(gcloud dataproc clusters create "$CLUSTER_NAME"
  --project "$PROJECT_ID" --region "$REGION" --image-version=2.3-debian12
  --optional-components=JUPYTER --enable-component-gateway
  --master-machine-type=e2-standard-4 --worker-machine-type=e2-standard-2 --num-workers=2
  --master-boot-disk-size=100GB --worker-boot-disk-size=100GB
  --master-boot-disk-type=pd-standard --worker-boot-disk-type=pd-standard
  --no-address --subnet=default --bucket "$BUCKET_NAME" --temp-bucket "$BUCKET_NAME"
  --properties="dataproc:jupyter.notebook.gcs.dir=gs://$BUCKET_NAME/electricity-price/notebooks"
  --delete-max-age=90m --delete-max-idle=30m
  --labels=project=electricity-price,purpose=notebook-eda --async)
echo 'Preview only: private three-VM Spark cluster; maximum lifetime 90 minutes.'
echo 'Idle deletion may end a notebook session with no active Spark jobs; export before leaving it idle.'
printf '%q ' "${COMMAND[@]}"
printf '\n'
