#!/bin/bash
# Preview by default. Code bundle must already be uploaded and checksum-verified.
set -euo pipefail
if [[ $# -lt 2 || $# -gt 3 ]]; then
 echo 'Usage: provision_live_vm.sh CODE_GCS_URI CODE_SHA256 [--execute]' >&2;exit 2
fi
PROJECT_ID=project-863ccb0d-0f9d-4556-819
SA=epi-live-runtime@project-863ccb0d-0f9d-4556-819.iam.gserviceaccount.com
COMMAND=(gcloud compute instances create epi-live-atlas-20261209
 --project="$PROJECT_ID" --zone=us-central1-a --machine-type=e2-standard-2
 --image-family=debian-12 --image-project=debian-cloud
 --boot-disk-size=30GB --boot-disk-type=pd-standard --no-boot-disk-auto-delete
 --service-account="$SA" --scopes=cloud-platform
 --metadata="enable-oslogin=TRUE,epi-code-uri=$1,epi-code-sha256=$2"
 --metadata-from-file="startup-script=$(dirname "$0")/bootstrap_live_vm.sh"
 --termination-time=2026-12-12T06:00:00Z --instance-termination-action=STOP
 --no-restart-on-failure --labels=project=electricity-price,purpose=live-atlas
 --format=json)
if [[ "${3:-}" == --execute ]]; then exec "${COMMAND[@]}";fi
printf '%q ' "${COMMAND[@]}";printf '\n'
