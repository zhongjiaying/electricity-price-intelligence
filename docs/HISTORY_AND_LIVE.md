# Historical and live price flows

The confirmed scope is calendar 2025 in America/Los_Angeles, six aggregate
locations (three hubs and three DLAPs), and a live demonstration of those same
locations. A full year is 105,120 five-minute intervals per location: 630,720
price observations, each containing five source components. This is not a
full-market dataset and does not exceed a laptop's capacity. The project's
streaming criterion is supported by actual Spark Structured Streaming.

## Architecture and responsibilities

```text
CAISO OASIS PRC_INTVL_LMP, RTM
  | Cloud Run collector: bounded historical windows / five-minute live polling
  v
GCS Bronze: immutable official ZIPs + normalized observations + acquisition manifests
  | Dataproc Spark: explicit types, quality checks, deduplication, revision handling
  +--> historical Silver: complete year, canonical price per node/interval
  |      --> Gold: five SQL analyses and validated Parquet outputs
  +--> live Silver: committed microbatches with event-time deduplication
         --> Gold: negative/high-price alerts and complete interval snapshots
GCS checkpoint: file offsets, deduplication state, query identity and batch IDs
```

This guide covers bounded Cloud Run/Dataproc jobs. The continuous VM-based stream is documented in LIVE_ATLAS.md. The completed project uses three course tools: Spark for transformation/streaming, DuckDB for independent SQL verification, and MongoDB Atlas for application reads. The original April CAISO/EIA batch remains available; the annual extension does not claim a full-year EIA join.

## Data contract and recovery

- Canonical key: `(node_id, market_run_id, interval_start_utc)`.
- Bronze observations contain all five prices, UTC interval boundaries,
  acquisition time and a SHA-256 event ID over the key and price values.
- Exact repeated values have the same event ID; a revised price has a new ID.
  Historical analysis selects the latest observed version. Live Silver retains
  accepted revisions; downstream current-state queries must select the latest
  version across committed batches, rather than sum every revision.
- Historical requests are seven days each (53 windows). A manifest is written
  only after its raw ZIP and event file exist. Restarting the collector skips
  completed windows. Use a new Bronze root for an intentional refreshed snapshot.
- Validation rejects incomplete components, conflicting duplicate components,
  nonfinite prices, wrong nodes/market, non-five-minute intervals, and component
  mismatch above $0.0005/MWh. Negative and extreme prices are retained.
- Live polls retrieve the last two hours every five minutes. Spark watches
  arriving GCS files every 30 seconds. This is file-based microbatch streaming;
  it is not Pub/Sub or a Kafka connector. CAISO publication delay still applies.
- The two-hour event-time watermark bounds deduplication state. Revisions older
  than the watermark can be omitted from the live sink; Bronze retains them for
  batch reconciliation. This is not a guarantee of capturing every late correction.
- A live batch is readable only after `batches/batch-N/_COMMITTED.json` exists.
  Consumers must enumerate committed batches; blindly globbing Parquet can read
  a partial failed write. A retry replaces only its uncommitted batch.
- A checkpoint contract rejects a different source/sink/schema. Run one consumer
  per checkpoint. Reuse both checkpoint and sink to resume; use new paths together
  for a new independent stream. Do not delete checkpoints during a live run.
- Gold live alerts and snapshots are observation history, not a mutable latest
  dashboard. Snapshots require all six nodes in the same microbatch; partial
  correction batches do not produce misleading six-node spreads.

## Local validation

Use the existing Python/Java Spark environment. The collector requires
`collector/requirements.txt` only when writing to GCS. Local acquisition and
tests use the standard library plus PySpark.

```bash
python3 -m unittest discover -s tests -p test_ingestion_stream.py -v
python3 collector/main.py --mode live --root /tmp/epi-bronze-live --polls 2
```

Tests exercise an interrupted upload followed by recovery, missing components,
nonfinite values, revision IDs, a real streaming checkpoint restart with
overlapping data and a correction, batch commit idempotence, and all five SQLs.
`--available-now` drains a backlog and must not be presented as live evidence.

## Cloud execution

Use Cloud Shell with the authorized project, existing bucket and compute service
account. Do not commit credentials or grant public bucket access. The initial
deployment used one vCPU per collector; historical timeout 3,600 seconds,
live timeout 1,800 seconds, one task and zero automatic execution retries.
There is no HTTP service or public endpoint.

```bash
PROJECT_ID=YOUR_PROJECT
REGION=us-central1
BUCKET_NAME=YOUR_EXISTING_BUCKET
SERVICE_ACCOUNT=YOUR_EXISTING_COMPUTE_SERVICE_ACCOUNT
BRONZE="gs://$BUCKET_NAME/electricity-price/bronze"
gcloud run jobs deploy epi-history-2025 --source=collector \
  --project="$PROJECT_ID" --region="$REGION" --service-account="$SERVICE_ACCOUNT" \
  --cpu=1 --memory=1Gi --task-timeout=3600s --max-retries=0 --tasks=1 \
  --set-env-vars="MODE=history,BRONZE_ROOT=$BRONZE/history-2025"
# Set COLLECTOR_IMAGE to the immutable image digest from that successful build.
gcloud run jobs deploy epi-live-prices --image="$COLLECTOR_IMAGE" \
  --project="$PROJECT_ID" --region="$REGION" --service-account="$SERVICE_ACCOUNT" \
  --cpu=1 --memory=512Mi --task-timeout=1800s --max-retries=0 --tasks=1 \
  --set-env-vars="MODE=live,POLLS=4,BRONZE_ROOT=$BRONZE/live"
gcloud run jobs execute epi-history-2025 --project="$PROJECT_ID" --region="$REGION" --async
```

Wait for historical collection to succeed before running history Spark. The
existing trial-cluster script prepares a private three-VM cluster with two
workers; check its bounded lifetime against both jobs' expected duration. The
December 8 demonstration used a two-hour maximum lifetime and 30-minute idle
deletion. Estimated compute budget for this small bounded demonstration is a
few US dollars, not a billing guarantee; no billing upgrade is needed. Storage,
build and image retention can continue to incur small charges after jobs stop.

Start the live collector only when the Spark cluster is ready; wait until at
least one event object exists, then submit the stream. Examples below preview
the exact command; append `--execute` to submit.

```bash
gcloud run jobs execute epi-live-prices --project="$PROJECT_ID" --region="$REGION" --async
bash scripts/submit_price_flow.sh live "$PROJECT_ID" "$REGION" "$CLUSTER_NAME" \
  UNIQUE_LIVE_JOB "$BRONZE/live/events" \
  "gs://$BUCKET_NAME/electricity-price/stream/live-v1" \
  "gs://$BUCKET_NAME/electricity-price/checkpoints/live-v1" 1050
bash scripts/submit_price_flow.sh history "$PROJECT_ID" "$REGION" "$CLUSTER_NAME" \
  UNIQUE_HISTORY_JOB "$BRONZE/history-2025/events" \
  "gs://$BUCKET_NAME/electricity-price/runs/UNIQUE_HISTORY_RUN" -
```

For a checkpoint recovery check, wait for the live job to finish, then use the
same command with mode `resume`, a new job ID, and the same input/output/checkpoint.
Never run two jobs against the same checkpoint simultaneously. Future recorded
demos should start the collector and `live` mode again; `resume` alone is only a
backlog/recovery check. The four-poll demo stops automatically, not a 24/7 service.

## Verify and present results

1. Check Cloud Run execution success and all 53 historical manifests. Their
   adjacent bounds must cover the entire year without gaps or overlaps.
2. Require Dataproc `DONE` plus historical `reports/validation.json` with every
   check passing, 630,720 canonical observations and 105,120 per location.
3. Open the five persisted Gold tables: monthly risk, hourly negative prices,
   spatial divergence, contiguous spike episodes, and NP15 minus SP15 components.
4. For live evidence, retain source poll timestamps, advancing event times,
   committed batches, session progress and stateful duplicate counts. A single
   first batch is insufficient proof of continuously arriving data.
5. Preserve job descriptions and validation reports in GCS and small evidence
   JSONs in the repo. Keep raw prices and cloud credentials outside Git.
