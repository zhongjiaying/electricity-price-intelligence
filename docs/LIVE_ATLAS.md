# Continuous CAISO → Spark → Atlas

Verified live operation on December 8, 2026 CT. Two read-only reconciliation
snapshots at 2026-12-09T05:47:09.443728+00:00 and 2026-12-09T05:51:56.036555+00:00 passed.
The latest interval advanced from 2026-12-09T05:40:00+00:00
to 2026-12-09T05:45:00+00:00. All six latest price documents
match committed Spark output exactly, including provenance and payload hashes.
All 78 historical risks and 117 historical episodes match their initial hashes.
There were 0 active live high-price events in this observed window; this
is not evidence of an observed nonzero event insertion.

Current evidence: `validation/evidence.json`, receipt `live_atlas_verification_20261208`; complete
restored cloud reports are under `reports/live-atlas-20261208-02/`. The original
deployment preparation record retains its earlier pending state as history.

## Flow and scope

Every 300 seconds the official CAISO collector requests the preceding two hours
for the six existing hub/DLAP aggregates. Raw ZIPs and acquisition manifests go
to GCS Bronze. A continuous Spark Structured Streaming query reads newly arrived
event files, validates component reconciliation, deduplicates observations, and
commits Silver and Gold microbatches. Only committed batches reach Atlas:

`CAISO OASIS → GCS Bronze → Spark Structured Streaming → GCS Silver/Gold → Atlas`

The streaming demonstration uses Spark 3.5.3 `local[2]` on a cloud VM. It is
single-machine cloud stream processing, not a distributed streaming cluster or
an all-market-node dataset. The previously verified annual distributed Spark
analysis remains separate. Spark starts before the first collector request.

- `latest_prices`: atomic updates ordered by interval start, observation time,
  and event ID; older intervals cannot replace a newer price.
- `spike_events`: live `LMP >= $200/MWh` events have
  `event_type=live_high_price_interval`, `dataset_id=live-atlas-v1`, and five-minute
  duration. A later downward correction retracts the existing event without
  deleting it. These are not the historical contiguous spike episodes.
- `risk_summaries`: the verified 78 historical documents remain unchanged.

## Recovery and evidence

`jobs/stream_prices.py` invokes the Atlas callback even when a retried batch has
already committed to GCS. `jobs/atlas_live.py` reads that immutable committed
batch, performs idempotent MongoDB writes, verifies content hashes/read-back,
then creates `_ATLAS_COMMITTED.json`. A crash after MongoDB writes but before the
receipt safely repeats the writes. There is no cross-database transaction:
delivery is at least once and collection visibility is not atomic across both
collections. The receipt means both writes passed verification.

GCS checkpoint, sink, and source are paired under `live-atlas-v1`. Do not launch
competing publishers. An OS lock plus generation-checked GCS lease prevents
concurrent service owners; an expired lease permits recovery after a crash.
systemd restarts failures after 60 seconds. Each session and batch has evidence;
`stream/live-atlas-v1/control/status.json` reports current health and event time.
Judge freshness from event time and last successful receipt, not VM RUNNING alone.

The two-hour polling window and watermark do not recover an outage longer than
two hours or arbitrary old source corrections automatically. Use a separate
backfill dataset/checkpoint for those cases. CAISO publication delays may make
the latest available interval older than wall-clock time. The inherited content-ID
deduplication also suppresses a correction that returns to an already-seen exact
price payload within the state-retention window; a backfill is needed to resolve
such reversions. This stream is an educational monitoring service. No high-price event is
invented when the live observation window has none.

## Deployment and deadline

- Project: `project-863ccb0d-0f9d-4556-819`; zone: `us-central1-a`.
- VM: `epi-live-atlas-20261209`, `e2-standard-2`, Debian 12, 30 GB standard disk.
- Runtime identity: `epi-live-runtime`, with object access to the project bucket
  and access to only the named Atlas secret. No service-account key file.
- Runtime secret: `epi-atlas-live-uri`, read in memory from Secret Manager.
  The existing database user is restricted to the project database.
- Approved stop: **2026-12-12 00:00 America/Chicago = 06:00 UTC**.
  Runtime checks, a systemd timer, and Compute Engine `terminationTime` enforce
  the deadline. Compute Engine action is STOP, not deletion. The secret is
  configured to expire then. GCS/Atlas data and the boot disk are retained.
- Compute estimate at preparation: about $1.61/day plus disk/IP/network/storage,
  conservatively $6–8 through the deadline. A stopped VM no longer accrues CPU/RAM
  charges; the retained disk and stored data can still incur small charges.
- Atlas only offers temporary rules of 6 hours, 1 day, or 1 week in this UI. A
  user-confirmed `/32` rule allows `136.71.163.157` and expires December 16 at
  05:36:46 UTC, after the compute deadline. Remove it after the final demonstration or
  let its documented expiration apply. Never substitute `0.0.0.0/0`.

Deployment scripts are `bootstrap_live_vm.sh`, `provision_live_vm.sh`, and
`store_atlas_secret.py`. The provision script previews by default; `--execute`
creates the VM with a pre-uploaded release URI and SHA-256. Bootstrap validates
the release checksum and each manifest member. The runtime release contains the
official Hadoop 3 GCS connector 2.2.33, SHA-256
`cd47e5ef4d18a97576e0421b74812b87b2cb0d580c59bbc7113f5f526d46e48b`.
The small source upload and final runtime release have distinct checksums.

The user runs `python3 scripts/store_atlas_secret.py` in Cloud Shell to enter the
existing Atlas password privately. It is saved directly as a managed secret
version, never as a source/config file or shell argument. Do not publish the URI,
password, token, or raw driver credential errors in logs, evidence, or Git.

## Verification and demo

All 24 local regression tests passed; the seven new runtime tests also passed
on the deployed cloud VM with Spark 3.5.3 (27.597 seconds after the repair). Tests cover source
corrections, threshold boundaries, an actual Spark
callback failure followed by checkpoint recovery, lease contention/stale-owner
rejection, and the deadline guard. Synthetic test values are never published to
the production collections. Cloud verification separately confirmed fresh arrivals after query startup,
advancing event times, exact full-document Atlas/Spark equality, and preservation
of historical data. `scripts/verify_live_atlas.py` reads only verified committed
batches, independently selects revisions using DuckDB, and compares against
Atlas without writing any production documents. It uses the managed secret in
memory and the baseline hashes in `validation/atlas_baseline_hashes.json`.

Useful Atlas Data Explorer filters:

```javascript
// latest_prices: display interval_start_utc and observed_at_utc alongside prices.
{}
// spike_events: current high-price intervals from this live deployment only.
{event_type: 'live_high_price_interval', dataset_id: 'live-atlas-v1', status: 'active'}
// spike_events: historical episodes remain a separate dataset (117 initial).
{dataset_id: 'history-2025-01'}
```

Cloud Shell operational checks (do not print secret contents):

```sh
gcloud compute instances describe epi-live-atlas-20261209 \
  --project=project-863ccb0d-0f9d-4556-819 --zone=us-central1-a \
  --format='json(status,scheduling)'
gcloud storage cat gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/stream/live-atlas-v1/control/status.json
```

For an early stop, stop `epi-live-atlas.service`, then stop the VM. Preserve the
source/checkpoint/sink together. Do not restart it beyond the approved deadline;
extending the duration requires a new user decision and coordinated stop/secret
configuration changes.

## First-run repair and recovery evidence

The first live run committed Spark batch 0 but its Atlas callback failed because
Spark file-source readers ignore underscore-prefixed metadata files. The sink
now reads `_COMMITTED.json` and `_ATLAS_COMMITTED.json` directly through Hadoop
FileSystem. The expanded test exercises this real metadata read, checkpoint
replay, and receipt reuse. All 24 local tests and 7 cloud runtime tests passed.
The runtime release is version 02; batch 0 and the checkpoint were preserved.
An abandoned lease was released only after confirming the unique VM, stopped
service, absent process, exclusive OS lock, and unchanged GCS object generation.
The subsequent live callback republished that committed batch successfully.
Details: `validation/evidence.json`, receipt `live_atlas_fix_20261208`.
