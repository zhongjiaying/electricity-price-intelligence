# MongoDB Atlas serving layer

Status: verified cloud import completed December 8, 2026 at 23:04 CT
(2026-12-09 05:04:09 UTC). Atlas Free cluster `electricity-price` is ACTIVE on
GCP `us-central1`, project `Electricity Price Intelligence`. The GCP Cloud Shell
import inserted and verified all 201 documents. The second write inserted zero
and modified zero documents. This initial snapshot was followed by a verified continuous cloud service.
Two subsequent reconciliation snapshots show advancing source intervals, exact
Spark/Atlas equality, and unchanged historical documents; see [live service](LIVE_ATLAS.md).

Atlas serves small application documents derived from Spark. Historical raw,
silver and gold Parquet remain in GCS; DuckDB independently reconciles Spark's
aggregates. The initial package has 201 documents:

| Collection | Initial count | Purpose |
|---|---:|---|
| `latest_prices` | 6 | Most recent committed observation for each location and market |
| `risk_summaries` | 78 | 72 monthly and 6 annual risk summaries |
| `spike_events` | 117 | Historical contiguous episodes at LMP >= $200/MWh |

Scope is six aggregate CAISO hubs/DLAPs, not all market nodes. `latest_prices`
initially represents the stopped, bounded stream's last committed snapshot:
2026-12-09 00:40 UTC (December 8, 18:40 CT). That initial import timestamp describes the old snapshot. Current documents
now come from the subsequently verified continuous service; always display
their actual observation/interval timestamps. Historical events are from 2025, not alerts in this live
window. In the initial live window there were no high-price alerts.

## Data contract

- UTC BSON dates, normalized to millisecond precision. Monthly and annual period
  bounds follow America/Los_Angeles and include DST. End timestamps are exclusive.
- Risk rates are fractions in [0,1]; multiply by 100 for display. Annual mean is
  weighted by interval counts. Annual quantiles come from the full-year Spark
  reference already cross-checked by DuckDB; never average monthly quantiles.
- Read only `_COMMITTED.json` batches; check silver row counts and price components.
- Stable IDs and unique indexes prevent duplicate logical documents.
- Historical records are immutable for a dataset ID. Conflicting existing records
  fail read-back verification; issue a new dataset version for revised history.
- Latest prices use an atomic conditional update ordered by interval start,
  observation time, and event ID. Older observations cannot regress the latest
  price. Equal-ranked but different payloads fail verification rather than silently
  replacing provenance. Missing interval fields are treated as initial inserts.
- Every document has a content SHA-256 and source metadata. Package SHA checks,
  per-document read-back, and a second no-change publish verify import correctness.
- Offline tests cover transformations and update construction. The actual Atlas
  import verified all document contents, BSON date round-trips, indexes and
  no-change repeated writes. Older-arrival ordering has offline coverage; no
  additional synthetic production writes were made to test that case remotely.

## Cluster and access configuration

Created Atlas Free/M0 cluster `electricity-price` on Google Cloud `us-central1`.
The deployment page showed $0/hour. No paid upgrade or sample dataset was used. This small serving package does not need
Spark executors or a new paid GCP resource.

Account registration/login and any terms acceptance are performed by the user.
Create a database user restricted to `readWrite` on
`electricity_price_intelligence`; do not grant organization administration or
access to all databases. The user should enter and save the new password privately.
Allow only the actual publisher's public egress IP with a short expiration when
available. Cloud Shell egress is different from the browser's local IP and may
change between sessions. Do not use an unrestricted `0.0.0.0/0` entry.

The URI is provided through a hidden terminal prompt or an existing managed
`MONGODB_URI` environment variable. Never paste it into chat, shell command text,
source code, notebooks, evidence, or Git. TLS verification remains enabled.

## Prepare and publish

Use Python 3.10+ in a dedicated virtual environment:

```sh
python3 -m venv .venv-atlas
.venv-atlas/bin/pip install -r requirements-atlas.txt
.venv-atlas/bin/python jobs/atlas_serving.py prepare \
  --verified-results reports/duckdb-20261208-01 \
  --live-root reports/atlas-input-20261208-01/live-v1 \
  --live-source-uri gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/stream/live-v1 \
  --output reports/atlas-20261208-01
.venv-atlas/bin/python jobs/atlas_serving.py publish \
  --package reports/atlas-20261208-01 \
  --database electricity_price_intelligence \
  --report reports/atlas-import-20261208-01.json
```

The initial prepared package already exists; do not overwrite it. Use a new
output/report name for subsequent runs. The publisher prompts privately for the
Atlas SRV URI and writes no credentials. The CLI prints sanitized error types and
codes only. Check local input validation separately if a prepare operation fails.
Do not run competing publishers during the repeated-write check.

Preparation reads the original Spark reference tables in the verified portable
DuckDB database. It verifies that database against its saved file manifest.
It does not treat independent DuckDB recomputation as a new source of record.
The GCS live snapshot was downloaded with generation-pinned requests and MD5
validation; its archive SHA-256 is
`855319716ebf2e63cfc119c8aedb2e41bb47ca28eccd06afe2a7b461a15f0adb`.

## Demo queries (Atlas Data Explorer or mongosh)

```javascript
// Show the actual snapshot timestamp alongside each price.
db.latest_prices.find({}, {node_id:1, lmp_usd_mwh:1, interval_start_utc:1, source:1})

// April 2025 SP15 negative-price rate: 0.33136574074074076.
db.risk_summaries.find({node_id:'TH_SP15_GEN-APND', period_id:'2025-04'})

// Annual risk ranking, six locations.
db.risk_summaries.find({period_type:'year',period_id:'2025'})
  .sort({negative_rate:-1})

// Highest historical episodes, peak $1,315.0262/MWh.
db.spike_events.find({dataset_id:'history-2025-01'})
  .sort({peak_lmp_usd_mwh:-1}).limit(10)

db.spike_events.countDocuments({dataset_id:'history-2025-01'}) // 117
```

The continuous integration is now deployed and verified; its commit receipts,
managed-secret access, controlled egress, recovery checks, and stop deadline are
documented in [LIVE_ATLAS.md](LIVE_ATLAS.md).

## Verified execution evidence

- Project: `6b18de98cdf65d3bbb829abf`; database: `electricity_price_intelligence`.
- [Open Atlas collections](https://cloud.mongodb.com/v2/6b18de98cdf65d3bbb829abf#/explorer/6b18dec97860857a4f1b78dd/electricity_price_intelligence/latest_prices/find).
- Raw importer report: `validation/evidence.json`, receipt `atlas_import_20261208`.
- Deployment, checksums and UI counts: `validation/evidence.json`, receipt `atlas_deployment_20261208`.
- Restored delivery: `reports/atlas-import-20261208-01/` (excluded from Git).
- GCS: `gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/verification/atlas-20261208-01/`.
- Delivery ZIP SHA-256: `418bff5e3b043f867dd05e824ce75e64b776b89295e1c8aa593d30b7f7c8949e`.
- All seven archived files and the cloud-retrieved ZIP matched their hashes; the
  executed `atlas_serving.py` matched repository source exactly.
- Atlas UI displayed collection counts 6, 78 and 117. The importer verified three
  indexes per collection (including the built-in `_id` index).

The user-approved Cloud Shell IP entry expires at 2026-12-09 11:02:21 UTC
(05:02:21 CT). Expiration does not delete the data. A later external publisher
needs an approved active access entry and credentials; no secret was retained
by this import process.
