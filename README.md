# CAISO Electricity Price Intelligence

A reproducible cloud pipeline for electricity procurement analysts to identify
negative-price periods, upper-tail exposure and price divergence across locations.
It combines full-year historical analysis with a genuine five-minute price stream.

**Scope:** calendar 2025 at six CAISO aggregate locations (three hubs and three
DLAPs), plus a bounded live feed of the same locations. This is not all-market
node coverage. The 630,720-row historical dataset fits a laptop; the project uses
real Spark Structured Streaming to meet the course's streaming alternative.

## Architecture

```mermaid
flowchart LR
  CAISO[CAISO OASIS] --> Collector[Python collector]
  Collector --> Bronze[GCS Bronze: raw ZIPs and event files]
  Bronze --> Batch[Spark batch on Dataproc]
  Bronze --> Stream[Spark Structured Streaming]
  EIA[EIA-930 April pilot context] --> Batch
  Batch --> Silver[Silver Parquet: typed canonical prices]
  Silver --> Gold[Spark SQL Gold: risks, spreads, episodes]
  Silver --> DuckDB[DuckDB independent SQL]
  DuckDB --> Check[Compare with Spark results]
  Gold --> Check
  Gold --> Atlas[MongoDB Atlas serving collections]
  Stream --> Committed[Committed Silver and Gold microbatches]
  Committed --> Atlas
  Atlas --> Dashboard[Private Flask dashboard]
  Check --> Evidence[Verified historical evidence]
  Atlas --> Evidence
  Evidence --> Gemini[Gemini classification and fact selection]
  Gemini --> Validate[Numeric, scope and source validation]
  Validate --> Report[AI event explanation report]
```

| Course tool | Responsibility | Why it fits |
|---|---|---|
| Spark | Batch transformations, SQL and streaming | Distributed historical execution and stateful processing of new arrivals |
| DuckDB | Independently recompute analytical results | Direct queries over the same Parquet snapshot using separate SQL logic |
| MongoDB Atlas | Latest prices, risk summaries and event documents | Bounded indexed reads for the dashboard |

Historical EDA ran on Dataproc/YARN with one master and two workers. The current
bounded live service uses Spark `local[2]` on a single GCP VM. It is not a
multi-machine streaming cluster. Parquet stores analytical history; Atlas stores
small serving documents. GCS, Python and Flask support those three course tools.

## Results and measured validation

| Check or finding | Verified result |
|---|---|
| Annual coverage | 630,720 prices, 72/72 complete location-months, zero duplicate keys or invalid price rows |
| SP15 negative-price frequency | 11.59% for 2025; 33.14% in April |
| NP15 price distribution | Median $38.62/MWh, P99 $82.78/MWh, maximum $1,240.46/MWh |
| April 25 NP15–SP15 divergence | Maximum absolute interval spread $1,256.14/MWh; daily mean signed spread $56.11/MWh |
| Independent recomputation | 7/7 DuckDB comparison groups passed |
| Initial Atlas import | 6 latest prices, 78 risk summaries, 117 historical location episodes; exact read-back and idempotence passed |
| Actual live arrivals | Two snapshots advanced from 05:40 to 05:45 UTC on Dec 9, 2026; all six latest documents matched Spark |
| Evaluated AI stage | 5 cases, 17 facts matched; 8 deliberately corrupted outputs rejected |

Original cloud execution receipts are consolidated in
[`validation/evidence.json`](validation/evidence.json), under `receipts`.
Their original file hashes are retained. These are dated execution records, not
a promise that cloud services are running when the repository is opened.

The observed live verification window contained **zero** high-price intervals.
No synthetic production event was inserted for a demonstration. The 117 historical
records are location episodes, not 117 independent grid incidents. The AI stage
is a fixed historical classification/fact-selection evaluation with validated
rendering; it does not infer physical causes or predict future prices.

## Sources, model and challenges

- **CAISO OASIS:** official `PRC_INTVL_LMP`, RTM five-minute prices. Fifty-three
  historical download windows produced 3,153,600 component rows and 630,720
  canonical observations. Live collection polls every five minutes with a
  two-hour overlap. Repeated downloads are not new observations. Retain CAISO
  attribution and comply with the source's applicable terms.
- **EIA-930:** official Jan–Jun 2025 CSV (47,565,054 bytes); 4,343 modeled CISO
  hours and 720 matched April hours. EIA is historical pilot context, not a
  full-year or live causal model. EIA data are public domain; acknowledge EIA.
- Acquisition URLs, timestamps, sizes and hashes are in
  [`docs/source_download_manifest.json`](docs/source_download_manifest.json).
  Raw ZIP/CSV, generated Parquet, executed notebooks and images remain outside
  Git; each new run creates its own outputs. Full retained archives are in the
  private GCS locations recorded in the execution receipts.

Price key: `(node_id, market_run_id, interval_start_utc)`. CAISO interval START
joins to EIA hour END using `floor(UTC hour) + 1 hour`. Collapse repeated system
context to one BA-hour before aggregation. Battery missingness remains null.
Negative and extreme prices are retained after component and source checks.
The $200/MWh alert threshold is exploratory, not an official market rule.

Source revisions, component completeness, Pacific daylight-saving time,
watermarks and partial writes are handled explicitly. Only committed streaming
batches are served. An outage or correction beyond the two-hour lookback/state
window requires a separate backfill; the live sink does not claim to recover
all arbitrary late revisions.

## Run and reproduce

Use Python 3.11/3.12 and Java 17. Local baseline tests used PySpark 4.0.2; cloud
jobs were verified on Spark 3.5.3. Do not install local PySpark over Dataproc's
managed runtime. Cloud operations require your own authorized resources and
credentials supplied through the normal environment or Secret Manager.

### 1. Local pilot and tests

```bash
git clone https://github.com/zhongjiaying/electricity-price-intelligence.git
cd electricity-price-intelligence
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-atlas.txt -r requirements-dashboard.txt
# Add google-cloud-storage for the runtime-lease tests without changing PySpark:
.venv/bin/pip install 'google-cloud-storage>=3.0,<4'
export JAVA_HOME=/absolute/path/to/java17
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
.venv/bin/python -m unittest discover -s tests -v
```

Tests use synthetic boundaries and retained credential-free evidence; they do
not require an Atlas password or write to production. To acquire and run the
original CAISO/EIA pilot:

```bash
.venv/bin/python scripts/acquire_stage1.py
.venv/bin/python scripts/extract_caiso.py data/raw
export PYTHON_BIN="$PWD/.venv/bin/python"
bash scripts/run_local.sh "$PWD/data/raw" "$PWD/data/runs/april-NEW_RUN"
```

### 2. Full-year history and live Spark

Follow [historical and live ingestion](docs/HISTORY_AND_LIVE.md) for the 53-window
backfill and the historical Spark job. It stages the five SQL files before
execution. [Cloud setup](docs/CLOUD_RUNBOOK.md) covers bounded clusters and
checksum-verified release restoration. Use new output paths.

For the supervised continuous Spark-to-Atlas service, follow
[the live service guide](docs/LIVE_ATLAS.md). The checked-in runtime configuration
records the original project and deadline; review project, bucket, identity,
secret reference and stop time for any new deployment. Provision scripts preview
commands unless `--execute` is supplied. The original demonstration is scheduled
to stop at **2026-12-12 00:00 America/Chicago**. Do not upgrade course trial billing.

### 3. EDA, independent checks and serving

| Stage | Entry point / guide |
|---|---|
| Eight full-population EDA figures | [`notebooks/01_core_eda.ipynb`](notebooks/01_core_eda.ipynb), [notebook guide](docs/SPARK_NOTEBOOK_EDA.md) |
| Five substantial Spark SQL analyses | [`sql/`](sql/) |
| Seven independent DuckDB queries | [`sql/duckdb/`](sql/duckdb/), [comparison guide](docs/DUCKDB_VERIFICATION.md) |
| Atlas preparation and exact read-back | [`jobs/atlas_serving.py`](jobs/atlas_serving.py), [serving guide](docs/ATLAS_SERVING.md) |
| Private dashboard | [`dashboard/`](dashboard/), [setup and demo](docs/DASHBOARD.md) |
| Evaluated AI report | [`jobs/ai_explain.py`](jobs/ai_explain.py), [AI reproduction](docs/AI_EXPLANATIONS.md) |

Spark computes EDA aggregates, histograms and exact percentiles over the full
population before collecting small plotting tables; no random sampling is used.
DuckDB independently recomputes the analytics over shared Silver inputs; it does
not independently validate raw acquisition. In the measured Cloud Shell run,
individual DuckDB queries took about 0.56–1.27 seconds on approximately 83 MB of
Silver Parquet. This is not a cross-hardware Spark benchmark.

## Repository contents and AI controls

This is the streamlined final source snapshot. Eight focused test files are
retained because they check material behavior: UTC/DST joins, deduplication,
checkpoint recovery, partial writes, version ordering, checksums, independent
SQL, deadline guards and AI claim validation. Repeated stage reports, obsolete
planning notes and development-only evidence collectors remain in the local
archive. Raw data, environments, large reports and credentials are excluded.

[`skills.md`](skills.md) documents AI assistance; [`AGENTS.md`](AGENTS.md) records
the agent controls. Prompts and validation rules are in the AI job source. The
full request/response archive is referenced by its GCS URI and SHA-256 in the
retained receipts. Code for the private application is included; this public
repository does not expose the dashboard or grant access to GCP or Atlas.
