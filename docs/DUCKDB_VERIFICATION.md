# DuckDB independent analytics and Spark reconciliation

DuckDB is the second implemented course tool. It independently queries the full
2025 Silver Parquet snapshot and checks the persisted Spark Gold / EDA outputs.
It runs on one machine; Spark Structured Streaming provides the project's
streaming component. This cross-check does not independently validate ingestion
or every upstream transformation shared by both engines.

## Seven independently computed result groups

| DuckDB query | Spark reference | Comparison keys |
|---|---|---|
| 01 monthly risk | Gold 01 | location, year-month |
| 02 hourly negative prices | Gold 02 | location, Pacific hour, weekday |
| 03 spatial divergence | Gold 03 top 100 | UTC interval |
| 04 high-price episodes | Gold 04 | location, UTC start |
| 05 NP15–SP15 daily spreads | Gold 05 | Pacific operating date |
| 06 exact price quantiles | EDA quantile CSV | location |
| 07 month-hour negative prices | EDA hourly CSV | location, month, Pacific hour |

All DuckDB metrics derive from numeric price columns and UTC timestamps.
Stored Spark risk flags and calendar columns are not reused for calculations.
The stored operating date is checked against a separately derived Pacific date.
DuckDB's Sunday=0 convention is translated to Spark's Sunday=1 convention.
The high-price threshold is inclusive (>= 200 USD/MWh); negative means < 0.

Episodes use timestamp minus row-number gaps-and-islands, independently of
Spark's lag/cumulative-sum implementation. Hub spreads use conditional
aggregation, independently of Spark's self-join. Quantiles use `quantile_cont`
on DOUBLE prices to match Spark's interpolated exact percentiles.

Counts, keys and dates must agree exactly. Before seeing production results,
floating-point tolerances were fixed at:

`abs(a - b) <= 1e-8 + 1e-10 * max(abs(a), abs(b))`

Both nulls compare equal; nonfinite numeric results fail. Missing/extra/duplicate
keys fail. Every selected cell is compared, not only rounded display numbers.
Spatial divergence is computed for every complete six-location interval.
All 100 Spark-selected rows are checked, and all strictly higher-ranked intervals
must be included. Ties at the cutoff are allowed in arbitrary order because the
original Spark query does not define a tie-breaker.

## Reproduce in Cloud Shell

Use authenticated Cloud Shell in the existing project. No new Spark cluster,
access keys, IAM changes or billing upgrade are needed. Set unique output paths.

```bash
python3 -m venv .venv-duckdb
.venv-duckdb/bin/pip install -r requirements-duckdb.txt
.venv-duckdb/bin/python -m unittest discover -s tests -p 'test_duckdb_verification.py' -v

# Keep this source snapshot read-only; the sync command does not delete objects.
CLOUDSDK_STORAGE_PROCESS_COUNT=1 CLOUDSDK_STORAGE_THREAD_COUNT=16 \
  gcloud storage rsync --recursive --checksums-only \
  gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/runs/history-2025-01 \
  data/duckdb-input/history-2025-01

gcloud storage cp \
  gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/eda/20261208-02/eda-results.zip \
  data/duckdb-input/eda-results.zip
# Verify SHA-256 before extraction:
# 5f2eb0e4f2d78457331a0973771c7213894bce3991d95a515dfee0db4e07c41d
python3 -m zipfile -e data/duckdb-input/eda-results.zip data/duckdb-input/eda-reference

.venv-duckdb/bin/python jobs/verify_duckdb.py \
  --history-root data/duckdb-input/history-2025-01 \
  --eda-root data/duckdb-input/eda-reference \
  --source-uri gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/runs/history-2025-01 \
  --execution-environment gcp-cloud-shell \
  --output-dir reports/duckdb-UNIQUE_RUN
```

The script refuses an existing output directory, validates full-year coverage,
and exits nonzero on any mismatch. Failed runs retain their report for diagnosis.
The result bundle contains a portable `analysis.duckdb` with independently
computed `d_*` tables and the reference `s_*` tables, CSVs, query plans,
input SHA-256 manifest, per-query timings and machine-readable/human-readable
comparison reports. Temporary views over local Parquet do not persist in the DB.

To inspect the saved result database:

```python
import duckdb
con = duckdb.connect('reports/duckdb-UNIQUE_RUN/analysis.duckdb', read_only=True)
print(con.execute("""
 SELECT month, 100.0 * negative_intervals / intervals AS negative_pct
 FROM d_01_monthly_risk
 WHERE node_id = 'TH_SP15_GEN-APND' AND month = '2025-04'
""").fetchall())
```

## Performance and interpretation

Two DuckDB threads and a 1 GB memory limit are used. Columnar Parquet projection
and query plans are retained. Individual SQL timings exclude download/setup,
quality checks, comparison and export; they are not a fair Spark speed benchmark.
The many small files in the current Spark output increase staging overhead;
compaction could improve future use but was not performed on the frozen input.

DuckDB documentation: [Parquet scans](https://duckdb.org/docs/data/parquet),
[Hive partitions](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning).
Test fixtures cover DST, inclusive price boundaries, event gaps, interpolation,
spread direction and deliberately corrupted/missing/duplicate comparison rows.
They are synthetic tests and are not mixed into the production measurements.

## Verified execution: December 8, 2026 CT

GCP Cloud Shell execution completed at 2026-12-09 03:45:57 UTC (December 8,
9:45:57 PM CT), using DuckDB 1.4.3 and Python 3.12.3. All seven groups passed:
3,396 rows, 11,565 non-key values, zero missing/extra keys and zero mismatches
beyond the declared tolerance. The largest absolute numeric difference was
1.2789769243681803e-13. The independent quality gate passed all 630,720 records,
105,120 per location, with zero duplicate keys, invalid rows or calendar mismatch.

| Metric | DuckDB | Spark |
|---|---:|---:|
| SP15 April negative share | 33.13657407% | 33.13657407% |
| April 25 maximum absolute NP15–SP15 spread | 1256.13559 | 1256.13559 |
| Maximum six-location spread | 1330.70619 | 1330.70619 |
| High-price location episodes | 117 | 117 |
| NP15 median | 38.622685 | 38.622685 |
| NP15 P99 | 82.782207 | 82.782207 |

Price/spread units are USD/MWh. Full comparison and all eight key-metric pairs
are in `reports/duckdb-20261208-01/verification.md` and `verification.json`.

There are 2,953 Parquet files totaling 82,970,903 bytes in the staged Silver/Gold
snapshot. A generation-pinned GCS JSON API downloader verified MD5 for all
2,954 input objects (including the original Spark validation JSON). It reused
917 verified files and fetched 2,037. The transfer script and object manifest
are retained under `provenance/` in the result bundle; credentials were used
only in memory through the existing authenticated Cloud Shell session.

The seven SQL materializations took 6.19 seconds in total. The complete runner
was about 12.42 seconds. These exclude file staging, environment setup and cloud
archival, and should not be presented as end-to-end runtime or a Spark benchmark.

Private GCS result prefix:
`gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/verification/duckdb-20261208-01/`

It contains `verification.json`, `verification.md` and `duckdb-delivery.zip`.
The delivery ZIP includes SQL/code, the DuckDB database, CSV results, query plans,
source-generation evidence and manifests. SHA-256:
`b592009c07030e21779c0a4259811d5e00ddb0306d0cf1069f8812c4c81e8210`

GCS read-back and local download match that hash; all 35 packaged file hashes
were verified. The result database is portable and does not require a live
Spark cluster. Original input data were preserved.
