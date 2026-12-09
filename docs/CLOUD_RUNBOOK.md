# Cloud execution runbook

## Current preparation status

Portable batch code and local validation are complete when the reports in
`validation/` say passed. Uploading an archive is not a completed Spark cloud run.
The April cloud run is now verified; see `../validation/evidence.json`, receipt `cloud_run_20261208`.
`scripts/provision_trial_cluster.sh` previews a bounded three-node configuration;
only `--execute` creates it after preflight checks. `submit_dataproc.sh` still
requires an existing cluster. Use the existing trial project; do not upgrade
it to a paid billing account.

## Storage and restore

Use a private GCS bucket in the same region as the Spark cluster. Separate paths:

```text
electricity-price/releases/RELEASE_ID/     code and bootstrap archives
electricity-price/bronze/april-2025/raw/   caiso/extracted, CAISO ZIPs, EIA CSV
electricity-price/runs/RUN_ID/            silver/, gold/, reports/, RUN_SUCCESS.json
```

An archive in `releases/` is a backup/deployment bundle; Spark does not read CSVs
inside it. Download and verify the bundle in Cloud Shell, extract it into a new
directory, then upload its `data/raw` tree to the Bronze path. Example:

```bash
gcloud storage cp gs://YOUR_BUCKET/electricity-price/releases/RELEASE_ID/electricity-price-cloud-bootstrap.zip .
unzip -p electricity-price-cloud-bootstrap.zip scripts/verify_release.py > verify_release.py
python3 verify_release.py electricity-price-cloud-bootstrap.zip
# Only after successful verification; choose a NEW directory:
unzip electricity-price-cloud-bootstrap.zip -d electricity-price-release
cd electricity-price-release
gcloud storage rsync data/raw gs://YOUR_BUCKET/electricity-price/bronze/april-2025/raw --recursive --checksums-only
gcloud storage rsync data/raw gs://YOUR_BUCKET/electricity-price/bronze/april-2025/raw --recursive --checksums-only --dry-run
```

Compare the downloaded archive's SHA-256 against the independently retained
release_checksums.json before trusting its embedded verification script. Do not
use `--delete-unmatched-destination-objects`. The verification dry run should show
no required copies; retain its output alongside the upload manifest.

## Cluster and job

Before provisioning, check project/region CPU quotas, service-account permissions,
image availability, trial restrictions, estimated total cost and timed cleanup.
Use a currently supported image; do not reuse an old 1.x/2.0 image. A multi-worker
job and its executor/task evidence are required before claiming scale-out.
The baseline was tested on Spark 4.0.2; a different managed Spark version requires
running the same regression checks. `try_cast`, exact percentile and time parsing
must be validated on the selected runtime. The script needs only PySpark.

Give the existing job identity access to read Bronze, write its run prefix and
read staged code/config. Keep bucket access private. Do not create long-lived
service-account keys or expose Spark UI publicly for this job.

Submit with `scripts/submit_dataproc.sh`; start with the retained April snapshot.
Record the project, region, cluster/image, job ID, Spark version, executor count,
duration and output URI. Check:

- Process exits successfully and RUN_SUCCESS.json exists.
- reports/validation.json has status=passed and all_checks_passed=true.
- Canonical fact=271260; dimension=18291; EIA=4343; panel=51840.
- Negative prices=13052; prices >=200=96; 720 joined April hours.
- Read-back counts and price component checks pass.

Then shut down/release the temporary compute according to the planned cleanup.
Keep the GCS inputs, outputs, job logs and code release.

References:
- [Dataproc PySpark job submission](https://docs.cloud.google.com/sdk/gcloud/reference/dataproc/jobs/submit/pyspark)
- [GCS rsync](https://docs.cloud.google.com/sdk/gcloud/reference/storage/rsync)
- [Data validation](https://docs.cloud.google.com/storage/docs/data-validation)
