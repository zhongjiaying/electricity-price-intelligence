# Verified AI event explanations

## Executed result

On 2026-12-09 at 06:40 UTC, Gemini `gemini-3.1-flash-lite` processed five fixed historical cases in GCP Cloud Shell using the existing project. All 17 facts and five classifications passed validation. The model response used 2,993 input and 3,367 output tokens (6,360 total). No new compute, public endpoint, Atlas write or streaming restart was required.

This is a bounded AI classification and attributed-fact selection stage. The final numeric sentences and approved interpretations are rendered deterministically after validation. It is not unrestricted prose, live AI, physical-cause attribution, forecasting, or a savings model. The five-case result is not a general hallucination-rate estimate.

## Data and controls

`validation/ai_verified_sources.json` retains five credential-free Atlas serving documents plus the independent DuckDB comparison report. These sources were already reconciled to Spark; their payload hashes and document hashes are verified before building the evidence packet. Rates, durations and selected percentiles are independently checked. Raw CAISO source lineage remains in the retained documents.

The model receives only this bounded packet, a fixed system prompt, an allowlist of classifications and an explicit limitation. It returns strict JSON. The validator rejects extra fields and checks every number, sign, rounding, unit, metric label, date, node, period, source ID, source hash and field pointer. It independently recomputes the expected classification. A mismatch fails closed and no successful explanation is published. The $1,000/MWh “extreme” classification cutoff is an internal descriptive rule, not an official CAISO threshold.

The actual model response passed all checks. Eight deliberate modifications of that response (number, unit, source, source hash, scope, period, classification and unsupported cause) were all rejected. Sixteen unit tests passed separately locally and in Cloud Shell; synthetic fixtures never entered production market data.

## Reproduce

From the repository root in authenticated GCP Cloud Shell:

```sh
python3 -m venv .venv-ai
.venv-ai/bin/pip install -r requirements-ai.txt
.venv-ai/bin/python jobs/ai_explain.py prepare --sources validation/ai_verified_sources.json --output /tmp/evidence-packet.json
.venv-ai/bin/python jobs/ai_explain.py generate --sources validation/ai_verified_sources.json --project project-863ccb0d-0f9d-4556-819 --model gemini-3.1-flash-lite --output-dir reports/ai-NEW_RUN
.venv-ai/bin/python jobs/ai_explain.py verify --sources validation/ai_verified_sources.json --run-dir reports/ai-NEW_RUN
.venv-ai/bin/python jobs/render_ai_report.py validation/ai_verified_sources.json reports/ai-NEW_RUN
.venv-ai/bin/python -m unittest discover -s tests -p test_ai_explain.py -v
```

Generation makes one paid model request; verification/rendering do not call the model. Use a new output directory. The access token is acquired through gcloud in memory and never logged or persisted. Model availability may change; record the returned model version for every new run.

## Evidence and private demo

Tracked receipts: `validation/evidence.json`, receipt `ai_verification_20261209`, `validation/evidence.json`, receipt `ai_evaluation_20261209`, and `validation/ai_model_output_20261209.json`.

The full request, system prompt, raw provider response, packet, explanations, HTML and success receipt are retained in ignored `reports/ai-20261209-01/`. The cloud archive is:

`gs://project-863ccb0d-0f9d-4556-819-adsp32030/electricity-price/verification/ai-20261209-01/ai-evidence.zip`

Archive SHA-256: `d01cba950f3defa09a291ba2eb133e1e895e2f333d3916bd55212fc5db5405a9`. All 14 manifest members were verified on local restoration.

The generated HTML is installed at `/opt/epi-dashboard/dashboard/static/ai-explanations.html` and available through the existing private dashboard preview at `/assets/ai-explanations.html`. Follow `docs/DASHBOARD.md` to reopen the private tunnel. It shows the fixed historical snapshot explicitly, including source hashes. It is not automatically regenerated as live prices advance. The dashboard and live Spark service retain the agreed shutdown of December 12, 2026 at 00:00 America/Chicago.

Official model reference: https://docs.cloud.google.com/gemini/platform/models/gemini/3-1-flash-lite
