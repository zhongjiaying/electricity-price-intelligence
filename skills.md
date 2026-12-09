# AI use and controls

Codex helped implement and review the portable Spark pipeline, official-source collector, streaming recovery, five SQL analyses, full-population EDA notebook, independent DuckDB checks, Atlas serving, private Flask dashboard and the bounded AI explanation stage. No subagents were used.

## Instructions used

The controlling instructions are in [AGENTS.md](AGENTS.md): preserve official raw data and UTC semantics; keep missing battery data null; retain real extremes; never fabricate metrics or cloud success; never commit credentials; pair checkpoints and sinks; consume committed batches; distinguish replay from fresh arrivals; and keep cloud deployment bounded.

## Code assistance versus pipeline AI

Codex was the coding assistant. Gemini `gemini-3.1-flash-lite` was separately executed in GCP on five fixed historical cases. Its system prompt, classifications, schema and validator are in `jobs/ai_explain.py`; source facts and actual model JSON are retained under `validation/`.

The model selects attributed facts and classifies cases. A deterministic validator checks numbers, units, dates, locations, field pointers and source hashes before rendering approved interpretations. It does not produce unrestricted causal prose, forecasts or profit claims. Five cases and 17 facts passed, and eight corrupted versions of the actual response were rejected. Sixteen unit tests are separate from that measured model run.

## Evidence

`validation/evidence.json` consolidates the original execution receipts without changing their contents. It distinguishes local regression from cloud execution, historical batches from new live arrivals, and historical episodes from five-minute live alerts. Complete raw provider requests/responses and execution archives remain in private GCS. Acquisition timestamps and file checksums support provenance.

The public repository is a reviewed final source snapshot. Earlier development commits, duplicate stage reports, Week 8 material and presentation planning notes remain in the local project archive; they are not required to run this source tree.
