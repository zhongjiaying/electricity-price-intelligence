# Electricity Price Intelligence agent instructions

- Preserve raw source files and their acquisition metadata. Never invent data or measured results.
- State scope honestly: the retained April pilot includes a separate discovery hour. The added historical flow targets full-year 2025 at six aggregate locations, plus a bounded live stream of those six. Use saved execution evidence to distinguish implemented code from completed cloud runs.
- Do not call aggregate locations physical nodes or label unverified all-market locations California-only.
- Store UTC timestamps; join CAISO interval START to EIA hour END (floor UTC hour plus one hour).
- Keep battery missing values null. Deduplicate hourly system context before totals or correlations.
- Never delete price outliers just because they are extreme. Check component reconciliation.
- Do not introduce credentials, tokens, passwords, or connection strings into code or logs.
- Keep local regression results distinct from cloud execution evidence. Do not claim cloud success without a job and validated outputs.
- Use new output run paths; do not overwrite a successful run.
- Do not upgrade cloud billing. Prepare resource settings and cost estimates before deployment.
- Do not remove local source data until a verified remote copy and restoration procedure exist.
- Run meaningful regression checks after changing the pipeline. Explain any changed metric.
- Do not create or publish a remote GitHub repository without a clear repository destination and visibility choice.

- A live demonstration must include newly arriving source observations after the Spark query starts; available-now replay alone is not live evidence.
- Read only committed streaming batches. Reuse checkpoint and sink together, with one active query per checkpoint; preserve late-source and revision limitations in documentation.
