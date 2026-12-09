# Private Atlas dashboard

The dashboard reads the existing `latest_prices`, `risk_summaries`, and
`spike_events` collections. It does not write to Atlas or run Spark queries.
Use it for a logged-in demo and presentation screenshots, not a public website.

## Display contract

- Latest prices: six aggregate locations (three hubs and three DLAPs), RTM,
  USD/MWh, five-minute interval start; all four LMP components are displayed.
- Risk history: all 630,720 location-intervals in calendar year 2025. The 78
  documents comprise six annual and 72 monthly summaries. Combined rates are
  weighted by interval count; period quantiles are not averaged.
- Historical events: 117 contiguous high-price episodes, LMP >= $200/MWh.
- Live events: individual five-minute high-price intervals for `live-atlas-v1`;
  retracted alerts are hidden by default. Zero events is a legitimate result.
- UI time zone defaults to Pacific, with Chicago and UTC alternatives. Historical
  month grouping always follows the Pacific operating calendar.
- Page refresh: 60 seconds. Server cache: 30 seconds. Source interval age >15
  minutes is marked delayed; successful reads do not reset source timestamps.
- The spatial spread is shown only when all six latest timestamps align.
- Reads are bounded to six latest prices, 78 risk documents and at most 500
  historical/live events each. If a limit is reached, the page labels it.
- Every serving document's canonical EJSON SHA-256 is verified before use.
  Browser JSON excludes internal IDs, GCS paths, hashes and credentials.

## Runtime and cost

Reuse the existing `epi-live-atlas-20261209` e2-standard-2 VM in us-central1-a.
No new VM, cluster, load balancer, public ingress rule or Atlas plan upgrade.
Separate `/opt/epi-dashboard/.venv` avoids changing the Spark environment.
Gunicorn: one worker, four threads, 384 MiB memory ceiling, 40% of one CPU quota.
The HTTP listener is **127.0.0.1:8080 only**. Cloud Shell Web Preview reaches it
through an authenticated SSH tunnel. The app implements only GET routes.
The existing runtime identity reads the existing named Secret Manager secret.
Its Atlas credential has database readWrite permissions for the existing
publisher; the dashboard itself exposes no writes. Do not call this a separate
Atlas-enforced read-only database role.

The dashboard timer and existing VM termination setting stop the demonstration
at **2026-12-12 06:00 UTC / December 12 00:00 Chicago**, after the December 11
submission deadline. Database and GCS data are retained.

## Open the private preview

Sign into the project's Cloud Shell. Run:

```bash
gcloud compute ssh epi-live-atlas-20261209 \
  --project=project-863ccb0d-0f9d-4556-819 --zone=us-central1-a \
  --ssh-flag=-N --ssh-flag=-n \
  --ssh-flag=-L127.0.0.1:8080:127.0.0.1:8080 \
  --ssh-flag=-oExitOnForwardFailure=yes \
  --ssh-flag=-oServerAliveInterval=30
```

Keep that Cloud Shell session open. Choose **Web Preview → Preview on port
8080**. The preview requires the owner's Google sign-in; it is not a shareable
public URL. If Cloud Shell disconnects, rerun the tunnel command. The VM service
continues independently until the approved deadline. No password is entered in
the browser app. Ctrl+C stops only the preview tunnel.

## Reproduce and validate

Install `requirements-dashboard.txt`. Run `python -m unittest discover -s tests
-p 'test_dashboard.py' -v` from the repository root. Synthetic unit fixtures test
boundary cases only and are never published as market observations.

On the existing VM, extract a verified release, then run
`sudo bash scripts/install_dashboard.sh /path/to/release`.
The installer changes only the dashboard service, not the Spark service.

Run the read-only exact-field comparator on the VM:

```bash
sudo -u epi env PYTHONPATH=/opt/epi-dashboard \
  /opt/epi-dashboard/.venv/bin/python scripts/verify_dashboard.py \
  /tmp/dashboard-verification.json
```

If latest prices advance during the comparison, rerun rather than relaxing
value equality. Save the new report under a new verification run path.

## Suggested presentation screenshots

1. Market overview: capture six cards, synchronized interval and spread.
2. Risk history: full-year negative-price frequencies and monthly heatmap.
3. High-price events: choose **2025 episodes**, highest price first, to show
   genuine extreme events. Label the image historical; live alerts may be zero.

Include source/time-zone labels. A screenshot freezes a real observation; it is
not evidence of continuous updates by itself. Use the live pipeline verification
report and an advancing timestamp in the recording for the streaming claim.
