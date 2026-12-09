#!/usr/bin/env bash
# Run as root on the existing VM after extracting the verified dashboard release.
set -euo pipefail
src=${1:?Path to verified extracted dashboard release required}
test -f /opt/epi/config/live_atlas.json
id epi >/dev/null
install -d -m 755 /opt/epi-dashboard
cp -R "$src/dashboard" /opt/epi-dashboard/
cp "$src/requirements-dashboard.txt" /opt/epi-dashboard/
python3 -m venv /opt/epi-dashboard/.venv
/opt/epi-dashboard/.venv/bin/pip install --disable-pip-version-check -r /opt/epi-dashboard/requirements-dashboard.txt
cat > /etc/systemd/system/epi-dashboard.service <<'UNIT'
[Unit]
Description=Private Atlas price dashboard
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
User=epi
Group=epi
WorkingDirectory=/opt/epi-dashboard
Environment=EPI_DASHBOARD_CONFIG=/opt/epi/config/live_atlas.json
Environment=PYTHONDONTWRITEBYTECODE=1
ExecStart=/opt/epi-dashboard/.venv/bin/gunicorn --bind 127.0.0.1:8080 --workers 1 --threads 4 --timeout 45 --worker-tmp-dir /tmp dashboard.app:create_app()
Restart=on-failure
RestartSec=10
MemoryMax=384M
CPUQuota=40%
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
[Install]
WantedBy=multi-user.target
UNIT
cat > /etc/systemd/system/epi-dashboard-deadline.service <<'UNIT'
[Unit]
Description=Stop dashboard at the approved demo deadline
[Service]
Type=oneshot
ExecStart=/bin/systemctl stop epi-dashboard.service
UNIT
cat > /etc/systemd/system/epi-dashboard-deadline.timer <<'UNIT'
[Unit]
Description=Dashboard demo deadline
[Timer]
OnCalendar=2026-12-12 06:00:00 UTC
Persistent=true
Unit=epi-dashboard-deadline.service
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now epi-dashboard.service epi-dashboard-deadline.timer
systemctl is-active epi-dashboard.service epi-live-atlas.service
