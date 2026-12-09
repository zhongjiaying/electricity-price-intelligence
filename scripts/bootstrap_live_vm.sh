#!/bin/bash
# VM metadata contains only code URI/hash. Runtime credentials come from Secret Manager.
set -euo pipefail
exec > >(tee -a /var/log/epi-bootstrap.log) 2>&1
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq openjdk-17-jre-headless python3-venv python3-pip curl
mkdir -p /opt/epi
python3 - <<'PY'
import hashlib,json,urllib.request,urllib.parse,zipfile
from pathlib import Path
meta='http://metadata.google.internal/computeMetadata/v1/'
def metadata(path):
 return urllib.request.urlopen(urllib.request.Request(meta+path,headers={'Metadata-Flavor':'Google'}),timeout=30).read()
token=json.loads(metadata('instance/service-accounts/default/token'))['access_token']
uri=metadata('instance/attributes/epi-code-uri').decode()
expected=metadata('instance/attributes/epi-code-sha256').decode()
bucket,_,name=uri[5:].partition('/')
url='https://storage.googleapis.com/storage/v1/b/'+bucket+'/o/'+urllib.parse.quote(name,safe='')+'?alt=media'
data=urllib.request.urlopen(urllib.request.Request(url,headers={'Authorization':'Bearer '+token}),timeout=120).read()
assert hashlib.sha256(data).hexdigest()==expected
p=Path('/opt/epi/release.zip');p.write_bytes(data)
with zipfile.ZipFile(p) as z:
 assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist())
 for n,h in json.loads(z.read('MANIFEST.json')).items():assert hashlib.sha256(z.read(n)).hexdigest()==h,n
 z.extractall('/opt/epi')
print('LIVE_RELEASE_VERIFIED',expected)
PY
python3 -m venv /opt/epi/.venv
/opt/epi/.venv/bin/pip install --disable-pip-version-check -r /opt/epi/requirements-live.txt
# Google official connector artifact; copied into release before deployment.
test -s /opt/epi/gcs-connector.jar
id -u epi >/dev/null 2>&1 || useradd --system --home /opt/epi --shell /usr/sbin/nologin epi
chown -R epi:epi /opt/epi
cat > /etc/systemd/system/epi-live-atlas.service <<'UNIT'
[Unit]
Description=CAISO Spark streaming and Atlas serving until final deadline
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0
[Service]
Type=simple
User=epi
WorkingDirectory=/opt/epi
Environment=JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
Environment=PYSPARK_PYTHON=/opt/epi/.venv/bin/python
Environment=SPARK_LOCAL_IP=127.0.0.1
Environment=PYTHONUNBUFFERED=1
Environment=PYTHONDONTWRITEBYTECODE=1
Environment="PYSPARK_SUBMIT_ARGS=--driver-memory 3g pyspark-shell"
ExecStart=/opt/epi/.venv/bin/python /opt/epi/jobs/live_service.py --config /opt/epi/config/live_atlas.json
Restart=on-failure
RestartSec=60
TimeoutStopSec=90
KillMode=control-group
NoNewPrivileges=true
[Install]
WantedBy=multi-user.target
UNIT
# Independent service deadline; Compute Engine terminationTime is also configured.
cat > /etc/systemd/system/epi-deadline.service <<'UNIT'
[Unit]
Description=Stop electricity streaming at the approved deadline
[Service]
Type=oneshot
ExecStart=/usr/bin/systemctl stop epi-live-atlas.service
UNIT
cat > /etc/systemd/system/epi-deadline.timer <<'UNIT'
[Unit]
Description=Final submission deadline guard
[Timer]
OnCalendar=2026-12-12 06:00:00 UTC
Persistent=true
Unit=epi-deadline.service
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now epi-deadline.timer
systemctl enable --now epi-live-atlas.service
printf 'LIVE_SERVICE_INSTALLED\n'
