#!/usr/bin/env python3
"""Create separate GitHub code and cloud bootstrap ZIPs with per-file SHA-256.

The code ZIP excludes raw data, credentials, virtualenvs and machine config.
The cloud ZIP contains that same code plus the existing raw source snapshot.
Neither operation uploads, creates cloud compute, or deletes local files.
"""
import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import zipfile

ROOT_FILES = {'README.md','AGENTS.md','skills.md','.gitignore','requirements.txt','requirements-analysis.txt','requirements-duckdb.txt','requirements-atlas.txt','requirements-live.txt','requirements-dashboard.txt','requirements-ai.txt'}
CODE_DIRS = {'jobs','scripts','tests','docs','validation','sql','collector','notebooks','dashboard'}
CONFIG_FILES = {'april_2025.json','cloud.example.json','live_atlas.json'}


def digest(path):
    sha = hashlib.sha256(); md5 = hashlib.md5()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):
            sha.update(chunk); md5.update(chunk)
    return {'bytes':path.stat().st_size,'sha256':sha.hexdigest(),'md5_base64':base64.b64encode(md5.digest()).decode()}


def code_files(root):
    for p in sorted(root.rglob('*')):
        rel = p.relative_to(root)
        if not p.is_file() or p.is_symlink() or '__pycache__' in rel.parts:
            continue
        if len(rel.parts) == 1 and p.name in ROOT_FILES:
            yield p,rel.as_posix()
        elif rel.parts[0] in CODE_DIRS and p.suffix in {'.py','.sh','.md','.json','.sql','.ipynb','.html','.css','.js'}:
            yield p,rel.as_posix()
        elif rel.parts[0] == 'collector' and p.name in {'Dockerfile','requirements.txt','.dockerignore'}:
            yield p,rel.as_posix()
        elif rel.parts[0] == 'config' and p.name in CONFIG_FILES:
            yield p,rel.as_posix()


def create_archive(destination, files):
    if destination.exists():
        raise ValueError('Refusing to overwrite release: '+str(destination))
    entries = []
    destination.parent.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(destination,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:
        for src,arcname in files:
            entry = {'path':arcname,**digest(src)}
            z.write(src,arcname)
            entries.append(entry)
        manifest = {'created_utc':datetime.now(timezone.utc).isoformat(),'files':entries}
        z.writestr('MANIFEST.json',json.dumps(manifest,indent=2)+'\n')
    # Verify every member, not only that the archive can be opened.
    with zipfile.ZipFile(destination) as z:
        for entry in entries:
            h = hashlib.sha256()
            with z.open(entry['path']) as f:
                for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
            if h.hexdigest() != entry['sha256']:
                raise ValueError('Packaged checksum mismatch: '+entry['path'])
    return {'file':destination.name,'files':len(entries),**digest(destination)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--repo',type=Path,default=Path(__file__).resolve().parents[1])
    p.add_argument('--raw-root',type=Path,required=True)
    p.add_argument('--output-dir',type=Path,required=True)
    args = p.parse_args()
    files = list(code_files(args.repo))
    code = create_archive(args.output_dir/'electricity-price-code.zip',files)
    rawfiles = [(f,'data/raw/'+f.relative_to(args.raw_root).as_posix()) for f in sorted(args.raw_root.rglob('*'))
                if f.is_file() and not f.is_symlink() and f.suffix.lower() in {'.csv','.zip'}]
    if not rawfiles:raise ValueError('Raw snapshot is empty')
    cloud = create_archive(args.output_dir/'electricity-price-cloud-bootstrap.zip',files+rawfiles)
    report = {'code':code,'cloud_bootstrap':cloud,'raw_files':len(rawfiles),
              'note':'Upload checksum verification does not prove a cloud Spark job has run.'}
    (args.output_dir/'release_checksums.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2))


if __name__ == '__main__':main()
