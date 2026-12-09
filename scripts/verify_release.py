#!/usr/bin/env python3
"""Verify a downloaded code/cloud bootstrap ZIP before restoring or cleanup."""
import argparse
import hashlib
import json
from pathlib import PurePosixPath
import zipfile


def verify(path):
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        if len(names) != len(set(names)):
            raise ValueError('Duplicate ZIP entries')
        manifest = json.loads(z.read('MANIFEST.json'))
        wanted = {item['path'] for item in manifest['files']} | {'MANIFEST.json'}
        if set(names) != wanted:raise ValueError('Manifest/member mismatch')
        for entry in manifest['files']:
            name = PurePosixPath(entry['path'])
            if name.is_absolute() or '..' in name.parts or '\\' in entry['path']:
                raise ValueError('Unsafe ZIP member')
            sha = hashlib.sha256(); size = 0
            with z.open(entry['path']) as f:
                for chunk in iter(lambda:f.read(1024*1024),b''):
                    sha.update(chunk);size += len(chunk)
            if sha.hexdigest() != entry['sha256'] or size != entry['bytes']:
                raise ValueError('Checksum mismatch: '+entry['path'])
        return {'status':'passed','files':len(manifest['files'])}


if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('archive')
    print(json.dumps(verify(p.parse_args().archive)))
