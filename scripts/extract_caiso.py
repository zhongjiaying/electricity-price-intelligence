#!/usr/bin/env python3
"""Extract validated CSV-only OASIS archives without trusting member paths."""
import argparse
from pathlib import Path, PurePosixPath
import zipfile


def extract(raw_root):
    for archive in sorted((raw_root/'caiso').glob('*.zip')):
        with zipfile.ZipFile(archive) as z:
            if z.testzip():
                raise ValueError('ZIP CRC failure: '+archive.name)
            target = raw_root/'caiso'/'extracted'/archive.stem
            members = [m for m in z.infolist() if not m.is_dir()]
            if not members or any(PurePosixPath(m.filename).suffix.lower() != '.csv' for m in members):
                raise ValueError('Expected CSV-only CAISO archive: '+archive.name)
            for member in members:
                p = PurePosixPath(member.filename)
                if p.is_absolute() or '..' in p.parts or len(p.parts) != 1 or '\\' in member.filename:
                    raise ValueError('Unsafe ZIP member: '+member.filename)
                content = z.read(member)
                target.mkdir(parents=True,exist_ok=True)
                dest = target/member.filename
                if dest.exists() and dest.read_bytes() != content:
                    raise ValueError('Existing extraction differs: '+str(dest))
                dest.write_bytes(content)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('raw_root',type=Path)
    extract(p.parse_args().raw_root)
