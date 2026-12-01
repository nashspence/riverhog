#!/usr/bin/env python3
"""Verify every reference and evidence byte; optionally extract to a new directory."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import tarfile


def digest(stream) -> tuple[int, str]:
    size = 0
    sha = hashlib.sha256()
    while chunk := stream.read(1024 * 1024):
        size += len(chunk)
        sha.update(chunk)
    return size, sha.hexdigest()


def safe_relative(name: str) -> None:
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or not path.parts:
        raise ValueError('unsafe inventory path: ' + name)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--extract', type=Path)
    args = parser.parse_args()
    reference = Path(__file__).resolve().parents[1]
    manifest = json.loads((reference / 'preserved-history/SHA256SUMS.json').read_text())
    for name, expected in manifest.items():
        safe_relative(name)
        path = reference / name
        assert not path.is_symlink(), name
        with path.open('rb') as stream:
            size, sha = digest(stream)
        assert (size, sha) == (expected['bytes'], expected['sha256']), name
    archive_path = reference / 'preserved-history/evidence.tar.xz'
    with tarfile.open(archive_path, 'r:xz') as archive:
        members = archive.getmembers()
        assert all(m.isfile() for m in members)
        assert len(members) == len({m.name for m in members})
        for member in members:
            safe_relative(member.name)
        inventory_stream = archive.extractfile('evidence/SHA256SUMS.json')
        assert inventory_stream is not None
        inventory = json.load(inventory_stream)
        assert {m.name for m in members} == {
            'evidence/' + name for name in inventory
        } | {'evidence/SHA256SUMS.json'}
        for name, expected in inventory.items():
            safe_relative(name)
            stream = archive.extractfile('evidence/' + name)
            assert stream is not None
            with stream:
                size, sha = digest(stream)
            assert (size, sha) == (expected['bytes'], expected['sha256']), name
        if args.extract is not None:
            args.extract.mkdir(parents=True, exist_ok=False)
            archive.extractall(args.extract, filter='data')
    print(json.dumps({'verified_reference_files':len(manifest),
                      'verified_evidence_files':len(inventory),
                      'extracted_to':str(args.extract) if args.extract else None}))


if __name__ == '__main__':
    main()
