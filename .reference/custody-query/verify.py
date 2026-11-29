#!/usr/bin/env python3
"""Verify retained evidence and unchanged product bytes; execute no experiment."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tarfile


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proffer", type=Path, help="Proffer checkout pinned to the manifest revision")
    args = parser.parse_args()
    directory = Path(__file__).resolve().parent
    repository = directory.parents[1]
    manifest = json.loads((directory / "evidence-manifest.json").read_text())
    archive = directory / manifest["archive"]["file"]
    assert archive.stat().st_size == manifest["archive"]["bytes"], "archive byte length differs"
    assert digest(archive) == manifest["archive"]["sha256"], "archive SHA256 differs"
    expected = {entry["path"]: entry for entry in manifest["files"]}
    assert len(expected) == len(manifest["files"]), "duplicate inventory path"
    seen = set()
    captured = {}
    capture = {manifest["source_inventory"], *manifest["exposed_sources"].values()}
    total = 0
    with tarfile.open(archive, "r:xz") as bundle:
        for member in bundle:
            path = PurePosixPath(member.name)
            assert member.isfile() and not path.is_absolute() and ".." not in path.parts, member.name
            assert member.name in expected and member.name not in seen, member.name
            entry = expected[member.name]
            assert member.size == entry["bytes"], member.name
            stream = bundle.extractfile(member)
            assert stream is not None
            value = hashlib.sha256()
            parts = []
            with stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    value.update(block)
                    if member.name in capture:
                        parts.append(block)
            assert value.hexdigest() == entry["sha256"], member.name
            if member.name in capture:
                captured[member.name] = b"".join(parts)
            seen.add(member.name)
            total += member.size
    assert seen == set(expected), "archive inventory incomplete"
    assert len(seen) == manifest["archive"]["files"], "archive file count differs"
    assert total == manifest["archive"]["uncompressed_bytes"], "archive payload bytes differ"

    inventory = json.loads(captured[manifest["source_inventory"]])
    base = inventory["commit"]
    assert git(repository, "rev-parse", base + "^{tree}") == inventory["tree"], "base tree differs"
    tracked = set(subprocess.check_output(
        ["git", "-C", str(repository), "ls-tree", "-rz", "--name-only", base]
    ).decode().split("\0")) - {""}
    assert tracked == {entry["path"] for entry in inventory["files"]}, "base inventory differs"
    source_bytes = 0
    for entry in inventory["files"]:
        path = repository / entry["path"]
        assert path.stat().st_size == entry["bytes"], entry["path"]
        assert digest(path) == entry["sha256"], entry["path"]
        source_bytes += entry["bytes"]
    assert len(tracked) == inventory["file_count"] and source_bytes == inventory["bytes"]
    for exposed, archived in manifest["exposed_sources"].items():
        assert (repository / exposed).read_bytes() == captured[archived], exposed

    proffer = "not requested"
    if args.proffer:
        checkout = args.proffer.resolve()
        assert git(checkout, "rev-parse", "HEAD") == manifest["proffer_commit"], "Proffer revision differs"
        subprocess.run([sys.executable, str(checkout / "check.py"),
                        str(repository / ".reference" / "proffer.json")], check=True)
        proffer = "passed at " + manifest["proffer_commit"]
    print(json.dumps({"result": "passed", "archive_files": len(seen),
        "archive_payload_bytes": total, "unchanged_product_files": len(tracked),
        "unchanged_product_bytes": source_bytes, "exposed_sources": len(manifest["exposed_sources"]),
        "proffer": proffer, "experiments_rerun": False}, sort_keys=True))


if __name__ == "__main__":
    main()
