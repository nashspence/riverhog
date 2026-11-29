#!/usr/bin/env python3
"""Verify this research handoff's bytes and source boundary, without experiments."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tarfile

BASE = "3df618a29aa85fdee07a7825dca88e7ca126429e"
BASE_TREE = "c26eb97a280f91b93a2713ba23262c4ecc5cb998"
PROFFER = "2ce5e15c3191fcdc2be70213c0170f57c852a883"


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proffer", type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    repo = here.parent.parent
    manifest = json.loads((here / "evidence-manifest.json").read_bytes())
    archive = here / manifest["archive"]["path"]
    require(archive.stat().st_size == manifest["archive"]["bytes"], "archive length differs")
    require(digest(archive) == manifest["archive"]["sha256"], "archive digest differs")
    expected = {row["path"]: row for row in manifest["files"]}
    require(len(expected) == len(manifest["files"]) == manifest["file_count"], "duplicate inventory path")
    observed = set()
    original = None
    total = 0
    with tarfile.open(archive, "r:xz") as tar:
        for member in tar:
            path = PurePosixPath(member.name)
            require(member.isfile() and not path.is_absolute() and ".." not in path.parts,
                    "unsafe archive entry")
            require(member.name not in observed and member.name in expected, "unexpected or duplicate entry")
            row = expected[member.name]
            require(member.size == row["bytes"], f"length differs: {member.name}")
            stream = tar.extractfile(member)
            require(stream is not None, f"missing stream: {member.name}")
            h = hashlib.sha256()
            length = 0
            captured = bytearray() if member.name == "root/source-before.json" else None
            with stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    h.update(block)
                    length += len(block)
                    if captured is not None:
                        captured.extend(block)
            require(length == row["bytes"] and h.hexdigest() == row["sha256"],
                    f"contents differ: {member.name}")
            if captured is not None:
                original = json.loads(captured)
            observed.add(member.name)
            total += length
    require(observed == set(expected), "archive omits inventory entries")
    require(total == manifest["uncompressed_bytes"], "total evidence length differs")
    require(original is not None and original["commit"] == BASE and original["tree"] == BASE_TREE,
            "source manifest has wrong base")
    require(git(repo, "rev-parse", BASE + "^{tree}") == BASE_TREE, "git base tree differs")
    for row in original["files"]:
        path = repo / row["path"]
        require(path.is_file() and path.stat().st_size == row["bytes"] and digest(path) == row["sha256"],
                f"product source differs: {row['path']}")
    expected_product = {row["path"] for row in original["files"]}
    tracked_product = {path for path in git(repo, "ls-files").splitlines()
                       if not path.startswith(".reference/")}
    require(tracked_product == expected_product, "product tracked inventory differs")
    changed = git(repo, "diff", "--name-only", "--no-renames", BASE, "HEAD").splitlines()
    require(all(path.startswith(".reference/") for path in changed), "commit changes product source")
    compiler = expected["catalog/observer/compact_reference.py"]
    require(digest(here / "compact_reference.py") == compiler["sha256"], "exposed compiler differs from evidence")
    require(git(args.proffer, "rev-parse", "HEAD") == PROFFER, "Proffer checkout has wrong revision")
    require(not git(args.proffer, "diff", "HEAD", "--name-only"), "Proffer tracked source is edited")
    subprocess.run([sys.executable, str(args.proffer / "check.py"), str(repo / ".reference/proffer.json")],
                   check=True)
    print(json.dumps({
        "offline_evidence_integrity": "passed", "archive_sha256": digest(archive),
        "evidence_files": len(observed), "evidence_bytes": total,
        "unchanged_product_files": len(expected_product), "product_base": BASE,
        "product_tree": BASE_TREE, "compiler_sha256": compiler["sha256"],
        "proffer_validator": PROFFER,
        "scope": "inventory and schema verification; no publication, performance or product qualification",
    }, sort_keys=True))


if __name__ == "__main__":
    main()
