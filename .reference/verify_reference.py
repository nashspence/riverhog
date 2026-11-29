#!/usr/bin/env python3
"""Check reference identities; this does not execute or accept the product patch."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--proffer", type=Path, help="Checkout of the pinned Proffer validator")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    source = json.loads((root / "SOURCES.json").read_text())
    patch = root / source["patch"]["path"]
    assert digest(patch) == source["patch"]["sha256"], "patch hash"
    assert patch.stat().st_size == source["patch"]["bytes"], "patch length"

    with tempfile.TemporaryDirectory(prefix="proffer-verify-") as directory:
        environment = dict(os.environ, GIT_INDEX_FILE=str(Path(directory) / "index"))

        def git(*arguments: str) -> bytes:
            return subprocess.check_output(
                ["git", *arguments], cwd=args.repo, env=environment
            )

        git("read-tree", source["base_commit"])
        git("apply", "--cached", "--check", str(patch))
        git("apply", "--cached", str(patch))
        tree = git("write-tree").decode().strip()
        assert tree == source["candidate_tree"], "candidate tree"
        actual_paths = set(git("diff", "--cached", "--name-only", source["base_commit"]).decode().splitlines())
        assert actual_paths == {row["path"] for row in source["files"]}, "candidate file inventory"
        for row in source["files"]:
            contents = git("show", f"{tree}:{row['path']}")
            assert len(contents) == row["bytes"], row["path"]
            assert hashlib.sha256(contents).hexdigest() == row["sha256"], row["path"]

    manifest = json.loads((root / "evidence-manifest.json").read_text())
    archive = root / manifest["archive"]["path"]
    assert digest(archive) == manifest["archive"]["sha256"], "archive hash"
    assert archive.stat().st_size == manifest["archive"]["bytes"], "archive length"
    expected = {row["path"]: row for row in manifest["files"]}
    assert len(expected) == len(manifest["files"]), "duplicate manifest path"
    checked = set()
    total = 0
    with tarfile.open(archive, "r|xz") as bundle:
        for member in bundle:
            assert member.isfile(), f"non-file archive member: {member.name}"
            assert member.name in expected and member.name not in checked, member.name
            row = expected[member.name]
            assert member.size == row["bytes"], member.name
            stream = bundle.extractfile(member)
            assert stream is not None
            assert hashlib.file_digest(stream, "sha256").hexdigest() == row["sha256"], member.name
            checked.add(member.name)
            total += member.size
    assert checked == set(expected), "missing archive member"

    if args.proffer is not None:
        pin = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.proffer).decode().strip()
        assert pin == source["proffer_commit"], "Proffer pin"
        subprocess.run([sys.executable, str(args.proffer / "check.py"), str(root / "proffer.json")], check=True)

    print(json.dumps({"candidate_tree": tree, "candidate_files": len(source["files"]),
                      "evidence_files": len(checked), "evidence_bytes": total,
                      "schema_checked": args.proffer is not None, "success": True}, sort_keys=True))


if __name__ == "__main__":
    main()
