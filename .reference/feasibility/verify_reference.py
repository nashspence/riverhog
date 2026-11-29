#!/usr/bin/env python3
"""Verify this research reference without extracting evidence or running product code."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tarfile
import tempfile


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proffer", type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    reference = here.parent
    repo = reference.parent
    source = json.loads((here / "SOURCES.json").read_text())

    def git(*args: str, env: dict[str, str] | None = None) -> bytes:
        return subprocess.check_output(["git", *args], cwd=repo, env=env)

    parent = source["reference_parent_commit"]
    assert git("rev-parse", f"{parent}^{{tree}}").decode().strip() == source["reference_parent_tree"]
    assert not git("diff", "--name-only", parent, "--", ".", ":(exclude).reference")
    assert not git("status", "--porcelain", "--untracked-files=all", "--", ".", ":(exclude).reference")
    inherited = git("ls-tree", "-r", "--name-only", parent, ".reference").decode().splitlines()
    preserved = [p for p in inherited if p not in (".reference/HANDOFF.md", ".reference/proffer.json")]
    for name in preserved:
        assert (repo / name).read_bytes() == git("show", f"{parent}:{name}"), name

    manifest = json.loads((here / "evidence-manifest.json").read_text())
    archive = here / manifest["archive"]["path"]
    assert archive.stat().st_size == manifest["archive"]["bytes"]
    with archive.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == manifest["archive"]["sha256"]
    expected = {row["path"]: row for row in manifest["files"]}
    assert len(expected) == len(manifest["files"]) == manifest["file_count"]
    seen: set[str] = set()
    total = 0
    with tarfile.open(archive, "r|xz") as bundle:
        for member in bundle:
            assert member.isfile() and not PurePosixPath(member.name).is_absolute()
            assert ".." not in PurePosixPath(member.name).parts
            assert member.name in expected and member.name not in seen, member.name
            row = expected[member.name]
            assert member.size == row["bytes"], member.name
            stream = bundle.extractfile(member)
            assert stream is not None
            assert hashlib.file_digest(stream, "sha256").hexdigest() == row["sha256"], member.name
            seen.add(member.name)
            total += member.size
    assert seen == set(expected) and total == manifest["total_bytes"]

    report_sources = {
        "REDUCTION-AUDIT.md": "research-feasibility-reduction/REDUCTION-AUDIT.md",
        "ACTUAL-ORIGIN-RESULT.md": "research-feasibility-reduction/ACTUAL-ORIGIN-RESULT.md",
        "Q-FEASIBILITY.md": "research-feasibility-q/Q-FEASIBILITY.md",
        "LITERATURE.md": "research-feasibility-literature/LITERATURE.md",
        "LITERATURE-SOURCES.json": "research-feasibility-literature/SOURCES.json",
    }
    for name, archived in report_sources.items():
        assert digest((here / name).read_bytes()) == expected[archived]["sha256"], name

    candidate = json.loads((reference / "SOURCES.json").read_text())
    patch = reference / candidate["patch"]["path"]
    assert digest(patch.read_bytes()) == candidate["patch"]["sha256"]
    assert patch.stat().st_size == candidate["patch"]["bytes"]
    with tempfile.TemporaryDirectory(prefix="feasibility-index-") as directory:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(directory) / "index"))
        git("read-tree", candidate["base_commit"], env=env)
        git("apply", "--cached", "--check", str(patch), env=env)
        git("apply", "--cached", str(patch), env=env)
        tree = git("write-tree", env=env).decode().strip()
        assert tree == source["candidate_tree"] == candidate["candidate_tree"]
        paths = git("diff", "--cached", "--name-only", candidate["base_commit"], env=env).decode().splitlines()
        assert set(paths) == {row["path"] for row in candidate["files"]}
        for row in candidate["files"]:
            data = git("show", f"{tree}:{row['path']}", env=env)
            assert len(data) == row["bytes"] and digest(data) == row["sha256"], row["path"]

    pin = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=args.proffer).decode().strip()
    assert pin == source["proffer_commit"], "Proffer pin"
    for name in ("check.py", "schema/proffer.schema.json"):
        assert (args.proffer / name).read_bytes() == subprocess.check_output(["git", "show", f"{pin}:{name}"], cwd=args.proffer)
    subprocess.run([sys.executable, str(args.proffer / "check.py"), str(reference / "proffer.json")], check=True)

    receipt = {
        "success": True,
        "candidate_tree": tree,
        "candidate_files": len(candidate["files"]),
        "inherited_reference_files_unchanged": len(preserved),
        "product_files_unchanged_from_reference_parent": True,
        "evidence_files": len(seen),
        "evidence_uncompressed_bytes": total,
        "evidence_archive": manifest["archive"],
        "report_copies_checked": len(report_sources),
        "proffer_commit": pin,
        "proffer_schema_checked": True,
        "handoff_sha256": digest((reference / "proffer.json").read_bytes()),
        "verifier_sha256": digest(Path(__file__).read_bytes()),
        "python": sys.version,
        "scope": "Artifact integrity, unchanged carriers and private candidate reconstruction; no product execution or acceptance.",
    }
    print(json.dumps(receipt, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
