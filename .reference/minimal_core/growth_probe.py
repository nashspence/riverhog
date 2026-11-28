"""Small exact-input witness of the direct validator's sum-of-prefix limitation.

This is journal validation only: archive member count/payload are absent, not
invented timing allowances. Each case fixes the final assertion set and compares
one batched documentary frame with one added assertion per frame. Every source
is generated through the current create_journal/append_assertions APIs, then
validated by both current and direct implementations. A 45-second child limit
retains interrupted cases. Timings are diagnostics, never empirical floors.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

SOURCE = "60612eded1e0e4e5188c28a84697435eb969fad0"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run_case(count, output, reuse=None):
    from riverhog_provenance import append_assertions, assertion, create_journal, validate_journal

    from .validation import validate_journal_chunks_once

    output.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    if reuse is not None:
        scattered = (reuse / "scattered.jsonseq").read_bytes()
        batched = (reuse / "batched.jsonseq").read_bytes()
    else:
        who = "urn:uuid:" + str(uuid5(NAMESPACE_URL, "riverhog-minimal-core-growth-recorder"))
        rows = [assertion("agent", who, object_id=who, kind="software", name="recorder")]
        for index in range(1, count):
            rows.append(
                assertion(
                    "agent",
                    who,
                    object_id="urn:uuid:"
                    + str(uuid5(NAMESPACE_URL, f"riverhog-minimal-core-growth-agent-{index}")),
                    kind="software",
                    name=f"record-{index}",
                )
            )
        stamp = "2026-11-28T00:00:00Z"
        scattered = create_journal(
            {"agents": [rows[0]]}, recorded_by_agent_id=who, recorded_at=stamp
        )
        for row in rows[1:]:
            scattered = append_assertions(
                scattered, {"agents": [row]}, recorded_by_agent_id=who, recorded_at=stamp
            )
        batched = create_journal({"agents": rows}, recorded_by_agent_id=who, recorded_at=stamp)
    preparation_seconds = time.perf_counter() - started
    result = {
        "assertions": count,
        "input_preparation_seconds": preparation_seconds,
        "reused_exact_inputs": reuse is not None,
        "audited_source": SOURCE,
        "records": [],
    }
    for name, raw in (("scattered", scattered), ("batched", batched)):
        source = output / (name + ".jsonseq")
        source.write_bytes(raw)
        before = time.perf_counter()
        with validate_journal(raw) as current:
            current_seconds = time.perf_counter() - before
            before = time.perf_counter()
            counts = Counter()
            with validate_journal_chunks_once((raw,), counts=counts) as direct:
                direct_seconds = time.perf_counter() - before
                if current.materialize() != direct.materialize():
                    raise AssertionError("current and direct journal results differ")
                for ordinal in range(len(current.frames)):
                    if current.anchor_at(ordinal) != direct.anchor_at(ordinal):
                        raise AssertionError("exact documentary prefix differs")
                result["records"].append(
                    {
                        "shape": name,
                        "input_file": source.name,
                        "input_sha256": sha(source),
                        "input_bytes": len(raw),
                        "frames": len(direct.frames),
                        "current_seconds": current_seconds,
                        "direct_seconds": direct_seconds,
                        "exact_results_and_prefixes_match": True,
                        "counts": dict(counts),
                    }
                )
    result["case_seconds"] = time.perf_counter() - started
    (output / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--case", type=int, help=argparse.SUPPRESS)
    parser.add_argument(
        "--reuse-inputs", type=Path, help="reuse frozen inputs from an earlier probe directory"
    )
    args = parser.parse_args()
    if args.case is not None:
        run_case(args.case, args.output, args.reuse_inputs)
        return 0
    args.output.mkdir(parents=True, exist_ok=False)
    repository = Path.cwd()
    files = [
        Path(__file__),
        Path(__file__).with_name("validation.py"),
        repository / "packages/riverhog-provenance/src/riverhog_provenance/journal.py",
        repository / "packages/riverhog-provenance/src/riverhog_provenance/graph.py",
        repository / "packages/riverhog-provenance/src/riverhog_provenance/corpus.py",
    ]
    evidence = {
        "audited_source": SOURCE,
        "boundary": (
            "Journal-only validation; no archive payload/member operation or throughput claim"
        ),
        "limitation": (
            "Scattered frames recheck every effective prefix: rows=F*(F+1)/2 for one new row "
            "per frame; batched rows=F"
        ),
        "timing_conditions": (
            "Local subprocess diagnostics; may overlap fixture preparation; "
            "not canonical or matched throughput evidence"
        ),
        "case_deadline_seconds": 45,
        "source_sha256": {str(path.relative_to(repository)): sha(path) for path in files},
        "python": sys.version,
        "cases": [],
    }
    for count in (1, 2, 4, 8, 16):
        output = args.output / f"assertions-{count}"
        output.mkdir()
        command = [
            sys.executable,
            "-m",
            "minimal_core.growth_probe",
            "--case",
            str(count),
            "--output",
            str(output),
        ]
        if args.reuse_inputs is not None:
            command.extend(["--reuse-inputs", str(args.reuse_inputs / f"assertions-{count}")])
        started = time.perf_counter()
        try:
            process = subprocess.run(command, capture_output=True, timeout=45, check=False)
            (output / "stdout.log").write_bytes(process.stdout)
            (output / "stderr.log").write_bytes(process.stderr)
            status = "passed" if process.returncode == 0 else "failed"
            row = {
                "assertions": count,
                "status": status,
                "returncode": process.returncode,
                "original_child_received": True,
            }
        except subprocess.TimeoutExpired as exc:
            # subprocess.run kills and waits for its actual child on timeout.
            (output / "stdout.log").write_bytes(exc.stdout or b"")
            (output / "stderr.log").write_bytes(exc.stderr or b"")
            row = {
                "assertions": count,
                "status": "interrupted-at-deadline",
                "original_child_received": True,
            }
        row["wall_seconds_including_startup"] = time.perf_counter() - started
        result = output / "result.json"
        if result.is_file():
            row["result"] = json.loads(result.read_text())
        evidence["cases"].append(row)
        (args.output / "evidence.json").write_text(
            json.dumps(evidence, indent=2, sort_keys=True) + "\n"
        )
        print(json.dumps({"assertions": count, "status": row["status"]}), flush=True)
    return int(any(row["status"] != "passed" for row in evidence["cases"]))


if __name__ == "__main__":
    raise SystemExit(main())
