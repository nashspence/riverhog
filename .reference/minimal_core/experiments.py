"""Small serial measurements with original-process receiving and exact output checks.

Fixture construction is separate and explicitly reported, not erased. Every
publish and reader observation is a fresh process with production scrypt18.
This local direct-core boundary is not the canonical production/Actions rail.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for data in iter(lambda: stream.read(65536), b""):
            digest.update(data)
    return digest.hexdigest()


def source_identity():
    folder = Path(__file__).resolve().parent
    repository = folder.parents[1]
    return {
        "repository_head": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=repository, text=True
        ).strip(),
        "python_files": {p.name: sha(p) for p in sorted(folder.glob("*.py"))},
        "uv_lock_sha256": sha(repository / "uv.lock"),
        "product_diff": subprocess.check_output(
            [
                "git",
                "diff",
                "60612eded1e0e4e5188c28a84697435eb969fad0",
                "--",
                ".",
                ":(exclude).reference",
            ],
            cwd=repository,
            text=True,
        ),
    }


def target(workload, fresh):
    return (
        0.5
        + int(fresh)
        + 1.5 * workload["K"]
        + 0.050 * workload["N"]
        + 0.0001 * (workload["V"] + workload["E"])
        + (workload["P"] + workload["M"]) / (50 * 2**20)
    )


def _child(arguments, *, secret, timeout, cwd):
    clock = time.perf_counter()
    process = subprocess.Popen(
        arguments, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=cwd
    )
    timed_out = False
    try:
        stdout, stderr = process.communicate(secret, timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        process.kill()
        stdout, stderr = process.communicate()
    elapsed = time.perf_counter() - clock
    try:
        result = json.loads(stdout)
    except (ValueError, UnicodeError):
        result = None
    record = {
        "complete_process_seconds": elapsed,
        "exit_code": process.returncode,
        "timed_out": timed_out,
        "original_process_received": True,
        "stdout": stdout.decode(errors="replace"),
        "stderr": stderr.decode(errors="replace"),
        "result": result,
    }
    return record


def _verify_output(source, output):
    # Independent plain hashlib oracle over every original selected object.
    count, total = 0, 0
    with (source / "inventory.jsonl").open("rb") as inventory:
        for raw in inventory:
            row = json.loads(raw)
            path = output / row["name"]
            if path.stat().st_size != row["bytes"] or sha(path) != row["sha256"]:
                raise ValueError("independent output oracle found a changed selected object")
            count += 1
            total += row["bytes"]
    actual_count = sum(1 for path in output.rglob("*") if path.is_file())
    if actual_count != count:
        raise ValueError("independent output oracle found an unlisted object")
    return {"objects": count, "bytes": total, "all_exact": True, "no_extra_files": True}


def observation(source, *, case, repeat, timeout=45):
    source = Path(source).resolve()
    spec = json.loads((source / "source_spec.json").read_bytes())
    script = Path(__file__).with_name("cli.py").resolve()
    record = {
        "case": case,
        "repeat": repeat,
        "workload": spec["workload"],
        "source_inventory_sha256": sha(source / "inventory.jsonl"),
        "fixture_setup": json.loads((source / "setup-evidence.json").read_bytes()),
        "target_warm_seconds": target(spec["workload"], False),
        "target_fresh_seconds": target(spec["workload"], True),
    }
    if record["source_inventory_sha256"] != spec["inventory_sha256"]:
        raise ValueError("frozen input inventory changed")
    workspace = Path(tempfile.mkdtemp(prefix="minimal-core-observation-"))
    uncertain = False
    try:
        # Preparation of isolated ORIGINAL input/storage is outside the direct
        # operation. Actual input admission/reading/validation are timed inside.
        selected = workspace / "source"
        shutil.copytree(source, selected)
        store, outputs, empty = workspace / "store", workspace / "outputs", workspace / "reader-cwd"
        for folder in (store, outputs, empty):
            folder.mkdir()
        secret = os.urandom(32)
        invocation = [
            sys.executable,
            str(script),
            "publish",
            str(selected),
            str(store),
            "archive.age",
            "--inventory-sha256",
            spec["inventory_sha256"],
        ]
        record["publication"] = pub = _child(
            invocation, secret=secret, timeout=timeout, cwd=workspace
        )
        if pub["exit_code"] != 0:
            uncertain = bool(
                pub.get("result") and pub["result"].get("status") == "publication-uncertain"
            )
            record["status"] = "publication-failed-or-unqualified"
            return record
        if sorted(path.name for path in store.iterdir()) != ["archive.age"]:
            raise ValueError("publication left unexpected upload staging state")
        # The independent reader receives no original input/upload scratch or
        # application DB. Retain scalar identities only; use the frozen master
        # solely in the parent oracle AFTER the child has completely returned.
        shutil.rmtree(selected)
        record["run_original_inputs_removed_before_reader"] = not selected.exists()
        record["upload_staging_absent_before_reader"] = True
        receipt = pub["result"]
        invocation = [
            sys.executable,
            str(script),
            "recover",
            str(store / "archive.age"),
            str(outputs / "recovered"),
            "--ciphertext-sha256",
            receipt["ciphertext_sha256"],
            "--artifact-set-sha256",
            receipt["artifact_set_sha256"],
        ]
        record["recovery"] = recovery = _child(
            invocation, secret=secret, timeout=timeout, cwd=empty
        )
        if recovery["exit_code"] != 0:
            uncertain = bool(
                recovery.get("result")
                and recovery["result"].get("status") == "publication-uncertain"
            )
            record["status"] = "recovery-failed-or-unqualified"
            return record
        record["output_oracle"] = _verify_output(source, outputs / "recovered")
        record["combined_sequential_process_seconds"] = (
            pub["complete_process_seconds"] + recovery["complete_process_seconds"]
        )
        record["publication_fits_exploratory_fresh_target"] = (
            pub["complete_process_seconds"] <= record["target_fresh_seconds"]
        )
        record["recovery_fits_same_exploratory_fresh_target"] = (
            recovery["complete_process_seconds"] <= record["target_fresh_seconds"]
        )
        record["combined_fits_single_fresh_target"] = (
            record["combined_sequential_process_seconds"] <= record["target_fresh_seconds"]
        )
        record["status"] = "complete-correct-local-diagnostic"
        return record
    finally:
        cleanup = time.perf_counter()
        if uncertain:
            record["workspace_retained_for_uncertain_publication"] = str(workspace)
            record["workspace_cleanup_complete"] = False
        else:
            shutil.rmtree(workspace)
            record["workspace_cleanup_complete"] = not workspace.exists()
        record["harness_cleanup_seconds"] = time.perf_counter() - cleanup


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--cases", nargs="+", default=["f1", "f2", "f4", "f16", "byte4m", "plain-f1"]
    )
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 3:
        parser.error("this small research driver admits one to three repetitions")
    result = {
        "format": "riverhog-minimal-core-local-experiment/v1",
        "source": source_identity(),
        "environment": {
            "python": sys.version,
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "cpu_affinity_count": len(os.sched_getaffinity(0)),
            "storage": "local POSIX filesystem; durability calls exercised, no power-cut test",
            "temporary_filesystem_observed": subprocess.check_output(
                ["df", "-T", tempfile.gettempdir()], text=True
            ).strip(),
            "cache": "uncontrolled OS filesystem cache; no eviction claim",
            "parallelism": (
                "serial cases; one synchronous application worker; fresh child per operation"
            ),
            "security": (
                "real current age-scrypt18; fresh random operation passphrase via stdin pipe"
            ),
            "authority": "local operator; no production app-key/HTTP/provider admission claim",
        },
        "boundary": {
            "publication": (
                "fresh command entry through validation, encrypted source stream, file+directory "
                "sync, publication and owned-resource receiving/process exit"
            ),
            "recovery": (
                "separate fresh command, ciphertext+key plus optional selected ciphertext and "
                "artifact-set digests, full EOF authentication, exact "
                "semantic verification and durable output publication/receiving/process exit"
            ),
            "combined": (
                "sum of the two complete command durations; excludes between-command source-copy "
                "removal, parent output oracle and harness cleanup, which are reported separately"
            ),
            "excluded_and_reported": (
                "canonical source-history construction; fixture copying; parent output oracle; "
                "harness cleanup; production ingress/HTTP/app authorization/provider coordination"
            ),
            "target": (
                "research envelope compared separately to each fresh command; combined also "
                "reported against one envelope; no accepted gate"
            ),
        },
        "observations": [],
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for case in args.cases:
        for repeat in range(args.repeats):
            item = observation(args.inputs / case, case=case, repeat=repeat + 1)
            result["observations"].append(item)
            args.output.write_text(json.dumps(result, indent=2) + "\n")
            print(
                json.dumps(
                    {
                        "case": case,
                        "repeat": repeat + 1,
                        "status": item["status"],
                        "publication_seconds": item["publication"]["complete_process_seconds"],
                        "recovery_seconds": item.get("recovery", {}).get(
                            "complete_process_seconds"
                        ),
                    }
                ),
                flush=True,
            )
            if item["status"] != "complete-correct-local-diagnostic":
                return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
