"""Trusted installation checks and original database receiving for a native cohort."""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import os
import platform
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any


def audit(subject: Path) -> dict[str, Any]:
    subject = subject.resolve(strict=True)
    workspace = tomllib.loads((subject / "pyproject.toml").read_text())["tool"]["uv"]["workspace"]
    projects = sorted(
        {
            project.resolve()
            for pattern in workspace["members"]
            for project in subject.glob(pattern)
            if (project / "pyproject.toml").is_file()
        }
    )
    rows = []
    for project in projects:
        metadata = tomllib.loads((project / "pyproject.toml").read_text())["project"]
        distribution = importlib.metadata.distribution(metadata["name"])
        direct = json.loads(distribution.read_text("direct_url.json") or "{}")
        if direct.get("url") != project.as_uri() or direct.get("dir_info", {}).get("editable"):
            raise ValueError("workspace installation is not the selected noneditable source")
        source = project / "src"
        expected = {
            path.relative_to(source).as_posix()
            for path in source.rglob("*.py")
            if "__pycache__" not in path.parts
        }
        installed = {str(path) for path in distribution.files or () if str(path).endswith(".py")}
        if not expected or installed != expected:
            raise ValueError("installed workspace Python inventory differs from source")
        for relative in sorted(installed):
            path = Path(str(distribution.locate_file(relative))).resolve(strict=True)
            if path.is_relative_to(subject) or not path.is_relative_to(Path(sys.prefix).resolve()):
                raise ValueError("workspace imports are not isolated installed files")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if digest != hashlib.sha256((source / relative).read_bytes()).hexdigest():
                raise ValueError("installed workspace Python bytes differ from source")
            rows.append(
                {
                    "distribution": metadata["name"],
                    "source": (source / relative).relative_to(subject).as_posix(),
                    "sha256": digest,
                }
            )
    if not rows:
        raise ValueError("workspace Python source audit is empty")
    return {
        "scope": "installed workspace Python source bytes",
        "python": platform.python_version(),
        "projects": len(projects),
        "files": len(rows),
        "files_sha256": hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest(),
        "lock_sha256": hashlib.sha256((subject / "uv.lock").read_bytes()).hexdigest(),
        "source": subprocess.check_output(
            ["git", "-C", str(subject), "rev-parse", "HEAD"], text=True
        ).strip(),
        "files_match": True,
    }


def _prepared_roots(root: Path) -> dict[str, Path]:
    resource = importlib.import_module("all_policy.performance.prepared_storage").inspect(root)
    if resource["errors"]:
        raise ValueError("original prepared resource is not inspectable")
    return {key: Path(value) for key, value in resource["resource_roots"].items()}


def database_failure(container: str) -> dict[str, Any]:
    """Classify bounded diagnostics after the caller proves allocation ownership."""
    try:
        state = json.loads(
            subprocess.check_output(
                [
                    "docker",
                    "inspect",
                    "--format",
                    '{"running":{{json .State.Running}},'
                    '"oom_killed":{{json .State.OOMKilled}},'
                    '"exit_code":{{json .State.ExitCode}}}',
                    container,
                ],
                text=True,
                timeout=3,
            )
        )
        if (
            type(state.get("running")) is not bool
            or type(state.get("oom_killed")) is not bool
            or type(state.get("exit_code")) is not int
        ):
            raise ValueError("database diagnostic state is invalid")
        logs = subprocess.run(
            ["docker", "logs", "--tail", "64", container],
            capture_output=True,
            timeout=3,
            check=True,
        )
        raw = logs.stdout + logs.stderr
        data = raw[:65536]
        return {
            "observed": True,
            **state,
            "log_bytes_classified": len(data),
            "log_truncated": len(raw) > len(data),
            "conditions": {
                "no_space": b"No space left on device" in data,
                "wal_write_failure": b'could not write to file "pg_wal/' in data,
                "panic": b"PANIC:" in data,
                "fatal": b"FATAL:" in data,
                "out_of_memory": b"out of memory" in data,
                "database_shutdown": b"database system is shut down" in data,
            },
        }
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        return {"observed": False, "error_type": type(error).__name__}


def receive_databases(root: Path) -> dict[str, Any]:
    """Receive only recorded fixture containers with matching label and actual bind."""
    roots = _prepared_roots(root)
    evidence = roots["root_loop_a"] / "publication-case-evidence"
    results, seen = [], set()
    for record in sorted(evidence.glob("*/*/allocation.json")):
        row: dict[str, Any] = {"received": False}
        try:
            if any(
                path.is_symlink()
                for path in (record, *record.parents)
                if path.is_relative_to(roots["root_loop_a"])
            ):
                raise ValueError("allocation record custody differs")
            allocation = json.loads(record.read_text())
            if not isinstance(allocation, dict):
                raise ValueError("original fixture allocation is not an object")
            name = allocation.get("container")
            if (
                set(allocation) != {"container", "pg_name"}
                or not isinstance(name, str)
                or re.fullmatch(r"riverhog-publication-case-[0-9a-f]{32}", name) is None
                or allocation["pg_name"] != name
                or name in seen
            ):
                raise ValueError("original fixture allocation is invalid")
            seen.add(name)
            row["container"] = name
            listing = [
                "docker",
                "container",
                "ls",
                "-a",
                "--filter",
                "name=^/" + name + "$",
                "--format",
                "{{.Names}}",
            ]
            names = subprocess.check_output(listing, text=True, timeout=15).splitlines()
            if names not in ([], [name]):
                raise ValueError("original container listing differs")
            if names:
                fields = (
                    '{"label":{{json (index .Config.Labels "riverhog.fixture")}},'
                    '"mounts":{{json .Mounts}}}'
                )
                container = json.loads(
                    subprocess.check_output(
                        ["docker", "inspect", "--format", fields, name], text=True, timeout=15
                    )
                )
                if container["label"] != "publication" or not any(
                    item["Source"] == str(roots["root_loop_b"] / name)
                    and item["Destination"] == "/var/lib/postgresql/data"
                    and item["Type"] == "bind"
                    for item in container["mounts"]
                ):
                    raise ValueError("original container allocation custody differs")
                failure = record.parent / "database-failure.json"
                if (record.parent / "server-failure.json").is_file() and not failure.exists():
                    try:
                        value = database_failure(name)
                        descriptor = os.open(failure, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                        with os.fdopen(descriptor, "w") as stream:
                            json.dump(value, stream, sort_keys=True)
                    except OSError as error:
                        row["diagnostic_error_type"] = type(error).__name__
                subprocess.run(
                    ["docker", "stop", "--time=10", name],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=20,
                )
                state = json.loads(
                    subprocess.check_output(
                        ["docker", "inspect", "--format", "{{json .State}}", name],
                        text=True,
                        timeout=15,
                    )
                )
                if state["Running"] is not False or type(state["ExitCode"]) is not int:
                    raise ValueError("original database exit is not received")
                row["exit_code"] = state["ExitCode"]
                subprocess.run(
                    ["docker", "rm", name],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=15,
                )
                if subprocess.check_output(listing, text=True, timeout=15).splitlines():
                    raise ValueError("original database removal is not received")
            else:
                row["already_absent"] = True
            row["received"] = True
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            IndexError,
            subprocess.SubprocessError,
        ) as error:
            row["error_type"] = type(error).__name__
        results.append(row)
    return {
        "allocations": results,
        "all_received": all(row["received"] for row in results),
        "all_observed_exits_clean": all(row.get("exit_code", 0) == 0 for row in results),
    }


if __name__ == "__main__":
    operation, root = sys.argv[1:]
    if operation == "installation":
        result = audit(Path(root))
        status = 0
    elif operation == "receive-databases":
        result = receive_databases(Path(root))
        status = 0 if result["all_received"] and result["all_observed_exits_clean"] else 1
    else:
        raise ValueError("unknown workflow control operation")
    print(json.dumps(result, sort_keys=True))
    raise SystemExit(status)
