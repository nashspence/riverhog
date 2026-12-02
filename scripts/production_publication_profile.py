"""Observe real CLI publication and archive-only recovery without a budget verdict."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import traceback
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any, BinaryIO
from uuid import uuid4

import yaml

from scripts.validation_identity import source_identity
from scripts.validation_process import ValidationInterrupted

ROOT = Path(__file__).resolve().parents[1]
POSTGRES_IMAGE = (
    "postgres:16-alpine@sha256:57c72fd2a128e416c7fcc499958864df5301e940bca0a56f58fddf30ffc07777"
)


def _received_child_cpu() -> dict[str, float]:
    import resource

    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {"user_seconds": usage.ru_utime, "system_seconds": usage.ru_stime}


def _cpu_delta(before: dict[str, float], after: dict[str, float]) -> dict[str, float]:
    if before.keys() != after.keys():
        raise RuntimeError("cpu-counter-scope-changed")
    result = {name: after[name] - value for name, value in before.items()}
    if any(not math.isfinite(value) or value < 0 for value in result.values()):
        raise RuntimeError("cpu-counter-regressed")
    return result


def _live_process_cpu(pid: int) -> dict[str, float]:
    fields = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK")
    return {
        "user_seconds": (int(fields[11]) + int(fields[13])) / ticks,
        "system_seconds": (int(fields[12]) + int(fields[14])) / ticks,
    }


def _database_cpu_counters(text: str) -> dict[str, float]:
    rows = [line.split() for line in text.splitlines() if line.strip()]
    if any(len(row) != 2 for row in rows):
        raise RuntimeError("database-cpu-counters-invalid")
    values = dict(rows)
    fields = {
        "usage_seconds": "usage_usec",
        "user_seconds": "user_usec",
        "system_seconds": "system_usec",
    }
    if "throttled_usec" in values:
        fields["throttled_seconds"] = "throttled_usec"
    result = {name: int(values[field]) / 1_000_000 for name, field in fields.items()}
    if any(value < 0 for value in result.values()):
        raise RuntimeError("database-cpu-counters-invalid")
    return result


def _port() -> int:
    with socket.socket() as connection:
        connection.bind(("127.0.0.1", 0))
        return int(connection.getsockname()[1])


def _request(url: str, token: str | None = None, body: object = None) -> Any:
    headers = {} if token is None else {"Authorization": "Bearer " + token}
    if body is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(
        url,
        headers=headers,
        data=None if body is None else json.dumps(body).encode(),
        method="GET" if body is None else "POST",
    )
    with urllib.request.urlopen(request, timeout=3) as response:
        return json.load(response)


def _ready(
    url: str,
    child: subprocess.Popen[bytes],
    *,
    cancelled: Callable[[], int | None] = lambda: None,
) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        requested = cancelled()
        if requested is not None:
            raise ValidationInterrupted(requested)
        if child.poll() is not None:
            raise RuntimeError("service-startup-failed")
        try:
            _request(url)
            return
        except (OSError, ValueError):
            time.sleep(0.2)
    raise TimeoutError("service-readiness")


def _wait(
    child: subprocess.Popen[bytes],
    *,
    timeout: float,
    cancelled: Callable[[], int | None] = lambda: None,
) -> int:
    deadline = time.monotonic() + timeout
    while True:
        requested = cancelled()
        if requested is not None:
            raise ValidationInterrupted(requested)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(child.args, timeout)
        try:
            return child.wait(timeout=min(remaining, 0.1))
        except subprocess.TimeoutExpired:
            continue


def _receive(
    child: subprocess.Popen[bytes],
    *,
    cancelled: Callable[[], int | None] = lambda: None,
) -> None:
    if child.poll() is None:
        child.send_signal(signal.SIGINT)
    if _wait(child, timeout=180, cancelled=cancelled) != 0:
        raise RuntimeError("service-receiving-failed")


def _verify_payloads(directory: Path, expected: dict[str, str]) -> None:
    actual = {}
    for path in directory.rglob("*"):
        if path.is_symlink():
            raise RuntimeError("recovered-payload-symlink")
        if path.is_file():
            with path.open("rb") as stream:
                actual[str(path.relative_to(directory))] = hashlib.file_digest(
                    stream, "sha256"
                ).hexdigest()
    if actual != expected:
        raise RuntimeError("recovered-payload-differs")


def _remove_workspace(workspace: Path, report: dict[str, Any]) -> bool:
    if (
        report["original_processes_received"]
        and report["container_cleanup_received"]
        and (report["completion_verified"] or "archive_root_sha256" not in report)
    ):
        shutil.rmtree(workspace)
    return not workspace.exists()


def _configuration(workspace: Path, store_port: int) -> dict[str, Any]:
    from riverhog_core.runtime_document import (
        ArchiveExecutionDocument,
        RiverhogDocument,
        ThroughputDocument,
    )

    config = {
        "database_url_file": str(workspace / "database-url"),
        "bootstrap_token_file": str(workspace / "bootstrap"),
        "browse_token_signing_key_file": str(workspace / "browse"),
        "archive_passphrase_files": {"publication-profile-key-v1": str(workspace / "passphrase")},
        "archive_active_passphrase_id": "publication-profile-key-v1",
        "archive_write_store": "archive",
        "archive_scrypt_work_factor": 18,
        "logging_enabled": False,
        "progress_reporting_enabled": False,
        "journal_validation_workspace": str(workspace / "journal"),
        "journal_validation_concurrency": 1,
        "retrieval_cache_new_archive_enabled": False,
        "archive_stores": {
            "archive": {
                "base_url": "http://127.0.0.1:" + str(store_port),
                "token_file": str(workspace / "adapter-token"),
                "allow_insecure_http": True,
            }
        },
        "archive_execution": ArchiveExecutionDocument().model_dump(mode="json"),
        "throughput": ThroughputDocument().model_dump(mode="json"),
    }
    return RiverhogDocument.model_validate(config).model_dump(mode="json")


def run_profile(
    *,
    members: int,
    member_bytes: int,
    output: Path,
    cancelled: Callable[[], int | None] = lambda: None,
) -> dict[str, Any]:
    if type(members) is not int or members < 1 or type(member_bytes) is not int or member_bytes < 0:
        raise ValueError("publication geometry requires positive members and nonnegative bytes")
    source = source_identity(ROOT)
    if source.get("source_clean") is not True:
        raise ValueError("production publication requires clean source")
    if output.resolve().is_relative_to(ROOT):
        raise ValueError("profiling output must be outside the source checkout")
    directory = output / str(uuid4())
    directory.mkdir(parents=True, exist_ok=False)
    workspace = directory / "workspace"
    workspace.mkdir()
    for name in ("tmp", "archive", "state", "input", "journal", "config"):
        (workspace / name).mkdir()
    report: dict[str, Any] = {
        "format": "riverhog-production-publication-observation/v1",
        "run_id": directory.name,
        "parent_run_id": os.environ.get("RIVERHOG_PERFORMANCE_RUN_ID"),
        "boundaries": {
            "publication": (
                "CLI launch through finalized output and original service receiving; "
                "fresh service setup is reported separately."
            ),
            "recovery": (
                "Source/upload scratch removal, archive materialization, independent "
                "recovery and exact payload verification."
            ),
            "parent": "make profile times the complete helper through exit and cleanup.",
        },
        **source,
        "members": members,
        "payload_bytes": members * member_bytes,
        "phases": {},
        "completion_verified": False,
        "cpu_accounting": {
            "received_children": {},
            "scope": (
                "RUSAGE_CHILDREN deltas at serial original receiving. CLI and recovery "
                "include descendants they receive. Server/store include their complete "
                "lifecycles, including setup. Publication brackets subtract pre-launch "
                "service CPU snapshots, including received descendants, at clock-tick "
                "resolution. PostgreSQL cgroup samples bracket publication. CPU totals "
                "are distinct from elapsed intervals."
            ),
        },
        "conditions": {
            "production_client": True,
            "transport": "loopback-HTTP-with-explicit-insecure-opt-in",
            "database": "PostgreSQL16",
            "ciphertext_store": "filesystem-service",
            "archive_scrypt_work_factor": 18,
            "database_cpu_limit": 1,
            "database_memory_bytes": 1073741824,
            "logging_enabled": False,
            "server_progress_reporting_enabled": False,
            "client_progress_callback": "not-supplied-by-CLI",
            "service_cache_state": "fresh-services",
            "cache_scope": "fresh workspaces; OS caches uncontrolled",
            "history": "production Native POSIX source observations",
            "instrumentation": "no product hooks or function/SQL/KDF census",
            "profile_admission": False,
            "optional_feature_activity_qualification": False,
            "installed_artifact_qualification": False,
        },
    }
    started = time.perf_counter()
    children: list[tuple[str, subprocess.Popen[bytes]]] = []
    handles: list[BinaryIO] = []
    container: str | None = None
    environment = {
        key: value
        for key, value in os.environ.items()
        if key in {"PATH", "HOME", "LANG", "LC_ALL", "TZ", "PYTHONPYCACHEPREFIX"}
    }
    environment.update(
        TMPDIR=str(workspace / "tmp"),
        XDG_STATE_HOME=str(workspace / "state"),
        XDG_CONFIG_HOME=str(workspace / "config"),
        PYTHONDONTWRITEBYTECODE="1",
    )
    binary = Path(sys.executable).parent

    def save() -> None:
        temporary = directory / "result.json.tmp"
        temporary.write_text(json.dumps(report, indent=2) + "\n")
        temporary.replace(directory / "result.json")

    def check_cancel() -> None:
        requested = cancelled()
        if requested is not None:
            raise ValidationInterrupted(requested)

    def phase(name: str) -> None:
        (directory / "phase.json").write_text(
            json.dumps({"phase": name, "elapsed_seconds": time.perf_counter() - started}) + "\n"
        )

    def command(
        arguments: list[str | Path],
        *,
        name: str,
        env: dict[str, str] | None = None,
        timeout: int = 120,
        cleanup: bool = False,
    ) -> None:
        if not cleanup:
            check_cancel()
        child = launch(arguments, environment if env is None else env, name)
        status = _wait(child, timeout=timeout, cancelled=(lambda: None) if cleanup else cancelled)
        if status:
            raise RuntimeError(name + "-failed")

    def launch(
        arguments: list[str | Path], env: dict[str, str], name: str
    ) -> subprocess.Popen[bytes]:
        log = (directory / (name + ".log")).open("ab")
        handles.append(log)
        child = subprocess.Popen(
            [str(argument) for argument in arguments],
            cwd=ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        children.append((name, child))
        return child

    phase("setup")
    failure: BaseException | None = None
    try:
        check_cancel()
        setup = time.perf_counter()
        tools = {
            name: Path(
                subprocess.check_output(["mise", "which", name], cwd=ROOT, text=True).strip()
            )
            for name in ("age", "age-plugin-batchpass")
        }
        if subprocess.check_output([str(tools["age"]), "--version"], text=True).strip() != "v1.3.1":
            raise RuntimeError("pinned-age-version-differs")
        environment["PATH"] = (
            os.pathsep.join(dict.fromkeys(str(p.parent) for p in tools.values()))
            + os.pathsep
            + environment.get("PATH", "")
        )
        report["conditions"].update(
            python_version=sys.version.split()[0],
            age_version="1.3.1",
            postgres_image=POSTGRES_IMAGE,
            cpu_affinity_count=len(os.sched_getaffinity(0)),
        )
        for name in ("bootstrap", "browse", "passphrase", "adapter-token", "database-password"):
            (workspace / name).write_text(uuid4().hex + uuid4().hex)
        password = (workspace / "database-password").read_text()
        (workspace / "postgres.env").write_text(
            "POSTGRES_DB=riverhog\nPOSTGRES_USER=riverhog\nPOSTGRES_PASSWORD=" + password + "\n"
        )
        container = "riverhog-publication-profile-" + uuid4().hex[:12]
        command(
            [
                "docker",
                "run",
                "--rm",
                "-d",
                "--name",
                container,
                "--cpus=1",
                "--memory=1g",
                "--memory-swap=1g",
                "--env-file",
                workspace / "postgres.env",
                "--publish",
                "127.0.0.1::5432",
                POSTGRES_IMAGE,
            ],
            name="postgres-start",
        )
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            check_cancel()
            if (
                subprocess.run(
                    [
                        "docker",
                        "exec",
                        container,
                        "pg_isready",
                        "-h",
                        "127.0.0.1",
                        "-U",
                        "riverhog",
                        "-d",
                        "riverhog",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                ).returncode
                == 0
            ):
                break
            time.sleep(0.25)
        else:
            raise TimeoutError("postgres-readiness")
        ports = json.loads(
            subprocess.check_output(
                ["docker", "inspect", "--format", "{{json .NetworkSettings.Ports}}", container],
                text=True,
            )
        )
        db_port = int(ports["5432/tcp"][0]["HostPort"])
        (workspace / "database-url").write_text(
            "postgresql+psycopg://riverhog:" + password + "@127.0.0.1:" + str(db_port) + "/riverhog"
        )
        command(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                "riverhog",
                "-d",
                "riverhog",
                "-c",
                "CREATE EXTENSION pg_trgm WITH SCHEMA public",
            ],
            name="postgres-prerequisite",
        )
        store_port, server_port = _port(), _port()
        base_url = "http://127.0.0.1:" + str(server_port)
        config = _configuration(workspace, store_port)
        report["conditions"].update(
            archive_execution=config["archive_execution"], throughput=config["throughput"]
        )
        (workspace / "server.yaml").write_text(yaml.safe_dump(config))
        environment["RIVERHOG_CONFIG"] = str(workspace / "server.yaml")
        command(
            [
                sys.executable,
                "-c",
                (
                    "from pathlib import Path;from a_riverhog_filesyste"
                    "m_store.incarnation import provision_storage_root;"
                    "import sys;provision_storage_root(Path(sys.argv[1]"
                    "))"
                ),
                workspace / "archive",
            ],
            name="storage-provision",
        )
        store_env = dict(
            environment,
            A_RIVERHOG_FILESYSTEM_STORE_ROOT=str(workspace / "archive"),
            A_RIVERHOG_FILESYSTEM_STORE_TOKEN_FILE=str(workspace / "adapter-token"),
        )
        store = launch(
            [
                sys.executable,
                "-c",
                (
                    "import logging;logging.disable(logging.CRITICAL+1)"
                    ";from a_riverhog_filesystem_store.app import main;"
                    "raise SystemExit(main())"
                ),
                "--port",
                str(store_port),
            ],
            store_env,
            "store",
        )
        _ready("http://127.0.0.1:" + str(store_port) + "/health/ready", store, cancelled=cancelled)
        command([binary / "riverhog-api", "state", "upgrade", "--json"], name="schema-upgrade")
        server = launch(
            [
                sys.executable,
                "-c",
                (
                    "from riverhog_core.scratch_workspace import proces"
                    "s_workspace;import uvicorn;\nwith process_workspace"
                    "():\n uvicorn.run('riverhog_api.app:create_app',fac"
                    "tory=True,host='127.0.0.1',port="
                )
                + str(server_port)
                + ",workers=1,log_level='critical',access_log=False)",
            ],
            environment,
            "server",
        )
        _ready(base_url + "/health/ready", server, cancelled=cancelled)
        token = _request(
            base_url + "/v1/apps/publication-profile/keys",
            (workspace / "bootstrap").read_text(),
            {"access": [{"permission": "*", "resource": "*"}]},
        )["token"]
        client_env = dict(
            environment,
            RIVERHOG_BASE_URL=base_url,
            RIVERHOG_TOKEN=token,
            RIVERHOG_ALLOW_INSECURE_HTTP="true",
            A_RIVERHOG_CLI_PRIMARY_STATE=json.dumps(
                {"scope": {"service": "publication-profile", "account": "publication-profile"}}
            ),
        )
        expected = {}
        block_size = 65536
        for member in range(members):
            path = workspace / "input" / ("member-" + str(member) + ".bin")
            block = bytes([member % 251]) * block_size
            with path.open("wb") as destination:
                remaining = member_bytes
                while remaining:
                    part = block[:remaining]
                    destination.write(part)
                    remaining -= len(part)
            with path.open("rb") as original:
                expected[path.name] = hashlib.file_digest(original, "sha256").hexdigest()

        def database_cpu(name: str) -> dict[str, float]:
            command(
                ["docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"],
                name=name,
            )
            return _database_cpu_counters((directory / (name + ".log")).read_text())

        database_before = database_cpu("postgres-cpu-begin")
        server_cpu_before = _live_process_cpu(server.pid)
        store_cpu_before = _live_process_cpu(store.pid)
        report["cpu_accounting"]["pre_publication_service_cpu"] = {
            "server": server_cpu_before,
            "store": store_cpu_before,
        }
        report["cpu_accounting"]["before_snapshot_resolution_seconds"] = 1 / os.sysconf(
            "SC_CLK_TCK"
        )
        cpu_before = _received_child_cpu()
        report["phases"]["setup_seconds"] = time.perf_counter() - setup
        save()
        phase("publication")
        publication = time.perf_counter()
        receipt_file = (directory / "client-receipt.json").open("wb")
        handles.append(receipt_file)
        client_log = (directory / "client.log").open("ab")
        handles.append(client_log)
        client = subprocess.Popen(
            [
                sys.executable,
                "-c",
                (
                    "import logging,importlib.metadata;logging.disable("
                    "logging.CRITICAL+1);next(e for e in importlib.meta"
                    "data.distribution('a-riverhog-cli').entry_points i"
                    "f e.name=='a-riverhog-cli').load()()"
                ),
                "collection",
                "upload",
                "start",
                str(workspace / "input"),
                "--provenance-observer",
                "a-riverhog-linux-provenance-observer",
                "--source-host-id",
                "urn:uuid:00000000-0000-4000-8000-000000000001",
                "--json",
            ],
            cwd=ROOT,
            env=client_env,
            stdout=receipt_file,
            stderr=client_log,
            start_new_session=True,
        )
        children.append(("client", client))
        if _wait(client, timeout=900, cancelled=cancelled):
            raise RuntimeError("client-publication-failed")
        cpu_after_client = _received_child_cpu()
        report["cpu_accounting"]["received_children"]["client"] = _cpu_delta(
            cpu_before, cpu_after_client
        )
        receipt_file.flush()
        receipt = json.loads((directory / "client-receipt.json").read_text())
        if receipt.get("state") != "finalized" or not isinstance(
            receipt.get("archive_root_sha256"), str
        ):
            raise RuntimeError("publication-receipt-invalid")
        result_at = time.perf_counter()
        report["archive_root_sha256"] = receipt["archive_root_sha256"]
        report["phases"]["publication_result_seconds"] = result_at - publication
        save()
        phase("required-service-receiving")
        _receive(server, cancelled=cancelled)
        cpu_after_server = _received_child_cpu()
        report["cpu_accounting"]["received_children"]["server"] = _cpu_delta(
            cpu_after_client, cpu_after_server
        )
        _receive(store, cancelled=cancelled)
        cpu_after_store = _received_child_cpu()
        report["cpu_accounting"]["received_children"]["store"] = _cpu_delta(
            cpu_after_server, cpu_after_store
        )
        report["cpu_accounting"]["publication_service_bracket"] = {
            "server": _cpu_delta(
                server_cpu_before, report["cpu_accounting"]["received_children"]["server"]
            ),
            "store": _cpu_delta(
                store_cpu_before, report["cpu_accounting"]["received_children"]["store"]
            ),
        }
        received_at = time.perf_counter()
        report["phases"].update(
            mandatory_receiving_tail_seconds=received_at - result_at,
            publication_with_service_receiving_seconds=received_at - publication,
        )
        save()
        cpu_tail = time.perf_counter()
        database_after = database_cpu("postgres-cpu-end")
        report["cpu_accounting"]["database"] = {
            "begin": database_before,
            "end": database_after,
            "delta": _cpu_delta(database_before, database_after),
        }
        report["phases"]["cpu_accounting_tail_seconds"] = time.perf_counter() - cpu_tail
        save()
        phase("independent-recovery")
        verification = time.perf_counter()
        cpu_before_recovery = _received_child_cpu()
        shutil.rmtree(workspace / "input")
        shutil.rmtree(workspace / "state")
        command(
            [
                binary / "a-riverhog-filesystem-store-materialize",
                workspace / "archive",
                workspace / "materialized",
                "--all",
            ],
            name="materialize",
        )
        roots = list((workspace / "materialized" / "archives").glob("*/recovery.json"))
        if len(roots) != 1:
            raise RuntimeError("archive-root-count-differs")
        (workspace / "passphrases.json").write_text(
            json.dumps({"publication-profile-key-v1": (workspace / "passphrase").read_text()})
        )
        command(
            [
                binary / "a-riverhog-recovery-tool",
                roots[0].parent,
                workspace / "recovered",
                "--passphrases-file",
                workspace / "passphrases.json",
                "--age-command",
                tools["age"],
            ],
            name="independent-recovery",
            timeout=300,
        )
        report["cpu_accounting"]["received_children"]["recovery"] = _cpu_delta(
            cpu_before_recovery, _received_child_cpu()
        )
        _verify_payloads(workspace / "recovered" / "files", expected)
        if not (workspace / "recovered" / "provenance" / "primary").is_dir():
            raise RuntimeError("recovered-primary-history-missing")
        report["phases"]["independent_recovery_verification_seconds"] = (
            time.perf_counter() - verification
        )
        report["verification"] = {
            "payload_members": len(expected),
            "source_and_upload_scratch_removed": True,
            "archive_only_recovery": True,
            "history_scope": (
                "Recovery tool validates the archived history closu"
                "re; no independent producer-prefix witness is adde"
                "d by this diagnostic."
            ),
        }
        if source_identity(ROOT) != source:
            raise RuntimeError("profile-source-changed")
        report["completion_verified"] = True
    except BaseException as error:
        failure = error
        report["failure"] = {
            "error_type": type(error).__name__,
            "source_frames": [
                {"file": Path(frame.filename).name, "line": frame.lineno, "function": frame.name}
                for frame in traceback.extract_tb(error.__traceback__)[-5:]
            ],
        }
    finally:
        phase("infrastructure-cleanup")
        cleanup = time.perf_counter()
        pending = []
        for name, child in reversed(children):
            try:
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGINT)
                child.wait(timeout=180)
            except (OSError, subprocess.TimeoutExpired):
                pending.append(name)
            else:
                try:
                    os.killpg(child.pid, 0)
                except ProcessLookupError:
                    pass
                except PermissionError:
                    pending.append(name)
                else:
                    pending.append(name)
        report["original_processes_received"] = not pending
        report["pending_receiving"] = pending
        removed = container is None
        if container is not None and not pending:
            try:
                command(
                    ["docker", "stop", "--timeout", "30", container],
                    name="postgres-stop",
                    timeout=60,
                    cleanup=True,
                )
                for _ in range(50):
                    listing = subprocess.run(
                        [
                            "docker",
                            "ps",
                            "--all",
                            "--filter",
                            "name=^/" + container + "$",
                            "--format",
                            "{{.ID}}",
                        ],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.DEVNULL,
                        timeout=10,
                        check=False,
                    )
                    if listing.returncode == 0 and not listing.stdout.strip():
                        removed = True
                        break
                    time.sleep(0.1)
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                pass
        for handle in handles:
            handle.close()
        report["child_exit_codes"] = {name: child.poll() for name, child in children}
        report["container_cleanup_received"] = removed
        report["workspace_cleanup_received"] = _remove_workspace(workspace, report)
        report["phases"]["infrastructure_cleanup_seconds"] = time.perf_counter() - cleanup
        report["total_profile_seconds"] = time.perf_counter() - started
        save()
        phase("passed" if failure is None and report["workspace_cleanup_received"] else "failed")
    if failure is not None or not all(
        report[key]
        for key in (
            "completion_verified",
            "original_processes_received",
            "container_cleanup_received",
            "workspace_cleanup_received",
        )
    ):
        raise RuntimeError("production-publication-profile-incomplete") from None
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--members", type=int, required=True)
    parser.add_argument("--member-bytes", type=int, default=65536)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    previous_umask = os.umask(0o077)
    requested: list[int | None] = [None]
    handlers = {}

    def interrupt(signum: int, _frame: object) -> None:
        if requested[0] is None:
            requested[0] = signum

    for signum in (signal.SIGINT, signal.SIGTERM):
        handlers[signum] = signal.signal(signum, interrupt)
    try:
        report = run_profile(
            members=args.members,
            member_bytes=args.member_bytes,
            output=args.output,
            cancelled=lambda: requested[0],
        )
    except (OSError, RuntimeError, ValueError):
        print(
            "Production publication observation failed; inspect its controlled result.",
            file=sys.stderr,
        )
        return 1
    finally:
        for signum, handler in handlers.items():
            signal.signal(signum, handler)
        os.umask(previous_umask)
    if "RIVERHOG_PERFORMANCE_RECEIPT" in os.environ:
        Path(os.environ["RIVERHOG_PERFORMANCE_RECEIPT"]).write_text(
            json.dumps(
                {
                    "format": "riverhog-performance-completion/v1",
                    "run_id": os.environ["RIVERHOG_PERFORMANCE_RUN_ID"],
                    "completed_bytes": report["payload_bytes"],
                    "completed_items": report["members"],
                    "verified": True,
                }
            )
        )
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
