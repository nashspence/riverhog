from __future__ import annotations

import hashlib
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import production_publication_profile as profile
from scripts.validation_process import ValidationInterrupted


@pytest.mark.parametrize("members,octets", [(0, 1), (True, 1), (1, -1), (1, False)])
def test_invalid_geometry_does_not_create_fixture(
    tmp_path: Path, members: int, octets: int
) -> None:
    output = tmp_path / "observations"
    with pytest.raises(ValueError, match="geometry"):
        profile.run_profile(members=members, member_bytes=octets, output=output)
    assert not output.exists()


def test_profile_output_cannot_modify_measured_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(profile, "ROOT", tmp_path)
    monkeypatch.setattr(
        profile, "source_identity", lambda _: {"source_sha": "a" * 40, "source_clean": True}
    )
    original_paths = set(tmp_path.iterdir())
    with pytest.raises(ValueError, match="outside"):
        profile.run_profile(members=1, member_bytes=1, output=tmp_path / "output")
    assert set(tmp_path.iterdir()) == original_paths


@pytest.mark.parametrize(
    "processes,container,verified,published,removed",
    [
        (True, True, True, True, True),
        (False, True, True, True, False),
        (True, False, True, True, False),
        (True, True, False, True, False),
        (True, True, False, False, True),
    ],
)
def test_workspace_cleanup_requires_receiving_and_recovery_disposition(
    tmp_path: Path,
    processes: bool,
    container: bool,
    verified: bool,
    published: bool,
    removed: bool,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "archive").write_bytes(b"original ciphertext")
    report = {
        "original_processes_received": processes,
        "container_cleanup_received": container,
        "completion_verified": verified,
    }
    if published:
        report["archive_root_sha256"] = "a" * 64
    assert profile._remove_workspace(workspace, report) is removed
    assert workspace.exists() is not removed


def test_payload_verification_requires_exact_restored_set(tmp_path: Path) -> None:
    files = tmp_path / "files"
    files.mkdir()
    data = b"original payload"
    (files / "member.bin").write_bytes(data)
    expected = {"member.bin": hashlib.sha256(data).hexdigest()}
    profile._verify_payloads(files, expected)
    (files / "extra.bin").write_bytes(data)
    with pytest.raises(RuntimeError, match="differs"):
        profile._verify_payloads(files, expected)
    (files / "extra.bin").unlink()
    (files / "member.bin").write_bytes(b"changed")
    with pytest.raises(RuntimeError, match="differs"):
        profile._verify_payloads(files, expected)


@pytest.mark.skipif(os.name != "posix", reason="Owned POSIX process groups")
def test_cancelled_wait_does_not_claim_original_exit(tmp_path: Path) -> None:
    child = subprocess.Popen(
        [sys.executable, "-c", "import time;time.sleep(60)"], start_new_session=True
    )
    try:
        with pytest.raises(ValidationInterrupted):
            profile._wait(child, timeout=5, cancelled=lambda: signal.SIGTERM)
        assert child.poll() is None
    finally:
        os.killpg(child.pid, signal.SIGINT)
        child.wait(timeout=10)


@pytest.mark.skipif(os.name != "posix", reason="Owned POSIX process groups")
def test_service_receiving_waits_for_original_cleanup(tmp_path: Path) -> None:
    ready = tmp_path / "ready"
    received = tmp_path / "received"
    code = (
        "import pathlib,signal,time;ready=pathlib.Path(__im"
        "port__('sys').argv[1]);received=pathlib.Path(__imp"
        "ort__('sys').argv[2]);signal.signal(signal.SIGINT,"
        "lambda *_:None);ready.write_text('ready');time.sle"
        "ep(.3);received.write_text('received')"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", code, str(ready), str(received)], start_new_session=True
    )
    try:
        import time

        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert ready.exists()
        profile._receive(child)
        assert received.read_text() == "received"
        assert child.returncode == 0
    finally:
        if child.poll() is None:
            os.killpg(child.pid, signal.SIGINT)
            child.wait(timeout=10)


def test_failed_setup_receipt_excludes_exception_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import json

    source = tmp_path / "source"
    source.mkdir()
    output = tmp_path / "observations"
    monkeypatch.setattr(profile, "ROOT", source)
    monkeypatch.setattr(
        profile, "source_identity", lambda _: {"source_sha": "a" * 40, "source_clean": True}
    )

    def fail(*args: object, **kwargs: object) -> object:
        raise RuntimeError("synthetic-private-value")

    monkeypatch.setattr(profile.subprocess, "check_output", fail)
    with pytest.raises(RuntimeError, match="incomplete"):
        profile.run_profile(members=1, member_bytes=1, output=output)
    receipts = list(output.glob("*/result.json"))
    assert len(receipts) == 1
    text = receipts[0].read_text()
    assert "synthetic-private-value" not in text
    receipt = json.loads(text)
    assert receipt["failure"]["error_type"] == "RuntimeError"
    assert receipt["original_processes_received"]
    assert receipt["container_cleanup_received"]
    assert receipt["workspace_cleanup_received"]
    assert not receipt["completion_verified"]


def test_profile_configuration_uses_normal_crypto_and_execution_defaults(tmp_path: Path) -> None:
    from riverhog_core.runtime_document import (
        ArchiveExecutionDocument,
        RiverhogDocument,
        ThroughputDocument,
    )

    for name in ("database-url", "bootstrap", "browse", "passphrase", "adapter-token"):
        (tmp_path / name).write_text("synthetic fixture input")
    config = profile._configuration(tmp_path, 19999)
    assert (
        config["archive_scrypt_work_factor"]
        == RiverhogDocument.model_fields["archive_scrypt_work_factor"].default
    )
    assert config["archive_execution"] == ArchiveExecutionDocument().model_dump(mode="json")
    assert config["throughput"] == ThroughputDocument().model_dump(mode="json")
    assert config["logging_enabled"] is False
    assert config["progress_reporting_enabled"] is False


@pytest.mark.skipif(os.name != "posix", reason="POSIX received-child CPU accounting")
def test_cpu_accounting_receives_actual_child_usage() -> None:
    before = profile._received_child_cpu()
    subprocess.run(
        [sys.executable, "-c", "sum(i*i for i in range(200000))"],
        check=True,
    )
    delta = profile._cpu_delta(before, profile._received_child_cpu())
    assert delta["user_seconds"] + delta["system_seconds"] > 0


def test_database_cpu_counters_keep_seconds_and_throttling_distinct() -> None:
    assert profile._database_cpu_counters(
        "usage_usec 12000\nuser_usec 8000\nsystem_usec 4000\n"
        "nr_periods 9\nnr_throttled 2\nthrottled_usec 3000\n"
    ) == {
        "usage_seconds": 0.012,
        "user_seconds": 0.008,
        "system_seconds": 0.004,
        "throttled_seconds": 0.003,
    }


@pytest.mark.parametrize("after", [{"user_seconds": 0.5}, {"system_seconds": 2.0}])
def test_cpu_counter_regression_or_scope_change_cannot_look_like_a_pass(
    after: dict[str, float],
) -> None:
    with pytest.raises(RuntimeError, match="cpu-counter"):
        profile._cpu_delta({"user_seconds": 1.0}, after)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux process CPU snapshots")
def test_live_cpu_snapshot_matches_self_and_received_children() -> None:
    import resource

    before = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    observed = profile._live_process_cpu(os.getpid())
    after = resource.getrusage(resource.RUSAGE_SELF)
    resolution = 1 / os.sysconf("SC_CLK_TCK")
    for name, field in (("user_seconds", "ru_utime"), ("system_seconds", "ru_stime")):
        lower = getattr(before, field) + getattr(children, field)
        upper = getattr(after, field) + getattr(children, field)
        assert lower - 2 * resolution <= observed[name] <= upper + 2 * resolution
