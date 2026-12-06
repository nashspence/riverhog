from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest
from riverhog_client import ApiClient

from scripts import publication_performance_case as case
from scripts.publication_history_witness import WitnessApiClient


@pytest.mark.parametrize(
    "features",
    (
        {},
        None,
        [],
        ["progress", "logging", "resumability"],
        {"progress": 0, "logging": False, "resumability": False},
        {"progress": False, "logging": "false", "resumability": False},
        {"progress": False, "logging": None, "resumability": False},
    ),
)
def test_publication_does_not_accept_missing_or_nonboolean_features(monkeypatch, features):
    monkeypatch.setenv("ALL_PERFORMANCE_FEATURES", json.dumps(features))
    with pytest.raises(ValueError, match="explicit boolean feature selection"):
        case._features()


def test_fixture_private_directories_do_not_depend_on_a_restrictive_umask(tmp_path, monkeypatch):
    from pathlib import Path
    from stat import S_IMODE

    monkeypatch.setenv(
        "ALL_PERFORMANCE_FEATURES",
        json.dumps({"progress": False, "logging": False, "resumability": False}),
    )
    monkeypatch.setattr(case, "resolve_provenance_observer", lambda _: object())
    monkeypatch.setattr(
        subprocess,
        "check_output",
        lambda argv, **_: "v1.3.1" if argv[-1] == "--version" else "/fixture/bin/" + argv[-1],
    )
    roots = {name: tmp_path / name for name in ("root_loop_a", "root_loop_b")}
    for root in roots.values():
        root.mkdir()
    previous_umask = os.umask(0o022)
    try:
        context = case.PublicationCase(
            Path(case.__file__).resolve().parents[1], roots["root_loop_a"] / "fixture", roots
        )
    finally:
        os.umask(previous_umask)
    assert all(
        S_IMODE(path.stat().st_mode) == 0o700
        for path in (
            context.work,
            context.pg,
            *(context.work / name for name in ("tmp", "state", "config", "archive", "journal")),
        )
    )


@pytest.mark.parametrize(
    "available_bytes,accepted", [(192 * 1024**2, True), (16 * 1024**2 - 1, False)]
)
def test_fixture_storage_can_write_on_small_prepared_filesystem_and_preserves_reserve(
    tmp_path, monkeypatch, available_bytes, accepted
):
    import hashlib

    from a_riverhog_filesystem_store import FilesystemStorageAdapter, app
    from a_riverhog_filesystem_store.incarnation import provision_storage_root
    from riverhog_storage_adapter_protocol import SmallObjectWriteRequest, StorageAdapterRejection

    context = object.__new__(case.PublicationCase)
    context.work, context.environment = tmp_path, {}
    context.roots, context.pg = {"root_loop_a": tmp_path}, tmp_path / "database"
    context.features = {"progress": False, "logging": False, "resumability": False}
    context.store_port, context.server_port = 1, 2
    context.base_url = "http://fixture.invalid"
    captured = {}

    def launch(_argv, name, *, environment=None):
        if name == "store":
            captured.update(environment)
        return object()

    context.launch = launch
    monkeypatch.setattr(case, "_ready", lambda *_: None)
    context.start_services()
    for name, value in captured.items():
        monkeypatch.setenv(name, value)
    config = app.config_from_environment()
    config.root.mkdir()
    provision_storage_root(config.root)
    monkeypatch.setattr(
        os,
        "statvfs",
        lambda _: SimpleNamespace(f_bavail=available_bytes // 4096, f_frsize=4096),
    )
    consumed = False

    def content():
        nonlocal consumed
        consumed = True
        yield b"x"

    request = SmallObjectWriteRequest(
        object_path="small",
        content_type="application/octet-stream",
        required_identity_assertions={"kind": "small"},
        placement_policy="immediate_default",
        mode="create_only",
        stored_bytes=1,
        stored_sha256=hashlib.sha256(b"x").hexdigest(),
    )
    with FilesystemStorageAdapter(config) as adapter:
        if accepted:
            adapter.put_small_object(request, content())
            assert consumed
        else:
            with pytest.raises(StorageAdapterRejection) as rejected:
                adapter.put_small_object(request, content())
            assert rejected.value.code == "insufficient_storage"
            assert not consumed


def test_insufficient_fixture_capacity_fails_before_deployment_or_credentials(
    tmp_path, monkeypatch
):
    context = object.__new__(case.PublicationCase)
    context.work = tmp_path / "fixture"
    context.work.mkdir()
    (context.work / "archive").mkdir()
    captured = {}
    context.record = lambda name, value: captured.update({name: value})
    available = case.FILESYSTEM_MINIMUM_FREE_BYTES + case.MEMBERS * case.MEMBER_BYTES - 1
    monkeypatch.setattr(case.shutil, "disk_usage", lambda _: SimpleNamespace(free=available))
    with pytest.raises(RuntimeError, match="archive capacity cannot preserve its reserve"):
        context.provision()
    assert captured["capacity"]["archive_available_bytes_before_deployment"] == available
    assert set(context.work.iterdir()) == {context.work / "archive"}


def test_explicit_core_selection_is_accepted(monkeypatch):
    monkeypatch.setenv(
        "ALL_PERFORMANCE_FEATURES",
        json.dumps({"progress": False, "logging": False, "resumability": False}),
    )
    case._features()


@pytest.mark.parametrize(
    "fault", ("unreceived", "wrong-repeat", "escaping-prefix", "different-prefix", "empty-prefix")
)
def test_invalid_original_outcome_cannot_release_source_or_upload_scratch(tmp_path, fault):
    context = object.__new__(case.PublicationCase)
    context.work = tmp_path
    for name in ("input-0", "primary-0"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "retained").write_bytes(b"retained original")
    result = {
        "repeat": 0,
        "original_services_received": True,
        "receipt": {"archive_storage_prefix": "archives/" + "a" * 64},
    }
    if fault == "unreceived":
        result["original_services_received"] = False
    elif fault == "wrong-repeat":
        result["repeat"] = 1
    elif fault == "escaping-prefix":
        result["receipt"]["archive_storage_prefix"] = "archives/../elsewhere"
    elif fault == "different-prefix":
        result["receipt"]["archive_storage_prefix"] = "different/" + "a" * 64
    elif fault == "empty-prefix":
        result["receipt"]["archive_storage_prefix"] = "archives/"
    with pytest.raises(ValueError):
        context.verify(result, 0)
    assert all(
        (tmp_path / name / "retained").read_bytes() == b"retained original"
        for name in ("input-0", "primary-0")
    )


def test_warm_verifications_keep_distinct_materialization_completion_receipts(
    tmp_path, monkeypatch
):
    import hashlib
    from pathlib import Path

    from a_riverhog_filesystem_store import (
        FilesystemStorageAdapter,
        FilesystemStorageAdapterConfig,
    )
    from a_riverhog_filesystem_store.incarnation import provision_storage_root
    from a_riverhog_filesystem_store.materialize import (
        MaterializationSelection,
        materialize_committed_objects,
    )
    from riverhog_storage_adapter_protocol import SmallObjectWriteRequest

    archive = tmp_path / "archive"
    archive.mkdir()
    provision_storage_root(archive)
    prefixes = ["archives/" + digit * 64 for digit in ("a", "b")]
    with FilesystemStorageAdapter(
        FilesystemStorageAdapterConfig(
            root=archive, segment_bytes=65536, read_chunk_bytes=65536, minimum_free_bytes=0
        )
    ) as adapter:
        for repeat, prefix in enumerate(prefixes):
            payload = str(repeat).encode()
            path = prefix + "/payload"
            adapter.put_small_object(
                SmallObjectWriteRequest(
                    object_path=path,
                    content_type="application/octet-stream",
                    required_identity_assertions={"riverhog-object": path},
                    placement_policy="archive_default",
                    mode="create_only",
                    stored_bytes=len(payload),
                    stored_sha256=hashlib.sha256(payload).hexdigest(),
                ),
                payload,
            )
    for name in ("tmp", "state", "journal"):
        (tmp_path / name).mkdir()
    context = object.__new__(case.PublicationCase)
    context.work = tmp_path
    context.features = {"progress": False, "logging": False, "resumability": False}
    context.tools = {"age": Path("age")}
    (tmp_path / "passphrase").write_text("synthetic passphrase")
    records = []
    context.record = lambda name, value: records.append((name, value))
    destinations = []

    def command(argv, name):
        if name == "materialize":
            destination = Path(argv[2])
            materialize_committed_objects(
                source=Path(argv[1]),
                destination=destination,
                selection=MaterializationSelection(prefixes=(argv[4],)),
            )
            destinations.append(destination)
        elif name == "independent-recovery":
            repeat = len(destinations) - 1
            assert (Path(argv[1]) / "payload").read_bytes() == str(repeat).encode()
            files = Path(argv[2]) / "files"
            files.mkdir(parents=True)
            for member in range(case.MEMBERS):
                (files / ("member-" + str(member) + ".bin")).write_bytes(
                    bytes([member % 251]) * case.MEMBER_BYTES
                )
        else:
            raise AssertionError("unexpected fixture command")

    context.command = command
    monkeypatch.setattr(case, "verify_history", lambda *_: {"members": case.MEMBERS})
    for repeat, prefix in enumerate(prefixes):
        for name in ("input-", "primary-"):
            (tmp_path / (name + str(repeat))).mkdir()
        result = {
            "repeat": repeat,
            "original_services_received": True,
            "receipt": {"archive_storage_prefix": prefix, "archive_root_sha256": "c" * 64},
            "nonterminal_status_responses": 1,
            "activity": {"progress": 0, "logging": 0, "resumability": 0},
            "history": {},
            "members": {},
        }
        assert context.verify(result, repeat) == {"verified": True, "activity": result["activity"]}
        assert not destinations[-1].exists()
        receipt = destinations[-1].parent / (
            "." + destinations[-1].name + ".riverhog-materialization-complete.json"
        )
        assert receipt.is_file()
    assert len(set(destinations)) == 2
    assert [name for name, _ in records] == ["verified-0", "verified-1"]


@pytest.mark.parametrize("exit_status", (1, -9))
def test_fixture_command_failure_retains_only_its_name_and_exit_status(tmp_path, exit_status):
    context = object.__new__(case.PublicationCase)
    context.work = tmp_path
    context.launch = lambda *_: SimpleNamespace(wait=lambda **_: exit_status)
    records = []
    context.record = lambda name, value: records.append((name, value))
    with pytest.raises(RuntimeError, match="fixture command failed: materialize"):
        context.command(["synthetic-command", "sensitive argument"], "materialize")
    assert records == [("materialize-failure", {"state": "failed", "exit_status": exit_status})]


def test_next_fixture_is_not_prepared_after_failed_original_verification():
    events = []

    def failed(*args):
        raise ValueError("original verification failed")

    context = SimpleNamespace(
        record=lambda *_: None,
        close=lambda: events.append("receive-cleanup"),
        verify=failed,
        prepare_input=lambda *_: events.append("fresh-input"),
        start_services=lambda: events.append("fresh-services"),
    )
    with pytest.raises(ValueError, match="original verification failed"):
        case.verify(context, {}, 0)
    assert events == ["receive-cleanup"]


def test_last_verification_does_not_prepare_unused_fresh_work():
    events = []
    witness = {"verified": True, "activity": {"progress": 0, "logging": 0, "resumability": 0}}
    context = SimpleNamespace(
        verify=lambda *_: witness,
        prepare_input=lambda *_: events.append("fresh-input"),
        start_services=lambda: events.append("fresh-services"),
    )
    assert case.verify(context, {}, 2) == witness
    assert events == []


def test_progress_witness_observes_actual_nonterminal_server_fields(monkeypatch):
    replies = iter(
        (
            {
                "state": "uploading",
                "archive_uploaded_bytes": None,
                "archive_uploaded_units": None,
                "archive_total_units": None,
            },
            {
                "state": "uploading",
                "archive_uploaded_bytes": 0,
                "archive_uploaded_units": 0,
                "archive_total_units": 1,
            },
            {"state": "finalized"},
        )
    )
    monkeypatch.setattr(ApiClient, "get_collection_upload_session", lambda *_: next(replies))
    api = WitnessApiClient("https://fixture.invalid", "fixture-token")
    for _ in range(3):
        api.get_collection_upload_session(1)
    assert api.nonterminal_statuses == 2
    assert api.progress_fields == 3
    api.close()


@pytest.mark.skipif(os.name != "posix", reason="Owned POSIX process groups")
def test_original_parent_exit_cannot_hide_live_service_descendants(tmp_path):
    ready = tmp_path / "ready"
    code = (
        "import os,pathlib,signal,sys,time;"
        "signal.signal(signal.SIGINT,lambda *_:None);"
        "child=os.fork();"
        "pathlib.Path(sys.argv[1]).write_text('ready') if child else None;"
        "time.sleep(.4 if child else 60)"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", code, str(ready)],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        until = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < until:
            time.sleep(0.01)
        assert ready.exists()
        context = object.__new__(case.PublicationCase)
        context.server, context.store = child, None
        with pytest.raises(RuntimeError, match="descendants remain"):
            context.receive_services()
        assert child.returncode == 0
    finally:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait(timeout=5)


def test_unreceived_original_processes_prevent_database_removal(monkeypatch, tmp_path):
    context = object.__new__(case.PublicationCase)
    context.children = [("server", SimpleNamespace(pid=123, poll=lambda: 0, wait=lambda **_: 0))]
    context.handles = []

    def unconfirmed(*_):
        raise PermissionError("original process group is not received")

    def no_database_change(*args, **kwargs):
        pytest.fail("database cannot be touched before original process receiving")

    monkeypatch.setattr(os, "killpg", unconfirmed)
    monkeypatch.setattr(subprocess, "check_output", no_database_change)
    with pytest.raises(RuntimeError, match="original processes remain"):
        context.close()


def test_unknown_container_state_cannot_be_treated_as_absence(monkeypatch, tmp_path):
    context = object.__new__(case.PublicationCase)
    context.children, context.handles = [], []
    context.container = "riverhog-publication-case-" + "a" * 32
    context.pg = tmp_path / context.container
    context.pg.mkdir()
    (context.pg / "retained").write_bytes(b"original database")

    def unknown(*args, **kwargs):
        raise subprocess.CalledProcessError(1, ["docker"])

    monkeypatch.setattr(subprocess, "check_output", unknown)
    with pytest.raises(RuntimeError, match="cleanup did not receive"):
        context.close()
    assert (context.pg / "retained").read_bytes() == b"original database"


@pytest.mark.parametrize(
    "progress,logging_enabled", ((False, False), (True, False), (False, True), (True, True))
)
def test_existing_applicable_feature_selections_are_supported(
    monkeypatch, progress, logging_enabled
):
    features = {"progress": progress, "logging": logging_enabled, "resumability": False}
    monkeypatch.setenv("ALL_PERFORMANCE_FEATURES", json.dumps(features))
    assert case._features() == features


def test_required_continuation_state_does_not_invent_an_optional_resume_mode(monkeypatch):
    monkeypatch.setenv(
        "ALL_PERFORMANCE_FEATURES",
        json.dumps({"progress": False, "logging": False, "resumability": True}),
    )
    with pytest.raises(ValueError, match="no additional optional resumability producer"):
        case._features()


def _saved_fixture(tmp_path, monkeypatch, **changes):
    from pathlib import Path

    features = {"progress": False, "logging": False, "resumability": False}
    monkeypatch.setenv("ALL_PERFORMANCE_FEATURES", json.dumps(features))
    roots = {key: tmp_path / key for key in ("root_loop_a", "root_loop_b")}
    work = roots["root_loop_a"] / "fixture"
    work.mkdir(parents=True)
    container = "riverhog-publication-case-" + "a" * 32
    data = {
        "features": features,
        "roots": {key: str(value) for key, value in roots.items()},
        "container": container,
        "pg_name": container,
        "server_port": 12345,
        "store_port": 12346,
        "tools": {
            "age": "/fixture/bin/age",
            "age-plugin-batchpass": "/fixture/bin/age-plugin-batchpass",
        },
        **changes,
    }
    (work / "fixture.json").write_text(json.dumps(data))
    return Path(case.__file__).resolve().parents[1], work, roots


def test_cold_fixture_restores_the_original_allocation(tmp_path, monkeypatch):
    subject, work, roots = _saved_fixture(tmp_path, monkeypatch)
    context = case.PublicationCase(subject, work, roots, load=True)
    assert context.pg == roots["root_loop_b"] / context.container
    assert context.server_port == 12345
    assert context.store_port == 12346
    assert context.features == {"progress": False, "logging": False, "resumability": False}


@pytest.mark.parametrize(
    "changes",
    [
        {"pg_name": "../another-allocation"},
        {"container": "riverhog-publication-case-" + "b" * 32},
        {"roots": {"root_loop_a": "/another-resource", "root_loop_b": "/another-resource"}},
        {"features": {"progress": True, "logging": False, "resumability": False}},
    ],
)
def test_cold_fixture_rejects_changed_allocation_or_features(tmp_path, monkeypatch, changes):
    subject, work, roots = _saved_fixture(tmp_path, monkeypatch, **changes)
    with pytest.raises(ValueError, match="changed"):
        case.PublicationCase(subject, work, roots, load=True)


def test_fixture_rejects_an_unrelated_candidate_before_allocation(tmp_path, monkeypatch):
    _, work, roots = _saved_fixture(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="differs from its candidate"):
        case.PublicationCase(tmp_path, work, roots, load=True)


def test_fixture_rejects_a_work_path_outside_the_selected_pair(tmp_path, monkeypatch):
    subject, _, roots = _saved_fixture(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="outside its selected resource"):
        case.PublicationCase(subject, tmp_path / "outside", roots, load=True)


def test_cold_prepare_receives_services_and_run_keeps_startup_inside_operation(
    monkeypatch, tmp_path
):
    events = []
    context = SimpleNamespace(
        provision=lambda: events.append("provision"),
        receive_services=lambda: events.append("receive-original-services"),
        start_services=lambda: events.append("start-services"),
        publish=lambda repeat: events.append(("complete-publication", repeat)),
    )

    def restore(subject, directory, roots, *, load):
        events.append(("restore", load, directory.name))
        return context

    monkeypatch.setattr(case, "PublicationCase", restore)
    monkeypatch.setattr(case, "_logging", lambda _: None)
    monkeypatch.setattr(case, "_features", lambda: {})
    monkeypatch.setattr(case, "_roots", lambda _: {})
    monkeypatch.setattr(sys, "argv", ["case", "prepare", "subject", str(tmp_path), "2"])
    case.main()
    assert events == [("restore", False, "cold-2"), "provision", "receive-original-services"]
    events.clear()
    monkeypatch.setattr(sys, "argv", ["case", "run", "subject", str(tmp_path), "2"])
    case.main()
    assert events == [("restore", True, "cold-2"), "start-services", ("complete-publication", 0)]


@pytest.mark.parametrize("phase", ("prepare", "run", "verify"))
def test_fixture_failure_receives_original_and_retains_bounded_public_error_context(
    monkeypatch, phase
):
    import httpx
    from riverhog_protocol.errors import ServiceUnavailable

    events = []
    records = []
    original = ServiceUnavailable(
        "private response body, endpoint and credential",
        observed_status=503,
        details={"private": "private details"},
    )

    def failed_original(*_args):
        try:
            raise httpx.ReadTimeout("private transport endpoint")
        except httpx.ReadTimeout as error:
            raise original from error

    context = SimpleNamespace(
        provision=failed_original,
        publish=failed_original,
        verify=failed_original,
        record=lambda name, value: records.append((name, value)),
        close=lambda: events.append("original-received"),
    )
    if phase == "prepare":
        monkeypatch.setenv(
            "ALL_PERFORMANCE_FEATURES",
            json.dumps({"progress": False, "logging": False, "resumability": False}),
        )
        monkeypatch.setattr(case, "_logging", lambda _: None)
        monkeypatch.setattr(case, "_roots", lambda _: {})
        monkeypatch.setattr(case, "PublicationCase", lambda *_: context)

    def invoke():
        if phase == "prepare":
            return case.prepare("subject", "work")
        if phase == "run":
            return case.run(context, 2)
        return case.verify(context, {}, 2)

    with pytest.raises(ServiceUnavailable) as raised:
        invoke()
    assert raised.value is original
    assert events == ["original-received"] and len(records) == 1
    assert (
        records[0][0]
        == {
            "prepare": "preparation-failure",
            "run": "publication-failure-2",
            "verify": "verification-failure-2",
        }[phase]
    )
    record = records[0][1]
    assert record["state"] == "failed" and record["error_type"] == "ServiceUnavailable"
    assert record["exception_types"] == ["ServiceUnavailable", "ReadTimeout"]
    assert record["observed_status"] == 503
    assert any(frame["function"] == "failed_original" for frame in record["source_frames"])
    assert len(record["source_frames"]) <= 8
    serialized = json.dumps(record)
    assert "private" not in serialized and str(__file__) not in serialized


def test_fixture_failure_context_bounds_stack_and_chain_without_emitting_external_paths():
    class SourceError(ValueError):
        status_code = "private status"

    def nested(depth):
        if depth:
            return nested(depth - 1)
        raise SourceError("private exception text")

    error = None
    try:
        nested(20)
    except ValueError as caught:
        error = caught
    assert error is not None
    current = error
    for _ in range(10):
        current.__cause__ = ValueError("private cause")
        current = current.__cause__
    record = case._failure(error)
    assert len(record["source_frames"]) == 8
    assert len(record["exception_types"]) == 4
    assert record["observed_status"] is None
    external = compile("raise ValueError('private external message')", "/private/source.py", "exec")
    try:
        exec(external, {"__name__": "private_module"})
    except ValueError as caught:
        record = case._failure(caught)
    assert "/private" not in json.dumps(record) and "private_module" not in json.dumps(record)


@pytest.mark.parametrize("record_writable", (True, False))
def test_server_failure_receipt_preserves_real_api_response_with_core_logging_off(
    tmp_path, monkeypatch, record_writable
):
    import contextlib
    import logging
    from typing import Any, cast

    import psycopg.errors
    import uvicorn
    from fastapi.testclient import TestClient
    from riverhog_api import app as api
    from riverhog_core import scratch_workspace
    from sqlalchemy.exc import OperationalError

    application = api.create_app(container=cast(Any, object()))

    @application.get("/fixture-unexpected-failure")
    def failed_operation():
        original = psycopg.errors.DiskFull("private database message")
        raise OperationalError("private SQL", {"private": "parameters"}, original) from original

    context = object.__new__(case.PublicationCase)
    context.work = tmp_path / "fixture"
    context.work.mkdir()
    context.roots, context.pg = {"root_loop_a": tmp_path}, tmp_path / "database"
    context.pg.mkdir()
    context.environment = {}
    context.features = {"progress": False, "logging": False, "resumability": False}
    context.store_port, context.server_port = 1, 2
    context.base_url = "http://fixture.invalid"
    context.record("allocation", {})
    commands = {}
    context.launch = lambda argv, name, **_: commands.setdefault(name, argv)
    monkeypatch.setattr(case, "_ready", lambda *_: None)
    context.start_services()
    server_argv = commands["server"]
    path = case.Path(server_argv[3])
    calls = []
    original_record = case._record_server_failure

    def record(*args):
        calls.append("original-error")
        if not record_writable:
            raise OSError("private failed diagnostic output")
        original_record(*args)

    monkeypatch.setattr(case, "_record_server_failure", record)
    monkeypatch.setattr(api, "create_app", lambda: application)
    monkeypatch.setattr(scratch_workspace, "process_workspace", contextlib.nullcontext)
    monkeypatch.setattr(sys, "argv", ["-c", *server_argv[3:]])
    launched = []

    def serve(application_factory, **options):
        assert options["factory"] is True and options["workers"] == 1
        assert options["access_log"] is False and options["log_level"] == "critical"
        launched.append(application_factory())

    monkeypatch.setattr(uvicorn, "run", serve)
    previous_logging = logging.root.manager.disable
    case._logging(context.features)
    try:
        exec(compile(server_argv[2], "<publication-server>", "exec"), {})
        assert launched == [application] and calls == [] and not path.exists()
        client = TestClient(application, raise_server_exceptions=False)
        assert client.get("/health/live").status_code == 200
        assert calls == [] and not path.exists()
        response = client.get("/fixture-unexpected-failure")
        assert response.status_code == 500
        assert response.json() == {
            "error": {"code": "internal_error", "message": "internal server error"}
        }
        assert calls == ["original-error"]
        assert logging.root.manager.disable > logging.CRITICAL
        if record_writable:
            value = json.loads(path.read_text())
            assert value["error_type"] == "OperationalError"
            assert value["exception_types"] == ["OperationalError", "DiskFull"]
            assert value["sqlstates"] == ["53100"]
            assert value["database_filesystem"]["observed"] is True
            assert value["database_filesystem"]["available_bytes"] >= 0
            assert value["source_frames"][-1]["function"] == "failed_operation"
            serialized = json.dumps(value)
            assert "private" not in serialized and str(tmp_path) not in serialized
        else:
            assert not path.exists()
    finally:
        logging.disable(previous_logging)


def test_server_failure_receipt_keeps_first_error_and_explicit_unobserved_storage(
    tmp_path, monkeypatch
):
    path = tmp_path / "failure.json"
    monkeypatch.setattr(case.shutil, "disk_usage", lambda _: (_ for _ in ()).throw(OSError()))
    first = RuntimeError("private original message")
    first.sqlstate = "private state"
    case._record_server_failure(path, tmp_path, first)
    original = path.read_bytes()
    case._record_server_failure(path, tmp_path, ValueError("private later message"))
    assert path.read_bytes() == original
    value = json.loads(original)
    assert value["error_type"] == "RuntimeError" and value["sqlstates"] == []
    assert value["database_filesystem"] == {"observed": False}
    assert "private" not in json.dumps(value)


@pytest.mark.parametrize(
    "failure,diagnostic_writable", ((False, True), (True, True), (True, False))
)
def test_database_diagnostics_precede_owned_removal_only_on_failure(
    tmp_path, monkeypatch, failure, diagnostic_writable
):
    from scripts import publication_workflow_control as control

    context = object.__new__(case.PublicationCase)
    context.children, context.handles = [], []
    context.container = "riverhog-publication-case-" + "a" * 32
    context.roots = {key: tmp_path / key for key in ("root_loop_a", "root_loop_b")}
    context.pg = context.roots["root_loop_b"] / context.container
    context.pg.mkdir(parents=True)
    context.work = context.roots["root_loop_a"] / "operation" / "fixture"
    events = []
    if failure:
        context.record("server-failure", {"state": "failed"})

    def inspect(argv, **_):
        if argv[1:3] == ["container", "ls"]:
            return context.container + "\n"
        if argv[3] == '{{index .Config.Labels "riverhog.fixture"}}':
            return "publication"
        if argv[3] == "{{json .Mounts}}":
            return json.dumps(
                [{"Source": str(context.pg), "Destination": "/var/lib/postgresql/data"}]
            )
        assert argv[3] == "{{.State.ExitCode}}"
        return "0"

    def observe(_):
        events.append("diagnostic")
        return {"observed": True}

    context.command = lambda _argv, name: events.append(name)
    if not diagnostic_writable:
        context.record = lambda *_: (_ for _ in ()).throw(OSError("private detail"))
    monkeypatch.setattr(subprocess, "check_output", inspect)
    monkeypatch.setattr(control, "database_failure", observe)
    context.close()
    assert events == (["diagnostic"] if failure else []) + ["postgres-stop", "postgres-remove"]
    assert not context.pg.exists()
