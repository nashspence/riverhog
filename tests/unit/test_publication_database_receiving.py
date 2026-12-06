from __future__ import annotations

import json
import subprocess

import pytest

from scripts import publication_workflow_control as control


@pytest.fixture
def allocation(tmp_path, monkeypatch):
    roots = {key: tmp_path / key for key in ("root_loop_a", "root_loop_b")}
    record = (
        roots["root_loop_a"]
        / "publication-case-evidence"
        / "operation"
        / "fixture"
        / "allocation.json"
    )
    record.parent.mkdir(parents=True)
    name = "riverhog-publication-case-" + "a" * 32
    record.write_text(json.dumps({"container": name, "pg_name": name}))
    state = {
        "present": True,
        "exit": 0,
        "label": "publication",
        "bind": str(roots["root_loop_b"] / name),
    }
    actions = []

    def output(argv, **_):
        if argv[1:3] == ["container", "ls"]:
            return name + "\n" if state["present"] else ""
        if argv[1] == "inspect":
            if argv[3] == "{{json .State}}":
                return json.dumps({"Running": False, "ExitCode": state["exit"]})
            return json.dumps(
                {
                    "label": state["label"],
                    "mounts": [
                        {
                            "Type": "bind",
                            "Source": state["bind"],
                            "Destination": "/var/lib/postgresql/data",
                        }
                    ],
                }
            )
        pytest.fail("unexpected control command")

    def mutate(argv, **_):
        actions.append(argv[1])
        if argv[1] == "rm":
            state["present"] = False

    monkeypatch.setattr(control, "_prepared_roots", lambda _: roots)
    monkeypatch.setattr(control.subprocess, "check_output", output)
    monkeypatch.setattr(control.subprocess, "run", mutate)
    return roots["root_loop_a"], record, state, actions


def test_original_allocation_receiving_stops_removes_and_confirms_absence(allocation):
    root, _, _, actions = allocation
    result = control.receive_databases(root)
    assert result["all_received"] and result["all_observed_exits_clean"]
    assert result["allocations"][0]["exit_code"] == 0
    assert actions == ["stop", "rm"]


def test_original_nonzero_exit_survives_successful_resource_removal(allocation):
    root, _, state, actions = allocation
    state["exit"] = 137
    result = control.receive_databases(root)
    assert result["all_received"] and not result["all_observed_exits_clean"]
    assert result["allocations"][0]["exit_code"] == 137
    assert actions == ["stop", "rm"]


def test_already_removed_allocation_is_received_without_inventing_an_exit(allocation):
    root, _, state, actions = allocation
    state["present"] = False
    result = control.receive_databases(root)
    assert result["all_received"] and result["allocations"][0]["already_absent"]
    assert "exit_code" not in result["allocations"][0]
    assert actions == []


@pytest.mark.parametrize("fault", ["label", "bind", "allocation", "symlink", "shape"])
def test_changed_allocation_cannot_stop_a_container(allocation, fault):
    root, record, state, actions = allocation
    if fault in {"label", "bind"}:
        state[fault] = "another-owner"
    elif fault == "allocation":
        record.write_text(json.dumps({"container": "../other", "pg_name": "../other"}))
    elif fault == "symlink":
        saved = record.with_name("saved.json")
        record.rename(saved)
        record.symlink_to(saved)
    elif fault == "shape":
        record.write_text("[]")
    result = control.receive_databases(root)
    assert not result["all_received"]
    assert actions == []


def test_failed_container_listing_is_not_absence(allocation, monkeypatch):
    root, _, _, actions = allocation

    def failed(*_, **__):
        raise subprocess.CalledProcessError(1, ["docker"])

    monkeypatch.setattr(control.subprocess, "check_output", failed)
    result = control.receive_databases(root)
    assert not result["all_received"]
    assert result["allocations"][0]["error_type"] == "CalledProcessError"
    assert actions == []


@pytest.mark.parametrize("diagnostic_writable", (True, False))
def test_failure_diagnostics_cannot_prevent_original_receiving(
    allocation, monkeypatch, diagnostic_writable
):
    root, record, _, actions = allocation
    (record.parent / "server-failure.json").write_text('{"state":"failed"}')
    calls = []

    def observe(name):
        calls.append((name, tuple(actions)))
        return {"observed": True, "conditions": {"no_space": True}}

    monkeypatch.setattr(control, "database_failure", observe)
    if not diagnostic_writable:
        monkeypatch.setattr(
            control.os, "open", lambda *_: (_ for _ in ()).throw(OSError("private detail"))
        )
    result = control.receive_databases(root)
    assert result["all_received"] and actions == ["stop", "rm"]
    assert calls == [("riverhog-publication-case-" + "a" * 32, ())]
    path = record.parent / "database-failure.json"
    if diagnostic_writable:
        assert json.loads(path.read_text())["conditions"]["no_space"] is True
        assert path.stat().st_mode & 0o777 == 0o600
    else:
        assert not path.exists()
        assert result["allocations"][0]["diagnostic_error_type"] == "OSError"


def test_database_diagnostics_classify_bounded_logs_without_retaining_private_text(monkeypatch):
    state = {"running": True, "oom_killed": False, "exit_code": 0}
    calls = []

    def inspect(argv, **options):
        calls.append(argv)
        assert options["timeout"] == 3
        return json.dumps(state)

    def logs(argv, **options):
        calls.append(argv)
        assert argv[1:4] == ["logs", "--tail", "64"] and options["timeout"] == 3
        message = b'PANIC: could not write to file "pg_wal/private": No space left on device'
        return subprocess.CompletedProcess(argv, 0, b"private data", message + b"x" * 65536)

    monkeypatch.setattr(control.subprocess, "check_output", inspect)
    monkeypatch.setattr(control.subprocess, "run", logs)
    value = control.database_failure("owned-container")
    assert value["observed"] is True and value["running"] is True
    assert value["oom_killed"] is False and value["exit_code"] == 0
    assert value["conditions"]["no_space"] and value["conditions"]["wal_write_failure"]
    assert value["conditions"]["panic"] and not value["conditions"]["out_of_memory"]
    assert value["log_bytes_classified"] == 65536 and value["log_truncated"] is True
    assert "private" not in json.dumps(value)
    assert len(calls) == 2


@pytest.mark.parametrize("fault", ("timeout", "invalid-state"))
def test_unobserved_database_diagnostics_are_explicit_and_redacted(monkeypatch, fault):
    def inspect(*_, **__):
        if fault == "timeout":
            raise subprocess.TimeoutExpired(["private command"], 3, output=b"private text")
        return json.dumps({"running": "private", "oom_killed": False, "exit_code": 0})

    monkeypatch.setattr(control.subprocess, "check_output", inspect)
    value = control.database_failure("owned-container")
    assert value["observed"] is False
    assert value["error_type"] == ("TimeoutExpired" if fault == "timeout" else "ValueError")
    assert "private" not in json.dumps(value)
