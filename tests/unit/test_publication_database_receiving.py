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
