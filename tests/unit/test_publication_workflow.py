from __future__ import annotations

import ast
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/canonical-publication.yml"


def _workflow():
    return yaml.safe_load(WORKFLOW.read_text())


def _step(name):
    return next(row for row in _workflow()["jobs"]["publication"]["steps"] if row["name"] == name)


@pytest.fixture
def controls(tmp_path):
    control = tmp_path / "control"
    control.mkdir()
    root = tmp_path / "root"
    root.mkdir()
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    (control / "resource-paths.json").write_text(
        json.dumps({"root_loop_a": str(root), "manifest": str(control / "manifest.json")})
    )
    (control / "preparation.json").write_text("{}")
    (control / "performance-exit.json").write_text('{"exit_code":2}')
    config = control / "stub.json"
    config.write_text(json.dumps({"all_received": True}))
    parent = tmp_path / "parent"
    parent.write_text(
        "#!"
        + sys.executable
        + "\n"
        + r"""
import json
import os
import subprocess
import sys
from pathlib import Path

config = Path(os.environ["PUBLICATION_CONTROL_STUB"])
settings = json.loads(config.read_text())
args = sys.argv[1:]
assert args[:2] == ["-I", "-B"]
args = args[2:]
if args[0] == "-c":
    raise SystemExit(subprocess.run([sys.executable, "-I", "-B", *args]).returncode)
if args[:2] == ["-m", "all_policy"]:
    assert args[2] == "performance"
    operation = "performance"
elif args[:2] == ["-m", "all_policy.performance.prepared_storage"]:
    operation = args[2]
    if operation == "cleanup" and "--partial-report" in args:
        operation = "cleanup-partial"
else:
    assert Path(args[0]).name == "publication_workflow_control.py"
    operation = args[1]
with config.with_suffix(".calls").open("a") as stream:
    stream.write(json.dumps({"operation": operation, "args": args}) + "\n")
if operation == "receive-databases":
    print(json.dumps({"all_received": settings["all_received"]}))
else:
    print(json.dumps({"operation": operation}))
raise SystemExit(settings.get(operation, 0))
"""
    )
    parent.chmod(0o700)
    sudo = tmp_path / "sudo"
    sudo.write_text(
        '#!/bin/bash\nwhile [[ "$1" == --preserve-env=* ]]; do shift; done\nexec "$@"\n'
    )
    sudo.chmod(0o700)
    environment = {
        **os.environ,
        "PUBLICATION_CONTROL_STUB": str(config),
        "CONTROL": str(control),
        "PARENT_PYTHON": str(parent),
        "GITHUB_WORKSPACE": str(tmp_path),
        "APPROVED_AUTHORITY_REVISION": "a" * 40,
        "PATH": str(tmp_path) + os.pathsep + os.environ["PATH"],
    }
    return control, root, candidate, config, parent, environment


def _calls(config):
    path = config.with_suffix(".calls")
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def _receive(controls, **settings):
    control, _, candidate, config, parent, environment = controls
    config.write_text(json.dumps({"all_received": True, **settings}))
    run = _step("Receive original allocations and release protected storage")["run"]
    body = run.split("<<'ROOT'\n", 1)[1].rsplit("\nROOT", 1)[0]
    return subprocess.run(
        [
            "bash",
            "-s",
            "--",
            str(parent),
            str(control),
            str(ROOT / "scripts/publication_workflow_control.py"),
            str(candidate),
        ],
        input=body,
        text=True,
        capture_output=True,
        env=environment,
        check=False,
    )


def test_trusted_workflow_keeps_authority_and_candidate_separate_and_defaults_to_core():
    workflow = _workflow()
    job = workflow["jobs"]["publication"]
    selection = workflow["on"]["workflow_dispatch"]["inputs"]["configuration"]
    assert selection["default"] == "core" and selection["options"] == ["core", "complete"]
    assert re.fullmatch(r"[0-9a-f]{40}", job["env"]["APPROVED_AUTHORITY_REVISION"])
    assert job["env"]["CANDIDATE_REVISION"] == "${{ inputs.candidate }}"
    assert job["if"] == (
        "${{ github.event_name == 'workflow_dispatch' && "
        "(github.ref == 'refs/heads/main' || "
        "github.ref == 'refs/heads/performance-integration') && github.run_attempt == 1 }}"
    )
    for name in (
        "Prepare protected paired native storage",
        "Receive original allocations and release protected storage",
    ):
        command = _step(name)["run"]
        assert command.count("--allowed-ref refs/heads/main") == command.count(
            "--allowed-ref refs/heads/performance-integration"
        )
        assert "--allowed-ref refs/heads/main" in command
    assert workflow["concurrency"]["cancel-in-progress"] is False
    checkouts = {
        step["with"].get("path"): step["with"]["ref"]
        for step in job["steps"]
        if step.get("uses", "").startswith("actions/checkout@")
    }
    assert checkouts["authority"] == "${{ env.APPROVED_AUTHORITY_REVISION }}"
    assert checkouts["candidate"] == "${{ inputs.candidate }}"
    assert _step("Receive original allocations and release protected storage")["if"] == "always()"


def test_fixture_database_image_is_pinned_and_ready_before_cohort_startup():
    declarations = ast.parse((ROOT / "scripts/production_publication_profile.py").read_text())
    image = next(
        ast.literal_eval(node.value)
        for node in declarations.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "POSTGRES_IMAGE"
            for target in node.targets
        )
    )
    assert re.fullmatch(r"postgres:16-alpine@sha256:[0-9a-f]{64}", image)
    pull = _step("Prepare pinned fixture database image")
    assert pull["run"] == "docker pull " + image
    names = [step["name"] for step in _workflow()["jobs"]["publication"]["steps"]]
    assert (
        names.index("Configure disposable worker Docker engine")
        < names.index(pull["name"])
        < names.index("Prepare protected paired native storage")
        < names.index("Run the selected original publication cohort")
    )


def test_runner_paths_are_established_at_execution_in_the_supported_step_context(tmp_path):
    runner = tmp_path / "runner"
    runner.mkdir()
    exported = tmp_path / "environment"
    environment = {
        **os.environ,
        "RUNNER_TEMP": str(runner),
        "GITHUB_ENV": str(exported),
        "CANDIDATE_REVISION": "a" * 40,
        "APPROVED_AUTHORITY_REVISION": "b" * 40,
        "SHARED_REVISION": "c" * 40,
    }
    result = subprocess.run(
        [
            "bash",
            "-e",
            "-o",
            "pipefail",
            "-c",
            _step("Require independently selected exact source and authority")["run"],
        ],
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    values = dict(line.split("=", 1) for line in exported.read_text().splitlines())
    assert values == {
        "CONTROL": str(runner / "canonical-publication-reports"),
        "PARENT_PYTHON": str(runner / "canonical-publication/bin/python"),
    }
    assert Path(values["CONTROL"]).stat().st_mode & 0o777 == 0o700
    assert all(
        "runner." not in value for value in _workflow()["jobs"]["publication"]["env"].values()
    )


@pytest.mark.parametrize("configuration,status", [("core", 2), ("core", 1), ("complete", 0)])
def test_original_performance_exit_and_explicit_selection_are_preserved(
    controls, configuration, status
):
    control, _, _, config, _, environment = controls
    config.write_text(json.dumps({"all_received": True, "performance": status}))
    environment["COHORT_CONFIGURATION"] = configuration
    result = subprocess.run(
        [
            "bash",
            "-e",
            "-o",
            "pipefail",
            "-c",
            _step("Run the selected original publication cohort")["run"],
        ],
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == status
    assert json.loads((control / "performance-exit.json").read_text()) == {"exit_code": status}
    args = _calls(config)[0]["args"]
    diagnostics = Path(args[args.index("--diagnostics") + 1])
    assert diagnostics == control / "operation-diagnostics.json"
    assert not diagnostics.is_relative_to(controls[1])
    assert not diagnostics.is_relative_to(controls[2])
    assert json.loads((control / "performance.json").read_text()) == {"operation": "performance"}
    selected = [args[index + 1] for index, item in enumerate(args) if item == "--operation"]
    assert selected == (
        ["publish16_p1_warm_core", "publish16_p1_cold_core"] if configuration == "core" else []
    )


@pytest.mark.parametrize("fault", ["receive-databases", "installation", "verify", "cleanup"])
def test_receiving_or_postflight_failure_still_attempts_safe_cleanup(controls, fault):
    control, _, _, config, _, _ = controls
    result = _receive(controls, **{fault: 1})
    assert result.returncode != 0
    assert [row["operation"] for row in _calls(config)] == [
        "receive-databases",
        "installation",
        "verify",
        "cleanup",
    ]
    assert json.loads((control / "performance-exit.json").read_text()) == {"exit_code": 2}


def test_unknown_original_database_state_prevents_storage_release(controls):
    control, _, _, config, _, _ = controls
    result = _receive(controls, all_received=False, **{"receive-databases": 1})
    assert result.returncode != 0
    assert [row["operation"] for row in _calls(config)] == ["receive-databases"]
    assert json.loads((control / "performance-exit.json").read_text()) == {"exit_code": 2}


def test_evidence_copy_failure_preserves_failure_and_still_releases_safe_storage(controls):
    control, root, _, config, _, _ = controls
    (root / "publication-case-evidence").mkdir()
    (control / "fixture-evidence").write_text("occupied")
    result = _receive(controls)
    assert result.returncode != 0
    assert [row["operation"] for row in _calls(config)][-1] == "cleanup"
    assert json.loads((control / "performance-exit.json").read_text()) == {"exit_code": 2}


@pytest.mark.parametrize("status", [0, 1])
def test_partial_preparation_uses_its_original_cleanup_report(controls, status):
    control, _, _, config, _, _ = controls
    (control / "resource-paths.json").unlink()
    result = _receive(controls, **{"cleanup-partial": status})
    assert result.returncode == status
    assert [row["operation"] for row in _calls(config)] == ["cleanup-partial"]
    assert json.loads((control / "performance-exit.json").read_text()) == {"exit_code": 2}
