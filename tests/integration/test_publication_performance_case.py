"""Small host-side correctness proof for the real publication measurement fixture."""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import sys
from pathlib import Path

import pytest

from scripts import publication_performance_case as case

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def fixture_umask():
    # Match ordinary hosted workers even when the local shell is more restrictive.
    previous = os.umask(0o022)
    try:
        yield
    finally:
        os.umask(previous)


@pytest.mark.parametrize(
    "features",
    [
        {"progress": False, "resumability": False, "logging": False},
        {"progress": True, "resumability": False, "logging": True},
    ],
    ids=["core", "progress-and-logging"],
)
def test_real_native_publication_fixture_receives_and_recovers_original_history(
    tmp_path, monkeypatch, record_property, features, fixture_umask
):
    assert sys.platform == "linux"
    monkeypatch.setenv(
        "ALL_PERFORMANCE_FEATURES",
        json.dumps(features),
    )
    # A correctness slice of the same fixture, without a profile or timing claim.
    # The performance adapter's fixed geometry remains sixteen full members.
    monkeypatch.setattr(case, "MEMBERS", 1)
    previous_logging = logging.root.manager.disable
    previous_level = logging.getLogger().level
    case._logging(features)
    roots = {name: tmp_path / name for name in ("root_loop_a", "root_loop_b")}
    for path in roots.values():
        path.mkdir()
    context = case.PublicationCase(ROOT, roots["root_loop_a"] / "fixture", roots)
    try:
        context.provision()
        original = context.publish(0)
        assert original["original_services_received"] is True
        assert original["nonterminal_status_responses"] > 0
        assert len(original["members"]) == len(original["history"]["primaries"]) == 1
        assert original["history"]["journals"]
        witness = context.verify(original, 0)
        assert witness["verified"] is True
        assert all(
            (context.work / name).stat().st_mode & 0o777 == 0o700
            for name in ("tmp", "state", "journal")
        )
        for name, enabled in features.items():
            assert (witness["activity"][name] > 0) is enabled
        assert not (context.work / "input-0").exists()
        assert not (context.work / "primary-0").exists()
        facts = json.loads((context.work / "verified-0.json").read_text())
        assert facts["history"]["producer_journals"] >= 1
        assert facts["history"]["producer_prefix_bytes"] > 0
        record_property("producer_journals", facts["history"]["producer_journals"])
        record_property("producer_prefix_bytes", facts["history"]["producer_prefix_bytes"])
        record_property("original_service_processes_received", True)
        record_property("source_and_upload_scratch_removed", True)
    except BaseException:
        # Keep diagnostics structural: no log messages, request values or paths.
        diagnostics = {}
        for name in ("server", "store"):
            log = context.work / (name + ".log")
            text = log.read_text(errors="replace") if log.exists() else ""
            diagnostics[name] = {
                "exceptions": sorted(
                    set(
                        re.findall(
                            r"^([A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception)):", text, re.MULTILINE
                        )
                    )
                ),
                "frames": [
                    {"file": Path(file).name, "line": int(line), "function": function}
                    for file, line, function in re.findall(
                        r'File "([^"\n]+)", line ([0-9]+), in ([A-Za-z0-9_<>]+)', text
                    )[-32:]
                ],
            }
        record_property("owned_service_failure", json.dumps(diagnostics, sort_keys=True))
        print("Owned service failure:", json.dumps(diagnostics, sort_keys=True))
        raise
    finally:
        try:
            context.close()
        finally:
            logging.disable(previous_logging)
            logging.getLogger().setLevel(previous_level)
    assert not context.pg.exists()
    record_property("owned_database_removed", True)
    shutil.rmtree(context.work)
    shutil.rmtree(roots["root_loop_a"] / "publication-case-evidence")
