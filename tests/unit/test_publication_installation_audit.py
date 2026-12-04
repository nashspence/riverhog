from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from scripts import publication_workflow_control as audit


@pytest.fixture
def installation(tmp_path, monkeypatch):
    subject = tmp_path / "candidate"
    project = subject / "packages" / "fixture"
    source = project / "src" / "fixture"
    source.mkdir(parents=True)
    (subject / "pyproject.toml").write_text('[tool.uv.workspace]\nmembers = ["packages/*"]\n')
    (subject / "uv.lock").write_text("synthetic locked inputs\n")
    (project / "pyproject.toml").write_text('[project]\nname = "fixture"\nversion = "0.1"\n')
    (source / "__init__.py").write_bytes(b"pass\n")
    prefix = tmp_path / "installed"
    library = prefix / "lib"
    (library / "fixture").mkdir(parents=True)
    (library / "fixture" / "__init__.py").write_bytes(b"pass\n")
    direct = {"url": project.as_uri(), "dir_info": {"editable": False}}
    distribution = SimpleNamespace(
        read_text=lambda _: json.dumps(direct),
        files=["fixture/__init__.py"],
        locate_file=lambda relative: library / relative,
    )
    monkeypatch.setattr(audit.importlib.metadata, "distribution", lambda _: distribution)
    monkeypatch.setattr(audit.sys, "prefix", str(prefix))
    monkeypatch.setattr(audit.subprocess, "check_output", lambda *_, **__: "a" * 40)
    return subject, source, library, direct, distribution


def test_selected_noneditable_installed_bytes_are_witnessed(installation):
    subject, *_ = installation
    result = audit.audit(subject)
    assert result["files_match"] is True
    assert result["projects"] == result["files"] == 1
    assert result["source"] == "a" * 40


@pytest.mark.parametrize("fault", ["bytes", "missing", "extra", "editable", "source", "outside"])
def test_changed_or_uninstalled_source_cannot_pass(installation, fault):
    subject, source, library, direct, distribution = installation
    if fault == "bytes":
        (library / "fixture" / "__init__.py").write_bytes(b"different\n")
    elif fault == "missing":
        distribution.files.clear()
    elif fault == "extra":
        distribution.files.append("fixture/extra.py")
    elif fault == "editable":
        direct["dir_info"]["editable"] = True
    elif fault == "source":
        direct["url"] = "file:///another-checkout"
    elif fault == "outside":
        distribution.locate_file = lambda _: source / "__init__.py"
    with pytest.raises(ValueError):
        audit.audit(subject)
