import importlib.metadata
import json
from pathlib import Path
from typing import Any

from riverhog_api import app as api_app
from riverhog_core import runtime_document

from tests.unit.db_helpers import sqlite_url


def test_api_version_matches_the_installed_server_distribution() -> None:
    assert api_app.create_app().version == importlib.metadata.version("riverhog-server")


def test_api_entrypoint_listens_on_the_container_network(monkeypatch: Any) -> None:
    invocation: dict[str, Any] = {}

    def fake_run(application: str, **options: Any) -> None:
        invocation.update({"application": application, **options})

    import uvicorn

    monkeypatch.setattr(uvicorn, "run", fake_run)

    # One process owns the leased scratch, even if deployment exports a pool size.
    monkeypatch.setenv("WEB_CONCURRENCY", "4")
    api_app.main([])

    assert invocation == {
        "application": "riverhog_api.app:create_app",
        "factory": True,
        "host": "0.0.0.0",
        "port": 8000,
        "reload": False,
        "workers": 1,
    }


def test_api_state_commands_report_and_verify_the_current_revision(
    tmp_path: Path,
    capsys: Any,
    monkeypatch: Any,
) -> None:
    database_url = sqlite_url(tmp_path / "catalog.sqlite3")
    monkeypatch.setattr(
        runtime_document,
        "database_url_from_document",
        lambda _path: database_url,
    )

    assert api_app.main(["state", "status", "--json"]) == 0
    empty = json.loads(capsys.readouterr().out)
    assert api_app.main(["state", "upgrade", "--json"]) == 0
    upgraded = json.loads(capsys.readouterr().out)
    assert api_app.main(["state", "verify", "--json"]) == 0
    verified = json.loads(capsys.readouterr().out)

    assert empty["condition"] == "empty"
    assert upgraded["current_revision"] == "v1_0001"
    assert verified["condition"] == "current"


def test_installed_state_cli_does_not_load_http_or_application_services(tmp_path: Path) -> None:
    import subprocess
    import sys

    code = """
import importlib.abc
import importlib.metadata
import sys
from pathlib import Path

class NoHttpApplication(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if (
            fullname in {"riverhog_api.http_app", "riverhog_api.deps", "riverhog_core.services"}
            or fullname.startswith("riverhog_api.routers.")
            or fullname.startswith("riverhog_core.services.")
        ):
            raise AssertionError("state command loaded HTTP/application services: " + fullname)
        return None

sys.meta_path.insert(0, NoHttpApplication())
entry = next(
    entry for entry in importlib.metadata.distribution("riverhog-server").entry_points
    if entry.group == "console_scripts" and entry.name == "riverhog-api"
)
main = entry.load()
from riverhog_core import runtime_document
runtime_document.database_url_from_document = lambda _: "sqlite+pysqlite:///" + sys.argv[1]
for command in ("status", "upgrade", "verify"):
    assert main(["state", command, "--json"]) == 0
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", code, str(tmp_path / "catalog.sqlite3")],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    assert [row["condition"] for row in rows] == ["empty", "current", "current"]
    assert result.stderr == ""
