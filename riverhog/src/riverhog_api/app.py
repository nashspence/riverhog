"""Operator command dispatch without constructing the HTTP application."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import TypeAdapter
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.catalog_db import catalog_state_schema
from riverhog_core.scratch_workspace import process_workspace
from riverhog_protocol.errors import RiverhogError
from state_schema import StateSchemaError, StateStatus

if TYPE_CHECKING:
    from fastapi import FastAPI

    from riverhog_api.deps import ServiceContainer


def create_app(
    *,
    container: ServiceContainer | None = None,
    container_provider: Callable[[], ServiceContainer] | None = None,
    archive_upload_reaper_interval: float | None = None,
    retrieval_restore_poll_interval: float | None = None,
    retrieval_cache_reaper_interval: float | None = None,
) -> FastAPI:
    from riverhog_api.http_app import create_app as create_http_app

    return create_http_app(
        container=container,
        container_provider=container_provider,
        archive_upload_reaper_interval=archive_upload_reaper_interval,
        retrieval_restore_poll_interval=retrieval_restore_poll_interval,
        retrieval_cache_reaper_interval=retrieval_cache_reaper_interval,
    )


_CLI_RESULT_CONTRACT = {
    "format": "riverhog-cli-result-contract/v1",
    "identity_prefix": "riverhog-api-cli-result",
    "default_profile": "runtime",
    "profiles": {
        "runtime": {
            "id": "riverhog-api-cli-runtime/v1",
            "structured_output": "none",
            "human_json_relationship": "not-applicable",
            "success": [
                {
                    "id": "stopped",
                    "exit_status": 0,
                    "stdout": {"all": "no-command-result"},
                    "stderr": {"all": "noncontractual-runtime-log"},
                }
            ],
            "failures": [
                {
                    "id": "usage",
                    "exit_status": 2,
                    "stdout": {"all": "empty"},
                    "stderr": {"all": "noncontractual-usage-diagnostic"},
                }
            ],
        },
        "state": {
            "id": "riverhog-api-cli-state/v1",
            "structured_output": "optional-json",
            "human_json_relationship": "same-semantic-result",
            "success": [
                {
                    "id": "completed",
                    "exit_status": 0,
                    "stdout": {
                        "human": "noncontractual-presentation-of-command-result",
                        "json": {
                            "kind": "cli-local-json-schema",
                            "identity": "riverhog-api-state-status/v1",
                            "schema": TypeAdapter(StateStatus).json_schema(),
                        },
                    },
                    "stderr": {"all": "empty"},
                }
            ],
            "failures": [
                {
                    "id": "usage",
                    "exit_status": 2,
                    "stdout": {"all": "empty"},
                    "stderr": {"all": "noncontractual-usage-diagnostic"},
                },
                {
                    "id": "state-error",
                    "exit_status": 1,
                    "stdout": {"all": "empty"},
                    "stderr": {"all": "noncontractual-diagnostic"},
                },
            ],
        },
    },
    "command_profiles": {
        "state status": "state",
        "state upgrade": "state",
        "state verify": "state",
    },
    "command_overrides": {},
    "executable_groups": ["$root"],
    "outcome_selectors": {
        "stopped": {"kind": "service-runtime-returned"},
        "usage": {"kind": "parser-rejected-invocation"},
        "completed": {"kind": "command-completed"},
        "state-error": {"kind": "application-error"},
    },
    "output_authorities": {},
    "version_distribution": "riverhog-server",
}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="riverhog-api",
        description="Run the Riverhog archive management API.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=importlib.metadata.version("riverhog-server"),
    )
    subparsers = parser.add_subparsers(dest="command")
    index = subparsers.add_parser(
        "index", help="maintain the rebuildable canonical discovery index"
    )
    index_subparsers = index.add_subparsers(dest="index_command", required=True)
    rebuild = index_subparsers.add_parser("rebuild", help="rebuild one collection from its archive")
    rebuild.add_argument("--collection", type=int, required=True)
    rebuild.add_argument("--json", action="store_true", help="Emit JSON.")
    state = subparsers.add_parser("state", help="inspect or upgrade the catalog schema")
    state_subparsers = state.add_subparsers(dest="state_command", required=True)
    for command_name, help_text in (
        ("status", "show the current and required catalog revisions"),
        ("upgrade", "explicitly upgrade the catalog to the current revision"),
        ("verify", "verify the current revision and exact catalog schema"),
    ):
        command_parser = state_subparsers.add_parser(command_name, help=help_text)
        command_parser.add_argument("--json", action="store_true", help="Emit JSON.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "index":
        from riverhog_api.deps import default_container

        with process_workspace():
            container = default_container()
            try:
                generation_id = container.provenance.rebuild_index(args.collection)
            except (RiverhogError, RuntimeError, ValueError) as exc:
                print(str(exc), file=sys.stderr)
                return 1
            finally:
                container.close()
        index_payload = {"collection_id": str(args.collection), "index_generation": generation_id}
        print(
            canonical_json_bytes(index_payload).decode()
            if args.json
            else f"collection {args.collection} canonical discovery generation: {generation_id}"
        )
        return 0
    if args.command == "state":
        from riverhog_core.runtime_document import database_url_from_document

        schema = catalog_state_schema(
            database_url_from_document(Path(os.environ["RIVERHOG_CONFIG"]))
        )
        try:
            if args.state_command == "status":
                status = schema.status()
            elif args.state_command == "upgrade":
                status = schema.upgrade()
            else:
                status = schema.validate()
        except StateSchemaError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        payload = status.as_dict()
        if args.json:
            print(json.dumps(payload, sort_keys=True))
        else:
            print(
                f"riverhog catalog state: {payload['condition']} "
                f"({payload['current_revision'] or 'none'} -> {payload['head_revision']})"
            )
        return 0
    import uvicorn

    with process_workspace():
        uvicorn.run(
            "riverhog_api.app:create_app",
            factory=True,
            host="0.0.0.0",
            port=8000,
            reload=False,
            workers=1,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
