from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib.metadata
import json
import logging
import os
import sys
import threading
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import timedelta
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from http_api_contracts import (
    apply_openapi_error_contract,
    error_code_for_status,
    error_payload,
    status_for_error_code,
)
from pydantic import TypeAdapter
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.catalog_db import catalog_state_schema
from riverhog_core.runtime_document import load_runtime_config
from riverhog_core.scratch_workspace import process_workspace
from riverhog_core.services.collection_registration import CollectionRegistrationOwner
from riverhog_protocol import RIVERHOG_HTTP_ERROR_AUTHORITY
from riverhog_protocol.errors import RiverhogError, ServiceUnavailable
from starlette.exceptions import HTTPException as StarletteHTTPException
from state_schema import StateSchemaError, StateStatus

from riverhog_api.auth import apply_openapi_permission_contract
from riverhog_api.deps import ServiceContainer, default_container, get_container
from riverhog_api.routers.apps import router as apps_router
from riverhog_api.routers.archive import router as archive_router
from riverhog_api.routers.catalog_sync import router as catalog_sync_router
from riverhog_api.routers.collections import router as collections_router
from riverhog_api.routers.events import router as events_router
from riverhog_api.routers.portable_collections import router as portable_collections_router
from riverhog_api.routers.provenance import router as provenance_router
from riverhog_api.routers.quotas import router as quotas_router
from riverhog_api.routers.retrieval import router as retrieval_router
from riverhog_api.routers.search import router as search_router
from riverhog_api.routers.tags import router as tags_router
from riverhog_api.routers.workflows import router as workflows_router
from riverhog_api.schemas.common import ErrorOut, HealthOut

_LOG = logging.getLogger(__name__)


def _operation_id(route: APIRoute) -> str:
    return route.name


class _RiverhogAccessLogFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        path: str | None = None
        status_code: int | None = None
        args = record.args
        if isinstance(args, tuple) and len(args) >= 5:
            path = str(args[2]).split("?", 1)[0]
            try:
                status_code = int(str(args[4]))
            except (TypeError, ValueError):
                status_code = None
        else:
            message = record.getMessage()
            if " /health/live " in message:
                path = "/health/live"
            elif " /health/ready " in message:
                path = "/health/ready"
            if '" 2' in message or '" 3' in message:
                status_code = 200

        if path in {"/health/live", "/health/ready"}:
            return False
        successful = status_code is not None and status_code < 400
        if successful and path is not None:
            if path.startswith("/v1/collection-upload-sessions/") and path.endswith("/files"):
                return False
        return True


def _configure_logging(level_name: str, *, enabled: bool = True) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO) if enabled else logging.CRITICAL + 1
    if enabled:
        logging.basicConfig(
            level=level,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
    for logger_name in ("riverhog.transfer", "riverhog_api", "riverhog_core", "uvicorn"):
        logging.getLogger(logger_name).setLevel(level)
    for logger_name in ("httpx", "httpcore"):
        logging.getLogger(logger_name).setLevel(logging.WARNING if enabled else level)
    access_logger = logging.getLogger("uvicorn.access")
    access_logger.setLevel(level)
    if enabled and not any(
        isinstance(current, _RiverhogAccessLogFilter) for current in access_logger.filters
    ):
        access_logger.addFilter(_RiverhogAccessLogFilter())


def _process_archive_maintenance(
    container: ServiceContainer,
    *,
    startup_recovery: bool = False,
    execution_only: bool = False,
) -> bool:
    if execution_only:
        return container.collection_uploads.process_due_finalizations(limit=1) > 0
    progressed = 0
    if startup_recovery:
        requeued_finalizations = (
            container.collection_uploads.requeue_interrupted_finalizations_for_startup(limit=100)
        )
        progressed += requeued_finalizations
        if requeued_finalizations:
            _LOG.info(
                "startup requeued interrupted collection finalizations: count=%s",
                requeued_finalizations,
            )
        requeued_discards = (
            container.collection_uploads.requeue_interrupted_orphan_discards_for_startup(limit=100)
        )
        progressed += requeued_discards
        if requeued_discards:
            _LOG.info(
                "startup restored interrupted collection upload discards: count=%s",
                requeued_discards,
            )
        requeued_jobs = container.archive_copy_jobs.requeue_interrupted_jobs_for_startup(limit=100)
        progressed += requeued_jobs
        if requeued_jobs:
            _LOG.info("startup requeued interrupted archive-copy jobs: count=%s", requeued_jobs)
        requeued_descriptions = container.collection_descriptions.requeue_interrupted_for_startup(
            limit=100
        )
        progressed += requeued_descriptions
        if requeued_descriptions:
            _LOG.info(
                "startup requeued interrupted collection descriptions: count=%s",
                requeued_descriptions,
            )
        requeued_tags = container.collection_tags.requeue_interrupted_for_startup(limit=100)
        progressed += requeued_tags
        if requeued_tags:
            _LOG.info(
                "startup requeued interrupted collection tags: count=%s",
                requeued_tags,
            )
        requeued_dispositions = (
            container.collection_workflows.requeue_interrupted_disposition_sets_for_startup()
        )
        progressed += requeued_dispositions
        if requeued_dispositions:
            _LOG.info(
                "startup resumed interrupted disposition sealing: count=%s",
                requeued_dispositions,
            )
        requested_cache_reconciliations = (
            container.retrieval.request_cache_accounting_reconciliation_for_startup()
        )
        progressed += requested_cache_reconciliations
        if requested_cache_reconciliations:
            _LOG.info(
                "startup requested retrieval-cache accounting reconciliation: count=%s",
                requested_cache_reconciliations,
            )
    progressed += CollectionRegistrationOwner(container.collection_uploads).process_due(limit=1)
    progressed += container.collection_uploads.process_due_provenance_journal_validations(limit=1)
    progressed += container.collection_uploads.process_due_custody_receipts(limit=1)
    progressed += container.catalog_sync.reap_expired_history()
    progressed += container.search.reap_expired_queries()
    progressed += container.collection_uploads.process_due_finalizations(limit=1)
    progressed += container.collection_uploads.reap_expired_custody_transfers(limit=100)
    progressed += container.collection_workflows.reap_expired_claims(limit=100)
    progressed += container.collection_workflows.process_due_disposition_sets(limit=1)
    progressed += container.collection_workflows.process_due_outcome_sets(limit=1)
    progressed += container.collection_deletions.process_due(limit=1)
    progressed += container.retrieval.process_cache_accounting_reconciliation(limit=100)
    progressed += container.archive_copy_jobs.process_due(limit=1)
    progressed += container.collection_descriptions.process_due(limit=1)
    progressed += container.collection_tags.process_due(limit=1)
    progressed += container.lifecycle_events.reap_expired_contexts()
    return progressed > 0


class _ArchiveMaintenanceWake:
    """One coalesced local hint, including notifications before the next wait."""

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._event = asyncio.Event()
        self._lock = threading.Lock()
        self._pending = False
        self._closed = False

    def notify(self) -> None:
        with self._lock:
            if self._closed or self._pending:
                return
            self._pending = True
            try:
                self._loop.call_soon_threadsafe(self._publish)
            except RuntimeError:
                # Loop shutdown can lose this hint; it owns no durable work.
                self._pending = False

    def _publish(self) -> None:
        with self._lock:
            if not self._closed and self._pending:
                self._event.set()

    async def wait(self, delay_seconds: float) -> bool:
        if delay_seconds > 0:
            try:
                async with asyncio.timeout(delay_seconds):
                    await self._event.wait()
            except TimeoutError:
                pass
        else:
            await asyncio.sleep(0)
        # Consume before the sweep. A later notification, including during that
        # sweep, remains pending. Queued stale callbacks cannot resurrect it.
        with self._lock:
            pending = self._pending
            self._pending = False
            self._event.clear()
            return pending

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._pending = False


async def _run_archive_upload_reaper(
    container_provider: Callable[[], ServiceContainer | None],
    *,
    sweep_interval: timedelta,
    receive_interval: timedelta,
    operation_lock: asyncio.Lock,
) -> None:
    interval_seconds = max(sweep_interval.total_seconds(), 0.1)
    receive_seconds = receive_interval.total_seconds()
    if receive_seconds <= 0:
        raise ValueError("archive receiving interval must be positive")
    startup_recovery = True
    delay_seconds = 0.0
    next_full_sweep = 0.0
    loop = asyncio.get_running_loop()
    wake = _ArchiveMaintenanceWake()
    binding = contextlib.ExitStack()
    bound_uploads = None
    bound_workflows = None
    try:
        while True:
            full_sweep = True
            try:
                awakened = await wake.wait(delay_seconds)
                container = container_provider()
                if container is None:
                    delay_seconds = interval_seconds
                    continue
                changed_owner = (
                    container.collection_uploads is not bound_uploads
                    or container.collection_workflows is not bound_workflows
                )
                if changed_owner:
                    binding.close()
                    bound_uploads = None
                    bound_workflows = None
                    # Receive either partial binding if the other owner refuses
                    # it. Neither a retained callback nor a wake is authority.
                    with contextlib.ExitStack() as selected_binding:
                        selected_binding.enter_context(
                            container.collection_uploads.archive_maintenance_wakeup(wake.notify)
                        )
                        selected_binding.enter_context(
                            container.collection_workflows.archive_maintenance_wakeup(wake.notify)
                        )
                        binding = selected_binding.pop_all()
                    bound_uploads = container.collection_uploads
                    bound_workflows = container.collection_workflows
                full_sweep = (
                    startup_recovery or changed_owner or awakened or loop.time() >= next_full_sweep
                )
                current_startup_recovery = startup_recovery
                startup_recovery = False
                async with operation_lock:
                    progressed = await asyncio.to_thread(
                        _process_archive_maintenance,
                        container,
                        startup_recovery=current_startup_recovery,
                        execution_only=not full_sweep,
                    )
                now = loop.time()
                if full_sweep:
                    next_full_sweep = now + (0.0 if progressed else interval_seconds)
                elif progressed:
                    # A received workflow may have made unrelated catalog work due.
                    next_full_sweep = now
                if progressed:
                    delay_seconds = 0.0
                else:
                    delay_seconds = max(0.0, next_full_sweep - now)
                    if container.collection_uploads.has_unreceived_archive_work():
                        # This local hint selects cadence only. Receiving still
                        # requires the original physical join and semantic owner.
                        delay_seconds = min(delay_seconds, receive_seconds)
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - defensive background task logging
                _LOG.exception("archive maintenance reaper sweep failed")
                now = loop.time()
                if full_sweep:
                    next_full_sweep = now + interval_seconds
                delay_seconds = max(0.0, next_full_sweep - now)
                if bound_uploads is not None and bound_uploads.has_unreceived_archive_work():
                    # A later maintenance owner may fail after a physical turn
                    # was submitted. Its original still needs receiving, without
                    # repeating the failed full sweep at the receiving cadence.
                    delay_seconds = min(delay_seconds, receive_seconds)
    finally:
        wake.close()
        binding.close()


async def _run_retrieval_restore_reaper(
    container_provider: Callable[[], ServiceContainer | None],
    *,
    poll_interval: timedelta,
) -> None:
    interval_seconds = max(poll_interval.total_seconds(), 0.1)
    first_run = True
    while True:
        try:
            if first_run:
                await asyncio.sleep(0)
            else:
                await asyncio.sleep(interval_seconds)
            first_run = False
            container = container_provider()
            if container is None:
                continue
            while await asyncio.to_thread(container.retrieval.process_due, limit=10):
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - defensive background task logging
            _LOG.exception("retrieval restore poll failed")


async def _run_retrieval_cache_reaper(
    container_provider: Callable[[], ServiceContainer | None],
    *,
    sweep_interval: timedelta,
) -> None:
    interval_seconds = max(sweep_interval.total_seconds(), 0.1)
    startup_recovery = True
    while True:
        try:
            if startup_recovery:
                await asyncio.sleep(0)
            else:
                await asyncio.sleep(interval_seconds)
            container = container_provider()
            if container is None:
                continue
            current_startup_recovery = startup_recovery
            startup_recovery = False
            if current_startup_recovery:
                requeued = await asyncio.to_thread(
                    container.retrieval.requeue_interrupted_cache_cleanup_for_startup
                )
                if requeued:
                    _LOG.info(
                        "startup requeued interrupted retrieval-cache cleanup: count=%s",
                        requeued,
                    )
            await asyncio.to_thread(container.retrieval.sweep)
        except asyncio.CancelledError:
            raise
        except Exception:  # pragma: no cover - defensive background task logging
            _LOG.exception("retrieval-cache cleanup sweep failed")


def create_app(
    *,
    container: ServiceContainer | None = None,
    container_provider: Callable[[], ServiceContainer] | None = None,
    archive_upload_reaper_interval: float | None = None,
    retrieval_restore_poll_interval: float | None = None,
    retrieval_cache_reaper_interval: float | None = None,
) -> FastAPI:
    if container is not None and container_provider is not None:
        raise ValueError("create_app accepts either container or container_provider, not both")

    config = load_runtime_config()
    _configure_logging(config.log_level, enabled=config.logging_enabled)
    app_container: ServiceContainer | None = container
    owns_app_container = container is None and container_provider is None
    app_container_lock = threading.Lock()
    archive_sweep_interval = (
        timedelta(seconds=archive_upload_reaper_interval)
        if archive_upload_reaper_interval is not None
        else config.archive_upload_sweep_interval
    )
    retrieval_poll_interval = (
        timedelta(seconds=retrieval_restore_poll_interval)
        if retrieval_restore_poll_interval is not None
        else config.retrieval_restore_poll_interval
    )
    retrieval_cache_sweep_interval = (
        timedelta(seconds=retrieval_cache_reaper_interval)
        if retrieval_cache_reaper_interval is not None
        else config.retrieval_cache_sweep_interval
    )

    def get_or_create_container() -> ServiceContainer:
        nonlocal app_container
        if container_provider is not None:
            return container_provider()
        if app_container is None:
            with app_container_lock:
                if app_container is None:
                    app_container = default_container()
        return app_container

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if container_provider is None:
            get_or_create_container()
        archive_operation_lock = asyncio.Lock()
        archive_task = asyncio.create_task(
            _run_archive_upload_reaper(
                get_or_create_container,
                sweep_interval=archive_sweep_interval,
                receive_interval=timedelta(
                    milliseconds=config.archive_execution.receive_poll_interval_ms
                ),
                operation_lock=archive_operation_lock,
            )
        )
        retrieval_restore_task = asyncio.create_task(
            _run_retrieval_restore_reaper(
                get_or_create_container,
                poll_interval=retrieval_poll_interval,
            )
        )
        retrieval_cache_task = asyncio.create_task(
            _run_retrieval_cache_reaper(
                get_or_create_container,
                sweep_interval=retrieval_cache_sweep_interval,
            )
        )
        try:
            yield
        finally:
            archive_task.cancel()
            retrieval_restore_task.cancel()
            retrieval_cache_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await archive_task
            with contextlib.suppress(asyncio.CancelledError):
                await retrieval_restore_task
            with contextlib.suppress(asyncio.CancelledError):
                await retrieval_cache_task
            if owns_app_container and app_container is not None:
                app_container.close()
                default_container.cache_clear()

    app = FastAPI(
        title="riverhog API",
        version=importlib.metadata.version("riverhog-server"),
        lifespan=lifespan,
        generate_unique_id_function=_operation_id,
    )
    app.state.public_base_url = config.public_base_url
    app.dependency_overrides[get_container] = get_or_create_container

    @app.exception_handler(RiverhogError)
    async def handle_riverhog_error(_: Request, exc: RiverhogError) -> JSONResponse:
        return JSONResponse(
            status_code=status_for_error_code(exc.code),
            content=error_payload(
                code=exc.code,
                message=exc.message,
                details=exc.details,
            ),
            headers={"WWW-Authenticate": "Bearer"} if exc.code == "unauthorized" else None,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        first = exc.errors()[0]
        location = ".".join(str(item) for item in first["loc"] if item not in {"body", "query"})
        message = str(first["msg"])
        if location:
            message = f"{location} {message}"
        return JSONResponse(
            status_code=400,
            content=error_payload(code="bad_request", message=message),
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = error_code_for_status(exc.status_code)
        return JSONResponse(
            status_code=status_for_error_code(code, fallback=exc.status_code),
            content=error_payload(code=code, message=str(exc.detail)),
            headers=exc.headers,
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(_: Request, exc: Exception) -> JSONResponse:
        _LOG.error("unhandled Riverhog API error", exc_info=exc)
        return JSONResponse(
            status_code=500,
            content=error_payload(code="internal_error", message="internal server error"),
        )

    @app.get("/health/live", response_model=HealthOut, tags=["health"])
    async def health_live() -> dict[str, str]:
        return {"service": "riverhog", "status": "ok"}

    @app.get(
        "/health/ready",
        response_model=HealthOut,
        responses={503: {"model": ErrorOut}},
        tags=["health"],
    )
    async def health_ready() -> dict[str, str]:
        try:
            container = get_or_create_container()
            if container.storage_readiness is not None:
                container.storage_readiness()
        except Exception as exc:
            raise ServiceUnavailable("Riverhog runtime dependencies are not ready") from exc
        return {"service": "riverhog", "status": "ok"}

    app.include_router(collections_router, prefix="/v1")
    app.include_router(catalog_sync_router, prefix="/v1")
    app.include_router(events_router, prefix="/v1")
    app.include_router(search_router, prefix="/v1")
    app.include_router(tags_router, prefix="/v1")
    app.include_router(archive_router, prefix="/v1")
    app.include_router(apps_router, prefix="/v1")
    app.include_router(quotas_router, prefix="/v1")
    app.include_router(provenance_router, prefix="/v1")
    app.include_router(portable_collections_router, prefix="/v1")
    app.include_router(retrieval_router, prefix="/v1")
    app.include_router(workflows_router, prefix="/v1")
    schema = apply_openapi_error_contract(
        app.openapi(),
        operation_error_authority=RIVERHOG_HTTP_ERROR_AUTHORITY,
    )
    app.openapi_schema = apply_openapi_permission_contract(schema, app.routes)
    return app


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
