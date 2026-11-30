"""Capability-scoped reads of exact immutable claimed collection artifacts."""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any, Literal, Protocol, Self

from pydantic import TypeAdapter
from riverhog_archive_contracts import MemberHistoryHeads
from riverhog_protocol.artifact_identity import ArtifactId
from riverhog_protocol.collection_workflows import CollectionRootIdentity
from riverhog_protocol.exact_scalar import NonnegativeDecimal
from riverhog_protocol.paths import CollectionId
from riverhog_protocol.portable_collection import PortableCollectionInventoryPage
from riverhog_provenance import CanonicalCorpusValidator, JournalStore, MemberHistoryClosure

from riverhog_client.processing.history_preparation import ClaimedHistoryPreparation
from riverhog_client.processing.models import ClaimedArtifact
from riverhog_client.processing.provenance import ClaimedProvenance, ClaimedProvenanceApi

Heartbeat = Callable[[], None]
_TERMINAL_RETRIEVAL_STATES = frozenset({"completed", "expired", "failed", "canceled"})
RetrievalPolicy = Literal["available-only", "allow"]
RiverhogRestorePolicy = Literal["never", "allow"]


class ClaimedCollectionApi(ClaimedProvenanceApi, Protocol):
    def get_collection(self, collection_id: CollectionId) -> dict[str, Any]: ...

    def get_collection_artifact_provenance(
        self, collection_id: CollectionId, artifact_id: ArtifactId
    ) -> dict[str, Any]: ...

    def list_collection_provenance_journals(
        self,
        collection_id: CollectionId,
        *,
        page_size: int,
        after_journal_id: str | None,
        archive_root_sha256: str | None,
    ) -> dict[str, Any]: ...

    def stream_collection_provenance_journal(
        self,
        collection_id: CollectionId,
        journal_id: str,
        *,
        expected_bytes: int,
        expected_sha256: str,
        end: int | None,
    ) -> AbstractContextManager[Iterator[bytes]]: ...

    def get_portable_collection_inventory(
        self,
        collection_id: CollectionId,
        *,
        cursor: str | None = None,
        limit: int = 100,
        inventory_identity: str | None = None,
    ) -> PortableCollectionInventoryPage: ...

    def plan_retrieval(
        self,
        artifacts: Sequence[tuple[CollectionId, str]],
        *,
        lease_seconds: int | None = None,
        restore_policy: RiverhogRestorePolicy = "never",
    ) -> dict[str, Any]: ...

    def create_retrieval_job(
        self,
        plan_id: str,
        *,
        plan_etag: str,
        event_context: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]: ...

    def list_retrieval_plan_artifacts(
        self,
        plan_id: str,
        *,
        plan_etag: str,
        start_ordinal: int = 0,
        page_size: int = 100,
    ) -> dict[str, Any]: ...

    def get_retrieval_job(self, job_id: str) -> dict[str, Any]: ...

    def renew_retrieval_job(self, job_id: str, *, lease_seconds: int) -> dict[str, Any]: ...

    def acknowledge_retrieval_job(self, job_id: str) -> dict[str, Any]: ...

    def cancel_retrieval_job(self, job_id: str) -> dict[str, Any]: ...

    def download_retrieval_artifact(
        self,
        job_id: str,
        *,
        collection_id: CollectionId,
        artifact_id: ArtifactId,
        output: Path,
        expected_bytes: int,
        expected_sha256: str,
    ) -> int: ...

    def stream_retrieval_artifact(
        self,
        job_id: str,
        *,
        collection_id: CollectionId,
        artifact_id: ArtifactId,
        expected_bytes: int,
        expected_sha256: str,
        start: int = 0,
        end: int | None = None,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> AbstractContextManager[Iterator[bytes]]: ...


class ClaimedCollectionReader:
    """Resolve and read only the immutable roots sealed into one processing claim."""

    def __init__(
        self,
        api: ClaimedCollectionApi,
        *,
        inputs: Sequence[CollectionRootIdentity],
        work_id: str,
        claim_id: str,
        fence: int,
        heartbeat: Heartbeat | None = None,
        history_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_storage_open: Callable[[CanonicalCorpusValidator | MemberHistoryClosure], None]
        | None = None,
        history_verification_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_verification_storage_open: Callable[[MemberHistoryHeads], None] | None = None,
        provenance_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_provenance_storage_open: Callable[[JournalStore], None] | None = None,
    ) -> None:
        if not claim_id or claim_id != claim_id.strip():
            raise ValueError("claimed collection reader requires a canonical claim id")
        if isinstance(fence, bool) or fence < 1:
            raise ValueError("claimed collection reader requires a positive fence")
        normalized_inputs = tuple(sorted(inputs))
        if not normalized_inputs or normalized_inputs != tuple(inputs):
            raise ValueError("claimed collection inputs must be nonempty and canonical")
        if len({item.collection_id for item in normalized_inputs}) != len(normalized_inputs):
            raise ValueError("claimed collection inputs must be unique")
        normalized_work_id = work_id.casefold()
        if len(normalized_work_id) != 64 or any(
            character not in "0123456789abcdef" for character in normalized_work_id
        ):
            raise ValueError("claimed collection reader requires a work SHA-256 identity")
        self.api = api
        self.inputs = normalized_inputs
        self.work_id = normalized_work_id
        self.claim_id = claim_id
        self.fence = fence
        self.heartbeat = heartbeat
        self._history_connection_factory = history_connection_factory
        self._on_history_storage_open = on_history_storage_open
        self._history_verification_connection_factory = history_verification_connection_factory
        self._on_history_verification_storage_open = on_history_verification_storage_open
        self._provenance_connection_factory = provenance_connection_factory
        self._on_provenance_storage_open = on_provenance_storage_open
        self._retrievals: dict[str, ClaimedRetrieval] = {}
        self._history_preparations: dict[CollectionRootIdentity, ClaimedHistoryPreparation] = {}

    def replace_api(self, api: ClaimedCollectionApi) -> None:
        self.api = api

    def verify_roots(self) -> None:
        """Recheck each selected immutable root under the current claim authority."""

        for root in self.inputs:
            self._verify_root(root)

    def iter_inventory(self) -> Iterator[ClaimedArtifact]:
        previous: ClaimedArtifact | None = None
        for root in self.inputs:
            self._verify_root(root)
            cursor: str | None = None
            inventory_identity: str | None = None
            while True:
                page = self.api.get_portable_collection_inventory(
                    root.collection_id,
                    cursor=cursor,
                    limit=1000,
                    inventory_identity=inventory_identity,
                )
                if inventory_identity is None:
                    inventory_identity = page.authority.inventory_identity
                elif page.authority.inventory_identity != inventory_identity:
                    raise RuntimeError("claimed collection inventory identity changed")
                for item in page.artifacts:
                    artifact = ClaimedArtifact(
                        root=root,
                        artifact_id=item.artifact_id,
                        bytes=item.bytes,
                        sha256=item.sha256,
                    )
                    if previous is not None and artifact <= previous:
                        raise RuntimeError(
                            "claimed collection inventory is not canonical and unique"
                        )
                    previous = artifact
                    yield artifact
                if page.complete:
                    break
                cursor = page.next_cursor

    def provenance(self, artifact: ClaimedArtifact) -> ClaimedProvenance:
        if artifact.root not in self.inputs:
            raise PermissionError("artifact root is outside the processing claim")
        preparation = self._history_preparations.get(artifact.root)
        if preparation is None:

            def retain(owner: ClaimedHistoryPreparation) -> None:
                self._history_preparations[artifact.root] = owner

            preparation = ClaimedHistoryPreparation(
                api=lambda: self.api,
                root=artifact.root,
                verify_root=lambda: self._verify_root(artifact.root),
                heartbeat=self.heartbeat or (lambda: None),
                connection_factory=self._history_connection_factory,
                on_corpus_storage_open=self._on_history_storage_open,
                journal_connection_factory=self._provenance_connection_factory,
                on_journal_storage_open=self._on_provenance_storage_open,
                on_storage_open=retain,
            )
        return ClaimedProvenance(
            self.api,
            artifact=artifact,
            preparation=preparation,
            verify_root=lambda: self._verify_root(artifact.root),
            heartbeat=self.heartbeat or (lambda: None),
            history_connection_factory=self._history_connection_factory,
            on_history_storage_open=self._on_history_storage_open,
            history_verification_connection_factory=self._history_verification_connection_factory,
            on_history_verification_storage_open=self._on_history_verification_storage_open,
            provenance_connection_factory=self._provenance_connection_factory,
            on_provenance_storage_open=self._on_provenance_storage_open,
        )

    def close(self) -> None:
        """Receive original payload retrievals and root history preparations."""
        self.close_retrievals()
        for root, source in tuple(self._history_preparations.items()):
            source.close()
            if source.cleanup_complete:
                del self._history_preparations[root]

    def prepare(
        self,
        artifacts: Sequence[ClaimedArtifact] | None = None,
        *,
        lease_seconds: int = 1800,
        restore_policy: RetrievalPolicy = "available-only",
        poll_seconds: float = 2.0,
        timeout_seconds: float = 24 * 60 * 60,
    ) -> ClaimedRetrieval:
        self._reconcile_cleanup()
        if lease_seconds < 1:
            raise ValueError("retrieval lease must be positive")
        if artifacts is None:
            raise ValueError("claimed retrieval requires an explicit bounded artifact selection")
        selected = tuple(sorted(artifacts))
        if not selected:
            raise ValueError("claimed retrieval requires at least one artifact")
        if len({current.key for current in selected}) != len(selected):
            raise ValueError("claimed retrieval artifacts must be unique")
        refs = [(current.root.collection_id, current.artifact_id) for current in selected]
        plan = self.api.plan_retrieval(
            refs,
            lease_seconds=lease_seconds,
            restore_policy=("never" if restore_policy == "available-only" else "allow"),
        )
        plan_etag = str(plan.get("etag") or "")
        if len(plan_etag) != 64:
            raise RuntimeError("Riverhog retrieval plan has no stable identity")
        _verify_plan_artifacts(
            _retrieval_plan_artifacts(self.api, plan),
            selected,
        )
        job = self.api.create_retrieval_job(
            str(plan["id"]),
            plan_etag=plan_etag,
            event_context={
                "initiator": {
                    "app": "collection-work",
                    "claim_id": self.claim_id,
                    "fence": self.fence,
                    "work_id": self.work_id,
                }
            },
        )
        retrieval = ClaimedRetrieval(
            self.api,
            job=job,
            artifacts=selected,
            heartbeat=self.heartbeat,
        )
        if retrieval.job_id in self._retrievals:
            raise RuntimeError("Riverhog repeated an active retrieval job identity")
        self._retrievals[retrieval.job_id] = retrieval
        retrieval._bind_close_callback(self._release_retrieval)
        try:
            _verify_job(
                job,
                job_id=retrieval.job_id,
                plan_id=str(plan["id"]),
                plan_etag=plan_etag,
            )
            deadline = time.monotonic() + timeout_seconds
            while str(retrieval.job.get("state") or "") == "requested":
                if time.monotonic() >= deadline:
                    raise TimeoutError("claimed collection retrieval did not become ready")
                if self.heartbeat is not None:
                    self.heartbeat()
                time.sleep(max(0.05, poll_seconds))
                current = self.api.get_retrieval_job(retrieval.job_id)
                _verify_job(
                    current,
                    job_id=retrieval.job_id,
                    plan_id=str(plan["id"]),
                    plan_etag=plan_etag,
                )
                retrieval.job = dict(current)
            state = str(retrieval.job.get("state") or "")
            if state != "ready":
                failure = str(retrieval.job.get("failure") or state or "unknown retrieval failure")
                raise RuntimeError(f"claimed collection retrieval is not ready: {failure}")
            return retrieval
        except BaseException as failure:
            try:
                retrieval.close(success=False)
            except BaseException as cleanup_failure:
                failure.add_note(
                    "Riverhog retrieval cleanup remains owned after preparation failure: "
                    f"{type(cleanup_failure).__name__}: {cleanup_failure}"
                )
            raise

    def close_retrievals(self) -> None:
        """Settle every retrieval still owned by this reader."""

        failures: list[Exception] = []
        for retrieval in tuple(self._retrievals.values()):
            try:
                if retrieval.cleanup_pending:
                    retrieval.retry_close()
                else:
                    retrieval.close(success=False)
            except Exception as exc:
                failures.append(exc)
        if failures:
            raise RuntimeError("failed to settle claimed collection retrieval jobs") from failures[
                0
            ]

    def _reconcile_cleanup(self) -> None:
        failures: list[Exception] = []
        for retrieval in tuple(self._retrievals.values()):
            if not retrieval.cleanup_pending:
                continue
            try:
                retrieval.retry_close()
            except Exception as exc:
                failures.append(exc)
        if failures:
            raise RuntimeError(
                "unresolved claimed retrieval cleanup prevents new admission"
            ) from failures[0]

    def _release_retrieval(self, retrieval: ClaimedRetrieval) -> None:
        if self._retrievals.get(retrieval.job_id) is retrieval:
            del self._retrievals[retrieval.job_id]

    def _verify_root(self, expected: CollectionRootIdentity) -> None:
        payload = self.api.get_collection(expected.collection_id)
        actual = CollectionRootIdentity(
            collection_id=_wire_collection_id(payload.get("id"), "collection id"),
            archive_root_sha256=str(payload.get("archive_root_sha256") or ""),
            artifact_set_identity=str(payload.get("artifact_set_identity") or ""),
        )
        if actual != expected:
            raise RuntimeError(f"claimed collection root changed: {expected.collection_id}")


class ClaimedRetrieval:
    """An owned retrieval job exposed to callers only after it becomes ready."""

    def __init__(
        self,
        api: ClaimedCollectionApi,
        *,
        job: Mapping[str, Any],
        artifacts: Sequence[ClaimedArtifact],
        heartbeat: Heartbeat | None = None,
    ) -> None:
        job_id = str(job.get("id") or "")
        if not job_id:
            raise ValueError("claimed retrieval requires a job id")
        self.api = api
        self.job = dict(job)
        self.job_id = job_id
        self.artifacts = tuple(sorted(artifacts))
        self._by_key = {current.key: current for current in self.artifacts}
        self.heartbeat = heartbeat
        self._closed = False
        self._cleanup_pending = False
        self._close_intent: bool | None = None
        self._close_callback: Callable[[ClaimedRetrieval], None] | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, _exc: object, _tb: object) -> None:
        self.close(success=exc_type is None)

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def cleanup_pending(self) -> bool:
        return self._cleanup_pending

    def replace_api(self, api: ClaimedCollectionApi) -> None:
        if self._closed:
            raise RuntimeError("claimed retrieval is already closed")
        self.api = api

    @contextmanager
    def stream(
        self,
        artifact: ClaimedArtifact,
        *,
        start: int = 0,
        end: int | None = None,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> Iterator[Iterator[bytes]]:
        current = self._require_artifact(artifact)
        if self.heartbeat is not None:
            self.heartbeat()
        with self.api.stream_retrieval_artifact(
            self.job_id,
            collection_id=current.root.collection_id,
            artifact_id=current.artifact_id,
            expected_bytes=current.bytes,
            expected_sha256=current.sha256,
            start=start,
            end=end,
            chunk_size=chunk_size,
        ) as chunks:
            yield chunks
        if self.heartbeat is not None:
            self.heartbeat()

    def read_bytes(self, artifact: ClaimedArtifact, *, maximum_bytes: int) -> bytes:
        current = self._require_artifact(artifact)
        if current.bytes > maximum_bytes:
            raise ValueError("claimed artifact exceeds the in-memory read limit")
        with self.stream(current) as chunks:
            return b"".join(chunks)

    def download(self, artifact: ClaimedArtifact, output: Path) -> int:
        current = self._require_artifact(artifact)
        if self.heartbeat is not None:
            self.heartbeat()
        accepted = self.api.download_retrieval_artifact(
            self.job_id,
            collection_id=current.root.collection_id,
            artifact_id=current.artifact_id,
            output=output,
            expected_bytes=current.bytes,
            expected_sha256=current.sha256,
        )
        if accepted != current.bytes:
            raise RuntimeError("claimed artifact download returned an inconsistent byte count")
        if self.heartbeat is not None:
            self.heartbeat()
        return accepted

    def renew(self, *, lease_seconds: int) -> dict[str, Any]:
        if self._closed:
            raise RuntimeError("claimed retrieval is already closed")
        self.job = self.api.renew_retrieval_job(
            self.job_id,
            lease_seconds=lease_seconds,
        )
        if str(self.job.get("state") or "") != "ready":
            raise RuntimeError("claimed retrieval renewal did not preserve readiness")
        return dict(self.job)

    def close(self, *, success: bool = True) -> None:
        if self._closed:
            return
        if self._close_intent is None:
            self._close_intent = success
        elif self._close_intent is not success:
            raise RuntimeError("claimed retrieval close intent cannot change during retry")
        state = str(self.job.get("state") or "")
        if state in _TERMINAL_RETRIEVAL_STATES:
            self._mark_closed()
            return
        try:
            result = (
                self.api.acknowledge_retrieval_job(self.job_id)
                if success
                else self.api.cancel_retrieval_job(self.job_id)
            )
        except BaseException:
            self._cleanup_pending = True
            raise
        expected = "completed" if success else "canceled"
        if str(result.get("state") or "") != expected:
            self._cleanup_pending = True
            raise RuntimeError(f"Riverhog retrieval close did not reach {expected}")
        self.job = result
        self._mark_closed()

    def retry_close(self) -> None:
        """Retry the exact acknowledgement or cancellation that previously failed."""

        if self._closed:
            return
        if self._close_intent is None:
            raise RuntimeError("claimed retrieval has no close operation to retry")
        self.close(success=self._close_intent)

    def _bind_close_callback(self, callback: Callable[[ClaimedRetrieval], None]) -> None:
        if self._close_callback is not None:
            raise RuntimeError("claimed retrieval already has an owner")
        self._close_callback = callback

    def _mark_closed(self) -> None:
        self._closed = True
        self._cleanup_pending = False
        if self._close_callback is not None:
            self._close_callback(self)

    def _require_artifact(self, artifact: ClaimedArtifact) -> ClaimedArtifact:
        if self._closed:
            raise RuntimeError("claimed retrieval is already closed")
        current = self._by_key.get(artifact.key)
        if current != artifact:
            raise ValueError("artifact is not part of this claimed retrieval")
        return current


def _retrieval_plan_artifacts(
    api: ClaimedCollectionApi,
    plan: Mapping[str, Any],
) -> tuple[Mapping[str, Any], ...]:
    plan_id = str(plan.get("id") or "")
    plan_etag = str(plan.get("etag") or "")
    artifact_count = _positive_int(plan.get("artifact_count"), "plan artifact count")
    rows: list[Mapping[str, Any]] = []
    start_ordinal = 0
    while True:
        page = api.list_retrieval_plan_artifacts(
            plan_id,
            plan_etag=plan_etag,
            start_ordinal=start_ordinal,
            page_size=100,
        )
        current = page.get("artifacts")
        if (
            page.get("plan_id") != plan_id
            or page.get("etag") != plan_etag
            or page.get("start_ordinal") != start_ordinal
            or not isinstance(current, list)
            or any(not isinstance(item, Mapping) for item in current)
        ):
            raise RuntimeError("Riverhog retrieval plan artifact page changed its authority")
        rows.extend(current)
        if len(rows) > artifact_count:
            raise RuntimeError("Riverhog retrieval plan exceeded its declared artifact count")
        complete = page.get("complete")
        if not isinstance(complete, bool):
            raise RuntimeError("Riverhog retrieval plan page omitted completion state")
        if complete:
            if page.get("next_ordinal") is not None or len(rows) != artifact_count:
                raise RuntimeError("Riverhog retrieval plan traversal ended inconsistently")
            return tuple(rows)
        next_ordinal = page.get("next_ordinal")
        expected_next = start_ordinal + len(current)
        if not current or isinstance(next_ordinal, bool) or next_ordinal != expected_next:
            raise RuntimeError("Riverhog retrieval plan did not advance exactly")
        start_ordinal = expected_next


def _verify_plan_artifacts(
    rows: Sequence[Mapping[str, Any]],
    selected: Sequence[ClaimedArtifact],
) -> None:
    expected = {current.key: (current.bytes, current.sha256) for current in selected}
    actual: dict[tuple[int, str], tuple[int, str]] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            raise RuntimeError("Riverhog retrieval plan artifact is invalid")
        key = (
            _wire_collection_id(row.get("collection_id"), "plan collection id"),
            ArtifactId(str(row.get("artifact_id") or "")),
        )
        if key in actual:
            raise RuntimeError("Riverhog retrieval plan repeats an artifact")
        actual[key] = (
            _nonnegative_int(row.get("bytes"), "plan artifact bytes"),
            str(row.get("sha256") or ""),
        )
    if actual != expected:
        raise RuntimeError("Riverhog retrieval plan differs from the claimed artifacts")


def _verify_job(
    job: Mapping[str, Any],
    *,
    job_id: str,
    plan_id: str,
    plan_etag: str,
) -> None:
    if str(job.get("id") or "") != job_id:
        raise RuntimeError("Riverhog retrieval job changed its identity")
    if str(job.get("plan_id") or "") != plan_id:
        raise RuntimeError("Riverhog retrieval job changed its plan authority")
    if str(job.get("plan_etag") or "") != plan_etag:
        raise RuntimeError("Riverhog retrieval job changed its plan identity")


def _positive_int(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise RuntimeError(f"{label} is invalid")
    return value


def _wire_collection_id(value: object, label: str) -> int:
    try:
        return TypeAdapter(CollectionId).validate_python(value)
    except ValueError as exc:
        raise RuntimeError(f"{label} is invalid") from exc


def _nonnegative_int(value: object, label: str) -> int:
    try:
        return TypeAdapter(NonnegativeDecimal).validate_python(value)
    except ValueError as exc:
        raise RuntimeError(f"{label} is invalid") from exc


__all__ = [
    "ClaimedCollectionApi",
    "ClaimedCollectionReader",
    "ClaimedRetrieval",
    "Heartbeat",
]
