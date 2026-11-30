"""Target-facing collection transform execution context."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, Self

from riverhog_archive_contracts import MemberHistoryBuilder, MemberHistoryHeads
from riverhog_protocol.collection_workflows import (
    ArtifactDispositionSetIdentity,
    CollectionRootIdentity,
)
from riverhog_protocol.workspace_protection import DeclaredWorkspaceProtection
from riverhog_provenance import CanonicalCorpusValidator, JournalStore, MemberHistoryClosure
from time_formats import utc_timestamp_now

from riverhog_client import ApiClient, PrimaryStore
from riverhog_client.completion_records import CompletionRecords
from riverhog_client.initial_tags import PreparedInitialCollectionTags
from riverhog_client.processing.capability import CapabilityApiClient
from riverhog_client.processing.models import (
    ClaimedArtifact,
    DerivedCollectionReceipt,
    DerivedCollectionSpec,
)
from riverhog_client.processing.reader import ClaimedCollectionReader, ClaimedRetrieval
from riverhog_client.processing.workspace import ProcessingWorkspace
from riverhog_client.processing.writer import (
    DerivedCollectionWriter,
    IncrementalDerivedCollectionWriter,
)
from riverhog_client.producer import (
    ProducerArtifactCustody,
    ProducerArtifactIdentity,
    ProducerInput,
)

CancellationCheck = Callable[[], None]


class ClaimedCollectionRuntime:
    """Capability-scoped read custody over exact immutable Riverhog inputs."""

    def __init__(
        self,
        api: Any,
        *,
        inputs: Sequence[CollectionRootIdentity],
        claim_id: str,
        fence: int,
        work_id: str,
        execution_id: str,
        cancellation_check: CancellationCheck | None = None,
        input_retrieval_policy: Literal["available-only", "allow"] = "available-only",
        owned_api: bool = False,
        history_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_storage_open: Callable[[CanonicalCorpusValidator | MemberHistoryClosure], None]
        | None = None,
        history_verification_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_verification_storage_open: Callable[[MemberHistoryHeads], None] | None = None,
        provenance_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_provenance_storage_open: Callable[[JournalStore], None] | None = None,
    ) -> None:
        self.api = (
            api
            if isinstance(api, CapabilityApiClient)
            else CapabilityApiClient(api, owns_client=owned_api)
        )
        self.work_id = work_id
        self.execution_id = execution_id
        self.claim_id = claim_id
        self.fence = fence
        self.cancellation_check = cancellation_check
        if input_retrieval_policy not in {"available-only", "allow"}:
            raise ValueError("claimed collection input retrieval policy is invalid")
        self.input_retrieval_policy = input_retrieval_policy
        self._closed = False
        self.reader = ClaimedCollectionReader(
            self.api,
            inputs=inputs,
            work_id=work_id,
            claim_id=claim_id,
            fence=fence,
            heartbeat=self.heartbeat,
            history_connection_factory=history_connection_factory,
            on_history_storage_open=on_history_storage_open,
            history_verification_connection_factory=history_verification_connection_factory,
            on_history_verification_storage_open=on_history_verification_storage_open,
            provenance_connection_factory=provenance_connection_factory,
            on_provenance_storage_open=on_provenance_storage_open,
        )

    @classmethod
    def from_capability(
        cls,
        *,
        base_url: str,
        capability_token: str,
        inputs: Sequence[CollectionRootIdentity],
        claim_id: str,
        fence: int,
        work_id: str,
        execution_id: str,
        allow_insecure_http: bool = False,
        **kwargs: Any,
    ) -> ClaimedCollectionRuntime:
        api = ApiClient(
            base_url=base_url,
            token=_capability_token(capability_token),
            allow_insecure_http=allow_insecure_http,
        )
        return cls(
            api,
            inputs=inputs,
            claim_id=claim_id,
            fence=fence,
            work_id=work_id,
            execution_id=execution_id,
            owned_api=True,
            **kwargs,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()

    def close(self) -> None:
        if self._closed:
            return
        try:
            self.reader.close()
        except Exception as exc:
            raise RuntimeError("failed to cancel active claimed collection retrieval jobs") from exc
        self._closed = True
        self.api.close()

    def heartbeat(self) -> None:
        if self._closed:
            raise RuntimeError("claimed collection runtime is closed")
        if self.cancellation_check is not None:
            self.cancellation_check()

    def refresh_capability(self, capability_token: str) -> None:
        """Replace an expiring token without changing claim/fence identity."""

        current = self.api.current
        replacement = ApiClient(
            base_url=current.base_url,
            token=_capability_token(capability_token),
            allow_insecure_http=current.allow_insecure_http,
        )
        replacement.host_header = current.host_header
        replacement.http2 = current.http2
        replacement.timeout_seconds = current.timeout_seconds
        replacement.upload_timeout_seconds = current.upload_timeout_seconds
        self.api.replace(replacement, owns_client=True)

    def iter_inventory(self):  # type: ignore[no-untyped-def]
        self.heartbeat()
        return self.reader.iter_inventory()

    def prepare_inputs(
        self,
        artifacts: Sequence[ClaimedArtifact] | None = None,
        **kwargs: Any,
    ) -> ClaimedRetrieval:
        self.heartbeat()
        kwargs.setdefault("restore_policy", self.input_retrieval_policy)
        return self.reader.prepare(artifacts, **kwargs)

    def open_workspace(
        self,
        root: Path,
        *,
        declared_protection: DeclaredWorkspaceProtection,
    ) -> ProcessingWorkspace:
        self.heartbeat()
        return ProcessingWorkspace.open(
            root,
            execution_id=self.execution_id,
            declared_protection=declared_protection,
        )


class CollectionTransformRuntime:
    """One capability-scoped target execution over immutable Riverhog inputs."""

    def __init__(
        self,
        api: Any,
        *,
        primary_store: PrimaryStore,
        member_inventory: Callable[[], Iterable[ProducerArtifactIdentity]],
        provenance_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_provenance_storage_open: Callable[[JournalStore], None] | None = None,
        initial_tags_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_initial_tags_storage_open: Callable[[PreparedInitialCollectionTags], None] | None = None,
        completion_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_completion_storage_open: Callable[[CompletionRecords], None] | None = None,
        history_selection_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_selection_storage_open: Callable[[MemberHistoryBuilder], None] | None = None,
        spec: DerivedCollectionSpec,
        claim_id: str,
        fence: int,
        work_id: str,
        execution_id: str,
        controller_evidence: Mapping[str, object],
        producer_app: str,
        producer_version: str = "development",
        cancellation_check: CancellationCheck | None = None,
        input_retrieval_policy: Literal["available-only", "allow"] = "available-only",
        owned_api: bool = False,
        history_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_storage_open: Callable[[CanonicalCorpusValidator | MemberHistoryClosure], None]
        | None = None,
        history_verification_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_verification_storage_open: Callable[[MemberHistoryHeads], None] | None = None,
    ) -> None:
        self.api = (
            api
            if isinstance(api, CapabilityApiClient)
            else CapabilityApiClient(api, owns_client=owned_api)
        )
        self.primary_store = primary_store
        self.member_inventory = member_inventory
        self._provenance_connection_factory = provenance_connection_factory
        self._on_provenance_storage_open = on_provenance_storage_open
        self._initial_tags_connection_factory = initial_tags_connection_factory
        self._on_initial_tags_storage_open = on_initial_tags_storage_open
        self._completion_connection_factory = completion_connection_factory
        self._on_completion_storage_open = on_completion_storage_open
        self._history_selection_connection_factory = history_selection_connection_factory
        self._on_history_selection_storage_open = on_history_selection_storage_open
        self._history_verification_connection_factory = history_verification_connection_factory
        self._on_history_verification_storage_open = on_history_verification_storage_open
        self.spec = spec
        self.work_id = work_id
        self.execution_id = execution_id
        self.producer_app = producer_app
        self.producer_version = producer_version
        self.started_at = utc_timestamp_now()
        self.controller_evidence = dict(controller_evidence)
        if not self.controller_evidence:
            raise ValueError("collection transform runtime requires controller evidence")
        self.claim_id = claim_id
        self.fence = fence
        self.cancellation_check = cancellation_check
        if input_retrieval_policy not in {"available-only", "allow"}:
            raise ValueError("transform input retrieval policy is invalid")
        self.input_retrieval_policy = input_retrieval_policy
        self._closed = False
        self._published_receipt: DerivedCollectionReceipt | None = None
        self._incremental_writer: IncrementalDerivedCollectionWriter | None = None
        self.reader = ClaimedCollectionReader(
            self.api,
            inputs=spec.inputs,
            work_id=work_id,
            claim_id=claim_id,
            fence=fence,
            heartbeat=self.heartbeat,
            history_connection_factory=history_connection_factory,
            on_history_storage_open=on_history_storage_open,
            history_verification_connection_factory=history_verification_connection_factory,
            on_history_verification_storage_open=on_history_verification_storage_open,
            provenance_connection_factory=provenance_connection_factory,
            on_provenance_storage_open=on_provenance_storage_open,
        )
        self.writer = DerivedCollectionWriter(
            self.api,
            primary_store=primary_store,
            member_inventory=member_inventory,
            provenance_connection_factory=provenance_connection_factory,
            on_provenance_storage_open=on_provenance_storage_open,
            initial_tags_connection_factory=initial_tags_connection_factory,
            on_initial_tags_storage_open=on_initial_tags_storage_open,
            completion_connection_factory=completion_connection_factory,
            on_completion_storage_open=on_completion_storage_open,
            history_selection_connection_factory=history_selection_connection_factory,
            on_history_selection_storage_open=on_history_selection_storage_open,
            history_verification_connection_factory=history_verification_connection_factory,
            on_history_verification_storage_open=on_history_verification_storage_open,
            spec=spec,
            work_id=work_id,
            claim_id=claim_id,
            fence=fence,
            execution_id=execution_id,
            controller_evidence=self.controller_evidence,
            producer_app=producer_app,
            producer_version=producer_version,
        )

    @classmethod
    def from_capability(
        cls,
        *,
        base_url: str,
        capability_token: str,
        primary_store: PrimaryStore,
        member_inventory: Callable[[], Iterable[ProducerArtifactIdentity]],
        spec: DerivedCollectionSpec,
        claim_id: str,
        fence: int,
        work_id: str,
        execution_id: str,
        controller_evidence: Mapping[str, object],
        allow_insecure_http: bool = False,
        **kwargs: Any,
    ) -> CollectionTransformRuntime:
        api = ApiClient(
            base_url=base_url,
            token=_capability_token(capability_token),
            allow_insecure_http=allow_insecure_http,
        )
        return cls(
            api,
            primary_store=primary_store,
            member_inventory=member_inventory,
            spec=spec,
            claim_id=claim_id,
            fence=fence,
            work_id=work_id,
            execution_id=execution_id,
            controller_evidence=controller_evidence,
            owned_api=True,
            **kwargs,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()

    def close(self) -> None:
        if self._closed:
            return
        if self._incremental_writer is not None:
            self._incremental_writer.stop()
        try:
            self.reader.close()
        except Exception as exc:
            raise RuntimeError("failed to cancel active transform retrieval jobs") from exc
        self._closed = True
        self.api.close()

    def heartbeat(self) -> None:
        if self._closed:
            raise RuntimeError("collection transform runtime is closed")
        if self.cancellation_check is not None:
            self.cancellation_check()
        if self._incremental_writer is not None:
            self._incremental_writer.heartbeat()

    def refresh_capability(self, capability_token: str) -> None:
        """Replace an expiring token without changing claim/fence identity."""

        current = self.api.current
        replacement = ApiClient(
            base_url=current.base_url,
            token=_capability_token(capability_token),
            allow_insecure_http=current.allow_insecure_http,
        )
        replacement.host_header = current.host_header
        replacement.http2 = current.http2
        replacement.timeout_seconds = current.timeout_seconds
        replacement.upload_timeout_seconds = current.upload_timeout_seconds
        self.api.replace(replacement, owns_client=True)

    def iter_inventory(self):  # type: ignore[no-untyped-def]
        self.heartbeat()
        return self.reader.iter_inventory()

    def prepare_inputs(
        self,
        artifacts: Sequence[ClaimedArtifact] | None = None,
        **kwargs: Any,
    ) -> ClaimedRetrieval:
        self.heartbeat()
        kwargs.setdefault("restore_policy", self.input_retrieval_policy)
        return self.reader.prepare(artifacts, **kwargs)

    def open_workspace(
        self,
        root: Path,
        *,
        declared_protection: DeclaredWorkspaceProtection,
    ) -> ProcessingWorkspace:
        self.heartbeat()
        return ProcessingWorkspace.open(
            root,
            execution_id=self.execution_id,
            declared_protection=declared_protection,
        )

    def publish(
        self,
        outputs: Sequence[ProducerInput],
        *,
        execution_envelope_sha256: str,
        execution_sha256: str,
        disposition_set: ArtifactDispositionSetIdentity,
        source_context: Mapping[str, object] | None = None,
        **kwargs: Any,
    ) -> DerivedCollectionReceipt:
        self.heartbeat()
        receipt = self.writer.publish(
            outputs,
            execution_envelope_sha256=execution_envelope_sha256,
            execution_sha256=execution_sha256,
            disposition_set=disposition_set,
            source_context=source_context,
            **kwargs,
        )
        self._published_receipt = receipt
        return receipt

    def open_incremental_publication(
        self,
        *,
        execution_envelope_sha256: str,
        source_context: Mapping[str, object] | None = None,
    ) -> IncrementalDerivedCollectionWriter:
        """Open the one claim-bound incremental output construction session."""

        if self._published_receipt is not None:
            raise RuntimeError("transform output collection is already finalized")
        if self._incremental_writer is not None:
            return self._incremental_writer
        writer = IncrementalDerivedCollectionWriter(
            self.api,
            primary_store=self.primary_store,
            member_inventory=self.member_inventory,
            provenance_connection_factory=self._provenance_connection_factory,
            on_provenance_storage_open=self._on_provenance_storage_open,
            initial_tags_connection_factory=self._initial_tags_connection_factory,
            on_initial_tags_storage_open=self._on_initial_tags_storage_open,
            completion_connection_factory=self._completion_connection_factory,
            on_completion_storage_open=self._on_completion_storage_open,
            history_selection_connection_factory=self._history_selection_connection_factory,
            on_history_selection_storage_open=self._on_history_selection_storage_open,
            history_verification_connection_factory=self._history_verification_connection_factory,
            on_history_verification_storage_open=self._on_history_verification_storage_open,
            spec=self.spec,
            work_id=self.work_id,
            claim_id=self.claim_id,
            fence=self.fence,
            execution_id=self.execution_id,
            controller_evidence=self.controller_evidence,
            producer_app=self.producer_app,
            producer_version=self.producer_version,
            execution_envelope_sha256=execution_envelope_sha256,
            source_context=source_context,
        )
        self._incremental_writer = writer
        return writer

    def append_incremental_output(
        self,
        writer: IncrementalDerivedCollectionWriter,
        source: ProducerInput,
        *,
        identity: ProducerArtifactIdentity,
        output_id: str,
        inputs: Iterable[ClaimedArtifact],
        history_extent: str,
    ) -> tuple[ProducerArtifactCustody, ...]:
        if writer is not self._incremental_writer:
            raise ValueError("incremental writer does not belong to this transform runtime")
        return writer.append(
            source,
            identity=identity,
            output_id=output_id,
            source_histories=(self.reader.provenance(value) for value in inputs),
            history_extent=history_extent,
        )

    def finish_incremental_publication(
        self,
        writer: IncrementalDerivedCollectionWriter,
        *,
        execution_sha256: str,
        disposition_set: ArtifactDispositionSetIdentity,
        **kwargs: Any,
    ) -> DerivedCollectionReceipt:
        if writer is not self._incremental_writer:
            raise ValueError("incremental writer does not belong to this transform runtime")
        receipt = writer.finish(
            execution_sha256=execution_sha256,
            disposition_set=disposition_set,
            **kwargs,
        )
        self._published_receipt = receipt
        return receipt


def _capability_token(value: str) -> str:
    token = value.strip()
    if not token:
        raise ValueError("processing capability token must be nonempty")
    return token


__all__ = ["CancellationCheck", "ClaimedCollectionRuntime", "CollectionTransformRuntime"]
