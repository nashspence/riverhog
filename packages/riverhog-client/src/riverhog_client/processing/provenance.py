"""Claim-bound reads of exact canonical provenance, separate from payload retrieval."""

from __future__ import annotations

import hashlib
import os
import sqlite3
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol

from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT,
    HistoryJournalAnchor,
    MemberHistoryBinding,
    MemberHistoryHeads,
    MemberHistoryImport,
    MemberHistoryStore,
    SourceMemberHistoryBindingProof,
    provenance_structure_object_id,
)
from riverhog_canonical_json import canonical_json_bytes, parse_scalar
from riverhog_protocol import (
    ArtifactId,
    ArtifactMemberIdentityDocument,
    CollectionArtifactProvenanceBindingDocument,
)
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_provenance import (
    CanonicalCorpusValidator,
    HistoryFactProgram,
    JournalStore,
    JournalSummary,
    MemberHistoryClosure,
    external_reference,
    selected_delivery_occurrence,
    validate_journal_chunks,
)
from riverhog_provenance_contracts import ExternalReference, require_canonical_uuid_urn

from riverhog_client.history_preparation_stream import HistoryPreparationStream
from riverhog_client.processing.history_preparation import ClaimedHistoryPreparation
from riverhog_client.processing.models import ClaimedArtifact


class ClaimedProvenanceApi(Protocol):
    def require_collection_history_preparation(
        self, collection_id: int, *, archive_root_sha256: str, artifact_id: ArtifactId
    ) -> str: ...
    def stream_collection_history_preparation(
        self, collection_id: int, *, archive_root_sha256: str
    ) -> HistoryPreparationStream: ...
    def get_collection_provenance_structure(
        self, collection_id: int, object_id: str, *, archive_root_sha256: str
    ) -> bytes: ...
    def get_collection_artifact_history_binding_proof(
        self, collection_id: int, artifact_id: ArtifactId, *, archive_root_sha256: str
    ) -> SourceMemberHistoryBindingProof: ...
    def get_collection_artifact_provenance(
        self, collection_id: int, artifact_id: ArtifactId
    ) -> dict[str, Any]: ...

    def list_collection_provenance_journals(
        self,
        collection_id: int,
        *,
        page_size: int,
        after_journal_id: str | None,
        archive_root_sha256: str | None,
    ) -> dict[str, Any]: ...

    def stream_collection_provenance_journal(
        self,
        collection_id: int,
        journal_id: str,
        *,
        expected_bytes: int,
        expected_sha256: str,
        end: int | None,
    ) -> AbstractContextManager[Iterator[bytes]]: ...


@dataclass(frozen=True, slots=True)
class ProvenanceJournal:
    journal_id: str
    bytes: int
    sha256: str


class ClaimedProvenance:
    """One exact member binding and root-pinned, paged journal corpus."""

    def __init__(
        self,
        api: ClaimedProvenanceApi,
        *,
        artifact: ClaimedArtifact,
        verify_root: Callable[[], None],
        heartbeat: Callable[[], None],
        preparation: ClaimedHistoryPreparation | None = None,
        history_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_storage_open: Callable[[CanonicalCorpusValidator | MemberHistoryClosure], None]
        | None = None,
        history_verification_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_history_verification_storage_open: Callable[[MemberHistoryHeads], None] | None = None,
        provenance_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_provenance_storage_open: Callable[[JournalStore], None] | None = None,
    ) -> None:
        self.api = api
        self.artifact = artifact
        self.verify_root = verify_root
        self.heartbeat = heartbeat
        self.preparation = preparation
        self._history_connection_factory = history_connection_factory
        self._on_history_storage_open = on_history_storage_open
        self._history_verification_connection_factory = history_verification_connection_factory
        self._on_history_verification_storage_open = on_history_verification_storage_open
        self._provenance_connection_factory = provenance_connection_factory
        self._on_provenance_storage_open = on_provenance_storage_open
        self.verify_root()
        self.heartbeat()
        if preparation is None:
            value = api.get_collection_artifact_provenance(
                artifact.root.collection_id, artifact.artifact_id
            )
        else:
            proof, descriptor = preparation.member(artifact)
            value = {
                "collection_id": str(artifact.root.collection_id),
                "archive_root_sha256": artifact.root.archive_root_sha256,
                "artifact": {
                    "artifact_id": artifact.artifact_id,
                    "bytes": str(artifact.bytes),
                    "sha256": artifact.sha256,
                },
                "binding": {"artifact_id": artifact.artifact_id, **descriptor.primary.to_mapping()},
                "history_binding": proof.binding.to_mapping(),
                "member_history": descriptor.to_mapping(),
            }
        if (
            not isinstance(value, Mapping)
            or value.get("collection_id") != str(artifact.root.collection_id)
            or value.get("archive_root_sha256") != artifact.root.archive_root_sha256
        ):
            raise RuntimeError("provenance detail differs from the claimed collection root")
        member = ArtifactMemberIdentityDocument.model_validate(value.get("artifact"))
        if (
            member.artifact_id != artifact.artifact_id
            or int(member.bytes) != artifact.bytes
            or member.sha256 != artifact.sha256
        ):
            raise RuntimeError("provenance detail differs from the claimed artifact")
        binding = CollectionArtifactProvenanceBindingDocument.model_validate(value.get("binding"))
        if binding.artifact_id != artifact.artifact_id:
            raise RuntimeError("provenance binding names another artifact")
        self.binding = binding
        self.history_binding = MemberHistoryBinding.from_mapping(value.get("history_binding"))
        self.history = self.history_binding.verify_descriptor(
            canonical_json_bytes(value.get("member_history"))
        )
        if (
            (self.history.artifact_id, self.history.bytes, self.history.sha256)
            != (artifact.artifact_id, artifact.bytes, artifact.sha256)
            or self.history.primary.journal.to_mapping() != binding.journal.model_dump(mode="json")
            or self.history.primary.delivery_association_id != binding.delivery_association_id
        ):
            raise RuntimeError("member history differs from its exact primary/member binding")
        self.history_store = MemberHistoryStore(
            self._read_structure,
            connection_factory=history_verification_connection_factory,
            on_storage_open=on_history_verification_storage_open,
        )
        self.verify_root()

    def _read_structure(self, path: str) -> Iterator[bytes]:
        if self.preparation is not None:
            self.preparation.authorize(self.artifact)
            yield from self.preparation.read_structure(path)
            return
        self.heartbeat()
        self.verify_root()
        content = self.api.get_collection_provenance_structure(
            self.artifact.root.collection_id,
            provenance_structure_object_id(path),
            archive_root_sha256=self.artifact.root.archive_root_sha256,
        )
        self.verify_root()
        yield content

    def iter_bound_summaries(self) -> Iterator[JournalSummary]:
        """Read each independently selected bound snapshot, preserving local corrections."""

        for selected in self.history_store.roots(self.history_binding, extent=BOUND_HISTORY_EXTENT):
            yield self.summary_at_anchor(selected.journal)

    def source_binding_proof(self) -> SourceMemberHistoryBindingProof:
        if self.preparation is not None:
            return self.preparation.member(self.artifact)[0]
        self.heartbeat()
        self.verify_root()
        proof = self.api.get_collection_artifact_history_binding_proof(
            self.artifact.root.collection_id,
            self.artifact.artifact_id,
            archive_root_sha256=self.artifact.root.archive_root_sha256,
        )
        if proof.binding != self.history_binding:
            raise RuntimeError("source proof substitutes another member history")
        self.verify_root()
        return proof

    @contextmanager
    def history_import(
        self, *, extent: str
    ) -> Iterator[
        tuple[MemberHistoryImport, SourceMemberHistoryBindingProof, MemberHistoryClosure]
    ]:
        """Keep one validated selection open through its exact history transfer."""

        # Validation precedes accepting a transfer. Missing supplemental records
        # fail here, including when the caller chose the broader retained extent.
        with self.history_closure(extent=extent) as closure:
            proof = self.source_binding_proof()
            with closure.summary_at(self.history.primary.journal) as primary:
                state, _ = selected_delivery_occurrence(
                    primary,
                    binding={
                        "artifact_id": self.history.artifact_id,
                        **self.history.primary.to_mapping(),
                    },
                    artifact_id=self.history.artifact_id,
                    byte_count=self.history.bytes,
                    sha256=self.history.sha256,
                    member_role=COLLECTION_MEMBER_ROLE,
                )
                imported = MemberHistoryImport.from_mapping(
                    {
                        "source": {
                            "identity": proof.source_identity,
                            "collection_id": str(proof.collection_id),
                            "archive_root_sha256": self.artifact.root.archive_root_sha256,
                            "artifact_set_identity": self.artifact.root.artifact_set_identity,
                            "artifact_id": str(self.artifact.artifact_id),
                        },
                        "history_sha256": self.history_binding.history_sha256,
                        "source_binding_proof_sha256": proof.identity,
                        "extent": extent,
                        "input_state": external_reference(primary, state["id"]),
                    }
                )
            yield imported, proof, closure

    def _read_journal(self, journal_id: str, end: int | None) -> Iterator[bytes]:
        selected = next((row for row in self.iter_journals() if row.journal_id == journal_id), None)
        if selected is None:
            raise ValueError("required history journal is outside the selected archive")
        with self.stream_journal(selected, end=end) as chunks:
            yield from chunks

    def journal_prefix(self, journal_id: str, byte_count: int) -> Iterator[bytes]:
        """Read an exact selected dependency from the claim-pinned archive."""
        if self.preparation is not None:
            self.preparation.authorize(self.artifact)
            yield from self.preparation.journal_prefix(journal_id, byte_count)
            return
        yield from self._read_journal(journal_id, byte_count)

    def prepared_history_import(
        self, *, extent: str
    ) -> tuple[MemberHistoryImport, SourceMemberHistoryBindingProof, HistoryFactProgram]:
        """Admit one exact import through the reader's shared immutable preparation."""
        if self.preparation is None:
            raise RuntimeError("shared history transfer requires its original claimed reader owner")
        return self.preparation.admit(self.artifact, extent)

    def journal_range(self, journal_id: str, *, start: int, end: int) -> Iterator[bytes]:
        if self.preparation is None:
            raise RuntimeError("incremental history transfer requires its original source owner")
        self.preparation.authorize(self.artifact)
        yield from self.preparation.journal_range(journal_id, start=start, end=end)

    @contextmanager
    def history_closure(self, *, extent: str) -> Iterator[MemberHistoryClosure]:
        """Retain exact history without borrowing other collections' live authority."""

        with TemporaryDirectory(prefix="riverhog-claimed-history-") as scratch:
            directory = Path(scratch)

            def read_object(path: str) -> Iterator[bytes]:
                # Repeated structural walks reuse authenticated immutable bytes
                # only inside this selection. Claim/root fences still surround
                # every replay, and a later selection performs fresh API reads.
                self.heartbeat()
                self.verify_root()
                target = directory / hashlib.sha256(path.encode()).hexdigest()
                if not target.exists():
                    pending = target.with_suffix(".pending")
                    try:
                        with os.fdopen(
                            os.open(pending, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
                        ) as output:
                            for chunk in self._read_structure(path):
                                output.write(chunk)
                        pending.replace(target)
                    finally:
                        pending.unlink(missing_ok=True)
                with target.open("rb") as source:
                    while chunk := source.read(128 * 1024):
                        self.heartbeat()
                        yield chunk
                self.verify_root()

            with MemberHistoryClosure(
                MemberHistoryStore(
                    read_object,
                    connection_factory=self._history_verification_connection_factory,
                    on_storage_open=self._on_history_verification_storage_open,
                ),
                self._read_journal,
                member_role=COLLECTION_MEMBER_ROLE,
                connection_factory=self._history_connection_factory,
                on_storage_open=self._on_history_storage_open,
                journal_connection_factory=self._provenance_connection_factory,
                on_journal_storage_open=self._on_provenance_storage_open,
            ) as closure:
                closure.resolve(self.history_binding, extent=extent)
                self.verify_root()
                yield closure
                self.verify_root()

    def iter_journals(self) -> Iterator[ProvenanceJournal]:
        after: str | None = None
        while True:
            self.heartbeat()
            self.verify_root()
            page = self.api.list_collection_provenance_journals(
                self.artifact.root.collection_id,
                page_size=200,
                after_journal_id=after,
                archive_root_sha256=(
                    self.artifact.root.archive_root_sha256 if after is not None else None
                ),
            )
            if (
                not isinstance(page, Mapping)
                or page.get("collection_id") != str(self.artifact.root.collection_id)
                or page.get("archive_root_sha256") != self.artifact.root.archive_root_sha256
            ):
                raise RuntimeError("provenance journal page differs from the claimed root")
            rows = page.get("journals")
            if not isinstance(rows, list) or len(rows) > 200:
                raise RuntimeError("provenance journal page has invalid extent")
            for row in rows:
                if not isinstance(row, Mapping):
                    raise RuntimeError("provenance journal summary is invalid")
                raw_id = row.get("journal_id")
                if not isinstance(raw_id, str):
                    raise RuntimeError("provenance journal identity is invalid")
                journal_id = require_canonical_uuid_urn(raw_id)
                size = parse_scalar("nonnegative", row.get("bytes"))
                sha256 = row.get("sha256")
                if (
                    size < 1
                    or not isinstance(sha256, str)
                    or len(sha256) != 64
                    or any(character not in "0123456789abcdef" for character in sha256)
                    or (after is not None and journal_id <= after)
                ):
                    raise RuntimeError("provenance journal summary is not canonical")
                after = journal_id
                yield ProvenanceJournal(journal_id, size, sha256)
            next_id = page.get("next_journal_id")
            if next_id is None:
                self.verify_root()
                return
            if not rows or next_id != after:
                raise RuntimeError("provenance journal continuation is invalid")

    @contextmanager
    def stream_journal(
        self, journal: ProvenanceJournal, *, end: int | None = None
    ) -> Iterator[Iterator[bytes]]:
        self.heartbeat()
        self.verify_root()
        with self.api.stream_collection_provenance_journal(
            self.artifact.root.collection_id,
            journal.journal_id,
            expected_bytes=journal.bytes,
            expected_sha256=journal.sha256,
            end=end,
        ) as chunks:

            def guarded() -> Iterator[bytes]:
                for chunk in chunks:
                    self.heartbeat()
                    yield chunk

            yield guarded()
        self.verify_root()

    def bound_summary(self) -> JournalSummary:
        """Validate the exact primary prefix selected by this member binding."""

        return self.summary_at_anchor(self.history.primary.journal)

    def summary_at_anchor(self, anchor: HistoryJournalAnchor) -> JournalSummary:
        journal = next(
            (item for item in self.iter_journals() if item.journal_id == anchor.journal_id),
            None,
        )
        if journal is None or anchor.prefix_bytes > journal.bytes:
            raise RuntimeError("selected provenance journal is absent or shorter than its anchor")
        with ExitStack() as owned:
            with self.stream_journal(journal, end=int(anchor.prefix_bytes)) as chunks:
                summary = owned.enter_context(
                    validate_journal_chunks(
                        chunks,
                        expected_anchor=anchor.to_mapping(),
                        require_exact_tail=True,
                        require_profiles=False,
                        connection_factory=self._provenance_connection_factory,
                        on_storage_open=self._on_provenance_storage_open,
                    )
                )
            owned.pop_all()
            return summary

    def resolve_external_reference(self, reference: Mapping[str, Any]) -> dict[str, Any]:
        """Verify an exact foreign assertion in this collection's frozen corpus."""

        selected = ExternalReference.model_validate(reference)
        journal = next(
            (item for item in self.iter_journals() if item.journal_id == selected.journal_id),
            None,
        )
        if journal is None:
            raise ValueError("referenced canonical journal is absent from the selected root")
        with ExitStack() as owned:
            with self.stream_journal(journal) as chunks:
                summary = owned.enter_context(
                    validate_journal_chunks(
                        chunks,
                        require_profiles=False,
                        connection_factory=self._provenance_connection_factory,
                        on_storage_open=self._on_provenance_storage_open,
                    )
                )
            if summary.journal_id != selected.journal_id:
                raise ValueError("referenced canonical journal identity differs")
            expected_entry = selected.entry.model_dump(mode="json")
            frame = next(
                (item for item in summary.frames if item.reference == expected_entry), None
            )
            if frame is None:
                raise ValueError("referenced canonical entry anchor is absent")
            for rows in frame.document["body"].get("assertions", {}).values():
                for row in rows:
                    if row["assertion_id"] != selected.assertion_id:
                        continue
                    if row["id"] != selected.object_id or row["type"] != selected.object_type:
                        raise ValueError("referenced canonical assertion differs")
                    return {
                        "journal_id": selected.journal_id,
                        "entry": expected_entry,
                        "assertion_id": selected.assertion_id,
                        "object_id": selected.object_id,
                        "object_type": selected.object_type,
                    }
            raise ValueError("referenced canonical assertion is absent")


__all__ = ["ClaimedProvenance", "ClaimedProvenanceApi", "ProvenanceJournal"]
