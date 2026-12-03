"""Retain one bounded ready cohort through physical and logical receiving."""

from __future__ import annotations

import threading

from riverhog_archive_contracts.provenance_packing import (
    PROVENANCE_PACK_BYTES_MAX,
    PROVENANCE_PACK_OBJECTS_MAX,
)
from riverhog_protocol.errors import Conflict
from sqlalchemy import select
from sqlalchemy.orm import Session

from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import SessionFactory, session_scope
from riverhog_core.catalog_models import (
    CollectionUploadProvenanceStructureRecord as StructureRecord,
)
from riverhog_core.catalog_models import CollectionUploadRecord
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services.archive_finalizer_reports import ArchiveFinalizerReports
from riverhog_core.services.archive_finalizer_terminal import (
    ArchiveFinalizerTerminal,
    TerminalDrainStatus,
)
from riverhog_core.services.archive_provenance_journal_checkpoint import (
    ArchiveProvenanceJournalSource as Journal,
)
from riverhog_core.services.archive_provenance_journal_checkpoint import ProvenanceJournalRange
from riverhog_core.services.archive_provenance_pack_checkpoint import (
    ArchiveProvenancePackSource as Pack,
)
from riverhog_core.services.archive_provenance_pack_checkpoint import LogicalSource
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource as Structure,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission, Guard, _writer
from riverhog_core.services.immutable_archive_writes import ImmutableArchiveWrites

ProvenancePackSelection = str | ProvenanceJournalRange


class ArchiveProvenancePackWriter:
    """The caller selects already-ready dependencies and receives its own progress.

    Original invocation, crypto inputs and journal associations survive an
    uncertain acknowledgement. Resuming them never consults fresh selections,
    configuration, provider bindings or forward permissions. Terminal drainage
    receives that same original actor, not a replacement execution.
    """

    def __init__(
        self,
        factory: SessionFactory,
        *,
        collection_id: int,
        config: RuntimeConfig,
        archive_stores: ArchiveStoreRegistry,
        forward_guard: Guard,
    ) -> None:
        self._factory = factory
        self._collection_id = collection_id
        self._config = config
        self._archive_stores = archive_stores
        self._forward_guard = forward_guard
        self._lock = threading.Lock()
        self._terminal = ArchiveFinalizerTerminal(factory, collection_id)
        self._reports = ArchiveFinalizerReports(factory, collection_id)
        self._source: Pack | LogicalSource | None = None
        self._associations: tuple[tuple[Journal, ProvenanceJournalRange], ...] = ()
        self._actor: ImmutableArchiveWrites | None = None
        self._passphrase: str | None = None
        self._scrypt_log_n: int | None = None

    @property
    def has_pending(self) -> bool:
        return self._source is not None or bool(self._associations) or self._reports.has_pending

    def drain_terminal(self, operation_id: str) -> TerminalDrainStatus:
        if not self._lock.acquire(blocking=False):
            return "busy"
        try:
            original = self._reports if self._reports.has_pending else self._actor
            return self._terminal.drain_original(operation_id, original)
        finally:
            self._lock.release()

    def advance(self, *, selected: tuple[ProvenancePackSelection, ...] | None = None) -> bool:
        """Publish a fitting ready subset; a true result is progress, not completion."""
        with self._lock:
            self._terminal.require_forward()
            if self._source is not None or self._associations:
                return self._publish_current()
            if self._reports.advance():
                return True
            if selected is not None and (
                type(selected) is not tuple or len(selected) > PROVENANCE_PACK_OBJECTS_MAX
            ):
                raise ValueError("provenance ready cohort must be a bounded tuple")
            with session_scope(self._factory) as session:
                grants = self._config.archive_write
                forward_guard = self._forward_guard
                if selected is None:
                    _writer(session)
                    forward_guard(session)
                    upload = session.scalar(
                        select(CollectionUploadRecord)
                        .where(CollectionUploadRecord.collection_id == self._collection_id)
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                    if upload is None or not upload.provenance_closure_validated:
                        return False
                    ArchiveWriteAdmission.require_no_unresolved_calls(session, self._collection_id)
                    selected = tuple(
                        session.scalars(
                            select(StructureRecord.object_id)
                            .where(
                                StructureRecord.collection_id == self._collection_id,
                                StructureRecord.receipt_json.is_(None),
                            )
                            .order_by(StructureRecord.object_id)
                            .limit(PROVENANCE_PACK_OBJECTS_MAX)
                        )
                    )
                    original_guard = forward_guard
                    collection_id = self._collection_id

                    def final_structure_guard(current: Session) -> None:
                        original_guard(current)
                        closure = current.scalar(
                            select(CollectionUploadRecord.provenance_closure_validated)
                            .where(CollectionUploadRecord.collection_id == collection_id)
                            .with_for_update()
                        )
                        if not closure:
                            raise Conflict("provenance structure closure is no longer validated")

                    forward_guard = final_structure_guard
                # Reserve separate eighths for logical plaintext, original
                # contexts and directory entries. Base64 ciphertext preparation
                # and its fixed control fields retain the remaining headroom.
                # These are packing choices, not limits on accepted resources:
                # a large first item keeps its existing standalone publication.
                budget = grants.metadata_preparation_bytes // 8
                count_limit = min(PROVENANCE_PACK_OBJECTS_MAX, budget // 2048)
                byte_limit = min(PROVENANCE_PACK_BYTES_MAX, budget)
                packable = grants.metadata_preparation_bytes >= 128 * 1024
                sources: dict[str, LogicalSource] = {}
                associations: list[tuple[Journal, ProvenanceJournalRange]] = []
                plaintext_bytes = source_bytes = 0
                source: LogicalSource | None
                for item in selected:
                    if isinstance(item, str):
                        source = Structure.select_current(
                            session,
                            self._collection_id,
                            forward_guard=forward_guard,
                            grants=grants,
                            selected_object_id=item,
                        )
                        if source is None:
                            continue
                    elif isinstance(item, ProvenanceJournalRange):
                        source = Journal.stage(
                            session,
                            self._collection_id,
                            journal_id=item.journal_id,
                            offset=item.offset,
                            size=item.size,
                            grants=grants,
                            forward_guard=forward_guard,
                            expected_range=item,
                        )
                        if source.received_association(session, item) is not None:
                            continue
                        if source.received(session) is not None:
                            # No new physical write is needed. Receive this
                            # exact association before selecting more work.
                            if not sources:
                                associations.append((source, item))
                            break
                    else:
                        raise ValueError("provenance ready cohort has an unsupported reference")
                    assert source is not None
                    path = source.publication.relative_path
                    existing = sources.get(path)
                    if existing is None:
                        size = len(source.publication.plaintext)
                        reserved = source.reserved_source_bytes
                        fits = (
                            packable
                            and len(sources) < count_limit
                            and plaintext_bytes + size <= byte_limit
                            and source_bytes + reserved <= budget
                        )
                        if sources and not fits:
                            break
                        sources[path] = source
                        plaintext_bytes += size
                        source_bytes += reserved
                        if not fits:
                            # No extra encryption is performed to discover
                            # capacity or to fall back to the original layout.
                            packable = False
                    elif existing != source:
                        raise Conflict("provenance ready cohort has conflicting logical sources")
                    else:
                        source = existing
                    if isinstance(source, Journal):
                        assert isinstance(item, ProvenanceJournalRange)
                        associations.append((source, item))
                    if not packable:
                        break
                if not sources and not associations:
                    return False
                originals = tuple(sources.values())
                physical: Pack | LogicalSource | None = (
                    Pack.capture(session, originals, grants=grants)
                    if len(originals) > 1
                    else originals[0]
                    if originals
                    else None
                )
                upload = session.get(CollectionUploadRecord, self._collection_id)
                assert upload is not None
                name, incarnation = upload.archive_store, upload.archive_incarnation_id
                passphrase_id = upload.passphrase_id
            if physical is None:
                self._associations = tuple(associations)
                return self._publish_current()
            ports = self._archive_stores.require_incarnation(
                name, incarnation
            ).require_immutable_writes()
            epoch = ArchiveWriteAdmission(self._factory).bind_epoch(
                self._collection_id, guard=physical.guard
            )
            passphrase = self._config.archive_passphrase_for(passphrase_id)
            actor = ImmutableArchiveWrites(
                self._factory,
                source=physical,
                epoch=epoch,
                grants=physical.write_grants(grants),
                executor=ports,
                observer=ports,
            )
            # Install all original ownership before encryption, preparation,
            # observation or provider execution can start.
            self._source, self._associations, self._actor = physical, tuple(associations), actor
            self._passphrase = passphrase
            self._scrypt_log_n = self._config.archive_scrypt_work_factor
            return self._publish_current()

    def _publish_current(self) -> bool:
        if self._actor is not None:
            assert self._source is not None
            received = self._actor.resume_original()
            if received is not None:
                self._source.publication.sealed_receipt(received)
            else:
                assert self._passphrase is not None and self._scrypt_log_n is not None
                ArchiveProvenancePublisher(
                    object_store=self._actor,
                    passphrase=self._passphrase,
                    scrypt_log_n=self._scrypt_log_n,
                ).publish_object(self._source.publication)
        if self._associations:
            with session_scope(self._factory) as session:
                for source, selected in self._associations:
                    source.receive_association(session, selected)
        self._source = None
        self._associations = ()
        self._actor = None
        self._passphrase = None
        self._scrypt_log_n = None
        return True
