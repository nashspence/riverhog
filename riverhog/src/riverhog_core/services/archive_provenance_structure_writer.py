"""Retain original staged structural publications across bounded scheduling steps."""

from __future__ import annotations

import threading

from riverhog_protocol.errors import Conflict

from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import SessionFactory, session_scope
from riverhog_core.catalog_models import CollectionUploadRecord
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services.archive_construction_retention import ArchiveConstructionRetention
from riverhog_core.services.archive_finalizer_reports import ArchiveFinalizerReports
from riverhog_core.services.archive_finalizer_terminal import (
    ArchiveFinalizerTerminal,
    TerminalDrainStatus,
)
from riverhog_core.services.archive_provenance_encoding import OriginalProvenanceEncoding
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission, Guard
from riverhog_core.services.immutable_archive_writes import ImmutableArchiveWrites
from riverhog_core.services.physical_execution import PhysicalExecutionOwner
from riverhog_core.throughput import ArchiveTransferResources


class ArchiveProvenanceStructureWriter:
    """One construction's retained structure actor, not global quiescence."""

    def __init__(
        self,
        factory: SessionFactory,
        *,
        collection_id: int,
        config: RuntimeConfig,
        archive_stores: ArchiveStoreRegistry,
        forward_guard: Guard,
        execution: PhysicalExecutionOwner | None = None,
        retention: ArchiveConstructionRetention | None = None,
        resources: ArchiveTransferResources | None = None,
    ) -> None:
        capabilities = (execution, retention, resources)
        if any(value is not None for value in capabilities) and any(
            value is None for value in capabilities
        ):
            raise ValueError("structural encoding requires the shared execution resources together")
        self._execution = execution
        self._retention = retention
        self._resources = resources
        tuning = config.archive_execution
        self._pair_allowed = (
            execution is not None
            and resources is not None
            and resources.age_derivations.capacity >= 2
            and min(
                tuning.forward_workers,
                tuning.forward_workers_per_target,
                tuning.retained_constructions,
                tuning.retained_constructions_per_target,
            )
            >= 2
        )
        self._factory = factory
        self._collection_id = collection_id
        self._config = config
        self._archive_stores = archive_stores
        self._forward_guard = forward_guard
        self._lock = threading.Lock()
        self._terminal = ArchiveFinalizerTerminal(factory, collection_id)
        self._reports = ArchiveFinalizerReports(factory, collection_id)
        self._source: ArchiveProvenanceStructureSource | None = None
        self._actor: ImmutableArchiveWrites | None = None
        self._passphrase: str | None = None
        self._scrypt_log_n: int | None = None
        self._next_source: ArchiveProvenanceStructureSource | None = None
        self._next_actor: ImmutableArchiveWrites | None = None
        self._encoding: OriginalProvenanceEncoding | None = None

    @property
    def has_pending(self) -> bool:
        return self._actor is not None or self._encoding is not None or self._reports.has_pending

    def drain_terminal(self, operation_id: str) -> TerminalDrainStatus:
        """Fence this owner and drain its original child without releasing inputs."""
        if not self._lock.acquire(blocking=False):
            return "busy"
        try:
            original = self._reports if self._reports.has_pending else self._actor
            status = self._terminal.drain_original(operation_id, original)
            if status != "closed":
                return status
            # The unused next actor has admitted no provider work. This local
            # fence prevents using it; its CPU original still needs a real join.
            return "closed" if self._discard_encoding(wait=False) else "pending"
        finally:
            self._lock.release()

    def advance(self, *, selected_object_id: str | None = None) -> bool:
        """Receive an original, or publish at most two indexed pending structures."""
        with self._lock:
            self._terminal.require_forward()
            if self._actor is not None or self._encoding is not None:
                # A failed turn's original precedes every fresh effect. The
                # unused next encoding is joined and discarded, never promoted
                # under a potentially replaced claim on this retry.
                if self._actor is not None:
                    self._publish_current()
                if not self._discard_encoding(wait=True):
                    raise Conflict("original structural encoding is not received")
                self._clear_crypto()
                return True
            if self._reports.advance():
                return True
            with session_scope(self._factory) as session:
                source = ArchiveProvenanceStructureSource.select_current(
                    session,
                    self._collection_id,
                    forward_guard=self._forward_guard,
                    grants=self._config.archive_write,
                    selected_object_id=selected_object_id,
                )
                if source is None:
                    return False
                next_source = (
                    ArchiveProvenanceStructureSource.select_current(
                        session,
                        self._collection_id,
                        forward_guard=self._forward_guard,
                        grants=self._config.archive_write,
                        after_object_id=source.object_id,
                    )
                    if self._pair_allowed and selected_object_id is None
                    else None
                )
                if next_source is not None and (
                    next_source.construction_sha256 != source.construction_sha256
                    or next_source.construction_json != source.construction_json
                ):
                    raise Conflict("structural encoding pair belongs to different constructions")
                upload = session.get(CollectionUploadRecord, self._collection_id)
                assert upload is not None
                name, incarnation = upload.archive_store, upload.archive_incarnation_id
                passphrase_id = upload.passphrase_id
            binding = self._archive_stores.require_incarnation(name, incarnation)
            ports = binding.require_immutable_writes()
            epoch = ArchiveWriteAdmission(self._factory).bind_epoch(
                self._collection_id, guard=source.guard
            )
            passphrase = self._config.archive_passphrase_for(passphrase_id)
            actor = ImmutableArchiveWrites(
                self._factory,
                source=source,
                epoch=epoch,
                grants=source.write_grants(self._config.archive_write),
                executor=ports,
                observer=ports,
            )
            next_actor = (
                ImmutableArchiveWrites(
                    self._factory,
                    source=next_source,
                    epoch=epoch,
                    grants=next_source.write_grants(self._config.archive_write),
                    executor=ports,
                    observer=ports,
                )
                if next_source is not None
                else None
            )
            # Retain every original input before encryption, observation or IO.
            self._source, self._actor = source, actor
            self._passphrase = passphrase
            self._scrypt_log_n = self._config.archive_scrypt_work_factor
            if next_source is not None:
                assert self._execution is not None and self._retention is not None
                assert self._resources is not None
                self._next_source, self._next_actor = next_source, next_actor
                self._encoding = OriginalProvenanceEncoding(
                    collection_id=self._collection_id,
                    construction_sha256=next_source.construction_sha256,
                    target_incarnation=incarnation,
                    publication=next_source.publication,
                    passphrase=passphrase,
                    scrypt_log_n=self._scrypt_log_n,
                    execution=self._execution,
                    retention=self._retention,
                    derivation_gate=self._resources.age_derivations,
                )
                if not self._encoding.try_start():
                    if not self._discard_encoding(wait=True):
                        raise Conflict("refused structural encoding is not retired")
            self._publish_current()
            if self._encoding is not None:
                # Receive the actual child before promoting its unused actor.
                # The actor still rechecks source, permissions and epoch before IO.
                self._encoding.content()
                self._source, self._actor = self._next_source, self._next_actor
                self._next_source = self._next_actor = None
                self._publish_current()
                if not self._discard_encoding(wait=True):
                    raise Conflict("consumed structural encoding is not retired")
            self._clear_crypto()
            return True

    def _discard_encoding(self, *, wait: bool) -> bool:
        if self._encoding is not None and not self._encoding.discard(wait=wait):
            return False
        self._encoding = None
        self._next_source = self._next_actor = None
        return True

    def _clear_crypto(self) -> None:
        self._passphrase = None
        self._scrypt_log_n = None

    def _publish_current(self) -> bool:
        assert self._source is not None and self._actor is not None
        received = self._actor.resume_original()
        if received is not None:
            self._source.publication.sealed_receipt(received)
        else:
            assert self._passphrase is not None and self._scrypt_log_n is not None
            publisher = ArchiveProvenancePublisher(
                object_store=self._actor,
                passphrase=self._passphrase,
                scrypt_log_n=self._scrypt_log_n,
                derivation_gate=(
                    self._resources.age_derivations if self._resources is not None else None
                ),
            )
            if self._encoding is not None and self._next_source is None:
                publisher.publish_encoded(self._source.publication, self._encoding.content())
            else:
                publisher.publish_object(self._source.publication)
        self._source = None
        self._actor = None
        return True
