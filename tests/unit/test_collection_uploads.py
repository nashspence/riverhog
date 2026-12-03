from __future__ import annotations

import hashlib
import sqlite3
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
from riverhog_age import decrypt_age_scrypt
from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT,
    RETAINED_HISTORY_EXTENT,
    CollectionArchiveManifest,
    MemberHistoryBinding,
    RecoveryDescriptor,
)
from riverhog_client.canonical_production import (
    ProducedMemberJournal,
    ProducerAttribution,
    build_member_journal,
    member_materialization_decision,
)
from riverhog_core.app_permissions import (
    ALL_RESOURCES,
    CATALOG_READ,
    COLLECTION_TAGS_MANAGE,
    COLLECTIONS_CREATE,
    COLLECTIONS_DELETE,
    PROVENANCE_EXPORT,
    PROVENANCE_READ,
    ApplicationAccess,
    Principal,
)
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import initialize_db, make_session_factory, session_scope
from riverhog_core.catalog_models import (
    CollectionArchiveObjectRecord,
    CollectionArchiveObjectUploadRecord,
    CollectionArtifactProvenanceRecord,
    CollectionArtifactRecord,
    CollectionDescriptionPublicationRecord,
    CollectionRecord,
    CollectionTagNodeRecord,
    CollectionUploadArtifactRecord,
    CollectionUploadProvenanceJournalChunkRecord,
    CollectionUploadProvenanceJournalRecord,
    CollectionUploadRecord,
    CollectionUploadTagNodeReferenceRecord,
    RetrievalCacheLeaseRecord,
    RetrievalCacheObjectRecord,
)
from riverhog_core.catalog_workflow_models import CollectionProcessingClaimRecord
from riverhog_core.collection_plan import CollectionVolumePolicy
from riverhog_core.domain.archive import ArchiveArtifact
from riverhog_core.incremental_plan import (
    incremental_volume_planner_checkpoint_bytes,
    parse_incremental_volume_planner_checkpoint,
)
from riverhog_core.ports.retrieval_cache import RetrievalCacheAdmission, RetrievalCacheReceipt
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services import archive_finalizer_registry
from riverhog_core.services.archive_finalization_pipeline import ArchiveFinalizationPipeline
from riverhog_core.services.canonical_provenance import SqlAlchemyCanonicalProvenanceService
from riverhog_core.services.catalog_sync import SqlAlchemyCatalogSyncService
from riverhog_core.services.collection_uploads import (
    SqlAlchemyCollectionUploadService,
    _record_payload_custody_progress,
)
from riverhog_core.services.lifecycle_events import SqlAlchemyLifecycleEventService
from riverhog_core.stores.mirrored_archive_resumable_object_store import (
    MirroredArchiveResumableObjectStore,
)
from riverhog_core.throughput import ArchiveThroughputTuning, log_transfer_timing
from riverhog_protocol import (
    COLLECTION_DESCRIPTION_RELATIVE_PATH,
    COLLECTION_UPLOAD_PROVENANCE_APPEND_BYTES_MAX,
    ArtifactId,
    ArtifactMemberIdentityDocument,
    CollectionArtifactProvenanceBindingBatchDocument,
    CollectionDescriptionDocument,
    CollectionTagSet,
    CollectionUploadProvenanceJournalCreateDocument,
    CollectionUploadRawDigestBatchDocument,
    MemoryCollectionTagNodeStore,
)
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_protocol.errors import Conflict, NotFound
from riverhog_protocol.manifest import artifact_set_identity
from riverhog_protocol.raw_ingress import ordered_raw_part_commitment
from riverhog_provenance import (
    BoundedSourceObserver,
    BytesSource,
    MemberHistoryClosure,
)
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from tests.support.finalization import drive_custody_turn, drive_finalization_turn
from tests.support.immutable_archive import MemoryImmutableArchiveStore
from tests.support.uploaded_archive import UploadedArchiveStore
from tests.unit.archive_object_fixtures import MemoryArchiveStore, archive_store_binding
from tests.unit.db_helpers import sqlite_url
from tests.unit.storage_incarnation_fixtures import (
    fixture_storage_incarnation_id,
    seed_storage_incarnation,
)
from tests.unit.test_pack_upload import MemoryResumableStore

_CREATOR = Principal(
    id="uploader",
    key_id=None,
    access=frozenset({ApplicationAccess(COLLECTIONS_CREATE, ALL_RESOURCES)}),
)

_TAGGED_CREATOR = Principal(
    id="tagged-uploader",
    key_id=None,
    access=frozenset(
        {
            ApplicationAccess(COLLECTIONS_CREATE, ALL_RESOURCES),
            ApplicationAccess(COLLECTION_TAGS_MANAGE, ALL_RESOURCES),
        }
    ),
)

_DELETER = Principal(
    id="operator",
    key_id="key-operator",
    access=frozenset({ApplicationAccess(COLLECTIONS_DELETE, ALL_RESOURCES)}),
)

_OTHER_DELETER = Principal(
    id="other-operator",
    key_id="key-other",
    access=frozenset({ApplicationAccess(COLLECTIONS_DELETE, "collection:999")}),
)


def _tag_set_identity(*tags: str) -> str:
    tag_set = CollectionTagSet(MemoryCollectionTagNodeStore())
    for tag in tags:
        tag_set = tag_set.insert(tag)
    return tag_set.identity


class _ArchiveRanges:
    """Read the same encrypted objects written through independent fake ports."""

    def __init__(self, metadata, resumable, immutable) -> None:
        self.metadata = metadata
        self.resumable = resumable
        self.immutable = immutable

    def read_stored(self, object_path):
        if object_path in self.immutable.objects:
            content = self.immutable.objects[object_path].content
        elif object_path in self.resumable.objects:
            stored = self.resumable.objects[object_path]
            content = stored if isinstance(stored, bytes) else stored[0]
        else:
            content = self.metadata.objects[object_path]
        return content

    def iter_object_range(self, *, object_path, revision, expected_bytes, offset, size):
        content = self.read_stored(object_path)
        assert len(content) == expected_bytes
        yield content[offset : offset + size]


def _bind_primary(service, collection_id, artifact_id, content) -> ProducedMemberJournal:
    opened = service.get(collection_id)
    produced = build_member_journal(
        member=ArtifactMemberIdentityDocument(
            artifact_id=artifact_id,
            bytes=str(len(content)),
            sha256=hashlib.sha256(content).hexdigest(),
        ),
        observation=BoundedSourceObserver().observe(BytesSource(content)),
        delivery_context_id=opened["delivery_context_id"],
        attribution=ProducerAttribution(
            producer_app="upload-test",
            adapter_id="bounded-bytes-test",
            adapter_version="1",
            source_event_id=str(collection_id),
            ingest_source="fixture",
            source_context={},
            construction_identity=opened["construction_identity_sha256"],
        ),
        materialization_hint=None,
    )
    _upload_provenance_journal(
        service,
        collection_id,
        produced.journal_id,
        produced.content,
        hashlib.sha256(produced.content).hexdigest(),
    )
    service.bind_artifact_provenance(
        collection_id,
        CollectionArtifactProvenanceBindingBatchDocument(bindings=[produced.binding]),
    )
    service.set_artifact_materialization_decisions(
        collection_id,
        member_materialization_decision(
            artifact_id=artifact_id,
            materialization_hint=None,
            allow_missing_materialization_hint=True,
        ),
    )
    return produced


def _custody_until(service, collection_id, artifact_id) -> dict[str, object]:
    for _ in range(64):
        members = service.list_artifacts(collection_id, page_size=100, position=None)["artifacts"]
        member = next(item for item in members if item["artifact_id"] == artifact_id)
        if member["custody_receipt"] is not None:
            return member["custody_receipt"]
        assert drive_custody_turn(service) == 1
    raise AssertionError("bounded primary custody did not produce a receipt")


class _MemoryResumableCache:
    def __init__(self) -> None:
        self.resumable = MemoryResumableStore()

    def admit(
        self,
        *,
        owner: str,
        source_store: str,
        collection_id: int,
        object_id: str,
        expected_bytes: int,
    ) -> RetrievalCacheAdmission:
        path = f"cache/{source_store}/{collection_id}/{object_id}"
        session = self.resumable.begin_write(
            object_path=path,
            expected_bytes=expected_bytes,
            content_type="application/octet-stream",
            metadata={},
        )
        return RetrievalCacheAdmission(
            owner=owner,
            cache_store="memory",
            source_store=source_store,
            collection_id=collection_id,
            object_id=object_id,
            object_path=path,
            expected_bytes=expected_bytes,
            write_token=session.write_token,
            admitted_at="2026-08-08T00:00:00.000000000Z",
        )

    def observe_completed_population(
        self,
        *,
        owner: str,
        source_store: str,
        collection_id: int,
        object_id: str,
        expected_bytes: int,
    ) -> RetrievalCacheReceipt | None:
        _ = owner
        completed = self.resumable.find_completed_write(
            object_path=f"cache/{source_store}/{collection_id}/{object_id}",
            expected_bytes=expected_bytes,
            expected_content_type="application/octet-stream",
            expected_metadata={},
        )
        if completed is None:
            return None
        return RetrievalCacheReceipt(
            cache_store="memory",
            object_path=completed.object_path,
            revision=completed.revision,
            stored_bytes=completed.bytes,
            stored_sha256=None,
            cached_at=completed.completed_at,
            verified_at=completed.completed_at,
        )

    def resumable_object_store(self, **_: object) -> MemoryResumableStore:
        return self.resumable

    def release(self, *, owner: str) -> int:
        _ = owner
        return 0

    def is_current(self, *, admission: RetrievalCacheAdmission) -> bool:
        _ = admission
        return True

    def reap_abandoned_populations(self, *, limit: int = 100) -> int:
        _ = limit
        return 0


def _service(tmp_path: Path) -> tuple[SqlAlchemyCollectionUploadService, RuntimeConfig]:
    service, config, _resumable, _root = _service_with_archive_objects(tmp_path)
    return service, config


def test_upload_description_is_exact_and_bound_to_create_idempotency(tmp_path: Path) -> None:
    service, config = _service(tmp_path)
    description = "Camera seven — morning reference"
    opened = service.create_or_resume(
        idempotency_key="described-upload",
        ingest_source="fixture",
        description=description,
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    resumed = service.create_or_resume(
        idempotency_key="described-upload",
        ingest_source="fixture",
        description=description,
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )

    assert opened["description"] == resumed["description"] == description
    assert opened["description_revision"] is resumed["description_revision"] is None
    assert opened["description_identity"] is resumed["description_identity"] is None
    assert opened["description_publication"] == resumed["description_publication"] == "pending"
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, int(opened["collection_id"]))
        assert upload is not None
        assert (upload.description, upload.description_identity) == (
            description,
            None,
        )
    with pytest.raises(Conflict, match="idempotency identity changed"):
        service.create_or_resume(
            idempotency_key="described-upload",
            ingest_source="fixture",
            description="Different description",
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
        )


def test_open_upload_retains_tag_nodes_until_publication_can_finish(tmp_path: Path) -> None:
    service, config = _service(tmp_path)
    opened = service.create_or_resume(
        idempotency_key="tag-node-retention",
        ingest_source="fixture",
        tags=("stove0/conformance", "source/camera"),
        archive_store=None,
        initiator=_TAGGED_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    factory = make_session_factory(config.database_url)

    with session_scope(factory) as session:
        retained = set(
            session.scalars(
                select(CollectionUploadTagNodeReferenceRecord.node_digest).where(
                    CollectionUploadTagNodeReferenceRecord.collection_id == collection_id
                )
            )
        )
        assert retained
        assert set(session.scalars(select(CollectionTagNodeRecord.digest))) == retained

    sync = SqlAlchemyCatalogSyncService(config, session_factory=factory)
    assert sync.reap_expired_history(limit=10_000) == 0
    with session_scope(factory) as session:
        assert set(session.scalars(select(CollectionTagNodeRecord.digest))) == retained
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        session.delete(upload)

    assert sync.reap_expired_history(limit=10_000) == 0
    with session_scope(factory) as session:
        assert list(session.scalars(select(CollectionTagNodeRecord.digest))) == []


def test_upload_cannot_close_until_complete_initial_tag_intent_is_staged(tmp_path: Path) -> None:
    service, _config = _service(tmp_path)
    tags = tuple(f"classification/{index:04d}" for index in range(101))
    opened = service.create_or_resume(
        idempotency_key="complete-initial-tag-intent",
        ingest_source="fixture",
        tags=tags[:100],
        initial_tag_set_identity=_tag_set_identity(*tags),
        archive_store=None,
        initiator=_TAGGED_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])

    with pytest.raises(Conflict, match="initial collection tags are incomplete"):
        service.complete(collection_id)
    service.add_tags(collection_id, tags[100:], principal=_TAGGED_CREATOR)
    with pytest.raises(Conflict, match="has no registered artifacts"):
        service.complete(collection_id)


def _process_until(
    service: SqlAlchemyCollectionUploadService,
    collection_id: int,
    *,
    archive_phase: str = "finalized",
) -> dict[str, object]:
    """Drive bounded claims and advance their retry clock between joined turns."""

    now = archive_finalizer_registry.monotonic()
    with patch.object(archive_finalizer_registry, "monotonic", lambda: now):
        for _ in range(256):
            current = service.get(collection_id)
            if current["state"] == "finalized" or current["archive_phase"] == archive_phase:
                return current
            drive_finalization_turn(service)
            now += service._archive_upload_maintenance._retry_after.total_seconds()
    raise AssertionError(
        f"bounded finalization did not reach the expected state: {current['archive_phase']}; "
        f"{current['latest_failure']}"
    )


def _upload_provenance_journal(
    service: SqlAlchemyCollectionUploadService,
    collection_id: int,
    journal_id: str,
    content: bytes,
    sha256: str,
) -> dict[str, object]:
    service.create_provenance_journal(
        collection_id,
        journal_id,
        CollectionUploadProvenanceJournalCreateDocument(
            bytes=str(len(content)),
            sha256=sha256,
        ),
    )
    offset = 0
    for start in range(0, len(content), COLLECTION_UPLOAD_PROVENANCE_APPEND_BYTES_MAX):
        chunk = content[start : start + COLLECTION_UPLOAD_PROVENANCE_APPEND_BYTES_MAX]
        service.append_provenance_journal(
            collection_id,
            journal_id,
            offset=offset,
            content=chunk,
        )
        offset += len(chunk)
    service.seal_provenance_journal(collection_id, journal_id)
    for _ in range(10000):
        status = service.get_provenance_journal(collection_id, journal_id)
        if status["state"] in {"sealed", "failed"}:
            assert status["state"] == "sealed", status["failure"]
            return status
        assert service.process_due_provenance_journal_validations() == 1
    raise AssertionError("bounded provenance validation did not terminate")


def test_provenance_append_persists_next_ordinal_across_retry_and_restart(
    tmp_path: Path,
) -> None:
    journal_id = "urn:uuid:00000000-0000-4000-8000-000000000077"
    service, config = _service(tmp_path)
    opened = service.create_or_resume(
        idempotency_key="bounded-provenance-append",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    chunks = (b"a" * COLLECTION_UPLOAD_PROVENANCE_APPEND_BYTES_MAX, b"terminal")
    content = b"".join(chunks)
    service.create_provenance_journal(
        collection_id,
        journal_id,
        CollectionUploadProvenanceJournalCreateDocument(
            bytes=str(len(content)),
            sha256=hashlib.sha256(content).hexdigest(),
        ),
    )
    service.append_provenance_journal(
        collection_id,
        journal_id,
        offset=0,
        content=chunks[0],
    )
    service.append_provenance_journal(
        collection_id,
        journal_id,
        offset=len(chunks[0]),
        content=chunks[1],
    )

    restarted = SqlAlchemyCollectionUploadService(
        config,
        ArchiveStoreRegistry({"archive": archive_store_binding(MemoryArchiveStore())}),
    )
    replay = restarted.append_provenance_journal(
        collection_id,
        journal_id,
        offset=len(chunks[0]),
        content=chunks[1],
    )
    assert replay["accepted_bytes"] == str(len(content))
    with session_scope(make_session_factory(config.database_url)) as session:
        journal = session.get(
            CollectionUploadProvenanceJournalRecord,
            (collection_id, journal_id),
        )
        assert journal is not None
        assert journal.next_chunk_ordinal == 2
        assert list(
            session.scalars(
                select(CollectionUploadProvenanceJournalChunkRecord.ordinal)
                .where(
                    CollectionUploadProvenanceJournalChunkRecord.collection_id == collection_id,
                    CollectionUploadProvenanceJournalChunkRecord.journal_id == journal_id,
                )
                .order_by(CollectionUploadProvenanceJournalChunkRecord.ordinal)
            )
        ) == [0, 1]


def _service_with_archive_objects(
    tmp_path: Path,
    *,
    policy: CollectionVolumePolicy | None = None,
    throughput_tuning: ArchiveThroughputTuning | None = None,
    database_url: str | None = None,
    progress_reporting_enabled: bool = True,
) -> tuple[
    SqlAlchemyCollectionUploadService,
    RuntimeConfig,
    MemoryResumableStore,
    MemoryImmutableArchiveStore,
]:
    database_url = database_url or sqlite_url(tmp_path / "catalog.sqlite3")
    config = RuntimeConfig.for_testing(
        database_url=database_url,
        archive_scrypt_work_factor=1,
        progress_reporting_enabled=progress_reporting_enabled,
        journal_validation_workspace=tmp_path / "journal-validation",
    )
    initialize_db(database_url)
    with session_scope(make_session_factory(database_url)) as session:
        seed_storage_incarnation(session, "archive", "archive")
    archive_store = UploadedArchiveStore(passphrases=config.archive_passphrases)
    resumable = MemoryResumableStore()
    root = MemoryImmutableArchiveStore(
        fixture_storage_incarnation_id("archive", "archive"), backing=archive_store
    )
    archive_store.read_stored = _ArchiveRanges(archive_store, resumable, root).read_stored
    binding = replace(
        archive_store_binding(archive_store),
        resumable_objects=resumable,
        immutable_objects=root,
        immutable_writes=root,
        object_ranges=_ArchiveRanges(archive_store, resumable, root),
    )
    return (
        SqlAlchemyCollectionUploadService(
            config,
            ArchiveStoreRegistry({"archive": binding}),
            policy=policy,
            throughput_tuning=throughput_tuning,
        ),
        config,
        resumable,
        root,
    )


def test_collection_ingress_uses_the_configured_source_read_chunk(
    tmp_path: Path,
) -> None:
    tuning = ArchiveThroughputTuning(source_read_chunk_bytes=256 * 1024)
    service, _config, resumable, _root = _service_with_archive_objects(
        tmp_path,
        throughput_tuning=tuning,
    )

    pack_uploader = service._pack_uploader(
        resumable,
        passphrase_id=_config.archive_active_passphrase_id,
    )
    raw_uploader = service._raw_uploader(
        resumable,
        passphrase_id=_config.archive_active_passphrase_id,
    )
    assert pack_uploader._source_read_chunk_bytes == 256 * 1024
    assert raw_uploader._source_read_chunk_bytes == 256 * 1024
    assert pack_uploader._timing_observer is log_transfer_timing
    assert raw_uploader._timing_observer is log_transfer_timing


def test_upload_resume_keeps_its_frozen_key_generation_after_rotation(tmp_path: Path) -> None:
    database_url = sqlite_url(tmp_path / "catalog.sqlite3")
    initialize_db(database_url)
    with session_scope(make_session_factory(database_url)) as session:
        seed_storage_incarnation(session, "archive", "archive")
    passphrases = {
        "collection-test-key-v1": "first archive secret",
        "collection-test-key-v2": "second archive secret",
    }
    archive_store = UploadedArchiveStore(passphrases=passphrases)
    resumable = MemoryResumableStore()
    root = MemoryImmutableArchiveStore(
        fixture_storage_incarnation_id("archive", "archive"), backing=archive_store
    )
    archive_store.read_stored = _ArchiveRanges(archive_store, resumable, root).read_stored
    binding = replace(
        archive_store_binding(archive_store),
        resumable_objects=resumable,
        immutable_objects=root,
        immutable_writes=root,
        object_ranges=_ArchiveRanges(archive_store, resumable, root),
    )

    def service(active: str) -> SqlAlchemyCollectionUploadService:
        return SqlAlchemyCollectionUploadService(
            RuntimeConfig.for_testing(
                database_url=database_url,
                archive_passphrases=passphrases,
                archive_active_passphrase_id=active,
                archive_scrypt_work_factor=1,
            ),
            ArchiveStoreRegistry({"archive": binding}),
        )

    first = service("collection-test-key-v1").create_or_resume(
        idempotency_key="before-rotation",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    rotated = service("collection-test-key-v2")
    resumed = rotated.create_or_resume(
        idempotency_key="before-rotation",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    assert first["passphrase_id"] == resumed["passphrase_id"] == "collection-test-key-v1"

    content = b"frozen generation\n"
    sha256 = hashlib.sha256(content).hexdigest()
    collection_id = int(first["collection_id"])
    rotated.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000001",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    _bind_primary(
        rotated,
        collection_id,
        "0000000000000000000000000000000000000000000000000000000000000001",
        content,
    )
    rotated.complete(collection_id)
    volume = rotated.list_volumes(collection_id)["volumes"][0]
    rotated.upload_unit(
        collection_id,
        str(volume["volume_id"]),
        0,
        principal=_CREATOR,
        plan_sha256=str(volume["plan_sha256"]),
        content=content,
    )
    finalized = _process_until(rotated, collection_id)
    assert finalized["passphrase_id"] == "collection-test-key-v1"
    descriptor_object = next(
        stored for path, stored in root.objects.items() if path.endswith("/recovery.json")
    )
    descriptor = RecoveryDescriptor.from_json_bytes(descriptor_object.content)
    assert descriptor.encryption.passphrase_id == "collection-test-key-v1"
    encrypted_root = next(
        stored for path, stored in root.objects.items() if path.endswith("/manifest.json.age")
    )
    assert decrypt_age_scrypt(encrypted_root.content, passphrases["collection-test-key-v1"])

    archive_store.new_archive_prefix = "archives/memory/reencrypted-copy"
    after_rotation = rotated.create_or_resume(
        idempotency_key="after-rotation",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    assert after_rotation["passphrase_id"] == "collection-test-key-v2"
    reencrypted_collection_id = int(after_rotation["collection_id"])
    rotated.register_artifacts(
        reencrypted_collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000001",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    _bind_primary(
        rotated,
        reencrypted_collection_id,
        "0000000000000000000000000000000000000000000000000000000000000001",
        content,
    )
    rotated.complete(reencrypted_collection_id)
    reencrypted_volume = rotated.list_volumes(reencrypted_collection_id)["volumes"][0]
    rotated.upload_unit(
        reencrypted_collection_id,
        str(reencrypted_volume["volume_id"]),
        0,
        principal=_CREATOR,
        plan_sha256=str(reencrypted_volume["plan_sha256"]),
        content=content,
    )
    reencrypted = _process_until(rotated, reencrypted_collection_id)
    assert reencrypted_collection_id != collection_id
    assert reencrypted["artifact_set_identity"] == finalized["artifact_set_identity"]
    assert reencrypted["passphrase_id"] == "collection-test-key-v2"


def test_restore_required_ingress_commits_encrypted_cache_with_initial_lease(
    tmp_path: Path,
) -> None:
    database_url = sqlite_url(tmp_path / "catalog.sqlite3")
    baseline = RuntimeConfig.for_testing(database_url=database_url)
    archive = replace(
        baseline.archive_store("archive"),
    )
    config = RuntimeConfig.for_testing(
        database_url=database_url,
        archive_passphrases={"collection-test-key-v1": "test archive secret"},
        archive_active_passphrase_id="collection-test-key-v1",
        archive_scrypt_work_factor=1,
        archive_stores={"archive": archive},
    )
    initialize_db(database_url)
    with session_scope(make_session_factory(database_url)) as session:
        seed_storage_incarnation(session, "archive", "archive")
        seed_storage_incarnation(session, "cache", "memory")
    archive_resumable = MemoryResumableStore()
    cache = _MemoryResumableCache()
    archive_store = MemoryArchiveStore(read_mode="restore_required")
    root = MemoryImmutableArchiveStore(
        fixture_storage_incarnation_id("archive", "archive"), backing=archive_store
    )
    binding = replace(
        archive_store_binding(archive_store),
        resumable_objects=archive_resumable,
        immutable_objects=root,
        immutable_writes=root,
        object_ranges=_ArchiveRanges(archive_store, archive_resumable, root),
    )
    service = SqlAlchemyCollectionUploadService(
        config,
        ArchiveStoreRegistry({"archive": binding}),
        policy=CollectionVolumePolicy(
            pack_source_bytes=16 * 1024 * 1024,
            pack_artifacts=100,
            pack_member_bytes=8 * 1024 * 1024,
            pack_part_plaintext_bytes=5 * 1024 * 1024,
            raw_volume_plaintext_bytes=10 * 1024 * 1024,
            raw_part_plaintext_bytes=5 * 1024 * 1024,
        ),
        retrieval_cache=cache,  # type: ignore[arg-type]
    )
    content = b"plaintext relinquished by the client"
    sha256 = hashlib.sha256(content).hexdigest()
    opened = service.create_or_resume(
        idempotency_key="deep-cache-upload",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000002",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    _bind_primary(
        service,
        collection_id,
        "0000000000000000000000000000000000000000000000000000000000000002",
        content,
    )
    service.complete(collection_id)
    volume = service.list_volumes(collection_id)["volumes"][0]
    unit = volume["units"][0]
    service.upload_unit(
        collection_id,
        str(volume["volume_id"]),
        int(unit["unit"]),
        principal=_CREATOR,
        plan_sha256=str(volume["plan_sha256"]),
        content=content,
    )
    _process_until(service, collection_id)

    with session_scope(make_session_factory(database_url)) as session:
        cached = session.get(
            RetrievalCacheObjectRecord,
            ("archive", collection_id, str(volume["volume_id"])),
        )
        lease = session.get(
            RetrievalCacheLeaseRecord,
            ("new-archive", "archive", collection_id, str(volume["volume_id"])),
        )
        assert cached is not None
        assert lease is not None
        archive_object = session.get(
            CollectionArchiveObjectRecord,
            (collection_id, "archive", str(volume["volume_id"])),
        )
        assert archive_object is not None
        archive_ciphertext = archive_resumable.objects[archive_object.object_path][0]
        cache_ciphertext = cache.resumable.objects[cached.object_path][0]
        assert cache_ciphertext == archive_ciphertext
        assert cache_ciphertext != content
        assert cached.cache_store == "memory"


def test_restore_required_ingress_uses_archive_only_when_new_archive_cache_is_disabled(
    tmp_path: Path,
) -> None:
    database_url = sqlite_url(tmp_path / "catalog.sqlite3")
    baseline = RuntimeConfig.for_testing(database_url=database_url)
    archive = replace(
        baseline.archive_store("archive"),
    )
    config = RuntimeConfig.for_testing(
        database_url=database_url,
        archive_stores={"archive": archive},
        retrieval_cache_new_archive_enabled=False,
    )
    archive_resumable = MemoryResumableStore()
    binding = replace(
        archive_store_binding(MemoryArchiveStore(read_mode="restore_required")),
        resumable_objects=archive_resumable,
    )
    service = SqlAlchemyCollectionUploadService(
        config,
        ArchiveStoreRegistry({"archive": binding}),
        retrieval_cache=_MemoryResumableCache(),  # type: ignore[arg-type]
    )

    initialize_db(database_url)
    with session_scope(make_session_factory(database_url)) as session:
        seed_storage_incarnation(session, "archive", "archive")

    opened = service.create_or_resume(
        idempotency_key="default-no-cache",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    assert opened["use_cache"] is False
    selected = service._volume_object_store(
        store_name="archive",
        collection_id=int(opened["collection_id"]),
        object_id=f"pack-{0:064x}",
    )

    assert selected is archive_resumable
    explicit = service.create_or_resume(
        idempotency_key="explicit-cache",
        ingest_source="fixture",
        archive_store=None,
        use_cache=True,
        initiator=_CREATOR,
        event_context=None,
    )
    assert explicit["use_cache"] is True
    assert isinstance(
        service._volume_object_store(
            store_name="archive",
            collection_id=int(explicit["collection_id"]),
            object_id=f"pack-{0:064x}",
        ),
        MirroredArchiveResumableObjectStore,
    )


def test_mandatory_primary_and_member_history_survive_encrypted_archive_publication(
    tmp_path: Path,
) -> None:
    service, config, resumable, root = _service_with_archive_objects(tmp_path)
    contents = {"a" * 64: b"first payload\n", "b" * 64: b"second payload\n"}
    opened = service.create_or_resume(
        idempotency_key="canonical-provenance-upload",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        tuple(
            {
                "artifact_id": artifact_id,
                "bytes": str(len(content)),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
            for artifact_id, content in reversed(tuple(contents.items()))
        ),
    )
    produced = {
        artifact_id: _bind_primary(service, collection_id, artifact_id, content)
        for artifact_id, content in contents.items()
    }
    with session_scope(make_session_factory(config.database_url)) as session:
        for primary in produced.values():
            staged = session.get(
                CollectionUploadProvenanceJournalRecord, (collection_id, primary.journal_id)
            )
            assert staged is not None and staged.state == "sealed"
            assert staged.sha256 == hashlib.sha256(primary.content).hexdigest()
    assert service.complete(collection_id)["provenance_identity"] is None
    for volume in service.list_volumes(collection_id)["volumes"]:
        for unit in volume["units"]:
            payload = b"".join(
                contents[source["artifact_id"]][
                    int(source["offset"]) : int(source["offset"]) + int(source["bytes"])
                ]
                for source in unit["sources"]
            )
            service.upload_unit(
                collection_id,
                str(volume["volume_id"]),
                int(unit["unit"]),
                principal=_CREATOR,
                plan_sha256=str(volume["plan_sha256"]),
                content=payload,
            )
    finalized = _process_until(service, collection_id)
    assert finalized["state"] == "finalized" and finalized["provenance_identity"]
    passphrase = config.archive_passphrase_for(config.archive_active_passphrase_id)
    stored_root = next(
        value for path, value in root.objects.items() if path.endswith("/manifest.json.age")
    )
    manifest = CollectionArchiveManifest.from_json_bytes(
        decrypt_age_scrypt(stored_root.content, passphrase)
    )
    assert manifest.to_mapping()["provenance"]["identity"] == finalized["provenance_identity"]

    provenance = SqlAlchemyCanonicalProvenanceService(config, service._archive_stores)
    reader = Principal(
        id="reader",
        key_id="reader-key",
        access=frozenset(
            {
                ApplicationAccess(CATALOG_READ, ALL_RESOURCES),
                ApplicationAccess(PROVENANCE_READ, ALL_RESOURCES),
                ApplicationAccess(PROVENANCE_EXPORT, ALL_RESOURCES),
            }
        ),
    )
    listed = provenance.list_artifacts(
        collection_id, page_size=100, after_artifact_id=None, principal=reader
    )
    assert [item["artifact_id"] for item in listed["artifacts"]] == sorted(contents)
    archive_reader = provenance._archives.reader(collection_id, attribution=None)
    with archive_reader.prepared():
        summary = archive_reader.scan()
        assert summary.root.identity == finalized["provenance_identity"]
        for artifact_id, primary in produced.items():
            shown = provenance.get_artifact(
                collection_id, ArtifactId(artifact_id), principal=reader
            )
            binding = MemberHistoryBinding.from_mapping(shown["history_binding"])
            assert shown["binding"] == primary.binding.model_dump(mode="json")
            assert (
                b"".join(
                    provenance.iter_journal_range(
                        collection_id, primary.journal_id, principal=reader
                    )
                )
                == primary.content
            )
            assert provenance.journal_metadata(
                collection_id, primary.journal_id, principal=reader
            ) == (
                len(primary.content),
                hashlib.sha256(primary.content).hexdigest(),
            )
            for extent in (BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT):
                with MemberHistoryClosure(
                    archive_reader.history_store(),
                    lambda journal_id, size: archive_reader.iter_journal_range(
                        journal_id, size=size
                    ),
                    member_role=COLLECTION_MEMBER_ROLE,
                ) as closure:
                    closure.resolve(binding, extent=extent)
                    anchors = tuple(closure.journal_anchors())
                    assert len(anchors) == 1 and anchors[0].journal_id == primary.journal_id
                    assert tuple(closure.structure_objects())
    # Export permission remains distinct from read permission and catalog visibility.
    catalog_only = Principal(
        id="catalog",
        key_id="catalog-key",
        access=frozenset(
            {
                ApplicationAccess(CATALOG_READ, ALL_RESOURCES),
            }
        ),
    )
    with pytest.raises(NotFound):
        provenance.get_artifact(collection_id, ArtifactId("a" * 64), principal=catalog_only)
    read_only = Principal(
        id="read-only",
        key_id="read-key",
        access=frozenset(
            {
                ApplicationAccess(CATALOG_READ, ALL_RESOURCES),
                ApplicationAccess(PROVENANCE_READ, ALL_RESOURCES),
            }
        ),
    )
    with pytest.raises(NotFound):
        list(
            provenance.iter_journal_range(
                collection_id, produced["a" * 64].journal_id, principal=read_only
            )
        )
    with session_scope(make_session_factory(config.database_url)) as session:
        objects = list(
            session.scalars(
                select(CollectionArchiveObjectRecord).where(
                    CollectionArchiveObjectRecord.collection_id == collection_id
                )
            )
        )
        assert len({item.object_id for item in objects}) == len(objects)
        assert any(item.kind == "provenance-root" for item in objects)
        for item in objects:
            if item.kind == "recovery-descriptor":
                continue
            encrypted = (
                root.objects[item.object_path].content
                if item.object_path in root.objects
                else resumable.objects[item.object_path][0]
            )
            assert encrypted.startswith(b"age-encryption.org/v1\n")
            if item.stored_sha256 is not None:
                assert hashlib.sha256(encrypted).hexdigest() == item.stored_sha256
            else:
                assert item.kind in {"pack", "segment"}


@pytest.mark.parametrize(
    ("custody_mode", "description"),
    (
        ("producer-retained", None),
        ("custody-transfer", "Camera seven — morning reference"),
    ),
)
@pytest.mark.parametrize("progress_reporting_enabled", [False, True])
def test_small_collection_moves_directly_from_source_unit_to_final_custody(
    tmp_path: Path,
    custody_mode: str,
    description: str | None,
    progress_reporting_enabled: bool,
) -> None:
    service, config, _resumable, immutable = _service_with_archive_objects(
        tmp_path, progress_reporting_enabled=progress_reporting_enabled
    )
    content = b"direct final archive\n"
    sha256 = hashlib.sha256(content).hexdigest()

    opened = service.create_or_resume(
        idempotency_key="upload-1",
        ingest_source="fixture",
        description=description,
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode=custody_mode,
    )
    assert opened["custody_mode"] == custody_mode
    assert ("archive_uploaded_bytes" in opened) is progress_reporting_enabled
    assert ("archive_uploaded_units" in opened) is progress_reporting_enabled
    assert ("archive_total_units" in opened) is progress_reporting_enabled
    assert (opened["upload_state_expires_at"] is not None) == (custody_mode == "custody-transfer")
    collection_id = int(opened["collection_id"])
    with pytest.raises(Conflict, match="idempotency identity changed"):
        service.create_or_resume(
            idempotency_key="upload-1",
            ingest_source="other-fixture",
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
            custody_mode=custody_mode,
        )
    registered = service.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000002",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    assert registered["volumes"] == []
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        assert (upload.artifact_count, upload.artifact_bytes) == (1, len(content))

    _bind_primary(
        service,
        collection_id,
        "0000000000000000000000000000000000000000000000000000000000000002",
        content,
    )
    closed = service.complete(collection_id)
    assert closed["state"] == ("closing" if custody_mode == "custody-transfer" else "uploading")
    assert (closed["upload_state_expires_at"] is not None) == (custody_mode == "custody-transfer")
    assert closed["orphaned_at"] is None
    assert service.complete(collection_id)["state"] == closed["state"]
    volume = service.list_volumes(collection_id)["volumes"][0]
    assert volume["kind"] == "pack"
    unit = volume["units"][0]
    assert unit["sources"] == [
        {
            "artifact_id": "0000000000000000000000000000000000000000000000000000000000000002",
            "offset": "0",
            "bytes": str(len(content)),
            "artifact_sha256": sha256,
        }
    ]

    committed = service.upload_unit(
        collection_id,
        str(volume["volume_id"]),
        0,
        principal=_CREATOR,
        plan_sha256=str(volume["plan_sha256"]),
        content=content,
    )
    assert committed["state"] == "committed"
    queued = service.get(collection_id)
    assert queued["state"] == "finalizing"
    assert queued["upload_state_expires_at"] is None
    assert queued["orphaned_at"] is None
    assert queued["archive_phase"] == "finalization_queued"
    assert queued["latest_failure"] is None
    assert queued["archive_next_attempt_at"] is not None
    artifact_id = ArtifactId(f"{2:064x}")
    original_receipt = _custody_until(service, collection_id, artifact_id)
    with session_scope(make_session_factory(config.database_url)) as session:
        original_octets = session.get(
            CollectionUploadArtifactRecord, (collection_id, str(artifact_id))
        ).custody_receipt_json
    finalized = _process_until(service, collection_id)
    assert finalized["state"] == "finalized"
    assert finalized["custody"] == {"state": "complete"}
    assert finalized["custody_mode"] == custody_mode
    published_member = service.get_artifact(collection_id, artifact_id)
    assert published_member["custody_receipt"] == original_receipt
    assert published_member["payload_sealed"] is True
    with session_scope(make_session_factory(config.database_url)) as session:
        assert session.get(CollectionUploadRecord, collection_id) is None
        assert (
            session.get(
                CollectionArtifactRecord, (collection_id, str(artifact_id))
            ).custody_receipt_json
            == original_octets
        )
    service.require_read_access(collection_id, _CREATOR)
    service.require_read_access(collection_id, _DELETER)
    with pytest.raises(NotFound):
        service.require_read_access(collection_id, replace(_CREATOR, access=frozenset()))
    with pytest.raises(NotFound):
        service.require_read_access(collection_id, _OTHER_DELETER)
    assert finalized["description"] == description
    assert finalized["description_revision"] == (1 if description is not None else 0)
    assert finalized["description_publication"] == (
        "current" if description is not None else "not_required"
    )
    assert service.complete(collection_id)["state"] == "finalized"

    with session_scope(make_session_factory(config.database_url)) as session:
        collection = session.get(CollectionRecord, collection_id)
        assert collection is not None
        assert (collection.artifact_count, collection.artifact_bytes) == (1, len(content))
        member = session.get(
            CollectionArtifactRecord,
            (collection_id, "0000000000000000000000000000000000000000000000000000000000000002"),
        )
        binding = session.get(
            CollectionArtifactProvenanceRecord,
            (collection_id, "0000000000000000000000000000000000000000000000000000000000000002"),
        )
        assert member is not None and binding is not None
        objects = list(
            session.query(CollectionArchiveObjectRecord)
            .filter(CollectionArchiveObjectRecord.collection_id == collection_id)
            .order_by(CollectionArchiveObjectRecord.object_order)
        )
        by_id = {current.object_id: current for current in objects}
        assert len(by_id) == len(objects)
        assert by_id[f"pack-{0:064x}"].object_path.endswith(f"/volumes/pack-{0:064x}.tar.age")
        assert by_id[f"volume-metadata-{0:064x}"].object_path.endswith(
            f"/metadata/volume-{0:064x}.json.age"
        )
        assert by_id[f"volume-terminal-{1:064x}"].object_path.endswith(
            f"/metadata/volume-{1:064x}.json.age"
        )
        assert by_id["manifest"].object_path.endswith("/manifest.json.age")
        assert by_id["recovery-descriptor"].object_path.endswith("/recovery.json")
        assert any(current.kind == "provenance-root" for current in objects)
        root_record = by_id["manifest"]
        root_object = immutable.objects[root_record.object_path]
        plaintext_root_sha256 = root_object.identity["riverhog-plaintext-sha256"]
        assert root_record.sha256 == plaintext_root_sha256
        assert root_record.stored_sha256 == root_object.receipt.stored_sha256
        assert root_record.sha256 != root_record.stored_sha256
        publication = session.get(
            CollectionDescriptionPublicationRecord,
            (collection_id, "archive"),
        )
        assert publication is not None
        assert publication.published_revision == (1 if description is not None else 0)

    archive_store = service._archive_stores.require("archive").store
    assert isinstance(archive_store, MemoryArchiveStore)
    description_path = f"{archive_store.new_archive_prefix}/{COLLECTION_DESCRIPTION_RELATIVE_PATH}"
    if description is None:
        assert description_path not in archive_store.objects
    else:
        document = CollectionDescriptionDocument.from_json_bytes(
            decrypt_age_scrypt(
                archive_store.objects[description_path],
                config.archive_passphrase_for(config.archive_active_passphrase_id),
            )
        )
        assert document.archive_root_sha256 == plaintext_root_sha256
        assert document.revision == 1
        assert document.description == description
        assert document.description_identity == finalized["description_identity"]

    assert finalized["archive_root_sha256"] == plaintext_root_sha256
    finalized_events = [
        event
        for event in SqlAlchemyLifecycleEventService(config)
        .page(
            owner_principal_id=_CREATOR.id,
            after=None,
            limit=100,
        )
        .events
        if event.type.endswith("collection.finalized") and event.subject == str(collection_id)
    ]
    assert len(finalized_events) == 1
    assert finalized_events[0].payload["archive_root_sha256"] == plaintext_root_sha256

    service._archive_stores = ArchiveStoreRegistry({}, unavailable={"archive": "offline"})
    resumed = service.create_or_resume(
        idempotency_key="upload-1",
        ingest_source="fixture",
        description=description,
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode=custody_mode,
    )
    assert resumed["collection_id"] == str(collection_id)
    assert resumed["state"] == "finalized"
    assert service.get_artifact(collection_id, artifact_id) == published_member
    changed_custody_mode = (
        "custody-transfer" if custody_mode == "producer-retained" else "producer-retained"
    )
    with pytest.raises(Conflict, match="idempotency identity changed"):
        service.create_or_resume(
            idempotency_key="upload-1",
            ingest_source="fixture",
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
            custody_mode=changed_custody_mode,
        )
    with pytest.raises(Conflict, match="idempotency identity changed"):
        service.create_or_resume(
            idempotency_key="upload-1",
            ingest_source="other-fixture",
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
            custody_mode=custody_mode,
        )
    with pytest.raises(Conflict, match="idempotency identity changed"):
        service.create_or_resume(
            idempotency_key="upload-1",
            ingest_source="fixture",
            archive_store=None,
            initiator=_CREATOR,
            event_context={"source": "other-fixture"},
            custody_mode=custody_mode,
        )


def test_small_collection_finalization_retries_same_original_after_database_contention(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = ArchiveFinalizationPipeline.advance
    attempts: list[ArchiveFinalizationPipeline] = []

    def transient_contention(owner: ArchiveFinalizationPipeline) -> bool:
        if len(attempts) < 3:
            attempts.append(owner)
            if len(attempts) <= 2:
                busy = sqlite3.OperationalError("injected transient database lock")
                busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
                raise OperationalError("injected finalization transaction", {}, busy)
        return original(owner)

    monkeypatch.setattr(ArchiveFinalizationPipeline, "advance", transient_contention)
    test_small_collection_moves_directly_from_source_unit_to_final_custody(
        tmp_path, "producer-retained", None, True
    )
    assert len(attempts) == 3
    assert attempts[0] is attempts[1] is attempts[2]


def test_closed_custody_transfer_keeps_lease_until_final_tail_is_custodied(
    tmp_path: Path,
) -> None:
    service, config = _service(tmp_path)
    content = b"tail remains producer dependent\n"
    sha256 = hashlib.sha256(content).hexdigest()
    opened = service.create_or_resume(
        idempotency_key="leased-final-tail",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode="custody-transfer",
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000003",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    _bind_primary(
        service,
        collection_id,
        "0000000000000000000000000000000000000000000000000000000000000003",
        content,
    )
    closing = service.complete(collection_id)
    assert closing["state"] == "closing"
    assert closing["custody"] == {"state": "pending", "files": 0, "bytes": 0}
    assert closing["upload_state_expires_at"] is not None

    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        upload.lease_expires_at = "2020-01-01T00:00:00.000000000Z"
    assert service.reap_expired_custody_transfers() == 1
    assert service.get(collection_id)["state"] == "orphaned"

    resumed = service.create_or_resume(
        idempotency_key="leased-final-tail",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode="custody-transfer",
    )
    assert resumed["state"] == "closing"
    assert resumed["archive_phase"] == "uploading"
    assert service.heartbeat(collection_id)["state"] == "closing"

    volume = service.list_volumes(collection_id)["volumes"][0]
    unit = volume["units"][0]
    service.upload_unit(
        collection_id,
        str(volume["volume_id"]),
        int(unit["unit"]),
        principal=_CREATOR,
        plan_sha256=str(volume["plan_sha256"]),
        content=content,
    )
    queued = service.get(collection_id)
    assert queued["state"] == "finalizing"
    assert queued["custody"] == {"state": "pending", "files": 0, "bytes": 0}
    _custody_until(service, collection_id, f"{3:064x}")
    assert service.get(collection_id)["custody"] == {"state": "complete"}
    assert queued["upload_state_expires_at"] is None


def test_custody_transfer_receipt_orphan_resume_and_guarded_discard(
    tmp_path: Path,
) -> None:
    policy = CollectionVolumePolicy(
        pack_source_bytes=1024,
        pack_artifacts=1,
        pack_member_bytes=1024,
        pack_part_plaintext_bytes=5 * 1024 * 1024,
        raw_volume_plaintext_bytes=5 * 1024 * 1024,
        raw_part_plaintext_bytes=5 * 1024 * 1024,
    )
    service, config, _resumable, _root = _service_with_archive_objects(
        tmp_path,
        policy=policy,
    )
    contents = {
        "0000000000000000000000000000000000000000000000000000000000000004": b"first",
        "0000000000000000000000000000000000000000000000000000000000000005": b"second",
    }
    opened = service.create_or_resume(
        idempotency_key="custody-transfer",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode="custody-transfer",
    )
    collection_id = int(opened["collection_id"])
    assert opened["custody_mode"] == "custody-transfer"
    assert opened["upload_state_expires_at"] is not None

    for path in contents:
        content = contents[path]
        service.register_artifacts(
            collection_id,
            (
                {
                    "artifact_id": path,
                    "bytes": str(len(content)),
                    "sha256": hashlib.sha256(content).hexdigest(),
                },
            ),
        )
    for artifact_id, content in contents.items():
        _bind_primary(service, collection_id, artifact_id, content)
    volume = service.list_volumes(collection_id)["volumes"][0]
    unit = volume["units"][0]
    service.upload_unit(
        collection_id,
        str(volume["volume_id"]),
        int(unit["unit"]),
        principal=_CREATOR,
        plan_sha256=str(volume["plan_sha256"]),
        content=b"".join(contents[str(source["artifact_id"])] for source in unit["sources"]),
    )
    _custody_until(service, collection_id, f"{4:064x}")
    files = service.list_artifacts(collection_id, page_size=100, position=None)["artifacts"]
    by_path = {str(item["artifact_id"]): item for item in files}
    assert (
        by_path["0000000000000000000000000000000000000000000000000000000000000004"][
            "custody_receipt"
        ]
        is not None
    )
    assert (
        by_path["0000000000000000000000000000000000000000000000000000000000000005"][
            "custody_receipt"
        ]
        is None
    )
    assert service.get(collection_id)["custody"] == {
        "state": "pending",
        "files": 1,
        "bytes": 5,
    }
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        assert (upload.artifact_count, upload.artifact_bytes) == (2, 11)
        assert (upload.safe_release_artifact_count, upload.safe_release_artifact_bytes) == (1, 5)

    service.require_read_access(collection_id, _DELETER)
    service.require_discard_access(collection_id, _DELETER)
    with pytest.raises(NotFound):
        service.require_read_access(collection_id, _OTHER_DELETER)
    with pytest.raises(NotFound):
        service.require_discard_access(collection_id, _OTHER_DELETER)
    assert (
        len(
            service.list(
                page_size=100,
                position=None,
                q=None,
                state=None,
                sort="id",
                order="asc",
                principal=_DELETER,
            )["uploads"]
        )
        == 1
    )
    assert (
        len(
            service.list(
                page_size=100,
                position=None,
                q=None,
                state=None,
                sort="id",
                order="asc",
                principal=_OTHER_DELETER,
            )["uploads"]
        )
        == 0
    )

    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        upload.lease_expires_at = "2020-01-01T00:00:00.000000000Z"
    assert service.reap_expired_custody_transfers() == 1
    assert service.get(collection_id)["state"] == "orphaned"
    assert service.reap_expired_custody_transfers() == 0

    resumed = service.create_or_resume(
        idempotency_key="custody-transfer",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode="custody-transfer",
    )
    assert resumed["state"] == "open"
    assert resumed["custody"] == {"state": "pending", "files": 1, "bytes": 5}
    assert service.plan_orphan_discard(collection_id)["status"] == "blocked"

    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        upload.lease_expires_at = "2020-01-01T00:00:00.000000000Z"
    assert service.reap_expired_custody_transfers() == 1
    execution_id = "a" * 64
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        upload.initiated_by_principal_id = f"processing:{execution_id}"
        session.add(
            CollectionProcessingClaimRecord(
                id="b" * 64,
                work_id="c" * 64,
                consumer_app="fixture-controller",
                consumer_key_id="fixture-key",
                purpose="fixture-operation",
                work_document_json="{}",
                work_document_sha256="d" * 64,
                execution_id=execution_id,
                state="active",
                fence=1,
                expires_at="2099-01-01T00:00:00.000000000Z",
                created_at="2026-08-25T00:00:00.000000000Z",
                updated_at="2026-08-25T00:00:00.000000000Z",
            )
        )
    active_plan = service.plan_orphan_discard(collection_id)
    assert active_plan["status"] == "blocked"
    assert active_plan["challenge"] is None
    assert "owning processing claim remains active" in str(active_plan["blockers"])
    with session_scope(make_session_factory(config.database_url)) as session:
        claim = session.get(CollectionProcessingClaimRecord, "b" * 64)
        assert claim is not None
        claim.expires_at = "2020-01-01T00:00:00.000000000Z"
    plan = service.plan_orphan_discard(collection_id)
    assert plan["status"] == "ready"
    assert "permanently destroys" in str(plan["warning"])
    result = service.discard_orphan(collection_id, challenge=str(plan["challenge"]))
    assert result == {
        "status": "discarded",
        "collection_id": str(collection_id),
        "files": 2,
        "bytes": 11,
        "custody": {"state": "pending", "files": 1, "bytes": 5},
        "archive_objects": 1,
    }
    with pytest.raises(NotFound):
        service.get(collection_id)


def test_failed_orphan_cleanup_remains_visible_and_exactly_retryable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service, config = _service(tmp_path)
    opened = service.create_or_resume(
        idempotency_key="failed-discard",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
        custody_mode="custody-transfer",
    )
    collection_id = int(opened["collection_id"])
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        upload.lease_expires_at = "2020-01-01T00:00:00.000000000Z"
    assert service.reap_expired_custody_transfers() == 1
    store = service._archive_stores.require("archive").store  # noqa: SLF001
    original = store.discard_collection_archive_upload
    monkeypatch.setattr(
        store,
        "discard_collection_archive_upload",
        lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("provider cleanup failed")),
    )
    plan = service.plan_orphan_discard(collection_id)

    with pytest.raises(RuntimeError, match="provider cleanup failed"):
        service.discard_orphan(collection_id, challenge=str(plan["challenge"]))

    retained = service.get(collection_id)
    assert retained["state"] == "orphaned"
    assert retained["latest_failure"] == "provider cleanup failed"
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        upload.state = "discarding"
    assert service.requeue_interrupted_orphan_discards_for_startup() == 1
    assert service.get(collection_id)["state"] == "orphaned"
    monkeypatch.setattr(store, "discard_collection_archive_upload", original)
    retry = service.plan_orphan_discard(collection_id)
    assert (
        service.discard_orphan(collection_id, challenge=str(retry["challenge"]))["status"]
        == "discarded"
    )


def test_completion_defers_canonical_identity_to_bounded_server_finalization(
    tmp_path: Path,
) -> None:
    service, config = _service(tmp_path)
    files = tuple(
        {
            "artifact_id": f"{index:064x}",
            "bytes": str(index),
            "sha256": hashlib.sha256(f"payload-{index}".encode()).hexdigest(),
        }
        for index in range(513)
    )
    opened = service.create_or_resume(
        idempotency_key="bounded-completion",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    for start in range(0, len(files), 64):
        service.register_artifacts(collection_id, files[start : start + 64])
    result = service.complete(collection_id)

    assert result["state"] == "uploading"
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        checkpoint = parse_incremental_volume_planner_checkpoint(upload.planner_checkpoint_json)
        assert checkpoint.closed is True
        assert checkpoint.artifacts_seen == len(files)
        assert upload.catalog_artifact_set_identity is None
        assert upload.catalog_phase == "artifact-set-identity"


def test_server_owned_membership_is_independent_of_registration_order(
    tmp_path: Path,
) -> None:
    contents = {
        "0000000000000000000000000000000000000000000000000000000000000006": b"first\n",
        "0000000000000000000000000000000000000000000000000000000000000007": b"middle\n",
        "0000000000000000000000000000000000000000000000000000000000000008": b"last\n",
    }

    def publish(order: tuple[str, ...], key: str) -> tuple[dict[str, object], str]:
        service, config = _service(tmp_path / key)
        opened = service.create_or_resume(
            idempotency_key=key,
            ingest_source="fixture",
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
        )
        collection_id = int(opened["collection_id"])
        for path in order:
            content = contents[path]
            service.register_artifacts(
                collection_id,
                (
                    {
                        "artifact_id": path,
                        "bytes": str(len(content)),
                        "sha256": hashlib.sha256(content).hexdigest(),
                    },
                ),
            )
        for artifact_id, content in contents.items():
            _bind_primary(service, collection_id, artifact_id, content)
        service.complete(collection_id)
        for volume in service.list_volumes(collection_id)["volumes"]:
            for unit in volume["units"]:
                payload = b"".join(
                    contents[str(source["artifact_id"])][
                        int(source["offset"]) : int(source["offset"]) + int(source["bytes"])
                    ]
                    for source in unit["sources"]
                )
                service.upload_unit(
                    collection_id,
                    str(volume["volume_id"]),
                    int(unit["unit"]),
                    principal=_CREATOR,
                    plan_sha256=str(volume["plan_sha256"]),
                    content=payload,
                )
        tree_sha256: str | None = None
        for _ in range(256):
            result = service.get(collection_id)
            if result["state"] == "finalized":
                break
            drive_finalization_turn(service)
            with session_scope(make_session_factory(config.database_url)) as session:
                upload = session.get(CollectionUploadRecord, collection_id)
                if upload is not None and upload.archive_tree_sha256 is not None:
                    tree_sha256 = upload.archive_tree_sha256
        else:
            raise AssertionError("bounded finalization did not terminate")
        assert tree_sha256 is not None
        return result, tree_sha256

    forward, forward_tree = publish(tuple(contents), "server-membership-forward")
    shuffled, shuffled_tree = publish(tuple(reversed(contents)), "server-membership-shuffled")
    expected = artifact_set_identity(
        ArtifactMemberIdentityDocument(
            artifact_id=artifact_id,
            bytes=str(len(content)),
            sha256=hashlib.sha256(content).hexdigest(),
        )
        for artifact_id, content in contents.items()
    )

    assert forward["artifact_set_identity"] == shuffled["artifact_set_identity"] == expected
    assert forward_tree == shuffled_tree == expected


def test_completion_requires_volume_plans_to_match_registered_artifact_identities(
    tmp_path: Path,
) -> None:
    service, config = _service(tmp_path)
    content = b"current registered payload\n"
    sha256 = hashlib.sha256(content).hexdigest()
    opened = service.create_or_resume(
        idempotency_key="stale-plan-upload",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000002",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        assert upload is not None
        checkpoint = parse_incremental_volume_planner_checkpoint(upload.planner_checkpoint_json)
        upload.planner_checkpoint_json = incremental_volume_planner_checkpoint_bytes(
            replace(
                checkpoint,
                pending_pack_artifacts=(
                    ArchiveArtifact(
                        artifact_id="0000000000000000000000000000000000000000000000000000000000000002",
                        bytes=len(content),
                        sha256="b" * 64,
                    ),
                ),
            )
        ).decode("utf-8")

    with pytest.raises(Conflict, match="volume plans differ from registered artifacts"):
        service.complete(collection_id)


def test_raw_upload_units_expose_the_registered_source_identity(tmp_path: Path) -> None:
    part_bytes = 5 * 1024 * 1024
    policy = CollectionVolumePolicy(
        pack_source_bytes=1,
        pack_artifacts=1,
        pack_member_bytes=1,
        pack_part_plaintext_bytes=part_bytes,
        raw_volume_plaintext_bytes=part_bytes,
        raw_part_plaintext_bytes=part_bytes,
    )
    service, _config, _resumable, _root = _service_with_archive_objects(tmp_path, policy=policy)
    content = b"raw payload"
    sha256 = hashlib.sha256(content).hexdigest()
    part_count, part_commitment = ordered_raw_part_commitment((sha256,))
    opened = service.create_or_resume(
        idempotency_key="raw-source-identity",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000009",
                "bytes": str(len(content)),
                "sha256": sha256,
                "raw_parts": {
                    "part_plaintext_bytes": str(part_bytes),
                    "part_count": str(part_count),
                    "ordered_sha256": part_commitment,
                },
            },
        ),
    )
    service.register_raw_part_digests(
        collection_id,
        CollectionUploadRawDigestBatchDocument(
            artifact_id="0000000000000000000000000000000000000000000000000000000000000009",
            first_part="0",
            sha256s=[sha256],
        ),
    )
    service.complete(collection_id)

    volume = service.list_volumes(collection_id)["volumes"][0]
    assert volume["kind"] == "segment"
    assert volume["units"][0]["sources"] == [
        {
            "artifact_id": "0000000000000000000000000000000000000000000000000000000000000009",
            "offset": "0",
            "bytes": str(len(content)),
            "artifact_sha256": sha256,
        }
    ]


def test_startup_reconciles_interrupted_finalization_from_its_durable_checkpoint(
    tmp_path: Path,
) -> None:
    service, config = _service(tmp_path)
    content = b"restart-safe direct final archive\n"
    sha256 = hashlib.sha256(content).hexdigest()
    opened = service.create_or_resume(
        idempotency_key="restart-upload",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        (
            {
                "artifact_id": "0000000000000000000000000000000000000000000000000000000000000002",
                "bytes": str(len(content)),
                "sha256": sha256,
            },
        ),
    )
    _bind_primary(
        service,
        collection_id,
        "0000000000000000000000000000000000000000000000000000000000000002",
        content,
    )
    service.complete(collection_id)
    volume = service.list_volumes(collection_id)["volumes"][0]
    service.upload_unit(
        collection_id,
        str(volume["volume_id"]),
        0,
        principal=_CREATOR,
        plan_sha256=str(volume["plan_sha256"]),
        content=content,
    )

    with session_scope(make_session_factory(config.database_url)) as session:
        upload = session.get(CollectionUploadRecord, collection_id)
        stored_volume = session.get(
            CollectionArchiveObjectUploadRecord,
            (collection_id, str(volume["volume_id"])),
        )
        assert upload is not None
        assert stored_volume is not None
        assert stored_volume.checkpoint_json is not None
        stored_volume.sealed_receipt_json = None
        upload.state = "finalizing"
        upload.archive_phase = "finalizing"
        upload.archive_next_attempt_at = None

    assert service.requeue_interrupted_finalizations_for_startup() == 1
    recovered = service.get(collection_id)
    assert recovered["state"] == "finalizing"
    assert recovered["archive_phase"] == "retry_wait"
    assert recovered["latest_failure"] == "archive finalization interrupted before completion"
    assert recovered["archive_next_attempt_at"] is not None
    assert _process_until(service, collection_id)["state"] == "finalized"


def test_payload_seal_progress_survives_stale_sessions_and_repeated_receipts(tmp_path):
    service, _config, _resumable, _root = _service_with_archive_objects(
        tmp_path,
        policy=CollectionVolumePolicy(
            pack_source_bytes=1024,
            pack_artifacts=1,
            pack_member_bytes=1024,
            pack_part_plaintext_bytes=65536,
            raw_volume_plaintext_bytes=65536,
            raw_part_plaintext_bytes=65536,
        ),
    )
    opened = service.create_or_resume(
        idempotency_key="concurrent-payload-seals",
        ingest_source="fixture",
        archive_store=None,
        initiator=_CREATOR,
        event_context=None,
    )
    collection_id = int(opened["collection_id"])
    service.register_artifacts(
        collection_id,
        (
            {"artifact_id": "a" * 64, "bytes": "2", "sha256": hashlib.sha256(b"aa").hexdigest()},
            {"artifact_id": "b" * 64, "bytes": "3", "sha256": hashlib.sha256(b"bbb").hexdigest()},
        ),
    )
    service.complete(collection_id)
    factory = service._session_factory
    with session_scope(factory) as session:
        volumes = list(
            session.scalars(
                select(CollectionArchiveObjectUploadRecord)
                .where(CollectionArchiveObjectUploadRecord.collection_id == collection_id)
                .order_by(CollectionArchiveObjectUploadRecord.sequence)
            )
        )
        assert len(volumes) == 2
        volume_ids = tuple(volume.object_id for volume in volumes)
        # This transaction fixture supplies sealed rows to the accounting
        # boundary; it does not claim a verified archive or custody receipt.
        for volume in volumes:
            volume.state = "sealed"
            volume.sealed_receipt_json = "{}"
    with factory() as first, factory() as second:
        first_upload = first.get(CollectionUploadRecord, collection_id)
        second_upload = second.get(CollectionUploadRecord, collection_id)
        stale_members = list(
            second.scalars(
                select(CollectionUploadArtifactRecord).where(
                    CollectionUploadArtifactRecord.collection_id == collection_id
                )
            )
        )
        assert all(member.payload_sealed_at is None for member in stale_members)
        _record_payload_custody_progress(
            first,
            first_upload,
            first.get(CollectionArchiveObjectUploadRecord, (collection_id, volume_ids[0])),
            now="2026-01-01T00:00:00Z",
        )
        assert (
            first_upload.payload_sealed_artifact_count,
            first_upload.payload_sealed_artifact_bytes,
        ) == (1, 2)
        first.commit()
        assert second_upload.payload_sealed_artifact_count == 0
        _record_payload_custody_progress(
            second,
            second_upload,
            second.get(CollectionArchiveObjectUploadRecord, (collection_id, volume_ids[1])),
            now="2026-01-01T00:00:01Z",
        )
        assert (
            second_upload.payload_sealed_artifact_count,
            second_upload.payload_sealed_artifact_bytes,
        ) == (2, 5)
        second.commit()
        with session_scope(factory) as observed:
            upload = observed.get(CollectionUploadRecord, collection_id)
            assert (upload.payload_sealed_artifact_count, upload.payload_sealed_artifact_bytes) == (
                2,
                5,
            )
        # The stale member object still says unsealed. The durable conditional
        # transition must reject accounting the first member a second time.
        assert stale_members[0].payload_sealed_at is None
        _record_payload_custody_progress(
            second,
            second_upload,
            second.get(CollectionArchiveObjectUploadRecord, (collection_id, volume_ids[0])),
            now="2026-01-01T00:00:02Z",
        )
        second.commit()
    with session_scope(factory) as observed:
        upload = observed.get(CollectionUploadRecord, collection_id)
        assert (upload.payload_sealed_artifact_count, upload.payload_sealed_artifact_bytes) == (
            2,
            5,
        )
        assert all(
            member.payload_sealed_at is not None
            for member in observed.scalars(
                select(CollectionUploadArtifactRecord).where(
                    CollectionUploadArtifactRecord.collection_id == collection_id
                )
            )
        )


@pytest.mark.parametrize("enabled", [False, True])
def test_upload_progress_selection_controls_archive_aggregate_query(tmp_path, enabled) -> None:
    from sqlalchemy import event

    service, _config, _resumable, _root = _service_with_archive_objects(
        tmp_path, progress_reporting_enabled=enabled
    )
    statements = []
    engine = service._session_factory.kw["bind"]

    def observe(_connection, _cursor, statement, _parameters, _context, _many):
        if "sum(" in statement.lower() and "archive_object_uploads" in statement.lower():
            statements.append(statement)

    event.listen(engine, "before_cursor_execute", observe)
    try:
        opened = service.create_or_resume(
            idempotency_key="reporting",
            ingest_source="fixture",
            description=None,
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
        )
        selected = service.get(int(opened["collection_id"]))
        assert selected["state"] == "open"
        assert "custody" in selected
        assert ("archive_uploaded_bytes" in selected) is enabled
        assert bool(statements) is enabled
    finally:
        event.remove(engine, "before_cursor_execute", observe)
        service.close()
