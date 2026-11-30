from __future__ import annotations

import hashlib
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from riverhog_age import decrypt_age_scrypt
from riverhog_archive_contracts import (
    MEMBER_HISTORY_IMPORTS_SCHEMA,
    ProvenancePayload,
    ProvenanceVolumeDocument,
    RecordPage,
    RecordSetCommitment,
)
from riverhog_client.canonical_production import ProducerAttribution, build_member_journal
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_base import Base
from riverhog_core.catalog_db import make_session_factory, session_scope
from riverhog_core.catalog_models import (
    CollectionArchiveObjectUploadRecord,
    CollectionUploadArtifactProvenanceBindingRecord,
    CollectionUploadArtifactRecord,
    CollectionUploadArtifactVolumeRecord,
    CollectionUploadProvenanceJournalChunkRecord,
    CollectionUploadProvenanceJournalRecord,
    CollectionUploadRecord,
    StorageIncarnationRecord,
)
from riverhog_core.checkpoint_sha256 import CheckpointSHA256
from riverhog_core.collection_plan import CollectionVolumePolicy
from riverhog_core.incremental_plan import (
    IncrementalVolumePlannerCheckpoint,
    incremental_volume_planner_checkpoint_bytes,
)
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services.archive_write_admission import initialize_archive_write_control
from riverhog_core.services.collection_uploads import (
    SqlAlchemyCollectionUploadService,
    _artifact_payload,
    _custody_stats,
    _record_payload_custody_progress,
    admission_provenance_catalog,
)
from riverhog_core.services.upload_journal_result_receiving import UploadJournalResultResources
from riverhog_protocol import (
    ArtifactId,
    ArtifactMemberIdentityDocument,
    CollectionUploadArtifactCustodyReceiptDocument,
)
from riverhog_protocol.collection_completion import (
    COMPLETION_REQUIRED_RECORD_KINDS,
    CollectionCompletionRequirementDocument,
)
from riverhog_protocol.errors import Conflict
from riverhog_provenance import BoundedSourceObserver, BytesSource, JournalValidationSession
from sqlalchemy import select

from tests.support.finalization import drive_custody_turn, select_custody_source
from tests.unit.archive_object_fixtures import MemoryArchiveStore, archive_store_binding
from tests.unit.db_helpers import sqlite_url


def _construction(
    tmp_path: Path,
    requirement: CollectionCompletionRequirementDocument | None = None,
    *,
    database_url: str | None = None,
) -> SimpleNamespace:
    config = RuntimeConfig.for_testing(
        database_url=database_url or sqlite_url(tmp_path / "custody.db"),
        archive_scrypt_work_factor=1,
        **(
            {"journal_validation_workspace": tmp_path / "journal-validation"}
            if database_url
            else {}
        ),
    )
    factory = make_session_factory(config.database_url)
    engine = factory.kw["bind"]
    Base.metadata.create_all(engine)
    incarnation_id = str(uuid.uuid4())
    member_id = "a" * 64
    context = f"urn:uuid:{uuid.uuid4()}"
    # The registered fixity is the measured payload identity.
    member_sha256 = hashlib.sha256(b"one").hexdigest()
    primary = build_member_journal(
        member=ArtifactMemberIdentityDocument.model_validate(
            {"artifact_id": member_id, "bytes": "3", "sha256": member_sha256}
        ),
        observation=BoundedSourceObserver().observe(BytesSource(b"one")),
        delivery_context_id=context,
        attribution=ProducerAttribution(
            "fixture", "fixture/v1", "1", "event", "fixture", {}, "1" * 64, requirement
        ),
        materialization_hint=None,
        output_id=None if requirement is None else "output:one",
    )
    # This is the same Native validation the fixture previously used to obtain
    # its summary. Keep its actual semantic transition count to bound the later
    # retained-source driver, instead of guessing a fixed iteration allowance.
    with JournalValidationSession(
        (primary.content,), attempt_id=uuid.uuid4().hex, require_profiles=False
    ) as reference:
        native_turns = 1
        while not reference.advance().complete:
            native_turns += 1
        summary = reference.result()
    frame_count = len(summary.frames)
    assertion_count = sum(
        len(rows)
        for frame in summary.frames
        for rows in frame.document["body"].get("assertions", {}).values()
    )
    # Capture, epoch scan, topology, union, rank and replay each have a finite
    # admit/finish pair and visit only these fixture frames/assertions. Each
    # retained input frame also has one scan and one synchronize transition.
    validation_turns = native_turns + 2 * frame_count + 2 * 6 * (frame_count + assertion_count + 1)
    with session_scope(factory) as session:
        existing = session.scalar(
            select(StorageIncarnationRecord.id).where(
                StorageIncarnationRecord.kind == "archive",
                StorageIncarnationRecord.name == "archive",
                StorageIncarnationRecord.state == "bound",
            )
        )
        if existing is not None:
            incarnation_id = existing
        else:
            session.add(
                StorageIncarnationRecord(
                    id=incarnation_id,
                    kind="archive",
                    name="archive",
                    state="bound",
                    created_at="2026-01-01T00:00:00Z",
                )
            )
        session.flush()
        session.add(
            CollectionUploadRecord(
                collection_id=1,
                idempotency_key="one",
                creation_identity_sha256="1" * 64,
                initial_tag_set_identity="2" * 64,
                archive_generation="3" * 64,
                encryption_format="age-scrypt/v1",
                passphrase_id=config.archive_active_passphrase_id,
                archive_store="archive",
                archive_incarnation_id=incarnation_id,
                opened_at="2026-01-01T00:00:00Z",
                last_activity_at="2026-01-01T00:00:00Z",
                archive_phase_updated_at="2026-01-01T00:00:00Z",
                archive_storage_prefix="collection/1",
                planner_checkpoint_json=incremental_volume_planner_checkpoint_bytes(
                    IncrementalVolumePlannerCheckpoint(
                        policy=CollectionVolumePolicy(),
                        next_artifact_order=1,
                        next_sequence=2,
                        artifacts_seen=1,
                        bytes_seen=3,
                    )
                ).decode(),
                planner_next_sequence=2,
                state="open",
                artifact_count=1,
                artifact_bytes=3,
                delivery_context_id=context,
                completion_requirement_json=None
                if requirement is None
                else requirement.model_dump_json(),
            )
        )
        session.add(
            CollectionUploadArtifactRecord(
                collection_id=1,
                artifact_id=member_id,
                artifact_order=0,
                bytes=3,
                sha256=member_sha256,
            )
        )
        session.flush()
        upload = session.get(CollectionUploadRecord, 1)
        assert upload is not None
        initialize_archive_write_control(session, upload)
        session.add(
            CollectionUploadProvenanceJournalRecord(
                collection_id=1,
                journal_id=summary.journal_id,
                bytes=len(primary.content),
                sha256=hashlib.sha256(primary.content).hexdigest(),
                state="sealed",
                accepted_bytes=len(primary.content),
                next_chunk_ordinal=1,
                content_hash_state=CheckpointSHA256().export_state(),
                terminal_entry_id=summary.anchor["through"]["entry_id"],
                terminal_sequence=int(summary.anchor["through"]["sequence"]),
                terminal_json_sha256=summary.anchor["through"]["json_sha256"],
            )
        )
        session.flush()
        session.add(
            CollectionUploadProvenanceJournalChunkRecord(
                collection_id=1,
                journal_id=summary.journal_id,
                ordinal=0,
                byte_offset=0,
                content=primary.content,
            )
        )
        binding = primary.binding
        session.add(
            CollectionUploadArtifactProvenanceBindingRecord(
                collection_id=1,
                artifact_id=member_id,
                journal_id=binding.journal.journal_id,
                through_entry_id=binding.journal.through.entry_id,
                through_sequence=binding.journal.through.sequence,
                through_json_sha256=binding.journal.through.json_sha256,
                prefix_sha256=binding.journal.prefix_sha256,
                prefix_bytes=binding.journal.prefix_bytes,
                delivery_association_id=binding.delivery_association_id,
            )
        )
        for sequence in range(2):
            volume_id = f"segment-{'0' * 63}{sequence}"
            session.add(
                CollectionArchiveObjectUploadRecord(
                    collection_id=1,
                    object_id=volume_id,
                    sequence=sequence,
                    kind="segment",
                    relative_path=f"volumes/{volume_id}.age",
                    object_path=f"collection/1/volumes/{volume_id}.age",
                    plaintext_bytes=2,
                    source_bytes=2,
                    source_artifact_id=member_id,
                    source_first_part=sequence,
                    source_part_count=1,
                    unit_plaintext_bytes=2,
                    plan_json="{}",
                    plan_sha256="6" * 64,
                    state="planned",
                    uploaded_bytes=0,
                    uploaded_units=0,
                    total_units=1,
                    updated_at="2026-01-01T00:00:00Z",
                )
            )
        session.flush()
        for sequence in range(2):
            session.add(
                CollectionUploadArtifactVolumeRecord(
                    collection_id=1,
                    artifact_id=member_id,
                    object_id=f"segment-{'0' * 63}{sequence}",
                )
            )
    backing = MemoryArchiveStore()
    binding = archive_store_binding(backing, incarnation_id=incarnation_id)
    store = binding.immutable_objects
    service = SqlAlchemyCollectionUploadService(
        config,
        ArchiveStoreRegistry({"archive": binding}),
        session_factory=factory,
    )
    # Custody consumes the actual accepted Native result, including its current
    # source job and original result receiving, just as a normal sealed upload.
    digest = CheckpointSHA256()
    digest.update(primary.content)
    with session_scope(factory) as session:
        row = session.get(CollectionUploadProvenanceJournalRecord, (1, summary.journal_id))
        row.state = "accepting"
        row.content_hash_state = digest.export_state()
    service.seal_provenance_journal(1, summary.journal_id)
    for _ in range(validation_turns):
        status = service.get_provenance_journal(1, summary.journal_id)
        if status["state"] in {"sealed", "failed"}:
            assert status["state"] == "sealed", status["failure"]
            break
        service.process_due_provenance_journal_validations()
    else:
        raise AssertionError("fixture Native validation did not finish")
    resources = UploadJournalResultResources(service._journal_storage.journal)
    try:
        # Namespace/source preparation plus the five producer phases; each
        # producer frontier is bounded by this fixture's original assertions.
        for _ in range(2 * frame_count + 6 + 5 * (assertion_count + 1)):
            with session_scope(factory) as session:
                upload = session.get(CollectionUploadRecord, 1)
                result = service._primary_facts.verify(
                    session,
                    upload,
                    member=ArtifactMemberIdentityDocument.model_validate(
                        {
                            "artifact_id": member_id,
                            "bytes": "3",
                            "sha256": member_sha256,
                        }
                    ),
                    binding=primary.binding,
                    result_resources=resources,
                    catalog=admission_provenance_catalog(),
                )
            if result is not None:
                break
        else:
            raise AssertionError("fixture primary preparation did not finish")
    finally:
        resources.close()
        summary.close()
    return SimpleNamespace(
        service=service,
        factory=factory,
        config=config,
        store=store,
        backing=backing,
        binding=binding,
        primary=primary,
        member_id=member_id,
    )


def test_source_custody_precedes_final_roots_and_reuses_encrypted_primary(tmp_path: Path) -> None:
    f = _construction(tmp_path)
    service, factory, member_id = f.service, f.factory, f.member_id
    with session_scope(factory) as session:
        upload = session.get(CollectionUploadRecord, 1)
        first = session.get(CollectionArchiveObjectUploadRecord, (1, "segment-" + "0" * 64))
        assert upload is not None and first is not None
        first.state = "sealed"
        first.sealed_receipt_json = '{"sealed":true}'
        _record_payload_custody_progress(session, upload, first, now="2026-01-01T00:01:00Z")
        assert upload.payload_sealed_artifact_count == 0
    with session_scope(factory) as session:
        upload = session.get(CollectionUploadRecord, 1)
        second = session.get(CollectionArchiveObjectUploadRecord, (1, "segment-" + "0" * 63 + "1"))
        assert upload is not None and second is not None
        second.state = "sealed"
        second.sealed_receipt_json = '{"sealed":true}'
        _record_payload_custody_progress(session, upload, second, now="2026-01-01T00:02:00Z")
        assert upload.payload_sealed_artifact_count == 1
        artifact = session.get(CollectionUploadArtifactRecord, (1, member_id))
        assert artifact is not None
        assert _artifact_payload(artifact)["custody_receipt"] is None
        assert _artifact_payload(artifact)["payload_sealed"] is True
        assert _custody_stats(session, 1) == (0, 0)
    assert drive_custody_turn(service) == 1  # encrypted primary bytes
    assert drive_custody_turn(service) == 1  # early receipt
    assert drive_custody_turn(service) == 0
    with session_scope(factory) as session:
        row = session.scalar(select(CollectionUploadArtifactRecord))
        upload = session.get(CollectionUploadRecord, 1)
        assert upload is not None and upload.final_authority_json is None
        assert row is not None and row.custody_receipt_json is not None
        receipt = CollectionUploadArtifactCustodyReceiptDocument.model_validate_json(
            row.custody_receipt_json
        )
        assert receipt.primary == f.primary.binding
        assert receipt.completion_requirement_sha256 is None
        assert receipt.archive_object_count == 2
        assert receipt.selection_policy == "riverhog-early-custody-selection/v1"
        assert receipt.early_inputs is None
        assert _custody_stats(session, 1) == (1, 3)
    path, stored = next(iter(f.store.objects.items()))
    ciphertext = stored.content
    passphrase = f.config.archive_passphrase_for(f.config.archive_active_passphrase_id)
    assert decrypt_age_scrypt(ciphertext, passphrase) == f.primary.content
    document = ProvenanceVolumeDocument(
        archive_generation="3" * 64,
        artifact_set_sha256="4" * 64,
        sequence=0,
        payload=ProvenancePayload(
            "journal", 0, len(f.primary.content), hashlib.sha256(f.primary.content).hexdigest()
        ),
        journal_id=f.primary.journal_id,
        journal_offset=0,
        journal_bytes=len(f.primary.content),
        journal_sha256=hashlib.sha256(f.primary.content).hexdigest(),
    )
    final = ArchiveProvenancePublisher(
        object_store=f.store, passphrase=passphrase, scrypt_log_n=1
    ).publish_volume(
        archive_storage_prefix="collection/1", document=document, payload=f.primary.content
    )
    assert path == "collection/1/" + final.payload.relative_path
    assert f.store.objects[path].content == ciphertext
    with pytest.raises(Conflict, match="acknowledged early custody"):
        service.set_member_history_inputs(
            1, ArtifactId(member_id), RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
        )


def _seal_payload(f: SimpleNamespace) -> None:
    with session_scope(f.factory) as session:
        upload = session.get(CollectionUploadRecord, 1)
        assert upload is not None
        for volume in session.scalars(select(CollectionArchiveObjectUploadRecord)):
            volume.state = "sealed"
            volume.sealed_receipt_json = '{"sealed":true}'
        session.flush()
        for volume in session.scalars(select(CollectionArchiveObjectUploadRecord)):
            _record_payload_custody_progress(session, upload, volume, now="2026-01-01T00:01:00Z")


def test_execution_early_custody_requires_input_selection_and_keeps_completion_pending(
    tmp_path: Path,
) -> None:
    requirement = CollectionCompletionRequirementDocument(
        execution_id="a" * 64,
        execution_envelope_sha256="b" * 64,
        controller_evidence_sha256="c" * 64,
        record_kinds=COMPLETION_REQUIRED_RECORD_KINDS,
    )
    f = _construction(tmp_path, requirement)
    _seal_payload(f)
    assert not drive_custody_turn(f.service)
    inputs = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
    f.service.stage_history_structure(1, RecordPage(inputs, 0, (), True).to_json_bytes())
    f.service.set_member_history_inputs(1, ArtifactId(f.member_id), inputs)
    assert drive_custody_turn(f.service)
    assert drive_custody_turn(f.service)
    assert drive_custody_turn(f.service)
    with session_scope(f.factory) as session:
        row = session.get(CollectionUploadArtifactRecord, (1, f.member_id))
        assert row is not None and row.custody_receipt_json is not None
        receipt = CollectionUploadArtifactCustodyReceiptDocument.model_validate_json(
            row.custody_receipt_json
        )
        assert receipt.completion_requirement_sha256 == requirement.identity
        assert _custody_stats(session, 1) == (1, 3)
    with pytest.raises(Conflict, match="completion"):
        f.service._stage_next_member_histories(1)


@pytest.mark.parametrize("committed", (False, True))
def test_lost_closed_custody_report_ack_reuses_durable_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, committed: bool
) -> None:
    from tests.unit.test_archive_provenance_journal_writer import _lose_ack

    f = _construction(tmp_path)
    try:
        _seal_payload(f)
        with _lose_ack(monkeypatch, "report", committed):
            with pytest.raises(OSError, match="injected journal writer"):
                drive_custody_turn(f.service)
        original = f.service._archive_finalizers._contexts[1].owner
        ciphertexts = {path: value.content for path, value in f.store.objects.items()}
        assert ciphertexts and original.has_pending
        assert drive_custody_turn(f.service)
        assert drive_custody_turn(f.service)
        assert {path: value.content for path, value in f.store.objects.items()} == ciphertexts
        with session_scope(f.factory) as session:
            assert _custody_stats(session, 1) == (1, 3)
    finally:
        f.service._archive_execution.close()
        f.factory.kw["bind"].dispose()


def test_unknown_custody_execution_retains_bytes_without_releasing_or_reissuing(
    tmp_path: Path,
) -> None:
    f = _construction(tmp_path)
    try:
        _seal_payload(f)

        class LostResponseStore(MemoryArchiveStore):
            calls = 0

            def put_immutable_object(self, **kwargs):
                self.calls += 1
                receipt = super().put_immutable_object(**kwargs)
                if self.calls == 1:
                    raise OSError("lost durable-store response")
                return receipt

        backing = LostResponseStore()
        binding = archive_store_binding(backing, incarnation_id=f.binding.incarnation_id)
        store = binding.immutable_objects
        f.service._archive_stores = ArchiveStoreRegistry({"archive": binding})
        with pytest.raises(Conflict, match="original archive metadata execution remains unknown"):
            drive_custody_turn(f.service)
        context = f.service._archive_finalizers._contexts[1]
        original = context.owner
        ciphertexts = {path: value.content for path, value in store.objects.items()}
        assert ciphertexts and backing.calls == 1 and original.has_pending
        with pytest.raises(Conflict, match="original archive metadata execution remains unknown"):
            drive_custody_turn(f.service)
        assert context.owner is original and original.has_pending and backing.calls == 1
        assert {path: value.content for path, value in store.objects.items()} == ciphertexts
        with session_scope(f.factory) as session:
            assert _custody_stats(session, 1) == (0, 0)
            row = session.get(CollectionUploadArtifactRecord, (1, f.member_id))
            assert row.custody_receipt_json is None
    finally:
        f.service._archive_execution.close()
        f.factory.kw["bind"].dispose()


@pytest.mark.parametrize("processing", [False, True])
def test_verified_custody_selection_performs_no_provider_or_receipt_execution(
    tmp_path: Path, processing: bool
) -> None:
    requirement = (
        CollectionCompletionRequirementDocument(
            execution_id="a" * 64,
            execution_envelope_sha256="b" * 64,
            controller_evidence_sha256="c" * 64,
            record_kinds=COMPLETION_REQUIRED_RECORD_KINDS,
        )
        if processing
        else None
    )
    f = _construction(tmp_path, requirement)
    assert select_custody_source(f.service, 1, f.member_id) is None
    _seal_payload(f)
    if processing:
        assert select_custody_source(f.service, 1, f.member_id) is None
        inputs = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
        f.service.stage_history_structure(1, RecordPage(inputs, 0, (), True).to_json_bytes())
        f.service.set_member_history_inputs(1, ArtifactId(f.member_id), inputs)
    expected = ["structure", "journal", "receipt"] if processing else ["journal", "receipt"]
    for kind in expected:
        stored = dict(f.store.objects)
        selection = select_custody_source(f.service, 1, f.member_id)
        assert selection is not None
        assert selection.collection_id == 1 and selection.artifact_id == f.member_id
        assert (selection.structure_object_id is not None) == (kind == "structure")
        assert (selection.journal_range is not None) == (kind == "journal")
        assert (selection.receipt_source is not None) == (kind == "receipt")
        assert f.store.objects == stored
        with session_scope(f.factory) as session:
            row = session.get(CollectionUploadArtifactRecord, (1, f.member_id))
            assert row is not None and row.custody_receipt_json is None
            assert _custody_stats(session, 1) == (0, 0)
        assert drive_custody_turn(f.service)
    assert select_custody_source(f.service, 1, f.member_id) is None
    with session_scope(f.factory) as session:
        assert _custody_stats(session, 1) == (1, 3)
