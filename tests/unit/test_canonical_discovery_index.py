from __future__ import annotations

import hashlib
import sqlite3
import uuid

import pytest
from riverhog_archive_contracts import provenance_structure_identity
from riverhog_canonical_json import canonical_json_bytes
from riverhog_client.canonical_production import ProducerAttribution, build_member_journal
from riverhog_core.canonical_discovery_index import (
    StaleIndexBuild,
    begin_index_build,
    complete_index_build,
    publish_index_build,
    stage_assertion_page,
    stage_entry_page,
    stage_member,
    stage_membership_page,
    stage_snapshot_header,
)
from riverhog_core.canonical_discovery_relevance import member_relevance, relevance_row_keys
from riverhog_core.canonical_discovery_rows import iter_index_assertions
from riverhog_core.catalog_db import Base, create_catalog_engine
from riverhog_core.catalog_models import (
    CollectionRecord,
    CollectionUploadArtifactProvenanceBindingRecord,
    CollectionUploadArtifactRecord,
    CollectionUploadMemberHistoryRecord,
    CollectionUploadProvenanceJournalChunkRecord,
    CollectionUploadProvenanceJournalRecord,
    CollectionUploadProvenanceStructureRecord,
    CollectionUploadRecord,
    StorageIncarnationRecord,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexAssertionRecord,
    CollectionProvenanceIndexMembershipRecord,
    CollectionProvenanceIndexStateRecord,
    CollectionProvenanceIndexTextChunkRecord,
    CollectionProvenanceIndexValueRecord,
)
from riverhog_core.services.collection_uploads import _advance_catalog_canonical_index
from riverhog_core.services.upload_journal_result_receiving import UploadJournalResultResources
from riverhog_protocol import ArtifactMemberIdentityDocument, collection_tag_set_identity
from riverhog_protocol.collection_production_provenance import collection_production_contract
from riverhog_provenance import (
    BoundedSourceObserver,
    BytesSource,
    ProvenanceValidationError,
    create_journal,
    validate_journal,
)
from riverhog_provenance import history as history_owner
from riverhog_provenance_contracts import ContractCatalog
from sqlalchemy import event, func, select
from sqlalchemy.orm import Session

from tests.support.canonical_discovery import native_profile_fixture
from tests.support.member_history import member_history_selection_fixture


def _collection() -> CollectionRecord:
    return CollectionRecord(
        id=1,
        creation_idempotency_key="index-test",
        creation_identity_sha256="1" * 64,
        creation_custody_mode="custody-transfer",
        delivery_context_id="urn:uuid:cabfc827-91d5-4cde-8f0f-81255b75b1c4",
        artifact_set_identity="2" * 64,
        encryption_format="none",
        passphrase_id="test",
        provenance_identity="3" * 64,
        inventory_identity="4" * 64,
        archive_root_sha256="5" * 64,
        created_at="2026-01-01T00:00:00Z",
    )


def test_bounded_index_staging_retries_and_fences_late_workers() -> None:
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    observation = BoundedSourceObserver().observe(BytesSource(b"needle in opaque content"))
    raw = create_journal(
        observation.graph_fragment(), recorded_by_agent_id=observation.observer_agent_id
    )
    summary = validate_journal(raw)
    rows = tuple(iter_index_assertions(summary))
    with Session(engine) as session:
        session.add(_collection())
        session.commit()
        build_id = begin_index_build(session, collection_id=1)
        session.commit()
        stage_snapshot_header(session, build_id=build_id, summary=summary)
        session.commit()
        assert stage_entry_page(session, build_id=build_id, summary=summary, start=0) == 1
        session.commit()
        stage_assertion_page(session, build_id=build_id, rows=rows)
        session.commit()
        stage_assertion_page(session, build_id=build_id, rows=rows)
        session.commit()
        assert session.scalar(
            select(func.count()).select_from(CollectionProvenanceIndexAssertionRecord)
        ) == len(rows)
        assert session.scalar(
            select(func.count()).select_from(CollectionProvenanceIndexValueRecord)
        ) >= len(rows)
        assert (
            session.scalar(
                select(func.count()).select_from(CollectionProvenanceIndexTextChunkRecord)
            )
            > 0
        )
        begin_index_build(session, collection_id=1)
        session.commit()
        import pytest

        with pytest.raises(StaleIndexBuild, match="fence"):
            stage_assertion_page(session, build_id=build_id, rows=rows)
    engine.dispose()


def test_complete_generation_requires_every_snapshot_row_and_has_content_identity() -> None:
    import pytest

    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    payload = b"opaque member with useful native facts"
    member = ArtifactMemberIdentityDocument(
        artifact_id="ab" * 32, bytes=str(len(payload)), sha256=hashlib.sha256(payload).hexdigest()
    )
    collection = _collection()
    produced = build_member_journal(
        member=member,
        observation=BoundedSourceObserver().observe(BytesSource(payload)),
        delivery_context_id=collection.delivery_context_id,
        attribution=ProducerAttribution("example", "bytes", "v1", "event", "test", {}, "a1" * 32),
        materialization_hint=("source.bin",),
    )
    catalog = ContractCatalog((collection_production_contract(),))
    summary = validate_journal(produced.content, catalog=catalog)
    rows = tuple(iter_index_assertions(summary))
    history_binding, history_closure, _ = member_history_selection_fixture(
        member, produced.binding, {summary.journal_id: summary}
    )
    with history_closure:
        relevance = member_relevance(
            member=member,
            binding=produced.binding,
            primary=summary,
            corpus={summary.journal_id: summary},
            delivery_context_id=collection.delivery_context_id,
            catalog=catalog,
            history_binding=history_binding,
            closure=history_closure,
        )

    memberships = tuple(
        (member.artifact_id, row_key, scope) for row_key, scope in relevance_row_keys(relevance)
    )
    with Session(engine) as session:
        session.add(collection)
        session.commit()
        generation_ids = []
        for _ in range(2):
            build_id = begin_index_build(session, collection_id=collection.id)
            session.commit()
            stage_snapshot_header(session, build_id=build_id, summary=summary)
            session.commit()
            with pytest.raises(StaleIndexBuild, match="incomplete"):
                complete_index_build(
                    session,
                    build_id=build_id,
                    expected_snapshots=1,
                    expected_members=1,
                    expected_memberships=len(memberships),
                )
            stage_entry_page(session, build_id=build_id, summary=summary, start=0)
            for offset in range(0, len(rows), 32):
                stage_assertion_page(session, build_id=build_id, rows=rows[offset : offset + 32])
            stage_member(
                session,
                build_id=build_id,
                artifact_id=member.artifact_id,
                bytes=int(member.bytes),
                sha256=member.sha256,
                journal_id=summary.journal_id,
                prefix_sha256=summary.journal_sha256,
                delivery_association_id=produced.binding.delivery_association_id,
            )
            session.flush()
            stage_membership_page(session, build_id=build_id, rows=memberships)
            session.commit()
            generation_id = complete_index_build(
                session,
                build_id=build_id,
                expected_snapshots=1,
                expected_members=1,
                expected_memberships=len(memberships),
            )
            assert publish_index_build(session, build_id=build_id) == generation_id
            session.commit()
            generation_ids.append(generation_id)
        assert generation_ids[0] == generation_ids[1]
        state = session.get(CollectionProvenanceIndexStateRecord, collection.id)
        assert state is not None and state.phase == "ready" and state.active_build_id == build_id
    engine.dispose()


@pytest.mark.parametrize("corrupt_raw", [False, True])
def test_initial_catalog_publication_waits_for_exact_canonical_index(
    monkeypatch, corrupt_raw, *, journal_constructions
) -> None:
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    payload = b"indexed opaque member"
    member = ArtifactMemberIdentityDocument(
        artifact_id="ab" * 32, bytes=str(len(payload)), sha256=hashlib.sha256(payload).hexdigest()
    )
    collection = _collection()
    collection.is_published = False
    produced = build_member_journal(
        member=member,
        observation=BoundedSourceObserver().observe(BytesSource(payload)),
        delivery_context_id=collection.delivery_context_id,
        attribution=ProducerAttribution("example", "bytes", "v1", "event", "test", {}, "a1" * 32),
        materialization_hint=None,
    )
    anchor = produced.binding.journal
    with Session(engine) as session:
        session.add(collection)
        incarnation_id = str(uuid.uuid4())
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
        upload = CollectionUploadRecord(
            collection_id=collection.id,
            idempotency_key="indexed-upload",
            creation_identity_sha256="a" * 64,
            initial_tag_set_identity=collection_tag_set_identity(None),
            archive_generation=collection.archive_generation,
            encryption_format="age-v1-scrypt",
            passphrase_id="test-key",
            archive_store="archive",
            archive_incarnation_id=incarnation_id,
            opened_at="2026-01-01T00:00:00Z",
            last_activity_at="2026-01-01T00:00:00Z",
            archive_phase_updated_at="2026-01-01T00:00:00Z",
            archive_storage_prefix="collections/1",
            delivery_context_id=collection.delivery_context_id,
            planner_checkpoint_json="{}",
            catalog_phase="index",
            artifact_count=1,
        )
        session.add(upload)
        session.flush()
        session.add(
            CollectionUploadArtifactRecord(
                collection_id=1,
                artifact_id=member.artifact_id,
                artifact_order=0,
                bytes=int(member.bytes),
                sha256=member.sha256,
            )
        )
        session.add(
            CollectionUploadProvenanceJournalRecord(
                collection_id=1,
                journal_id=produced.journal_id,
                bytes=len(produced.content),
                sha256=hashlib.sha256(produced.content).hexdigest(),
                state="sealed",
                accepted_bytes=len(produced.content),
                content_hash_state="{}",
            )
        )
        session.flush()
        session.add(
            CollectionUploadProvenanceJournalChunkRecord(
                collection_id=1,
                journal_id=produced.journal_id,
                ordinal=0,
                byte_offset=0,
                content=produced.content,
            )
        )
        session.add(
            CollectionUploadArtifactProvenanceBindingRecord(
                collection_id=1,
                artifact_id=member.artifact_id,
                journal_id=anchor.journal_id,
                through_entry_id=anchor.through.entry_id,
                through_sequence=int(anchor.through.sequence),
                through_json_sha256=anchor.through.json_sha256,
                prefix_sha256=anchor.prefix_sha256,
                prefix_bytes=int(anchor.prefix_bytes),
                delivery_association_id=produced.binding.delivery_association_id,
            )
        )
        selected, history_closure, structures = member_history_selection_fixture(
            member,
            produced.binding,
            {
                produced.journal_id: validate_journal(
                    produced.content, catalog=ContractCatalog((collection_production_contract(),))
                )
            },
        )
        with history_closure:
            pass
        for path, content in structures.items():
            identity = provenance_structure_identity(content)
            session.add(
                CollectionUploadProvenanceStructureRecord(
                    collection_id=1,
                    object_id=identity.object_id,
                    kind=identity.kind,
                    relative_path=path,
                    content=content,
                )
            )
        session.add(
            CollectionUploadMemberHistoryRecord(
                collection_id=1,
                artifact_id=member.artifact_id,
                history_sha256=selected.history_sha256,
                history_bytes=selected.history_bytes,
                binding_json=canonical_json_bytes(selected.to_mapping()).decode(),
            )
        )
        session.commit()

        def forbid_history_replay(*_args, **_options):
            pytest.fail("exact admitted index history repeated Native validation")

        monkeypatch.setattr(history_owner, "validate_journal_chunks", forbid_history_replay)

        def advance():
            _advance_catalog_canonical_index(
                session,
                upload,
                result_resources=UploadJournalResultResources(
                    construction_factory=journal_constructions.retain
                ),
                open_summary=lambda journal_id, receiver: validate_journal(
                    produced.content,
                    catalog=ContractCatalog((collection_production_contract(),)),
                    require_profiles=False,
                ),
            )
            session.commit()

        for step in range(3):
            if corrupt_raw and step == 1:
                chunk = session.get(
                    CollectionUploadProvenanceJournalChunkRecord, (1, produced.journal_id, 0)
                )
                original = bytes(chunk.content)
                chunk.content = b"!" + original[1:]
                session.flush()
                with pytest.raises(ProvenanceValidationError, match="prefix identity changed"):
                    advance()
                assert upload.catalog_phase == "index"
                assert collection.is_published is False
                break
            advance()
        if not corrupt_raw:
            assert upload.catalog_phase == "terminal"
            assert collection.is_published is False
            state = session.get(CollectionProvenanceIndexStateRecord, collection.id)
            assert state is not None and state.phase == "ready"
            assert state.active_build_id is not None
            assert (
                session.scalar(
                    select(func.count()).select_from(CollectionProvenanceIndexMembershipRecord)
                )
                > 0
            )
    engine.dispose()


def _literal_chunk_snapshot(strings: int):
    fixture = native_profile_fixture(
        {str(i): "MiXeD-Ä-" + str(i) + ("Z" * 5000 if i % 127 == 0 else "") for i in range(strings)}
        | {"false": False, "true": True, "negative": -7, "positive": 7},
        {"type": "object"},
    )
    return validate_journal(fixture.raw, catalog=fixture.catalog)


def _stage_chunk_snapshot(session: Session, summary) -> str:
    session.add(_collection())
    session.commit()
    build_id = begin_index_build(session, collection_id=1)
    session.commit()
    stage_snapshot_header(session, build_id=build_id, summary=summary)
    for start in range(0, len(summary.frames), 128):
        stage_entry_page(session, build_id=build_id, summary=summary, start=start)
    session.commit()
    return build_id


@pytest.mark.parametrize("strings", [0, 127, 129, 385])
def test_index_value_batches_preserve_typed_scalars_and_literals_with_portable_bind_limits(strings):
    from riverhog_core.canonical_discovery_extraction import ascii_fold, literal_chunks

    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    summary = _literal_chunk_snapshot(strings)
    rows = tuple(iter_index_assertions(summary))
    statements = {"values": [], "text_chunks": []}

    def observed(_connection, _cursor, statement, parameters, _context, executemany):
        for name, binds in (("values", 10), ("text_chunks", 7)):
            if statement.startswith("INSERT INTO collection_provenance_index_" + name):
                if executemany:
                    assert all(len(row) == binds for row in parameters)
                    statements[name].append((len(parameters), binds))
                else:
                    statements[name].append((1, len(parameters)))

    event.listen(engine, "before_cursor_execute", observed)
    with Session(engine) as session:
        session.connection().connection.driver_connection.setlimit(
            sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999
        )
        build_id = _stage_chunk_snapshot(session, summary)
        stage_assertion_page(session, build_id=build_id, rows=rows)
        session.commit()
        expected = []
        expected_values = []
        scalar_types = {type(None): "null", bool: "boolean", int: "integer", str: "string"}
        for row in rows:
            for value_ordinal, posting in enumerate(row.postings):
                value = posting.value
                text = value if type(value) is str else None
                expected_values.append(
                    (
                        row.row_key,
                        value_ordinal,
                        posting.pointer,
                        posting.representation,
                        scalar_types[type(value)],
                        posting.source_value_sha256,
                        canonical_json_bytes(value),
                        text,
                        None if text is None else ascii_fold(text),
                    )
                )
                if type(posting.value) is not str or posting.representation == "exact-bytes":
                    continue
                for ordinal, (offset, text) in enumerate(literal_chunks(posting.value)):
                    expected.append(
                        (row.row_key, value_ordinal, ordinal, offset, text, ascii_fold(text))
                    )
        table = CollectionProvenanceIndexTextChunkRecord
        actual = list(
            session.execute(
                select(
                    table.row_key,
                    table.value_ordinal,
                    table.chunk_ordinal,
                    table.codepoint_offset,
                    table.text_chunk,
                    table.folded_chunk,
                )
            ).tuples()
        )
        assert sorted(actual) == sorted(expected)
        values = CollectionProvenanceIndexValueRecord
        actual_values = list(
            session.execute(
                select(
                    values.row_key,
                    values.ordinal,
                    values.pointer,
                    values.representation,
                    values.scalar_type,
                    values.source_value_sha256,
                    values.exact_json,
                    values.text_value,
                    values.folded_text,
                )
            ).tuples()
        )
        assert sorted(actual_values) == sorted(expected_values)
        assert {row[4] for row in actual_values} == {"boolean", "integer", "string"}
        for name, binds_per_row, expected_count in (
            ("values", 10, len(expected_values)),
            ("text_chunks", 7, len(expected)),
        ):
            assert statements[name] and all(
                0 < count <= 256 and 0 < binds <= 999 for count, binds in statements[name]
            )
            assert (
                sum(count * binds // binds_per_row for count, binds in statements[name])
                == expected_count
            )
            statements[name].clear()
        stage_assertion_page(session, build_id=build_id, rows=rows)
        session.commit()
        assert not any(statements.values())
        assert session.scalar(select(func.count()).select_from(table)) == len(expected)
        begin_index_build(session, collection_id=1)
        session.commit()
        with pytest.raises(StaleIndexBuild, match="fence"):
            stage_assertion_page(session, build_id=build_id, rows=rows)
        assert not any(statements.values())
    engine.dispose()


def test_index_value_batches_rollback_with_their_original_assertions():
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    summary = _literal_chunk_snapshot(385)
    with Session(engine) as session:
        build_id = _stage_chunk_snapshot(session, summary)
        stage_assertion_page(session, build_id=build_id, rows=tuple(iter_index_assertions(summary)))
        assert (
            session.scalar(
                select(func.count()).select_from(CollectionProvenanceIndexTextChunkRecord)
            )
            > 256
        )
        assert (
            session.scalar(select(func.count()).select_from(CollectionProvenanceIndexValueRecord))
            > 256
        )
        session.rollback()
        for table in (
            CollectionProvenanceIndexAssertionRecord,
            CollectionProvenanceIndexValueRecord,
            CollectionProvenanceIndexTextChunkRecord,
        ):
            assert session.scalar(select(func.count()).select_from(table)) == 0
    engine.dispose()
