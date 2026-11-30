from __future__ import annotations

import hashlib
import uuid

from riverhog_archive_contracts import HistoryJournalAnchor, provenance_structure_identity
from riverhog_canonical_json import canonical_json_bytes
from riverhog_client.canonical_production import ProducerAttribution, build_member_journal
from riverhog_core.canonical_discovery_index import (
    StaleIndexBuild,
    begin_index_build,
    complete_index_build,
    publish_index_build,
    stage_history_fact_page,
)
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
    CollectionProvenanceIndexFactRecord,
    CollectionProvenanceIndexStateRecord,
    CollectionProvenanceIndexTextChunkRecord,
    CollectionProvenanceIndexValueRecord,
)
from riverhog_core.services.collection_uploads import _advance_catalog_canonical_index
from riverhog_core.services.upload_journal_result_receiving import UploadJournalResultResources
from riverhog_protocol import ArtifactMemberIdentityDocument, collection_tag_set_identity
from riverhog_protocol.collection_production_provenance import (
    COLLECTION_MEMBER_ROLE,
    collection_production_contract,
)
from riverhog_provenance import BoundedSourceObserver, BytesSource, create_journal, validate_journal
from riverhog_provenance.history_source import PreparedHistorySource
from riverhog_provenance_contracts import ContractCatalog
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from tests.support.discovery_index import prefix_fact, stage_fixture_program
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
    import pytest

    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    observation = BoundedSourceObserver().observe(BytesSource(b"needle in opaque content"))
    raw = create_journal(
        observation.graph_fragment(), recorded_by_agent_id=observation.observer_agent_id
    )
    with validate_journal(raw) as summary, Session(engine) as session:
        rows = tuple(iter_index_assertions(summary))
        session.add(_collection())
        session.commit()
        build_id = begin_index_build(session, collection_id=1)
        session.commit()
        for _ in range(2):
            stage_fixture_program(
                session,
                build_id=build_id,
                corpus={summary.journal_id: summary},
                anchors=(HistoryJournalAnchor.from_mapping(summary.anchor),),
            )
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
        with pytest.raises(StaleIndexBuild, match="fence"):
            stage_history_fact_page(session, build_id=build_id, facts=(prefix_fact(summary),))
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
    with validate_journal(
        produced.content, catalog=ContractCatalog((collection_production_contract(),))
    ) as summary:
        selected, closure, objects = member_history_selection_fixture(
            member, produced.binding, {summary.journal_id: summary}
        )
        closure.close()
        with Session(engine) as session:
            session.add(collection)
            session.commit()
            identities = []
            for _ in range(2):
                build_id = begin_index_build(session, collection_id=collection.id)
                session.commit()
                with pytest.raises(StaleIndexBuild, match="incomplete"):
                    complete_index_build(
                        session, build_id=build_id, expected_facts=1, expected_members=1
                    )
                count = stage_fixture_program(
                    session,
                    build_id=build_id,
                    corpus={summary.journal_id: summary},
                    objects=objects,
                    selections=((selected, collection.delivery_context_id),),
                )
                identity = complete_index_build(
                    session, build_id=build_id, expected_facts=count, expected_members=1
                )
                assert publish_index_build(session, build_id=build_id) == identity
                session.commit()
                identities.append(identity)
            assert identities[0] == identities[1]
            state = session.get(CollectionProvenanceIndexStateRecord, collection.id)
            assert (
                state is not None and state.phase == "ready" and state.active_build_id == build_id
            )
    engine.dispose()


def test_initial_catalog_publication_waits_for_exact_canonical_index(
    *, journal_constructions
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

        # This unit starts at the completed custody/semantic barrier. Its
        # original Native source is real; only the upload acquisition port is
        # supplied directly so the test isolates catalog turns and receiving.
        class Source(PreparedHistorySource):
            workspace_id = "catalog-fixture-source"

        provider = Source(
            read_structure=lambda path: iter((structures[path],)),
            read_journal=lambda journal: iter((produced.content,)),
            require_current=lambda: None,
            member_role=COLLECTION_MEMBER_ROLE,
        )
        program = provider.corpus.history_facts()

        class PrimaryFacts:
            def history(self, _session, _upload, *, use, **_options):
                return use(program, provider, None)

            def retire(self, _session, _collection_id):
                provider.close()
                return provider.cleanup_complete

        try:
            for _ in range(16):
                _advance_catalog_canonical_index(
                    session,
                    upload,
                    primary_facts=PrimaryFacts(),
                    result_resources=UploadJournalResultResources(
                        construction_factory=journal_constructions.retain
                    ),
                )
                session.commit()
                if upload.catalog_phase == "terminal":
                    break
            assert provider.cleanup_complete
        finally:
            provider.close()
        assert upload.catalog_phase == "terminal"
        assert collection.is_published is False
        state = session.get(CollectionProvenanceIndexStateRecord, collection.id)
        assert state is not None and state.phase == "ready"
        assert state.active_build_id is not None
        assert (
            session.scalar(select(func.count()).select_from(CollectionProvenanceIndexFactRecord))
            > 0
        )
    engine.dispose()
