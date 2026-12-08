from __future__ import annotations

import hashlib
import sqlite3

import pytest
from riverhog_core.catalog_db import Base, create_catalog_engine, session_scope
from riverhog_core.catalog_models import (
    CatalogEventRecord,
    CollectionArchiveCopyRecord,
    CollectionRecord,
    CollectionTagMembershipRecord,
    CollectionTagNodeRecord,
    CollectionTagPublicationFrontierRecord,
    CollectionTagPublishedNodeRecord,
    CollectionTagRecord,
    CollectionTagRevisionRecord,
)
from riverhog_core.services.catalog_sync import _reap_unreferenced_tag_history, _TagHistorySearch
from riverhog_core.services.collection_tags import ensure_tag_publication_for_copy
from riverhog_protocol.collection_tags import (
    CollectionTagHeadDocument,
    CollectionTagSet,
    MemoryCollectionTagNodeStore,
    collection_tag_node_digest,
    collection_tag_sha256,
    decode_collection_tag_node,
)
from sqlalchemy import event, func, select
from sqlalchemy.orm import Session

from tests.unit.storage_incarnation_fixtures import seed_storage_incarnation
from tests.unit.test_collection_tags import _principal, _service

STAMP = "2026-01-01T00:00:00.000000000Z"


def _live_roots(session: Session, *, roots: int, empty_collections: int) -> None:
    nodes = []
    tags = []
    memberships = []
    revisions = []
    for identity in range(1, empty_collections + roots + 1):
        root = None
        if identity > empty_collections:
            tag = f"topic:{identity - empty_collections:06d}"
            store = MemoryCollectionTagNodeStore()
            tagset = CollectionTagSet(store).insert(tag)
            assert tuple(tagset.iter_tags()) == (tag,)
            root = tagset.root.root_sha256
            assert root is not None
            encoded = store.get(root)
            assert collection_tag_node_digest(encoded) == root
            assert not decode_collection_tag_node(encoded).children
            nodes.append(dict(digest=root, encoded=encoded, created_at=STAMP))
            digest = collection_tag_sha256(tag)
            tags.append(
                dict(
                    tag_sha256=digest,
                    tag=tag,
                    search_text=tag,
                    created_at=STAMP,
                    updated_at=STAMP,
                    collection_count=1,
                )
            )
            memberships.append(dict(collection_id=identity, tag_sha256=digest, added_at=STAMP))
        archive_root = f"{identity:064x}"
        head = CollectionTagHeadDocument.seal(
            archive_root_sha256=archive_root, revision=1, root_sha256=root
        )
        session.add(
            CollectionRecord(
                id=identity,
                creation_idempotency_key=f"live-root-{identity}",
                creation_identity_sha256="1" * 64,
                creation_custody_mode="custody-transfer",
                delivery_context_id="urn:uuid:cabfc827-91d5-4cde-8f0f-81255b75b1c4",
                artifact_set_identity="2" * 64,
                encryption_format="none",
                passphrase_id="test",
                provenance_identity="3" * 64,
                inventory_identity="4" * 64,
                archive_root_sha256=archive_root,
                tag_revision=1,
                tag_root_sha256=root,
                tag_set_identity=head.tag_set_identity,
                tag_head_identity=head.head_identity,
                created_at=STAMP,
            )
        )
        revisions.append(
            dict(
                collection_id=identity,
                revision=1,
                root_sha256=root,
                tag_set_identity=head.tag_set_identity,
                head_identity=head.head_identity,
                created_at=STAMP,
                cleanup_started_at=None,
            )
        )
    session.flush()
    session.execute(CollectionTagNodeRecord.__table__.insert(), nodes)
    session.execute(CollectionTagRecord.__table__.insert(), tags)
    session.execute(CollectionTagMembershipRecord.__table__.insert(), memberships)
    session.execute(CollectionTagRevisionRecord.__table__.insert(), revisions)
    session.commit()


def _root_ownership_work(session: Session, *, roots: int) -> int:
    connection = session.connection()
    db = connection.connection.driver_connection
    assert isinstance(db, sqlite3.Connection)
    assert not list(db.execute("PRAGMA foreign_key_check"))
    before = hashlib.sha256("\n".join(db.iterdump()).encode()).digest()
    changes = db.total_changes
    instructions = 0
    observed = []

    def step():
        nonlocal instructions
        instructions += 1
        return 0

    def query(connection, cursor, statement, parameters, context, executemany):
        selected = (
            "FROM collection_tag_nodes" in statement
            and " AS tag_history_eligible" in statement
            and "ORDER BY collection_tag_nodes.digest" in statement
        )
        db.set_progress_handler(step if selected else None, 1)
        if selected:
            observed.append((statement, parameters))

    event.listen(connection, "before_cursor_execute", query)
    try:
        metrics = _reap_unreferenced_tag_history(
            session,
            limit=1,
            search=_TagHistorySearch(roots),
            cleanup_before="9999-12-31T23:59:59.999999000Z",
            cleanup_started_at="9999-12-31T23:59:59.999999000Z",
        )
    finally:
        db.set_progress_handler(None, 0)
        event.remove(connection, "before_cursor_execute", query)
    assert metrics.selected_rows == metrics.locked_rows == 0
    assert metrics.changed_rows == metrics.deleted_rows == 0
    assert changes == db.total_changes
    assert before == hashlib.sha256("\n".join(db.iterdump()).encode()).digest()
    assert len(observed) == 1
    statement, parameters = observed[0]
    plan = list(db.execute("EXPLAIN QUERY PLAN " + statement, parameters))
    assert any(
        "SEARCH collection_tag_revisions USING COVERING INDEX "
        "ix_collection_tag_revisions_root (root_sha256=?)" in row[3]
        for row in plan
    )
    assert 0 < instructions <= 100 * roots + 100
    return instructions


@pytest.mark.parametrize("roots", [16, 128])
def test_live_root_ownership_seeks_do_not_multiply_by_unrelated_current_revisions(roots):
    work = []
    for empty_collections in (16, 1024):
        engine = create_catalog_engine("sqlite:///:memory:")
        Base.metadata.create_all(engine)
        try:
            with Session(engine) as session:
                _live_roots(session, roots=roots, empty_collections=empty_collections)
                work.append(_root_ownership_work(session, roots=roots))
        finally:
            engine.dispose()
    assert work[1] == work[0]


def _publication_owners(
    session: Session, *, unrelated_roots: int, owners: int, published: bool
) -> None:
    incarnation = seed_storage_incarnation(session, "archive", "archive")
    for identity in range(unrelated_roots + 1, unrelated_roots + owners + 1):
        collection = session.get(CollectionRecord, identity)
        assert collection is not None
        prefix = f"archives/fixture-{identity}"
        session.add(
            CollectionArchiveCopyRecord(
                collection_id=identity,
                store="archive",
                incarnation_id=incarnation,
                state="uploaded",
                archive_storage_prefix=prefix,
                last_uploaded_at=STAMP,
                last_verified_at=STAMP,
            )
        )
        session.flush()
        publication = ensure_tag_publication_for_copy(
            session, collection=collection, store_name="archive"
        )
        frontier = session.get(
            CollectionTagPublicationFrontierRecord,
            (identity, "archive", collection.tag_head_identity, collection.tag_root_sha256),
        )
        assert frontier is not None
        assert not frontier.expanded and not frontier.published
        if published:
            digest = hashlib.sha256(b"fixture ciphertext").hexdigest()
            frontier.expanded = True
            frontier.published = True
            publication.published_revision = collection.tag_revision
            publication.published_tag_set_identity = collection.tag_set_identity
            publication.published_head_identity = collection.tag_head_identity
            publication.state = "published"
            publication.next_attempt_at = None
            publication.head_object_path = f"{prefix}/head"
            publication.head_provider_revision = "fixture-head"
            publication.head_stored_bytes = len(b"fixture ciphertext")
            publication.head_stored_sha256 = digest
            publication.published_at = STAMP
            session.add(
                CollectionTagPublishedNodeRecord(
                    collection_id=identity,
                    store="archive",
                    node_digest=collection.tag_root_sha256,
                    object_path=f"{prefix}/node",
                    provider_revision="fixture-node",
                    stored_bytes=len(b"fixture ciphertext"),
                    stored_sha256=digest,
                    published_at=STAMP,
                )
            )
    session.commit()
    assert (
        session.scalar(select(func.count()).select_from(CollectionTagPublicationFrontierRecord))
        == owners
    )
    assert session.scalar(select(func.count()).select_from(CollectionTagPublishedNodeRecord)) == (
        owners if published else 0
    )


@pytest.mark.parametrize("published", [False, True])
@pytest.mark.parametrize("unrelated_roots", [16, 128])
def test_cleanup_node_ownership_work_is_linear_in_roots_and_publication_rows(
    published, unrelated_roots
):
    for owners in (16, 1024):
        engine = create_catalog_engine("sqlite:///:memory:")
        Base.metadata.create_all(engine)
        try:
            with Session(engine) as session:
                _live_roots(session, roots=unrelated_roots + owners, empty_collections=0)
                _publication_owners(
                    session,
                    unrelated_roots=unrelated_roots,
                    owners=owners,
                    published=published,
                )
                _root_ownership_work(session, roots=unrelated_roots + owners)
        finally:
            engine.dispose()


def _retained_history_query_work(session: Session, *, candidates: int) -> dict[str, int]:
    connection = session.connection()
    db = connection.connection.driver_connection
    assert isinstance(db, sqlite3.Connection)
    assert not list(db.execute("PRAGMA foreign_key_check"))
    before = hashlib.sha256("\n".join(db.iterdump()).encode()).digest()
    changes = db.total_changes
    instructions = {"construction": 0, "revision": 0, "visibility": 0}
    observed = {}
    current = None

    def step():
        assert current is not None
        instructions[current] += 1
        return 0

    def query(connection, cursor, statement, parameters, context, executemany):
        nonlocal current
        current = None
        if " AS tag_history_eligible" in statement:
            outer = statement.split(" AS tag_history_eligible", 1)[1]
            if "FROM collection_tag_mutation_node_references" in outer:
                current = "construction"
            elif (
                "FROM collection_tag_revisions" in outer
                and "collection_tag_revisions.cleanup_started_at IS NULL" in statement
            ):
                current = "revision"
            elif "FROM collection_tag_visibility" in outer:
                current = "visibility"
            if current is not None:
                assert current not in observed
                observed[current] = (statement, parameters)
        db.set_progress_handler(step if current is not None else None, 1)

    event.listen(connection, "before_cursor_execute", query)
    try:
        metrics = _reap_unreferenced_tag_history(
            session,
            limit=1,
            search=_TagHistorySearch(candidates),
            cleanup_before="0001-01-01T00:00:00.000000000Z",
            cleanup_started_at=STAMP,
        )
    finally:
        db.set_progress_handler(None, 0)
        event.remove(connection, "before_cursor_execute", query)
    assert metrics.selected_rows == metrics.locked_rows == 0
    assert metrics.changed_rows == metrics.deleted_rows == 0
    assert db.total_changes == changes
    assert before == hashlib.sha256("\n".join(db.iterdump()).encode()).digest()
    assert set(observed) == set(instructions)
    expected_indexes = {
        "construction": ("ix_collection_tag_publication_frontier_head",),
        "revision": (
            "ix_catalog_events_tag_revision",
            "ix_catalog_events_before_tag_revision",
            "ix_catalog_events_after_tag_revision",
        ),
        "visibility": (
            "ix_catalog_events_before_tag_revision",
            "ix_catalog_events_after_tag_revision",
        ),
    }
    for family, indexes in expected_indexes.items():
        statement, parameters = observed[family]
        plans = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + statement, parameters)]
        assert all(any(index in plan and "SEARCH" in plan for plan in plans) for index in indexes)
    return instructions


@pytest.mark.parametrize("mutations", [16, 128])
def test_retained_tag_history_lookups_do_not_multiply_revision_and_event_populations(
    tmp_path, mutations, record_property
):
    service, factory, _store = _service(tmp_path / "catalog.sqlite3")
    engine = factory.kw["bind"]
    try:
        principal = _principal("source:camera", "workflow:archive")
        for number in range(mutations):
            with session_scope(factory) as session:
                collection = session.get(CollectionRecord, 1)
                assert collection is not None
                revision = collection.tag_revision
                identity = collection.tag_set_identity
            operation = service.add if number % 2 == 0 else service.remove
            result = operation(
                1,
                tag="workflow:archive",
                operation_id=f"retained-{number}",
                expected_revision=revision,
                expected_tag_set_identity=identity,
                principal=principal,
            )
            assert result["changed"] is True
        with session_scope(factory) as session:
            prepared = _reap_unreferenced_tag_history(
                session,
                limit=1000,
                cleanup_before="0001-01-01T00:00:00.000000000Z",
                cleanup_started_at=STAMP,
            )
            assert prepared.changed_rows < 1000
        with session_scope(factory) as session:
            assert session.scalar(select(func.count()).select_from(CatalogEventRecord)) == mutations
            assert session.scalar(
                select(func.count()).select_from(CollectionTagRevisionRecord)
            ) == (mutations + 1)
            work = _retained_history_query_work(session, candidates=2 * mutations + 16)
            assert all(0 < count <= 100 * mutations + 1000 for count in work.values())
            record_property(
                "retained_history_query_work", {"mutations": mutations, "SQLite_VM": work}
            )
    finally:
        engine.dispose()
