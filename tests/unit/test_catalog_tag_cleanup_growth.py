from __future__ import annotations

import hashlib
import sqlite3

import pytest
from riverhog_core.catalog_db import Base, create_catalog_engine
from riverhog_core.catalog_models import (
    CollectionRecord,
    CollectionTagMembershipRecord,
    CollectionTagNodeRecord,
    CollectionTagRecord,
    CollectionTagRevisionRecord,
)
from riverhog_core.services.catalog_sync import _reap_unreferenced_tag_history
from riverhog_protocol.collection_tags import (
    CollectionTagHeadDocument,
    CollectionTagSet,
    MemoryCollectionTagNodeStore,
    collection_tag_node_digest,
    collection_tag_sha256,
    decode_collection_tag_node,
)
from sqlalchemy import event
from sqlalchemy.orm import Session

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
