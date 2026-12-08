from __future__ import annotations

import hashlib
import sqlite3
import time
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

import pytest
import riverhog_core.services.catalog_sync as catalog_sync
from riverhog_core.catalog_db import (
    SessionFactory,
    initialize_db,
    make_session_factory,
    session_scope,
)
from riverhog_core.catalog_models import (
    CatalogEventRecord,
    CollectionRecord,
    CollectionTagMutationNodeReferenceRecord,
    CollectionTagNodeRecord,
    CollectionTagRevisionRecord,
    CollectionTagVisibilityRecord,
)
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_protocol.collection_tags import CollectionTagSet, MemoryCollectionTagNodeStore
from sqlalchemy import event, func, select

from tests.unit.db_helpers import sqlite_url
from tests.unit.test_catalog_tag_cleanup_growth import STAMP, _live_roots
from tests.unit.test_collection_tags import _principal, _service


def _catalog(
    path: Path, roots: int
) -> tuple[catalog_sync.SqlAlchemyCatalogSyncService, SessionFactory]:
    config = RuntimeConfig.for_testing(
        database_url=sqlite_url(path),
        browse_token_signing_key="catalog-search-test-key-000000000",
    )
    initialize_db(config.database_url)
    factory = make_session_factory(config.database_url)
    with session_scope(factory) as session:
        _live_roots(session, roots=roots, empty_collections=0)
    return catalog_sync.SqlAlchemyCatalogSyncService(config, session_factory=factory), factory


def _orphan(factory: SessionFactory, *, before: str | None = None, after: str | None = None) -> str:
    for number in range(10000):
        store = MemoryCollectionTagNodeStore()
        tags = CollectionTagSet(store).insert(f"topic:orphan-{number}")
        digest = tags.root.root_sha256
        assert digest is not None
        if (before is not None and digest >= before) or (after is not None and digest <= after):
            continue
        with session_scope(factory) as session:
            if session.get(CollectionTagNodeRecord, digest) is not None:
                continue
            session.add(
                CollectionTagNodeRecord(digest=digest, encoded=store.get(digest), created_at=STAMP)
            )
        return digest
    raise AssertionError("finite fixture could not find the required digest ordering")


def _catalog_digest(factory: SessionFactory) -> str:
    with session_scope(factory) as session:
        db = session.connection().connection.driver_connection
        assert not list(db.execute("PRAGMA foreign_key_check"))
        return hashlib.sha256("\n".join(db.iterdump()).encode()).hexdigest()


def test_node_search_work_does_not_follow_the_unrelated_population(tmp_path: Path) -> None:
    work = []
    for roots in (16, 1024):
        service, factory = _catalog(tmp_path / f"catalog-{roots}.sqlite3", roots)
        engine = factory.kw["bind"]
        instructions = []

        def query(
            connection,
            cursor,
            statement,
            parameters,
            context,
            executemany,
            *,
            instructions=instructions,
        ):
            db = connection.connection.driver_connection
            if "FROM collection_tag_nodes" not in statement:
                db.set_progress_handler(None, 0)
                return
            instructions.append(0)
            index = len(instructions) - 1

            def step():
                instructions[index] += 1
                return 0

            db.set_progress_handler(step, 1)

        before = _catalog_digest(factory)
        event.listen(engine, "before_cursor_execute", query)
        try:
            assert service.reap_expired_history(limit=4) == 0
            assert service.reap_expired_history(limit=4) == 0
        finally:
            event.remove(engine, "before_cursor_execute", query)
        assert _catalog_digest(factory) == before
        assert all(value > 0 for value in instructions)
        work.append(sum(instructions))
        engine.dispose()
    assert 0 < work[1] <= 2 * work[0] + 100


def test_node_search_reaches_an_orphan_after_a_blocked_prefix(tmp_path: Path) -> None:
    service, factory = _catalog(tmp_path / "catalog.sqlite3", 16)
    try:
        with session_scope(factory) as session:
            live = set(session.scalars(select(CollectionTagNodeRecord.digest)))
        orphan = _orphan(factory, after=max(live))
        for _ in range(40):
            assert service.reap_expired_history(limit=1) == 0
            with session_scope(factory) as session:
                remaining = set(session.scalars(select(CollectionTagNodeRecord.digest)))
            if orphan not in remaining:
                break
        else:
            raise AssertionError("bounded search did not reach the eligible orphan")
        assert remaining == live
        with session_scope(factory) as session:
            assert (
                session.scalar(select(func.count()).select_from(CollectionTagRevisionRecord)) == 16
            )
    finally:
        factory.kw["bind"].dispose()


def test_node_search_does_not_publish_a_rolled_back_position(tmp_path: Path, monkeypatch) -> None:
    service, factory = _catalog(tmp_path / "catalog.sqlite3", 16)
    engine = factory.kw["bind"]
    queries = []

    def query(connection, cursor, statement, parameters, context, executemany):
        if "tag_history_eligible" in statement and "FROM collection_tag_nodes" in statement:
            queries.append((statement, parameters))

    original = catalog_sync.session_scope

    @contextmanager
    def rolled_back(session_factory):
        with original(session_factory) as session:
            yield session
            raise RuntimeError("synthetic commit failure")

    event.listen(engine, "before_cursor_execute", query)
    try:
        with monkeypatch.context() as patch:
            patch.setattr(catalog_sync, "session_scope", rolled_back)
            with pytest.raises(RuntimeError, match="synthetic commit failure"):
                service.reap_expired_history(limit=4)
        assert service.reap_expired_history(limit=4) == 0
        assert len(queries) == 2 and queries[0] == queries[1]
    finally:
        event.remove(engine, "before_cursor_execute", query)
        engine.dispose()


def test_node_search_wraps_for_insertions_below_and_above_the_position(tmp_path: Path) -> None:
    service, factory = _catalog(tmp_path / "catalog.sqlite3", 16)
    try:
        with session_scope(factory) as session:
            live = sorted(session.scalars(select(CollectionTagNodeRecord.digest)))
        assert service.reap_expired_history(limit=4) == 0
        earlier = _orphan(factory, before=live[3])
        later = _orphan(factory, after=live[-1])
        for _ in range(40):
            assert service.reap_expired_history(limit=4) == 0
            with session_scope(factory) as session:
                remaining = set(session.scalars(select(CollectionTagNodeRecord.digest)))
            if earlier not in remaining and later not in remaining:
                break
        else:
            raise AssertionError("search did not wrap to both new eligible keys")
        assert remaining == set(live)
        _catalog_digest(factory)
    finally:
        factory.kw["bind"].dispose()


def test_positive_action_loops_share_one_node_candidate_page(tmp_path: Path, monkeypatch) -> None:
    service, factory = _catalog(tmp_path / "catalog.sqlite3", 16)
    engine = factory.kw["bind"]
    with session_scope(factory) as session:
        first = min(session.scalars(select(CollectionTagNodeRecord.digest)))
    for _ in range(8):
        _orphan(factory, before=first)
    pages = []
    metrics = []

    def query(connection, cursor, statement, parameters, context, executemany):
        if "tag_history_eligible" in statement and "FROM collection_tag_nodes" in statement:
            pages.append(statement)

    original = catalog_sync._reap_unreferenced_tag_history

    def observed(*args, **kwargs):
        result = original(*args, **kwargs)
        metrics.append(result)
        return result

    event.listen(engine, "before_cursor_execute", query)
    monkeypatch.setattr(catalog_sync, "_reap_unreferenced_tag_history", observed)
    try:
        assert service.reap_expired_history(limit=4) == 0
        assert len(pages) == len(metrics) == 1
        assert metrics[0].changed_rows == 4
        _catalog_digest(factory)
    finally:
        event.remove(engine, "before_cursor_execute", query)
        engine.dispose()


def test_closed_visibility_lookup_ignores_newer_history_and_uses_portable_lock_batches(
    tmp_path: Path, record_property
) -> None:
    work = []
    for history in (16, 512):
        service, factory, _store = _service(tmp_path / f"history-{history}.sqlite3")
        engine = factory.kw["bind"]
        principal = _principal("source:camera", "workflow:archive")

        def mutate(number: int, *, factory=factory, service=service, principal=principal) -> None:
            with session_scope(factory) as session:
                collection = session.get(CollectionRecord, 1)
                assert collection is not None
                revision, identity = collection.tag_revision, collection.tag_set_identity
            result = (service.add if number % 2 == 0 else service.remove)(
                1,
                tag="workflow:archive",
                operation_id=f"closed-interval-{number}",
                expected_revision=revision,
                expected_tag_set_identity=identity,
                principal=principal,
            )
            assert result["changed"] is True

        try:
            for number in range(16):
                mutate(number)
            config = RuntimeConfig.for_testing(
                database_url=str(engine.url),
                browse_token_signing_key="closed-interval-test-key-00000000",
                catalog_sync_history_retention=timedelta(seconds=1),
                browse_token_lifetime=timedelta(seconds=1),
                catalog_sync_bootstrap_lifetime=timedelta(seconds=1),
                catalog_sync_cursor_lifetime=timedelta(seconds=1),
            )
            short_retention = catalog_sync.SqlAlchemyCatalogSyncService(
                config, session_factory=factory
            )
            time.sleep(1.1)
            assert short_retention.reap_expired_history(limit=16) == 16
            for number in range(16, 16 + history):
                mutate(number)

            # Expiry consumed its entire allowance, leaving the old intervals.
            # Receive construction references and retire revisions without yet
            # reaching visibility cleanup. Larger accepted allowances must be
            # split into statements within SQLite's portable bind budget.
            bind_counts = []

            def observe_binds(
                connection,
                cursor,
                statement,
                parameters,
                context,
                executemany,
                *,
                bind_counts=bind_counts,
            ):
                if not executemany:
                    bind_counts.append(len(parameters))

            with session_scope(factory) as session:
                db = session.connection().connection.driver_connection
                db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 999)
                references = session.scalar(
                    select(func.count()).select_from(CollectionTagMutationNodeReferenceRecord)
                )
                assert references is not None
                visibility = session.scalar(
                    select(func.count()).select_from(CollectionTagVisibilityRecord)
                )
                event.listen(session.connection(), "before_cursor_execute", observe_binds)
                try:
                    prepared = catalog_sync._reap_unreferenced_tag_history(
                        session,
                        limit=references + 16,
                        cleanup_before="0001-01-01T00:00:00.000000000Z",
                        cleanup_started_at=STAMP,
                    )
                finally:
                    event.remove(session.connection(), "before_cursor_execute", observe_binds)
                assert prepared.changed_rows == references + 16
                assert max(bind_counts) <= 999
                assert (
                    session.scalar(select(func.count()).select_from(CollectionTagVisibilityRecord))
                    == visibility
                )
                assert (
                    session.scalar(select(func.count()).select_from(CatalogEventRecord)) == history
                )

            instructions = 0
            observed = []

            def step():
                nonlocal instructions
                instructions += 1
                return 0

            def query(
                connection,
                cursor,
                statement,
                parameters,
                context,
                executemany,
                *,
                observed=observed,
            ):
                db = connection.connection.driver_connection
                selected = (
                    " AS tag_history_eligible" in statement
                    and "FROM collection_tag_visibility" in statement
                )
                db.set_progress_handler(step if selected else None, 1)
                if selected:
                    observed.append((statement, parameters))

            event.listen(engine, "before_cursor_execute", query)
            try:
                with session_scope(factory) as session:
                    metrics = catalog_sync._reap_unreferenced_tag_history(
                        session,
                        limit=4,
                        cleanup_before="0001-01-01T00:00:00.000000000Z",
                        cleanup_started_at=STAMP,
                    )
                    db = session.connection().connection.driver_connection
                    db.set_progress_handler(None, 0)
                    assert not list(db.execute("PRAGMA foreign_key_check"))
                    assert (
                        session.scalar(select(func.count()).select_from(CatalogEventRecord))
                        == history
                    )
                    assert len(observed) == 1
                    statement, parameters = observed[0]
                    plans = [
                        row[3] for row in db.execute("EXPLAIN QUERY PLAN " + statement, parameters)
                    ]
                    for column in ("before_tag_revision", "after_tag_revision"):
                        assert any(f"{column}>? AND {column}<?" in plan for plan in plans)
            finally:
                event.remove(engine, "before_cursor_execute", query)
            assert metrics.changed_rows == metrics.deleted_rows == 4
            assert metrics.candidate_rows <= 8 * 4
            work.append(instructions)
            record_property(
                f"closed_visibility_history_{history}",
                {"SQLite_VM": instructions, "maximum_statement_binds": max(bind_counts)},
            )
        finally:
            engine.dispose()
    assert 0 < work[1] <= work[0] + 100
