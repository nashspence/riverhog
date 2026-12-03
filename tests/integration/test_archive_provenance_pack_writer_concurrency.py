from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_protocol.errors import Conflict
from sqlalchemy import event, select, text

from tests.integration.test_collection_upload_custody_concurrency import (
    database_url as database_url,
)
from tests.unit.test_archive_provenance_pack_checkpoint import _pack_source
from tests.unit.test_archive_provenance_pack_writer import _lose_ack, _owner, _selection
from tests.unit.test_archive_volume_metadata_receiving import _count

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_postgres_ready_pack_receives_all_originals_without_provider_parent_lock(
    database_url, tmp_path, monkeypatch, mode
):
    with _pack_source(tmp_path, monkeypatch, mode, database_url=database_url) as f:
        owner = _owner(f)
        assert owner.advance(selected=_selection(f))
        with session_scope(f.case.factory) as session:
            assert all(source.received(session) is not None for source in f.source.sources)
        assert not owner.has_pending and not owner.advance(selected=_selection(f))
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0


@pytest.mark.parametrize("phase", ["report", "retirement", "association"])
@pytest.mark.parametrize("committed", [False, True])
def test_postgres_original_pack_receiving_survives_lost_reply_and_forward_revocation(
    database_url, tmp_path, monkeypatch, phase, committed
):
    with _pack_source(tmp_path, monkeypatch, database_url=database_url) as f:
        owner = _owner(f)
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                owner.advance(selected=_selection(f))
        actor = owner._actor
        assert actor is not None and owner.has_pending
        owner._config = owner._archive_stores = None
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).state = "orphaned"
        assert owner.advance(selected=("unavailable",))
        assert not owner.has_pending and f.calls == {"observe": 1, "execute": 1}
        assert _count(f.case) == 0


def test_postgres_ready_pack_rechecks_current_parent_after_observed_lock_wait(
    database_url, tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch, database_url=database_url) as f:
        owner = _owner(f)
        selected = _selection(f)
        engine = f.case.factory.kw["bind"]
        lane = threading.local()
        waiting = threading.Event()
        pids = {}

        def capture(connection, cursor, statement, parameters, context, executemany):
            if (
                getattr(lane, "contender", False)
                and "FROM collection_uploads" in statement
                and "FOR UPDATE" in statement
            ):
                cursor.execute("SELECT pg_backend_pid()")
                pids["contender"] = cursor.fetchone()[0]
                waiting.set()

        def advance():
            lane.contender = True
            return owner.advance(selected=selected)

        def blocked():
            deadline = time.monotonic() + 10
            with engine.connect() as observer:
                while time.monotonic() < deadline:
                    blockers = observer.scalar(
                        text("SELECT pg_blocking_pids(:pid)"), {"pid": pids["contender"]}
                    )
                    if pids["holder"] in blockers:
                        return True
                    time.sleep(0.01)
            return False

        event.listen(engine, "before_cursor_execute", capture)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                with session_scope(f.case.factory) as session:
                    upload = session.scalar(
                        select(Upload)
                        .where(Upload.collection_id == f.case.collection_id)
                        .with_for_update()
                    )
                    pids["holder"] = session.scalar(text("SELECT pg_backend_pid()"))
                    upload.state = "orphaned"
                    session.flush()
                    future = pool.submit(advance)
                    assert waiting.wait(10) and blocked() and not future.done()
                with pytest.raises(Conflict):
                    future.result(timeout=10)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert not owner.has_pending and _count(f.case) == 0
        assert f.calls == {"observe": 0, "execute": 0}


def test_postgres_packed_catalog_registers_one_actual_object_for_distinct_logical_receipts(
    database_url, tmp_path, monkeypatch
):
    from riverhog_core.catalog_models import CollectionArchiveObjectRecord
    from riverhog_core.services.collection_uploads import _catalog_small_archive_object
    from sqlalchemy import func

    from tests.unit.test_archive_provenance_pack_checkpoint import _publish
    from tests.unit.test_provenance_packed_catalog import _copy

    with _pack_source(tmp_path, monkeypatch, database_url=database_url) as f:
        physical = _publish(f)
        with session_scope(f.case.factory) as session:
            upload = _copy(session, f)
            selected = []
            for ordinal, source in enumerate(f.source.sources):
                row = _catalog_small_archive_object(
                    session=session,
                    upload=upload,
                    current=source.received(session),
                    object_order=ordinal,
                    verified_at=physical.completed_at,
                )
                session.add(row)
                selected.append(row)
            assert all(row is selected[0] for row in selected)
            assert selected[0].object_id == physical.object_id
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(CollectionArchiveObjectRecord)
                    .where(CollectionArchiveObjectRecord.collection_id == upload.collection_id)
                )
                == 1
            )
