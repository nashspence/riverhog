from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from riverhog_archive_contracts import provenance_structure_identity
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceStructureRecord as Structure
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.services.archive_provenance_pack_checkpoint import ArchiveProvenancePackSource
from riverhog_core.services.archive_provenance_pack_index_checkpoint import (
    completed_pack_directory,
)
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource,
)
from riverhog_core.services.archive_write_admission import _writer
from riverhog_protocol.errors import Conflict
from sqlalchemy import event, select, text

from tests.integration.test_collection_upload_custody_concurrency import (
    database_url as database_url,
)
from tests.unit.test_archive_provenance_pack_checkpoint import _pack_source, _publish
from tests.unit.test_archive_provenance_pack_index_checkpoint import _owner, _ready, _stage
from tests.unit.test_archive_volume_metadata_receiving import _count

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_postgres_directory_receives_actual_page_without_provider_parent_lock(
    database_url, tmp_path, monkeypatch, mode
):
    with _pack_source(tmp_path, monkeypatch, mode, database_url=database_url) as f:
        _publish(f)
        _ready(f)
        owner = _owner(f)
        assert owner.advance() and not owner.has_pending
        assert owner.advance() and not owner.has_pending
        assert not owner.advance()
        with session_scope(f.case.factory) as session:
            proof = completed_pack_directory(session, session.get(Upload, f.case.collection_id))
            assert proof["identity"]["pages"] == "1"
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0


def test_postgres_pack_creation_rechecks_freeze_after_observed_parent_lock_wait(
    database_url, tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch, database_url=database_url) as f:
        _publish(f)
        _ready(f)
        original = f.source.sources[0]
        raw = canonical_json_bytes(
            {**json.loads(original.publication.plaintext), "artifact_id": "f" * 64}
        )
        identity = provenance_structure_identity(raw)
        with session_scope(f.case.factory) as session:
            _writer(session)
            session.add(
                Structure(
                    collection_id=f.case.collection_id,
                    object_id=identity.object_id,
                    kind=identity.kind,
                    relative_path=identity.relative_path,
                    content=raw,
                )
            )
            session.flush()
            selected = ArchiveProvenanceStructureSource.load(
                session, f.case.collection_id, identity.object_id, forward_guard=f.forward_guard
            )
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

        def capture_pack():
            lane.contender = True
            with session_scope(f.case.factory) as session:
                return ArchiveProvenancePackSource.capture(session, (selected,), grants=f.grants)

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
                    session.scalar(
                        select(Upload)
                        .where(Upload.collection_id == f.case.collection_id)
                        .with_for_update()
                    )
                    pids["holder"] = session.scalar(text("SELECT pg_backend_pid()"))
                    future = pool.submit(capture_pack)
                    assert waiting.wait(10) and blocked() and not future.done()
                    # Freeze under the parent lock already held by this exact
                    # transaction, before the blocked capture can move forward.
                    from riverhog_core.services.archive_provenance_pack_index_checkpoint import (
                        ArchiveProvenancePackIndexSource,
                    )

                    assert (
                        ArchiveProvenancePackIndexSource.stage_next(
                            session,
                            f.case.collection_id,
                            grants=f.grants,
                            forward_guard=f.forward_guard,
                        )
                        is not None
                    )
                with pytest.raises(Conflict, match="pack set is frozen"):
                    future.result(timeout=10)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert _stage(f) is not None
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0
