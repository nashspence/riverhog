from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from pathlib import Path

import pytest
from http_api_contracts import BrowseTokenCodec
from riverhog_core import discovery_queries as owner_module
from riverhog_core.catalog_db import Base, create_catalog_engine
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryHitRecord as Hit,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryRecord as Query,
)
from riverhog_core.discovery_queries import DiscoveryQueries
from riverhog_protocol import ArtifactDiscoveryRequest
from riverhog_protocol.errors import ServiceUnavailable
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from tests.unit.db_helpers import sqlite_url


@pytest.fixture
def query_owner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    engine = create_catalog_engine(sqlite_url(tmp_path / "query.sqlite3"))
    Base.metadata.create_all(engine)
    calls: list[tuple[str, int]] = []
    faults = {"commit_before": False, "commit_after": False, "close": False, "hits": 3}
    now = [100.0]

    class OriginalSession(Session):
        def commit(self) -> None:
            calls.append(("commit-enter", id(self)))
            if faults["commit_before"]:
                faults["commit_before"] = False
                raise OSError("commit before effect")
            super().commit()
            if faults["commit_after"]:
                faults["commit_after"] = False
                raise OSError("commit acknowledgement lost")
            calls.append(("commit-return", id(self)))

        def close(self) -> None:
            calls.append(("close-enter", id(self)))
            if faults["close"]:
                raise OSError("original close remains unresolved")
            super().close()
            calls.append(("close-return", id(self)))

        def get(self, *args, **kwargs):
            calls.append(("point-read", id(self)))
            return super().get(*args, **kwargs)

    factory = sessionmaker(engine, class_=OriginalSession)
    owner = DiscoveryQueries(factory, concurrency=1, reap_batch_size=2, clock=lambda: now[0])
    codec = BrowseTokenCodec(
        b"query-lifetime-generic-test-key-0123456789",
        lifetime_seconds=60,
        clock=lambda: now[0],
    )
    request = ArtifactDiscoveryRequest.model_validate(
        {"page_size": 1, "provenance_all": [{"values": [{"value": "source"}]}]}
    )

    def evaluate(session, *, request, principal, position):
        del principal
        if position is None:
            calls.append(("evaluate", id(session)))
            query = Query(
                query_id=str(uuid.uuid4()),
                query_identity=request.identity(),
                read_identity="b" * 64,
                complete=True,
                created_at=100,
                expires_at=0,
                max_token_expiry=None,
                result_count=int(faults["hits"]),
                result_sha256=hashlib.sha256(b"exact-query-hits").hexdigest(),
                retiring=False,
            )
            session.add(query)
            session.flush()
            for collection_id in range(1, int(faults["hits"]) + 1):
                session.add(
                    Hit(
                        query_id=query.query_id,
                        collection_id=collection_id,
                        artifact_id="a" * 64,
                        ordinal=collection_id - 1,
                        payload=json.dumps({"collection_id": str(collection_id)}).encode(),
                    )
                )
            after = 0
        else:
            query = session.get(Query, position[1], with_for_update=True)
            assert query is not None and not query.retiring
            after = int(position[2])
        session.flush()
        current = after + 1 if faults["hits"] else 0
        return {
            "artifacts": [{"collection_id": str(current)}] if current else [],
            "complete": current == int(faults["hits"]),
            "_query_id": query.query_id,
            "_next_position": (query.read_identity, query.query_id, str(current), "a" * 64)
            if current < int(faults["hits"])
            else None,
        }

    monkeypatch.setattr(owner_module, "discover_artifacts", evaluate)

    def issue(position):
        return codec.issue_receipt(
            operation="discovery", principal="current", selectors={}, position=position
        )

    def page(token=None, *, issuer=issue):
        position = codec.verify(token, operation="discovery", principal="current", selectors={})
        return owner.page(request=request, position=position, principal=None, issue_token=issuer)

    yield owner, engine, calls, faults, now, page, codec
    faults["close"] = False
    owner.close()
    engine.dispose()


@pytest.mark.parametrize("hits", (0, 1))
def test_first_complete_page_leaves_no_unleased_query_or_hits(query_owner, hits):
    owner, engine, _calls, faults, _now, page, _codec = query_owner
    faults["hits"] = hits

    def forbidden_issuance(_position):
        raise AssertionError("a complete first page has no continuation")

    result = page(issuer=forbidden_issuance)
    assert result["complete"] and result["next_page_token"] is None
    assert len(result["artifacts"]) == hits
    assert not owner._turns
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Query)) == 0
        assert session.scalar(select(func.count()).select_from(Hit)) == 0


def test_each_issued_token_leases_the_exact_completed_query_until_inclusive_expiry(query_owner):
    owner, engine, _calls, _faults, now, page, codec = query_owner
    first = page()
    with Session(engine) as session:
        query = session.scalar(select(Query))
        assert query is not None and query.expires_at == query.max_token_expiry == 160
    now[0] = 120
    second = page(first["next_page_token"])
    final = page(second["next_page_token"])
    assert final["complete"] and final["next_page_token"] is None
    now[0] = 180
    assert owner.reap_expired() == 0
    assert (
        codec.verify(
            second["next_page_token"], operation="discovery", principal="current", selectors={}
        )
        is not None
    )
    now[0] = 181
    assert owner.reap_expired() == 2
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Hit)) == 1
        assert session.scalar(select(Query)).retiring
    assert owner.reap_expired() == 2
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Query)) == 0


def test_signing_failure_rolls_back_the_unleased_query_and_receives_its_original(query_owner):
    owner, engine, calls, _faults, _now, page, _codec = query_owner

    def unavailable(_position):
        raise OSError("signing failed")

    with pytest.raises(OSError, match="signing failed"):
        page(issuer=unavailable)
    assert not owner._turns
    assert calls[-1][0] == "close-return"
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Query)) == 0
        assert session.scalar(select(func.count()).select_from(Hit)) == 0


@pytest.mark.parametrize("fault", ("commit_before", "commit_after"))
def test_ambiguous_commit_receives_original_before_postimage_without_replaying(query_owner, fault):
    owner, engine, calls, faults, _now, page, _codec = query_owner
    faults[fault] = True
    with pytest.raises(OSError, match="commit"):
        page()
    assert len([row for row in calls if row[0] == "evaluate"]) == 1
    original = next(identity for event, identity in calls if event == "commit-enter")
    close_index = calls.index(("close-return", original))
    probes = [
        (index, identity) for index, (event, identity) in enumerate(calls) if event == "point-read"
    ]
    assert probes and all(
        index > close_index and identity != original for index, identity in probes
    )
    assert not owner._turns
    with Session(engine) as session:
        count = session.scalar(select(func.count()).select_from(Query))
        assert count == int(fault == "commit_after")
        if count:
            assert session.scalar(select(Query)).max_token_expiry == 160


def test_failed_original_close_holds_capacity_and_cannot_be_replaced_by_a_fresh_session(
    query_owner,
):
    owner, _engine, calls, faults, _now, page, _codec = query_owner
    faults["close"] = True
    with pytest.raises(OSError, match="original close"):
        page()
    retained = next(iter(owner._turns)).session
    assert retained is not None
    with pytest.raises(ServiceUnavailable, match="capacity"):
        page()
    assert len([row for row in calls if row[0] == "evaluate"]) == 1
    with pytest.raises(ServiceUnavailable, match="originals"):
        owner.close()
    faults["close"] = False
    owner.close()
    assert ("close-return", id(retained)) in calls
    assert not owner._turns


def test_retirement_commit_ack_loss_keeps_bounded_deleted_originals_until_postimage(query_owner):
    owner, engine, calls, faults, now, page, _codec = query_owner
    page()
    now[0] = 161
    faults["commit_after"] = True
    with pytest.raises(OSError, match="acknowledgement"):
        owner.reap_expired()
    assert not owner._turns
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(Hit)) == 1
    assert owner.reap_expired() == 2
    assert sum(event == "evaluate" for event, _ in calls) == 1


def test_query_reaper_receives_busy_original_without_blocking_upload_maintenance(query_owner):
    owner, engine, calls, _faults, _now, _page, _codec = query_owner
    with engine.connect() as writer:
        with writer.execution_options(sqlite_immediate_writer=True).begin():
            assert owner.reap_expired() == 0
            assert not owner._turns
            assert [event for event, _ in calls] == ["close-enter", "close-return"]
            assert calls[0][1] == calls[1][1]
    assert not engine.pool.checkedout()


def test_query_reaper_busy_original_close_failure_keeps_exact_capacity(query_owner):
    owner, engine, calls, faults, _now, _page, _codec = query_owner
    with engine.connect() as writer:
        with writer.execution_options(sqlite_immediate_writer=True).begin():
            faults["close"] = True
            with pytest.raises(OSError, match="original close"):
                owner.reap_expired()
            turn = next(iter(owner._turns))
            original = turn.session
            assert original is not None and not turn.original_closed
            assert not turn.commit_started
            assert owner.reap_expired() == 0
            assert {identity for event, identity in calls if event == "close-enter"} == {
                id(original)
            }
            faults["close"] = False
            owner.receive_pending()
            assert not owner._turns
            assert calls[-1] == ("close-return", id(original))
    assert not engine.pool.checkedout()


def test_query_reaper_propagates_noncontention_open_failure_and_receives_original(
    query_owner, monkeypatch
):
    owner, _engine, calls, _faults, _now, _page, _codec = query_owner
    failure = sqlite3.OperationalError("catalog I/O failure")
    failure.sqlite_errorcode = sqlite3.SQLITE_IOERR

    def failed_connection(_session, *args, **kwargs):
        raise OperationalError("BEGIN IMMEDIATE", None, failure)

    monkeypatch.setattr(owner._sessions.class_, "connection", failed_connection)
    with pytest.raises(OperationalError, match="catalog I/O failure"):
        owner.reap_expired()
    assert not owner._turns
    assert [event for event, _ in calls] == ["close-enter", "close-return"]
    assert calls[0][1] == calls[1][1]
