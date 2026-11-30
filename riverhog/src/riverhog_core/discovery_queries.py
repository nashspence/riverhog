"""Own discovery transactions, exact token leases and bounded spool retirement."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from threading import Lock
from typing import Any, cast

from http_api_contracts import BrowseScalar, IssuedBrowseToken
from riverhog_protocol import ArtifactDiscoveryRequest
from riverhog_protocol.errors import ServiceUnavailable
from sqlalchemy import Table, and_, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from riverhog_core.app_permissions import Principal
from riverhog_core.canonical_discovery_search import discover_artifacts
from riverhog_core.catalog_db import SessionFactory, catalog_write_contention
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryHitRecord as Hit,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryLinkRecord as Link,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryNodeRecord as Node,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryRecord as Query,
)

type DiscoveryTokenIssuer = Callable[[tuple[BrowseScalar, ...]], IssuedBrowseToken]


@dataclass(frozen=True, slots=True)
class _QueryPostimage:
    query_id: str
    query_identity: str
    read_identity: str
    result_count: int
    result_sha256: str | None
    max_token_expiry: int | None


@dataclass(slots=True, eq=False)
class _Turn:
    session: Session | None = None
    original_closed: bool = False
    commit_started: bool = False
    commit_received: bool = False
    expected: _QueryPostimage | None = None
    probe: Session | None = None
    probe_received: bool = False
    deleted: list[tuple[Any, tuple[object, ...]]] = field(default_factory=list)
    observed: str | None = None
    busy: bool = True


class DiscoveryQueries:
    """Application-owned originals; completed queries live in the catalog database.

    A failed commit is never retried here. Its original session must close before
    a fresh transaction may inspect the result. The next request starts with new
    permissions and a fresh root fence; no retained turn holds a principal.
    """

    def __init__(
        self,
        session_factory: SessionFactory,
        *,
        concurrency: int,
        reap_batch_size: int,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._sessions = session_factory
        self._concurrency = concurrency
        self._reap_batch_size = reap_batch_size
        self._clock = clock
        self._lock = Lock()
        self._turns: set[_Turn] = set()
        self._closing = False

    def page(
        self,
        *,
        request: ArtifactDiscoveryRequest,
        position: tuple[object, ...] | None,
        principal: Principal | None,
        issue_token: DiscoveryTokenIssuer,
    ) -> dict[str, object]:
        turn = self._admit()
        try:
            session = self._begin(turn, write=bool(request.provenance_all))
            payload = discover_artifacts(
                session, request=request, principal=principal, position=position
            )
            query_id = payload.pop("_query_id", None)
            next_position = payload.pop("_next_position", None)
            receipt = (
                issue_token(cast(tuple[BrowseScalar, ...], next_position))
                if next_position is not None
                else None
            )
            payload["next_page_token"] = receipt.token if receipt is not None else None
            if query_id is not None:
                query = session.scalar(
                    select(Query).where(Query.query_id == query_id).with_for_update()
                )
                if query is None or not query.complete or query.retiring:
                    raise ServiceUnavailable("discovery query is not available for continuation")
                if receipt is not None:
                    query.max_token_expiry = max(
                        query.max_token_expiry or receipt.expires_at, receipt.expires_at
                    )
                    query.expires_at = query.max_token_expiry
                if query.max_token_expiry is None:
                    # A first page without a continuation has no durable reader.
                    # The evaluator already drained its bounded work pages.
                    while self._delete_children(session, query.query_id, turn=turn):
                        pass
                    turn.deleted.append((Query, (query.query_id,)))
                    session.delete(query)
                else:
                    turn.expected = _QueryPostimage(
                        query.query_id,
                        query.query_identity,
                        query.read_identity,
                        query.result_count,
                        query.result_sha256,
                        query.max_token_expiry,
                    )
                turn.commit_started = True
                session.commit()
                turn.commit_received = True
            self._receive(turn)
            return payload
        except BaseException:
            self._receive_after_failure(turn)
            raise
        finally:
            self._release_or_retain(turn)

    def reap_expired(self) -> int:
        """Reclaim at most one configured page, serialized against token renewal."""
        self.receive_pending()
        try:
            turn = self._admit()
        except ServiceUnavailable:
            return 0
        try:
            try:
                session = self._begin(turn, write=True)
            except OperationalError as error:
                if not catalog_write_contention(error):
                    raise
                # A busy writer has admitted no retirement work. Receive its
                # exact original before deferring; a close failure still holds
                # capacity and propagates through the normal receiving path.
                self._receive(turn)
                return 0
            now = int(self._clock())
            query = session.scalar(
                select(Query)
                .where(Query.expires_at < now)
                .order_by(Query.expires_at, Query.query_id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if query is None:
                self._receive(turn)
                return 0
            # The row lock is the same lock used for continuation leases. Expiry
            # is strict because the codec accepts a token at its expiry second.
            if query.max_token_expiry is not None and query.max_token_expiry >= now:
                self._receive(turn)
                return 0
            query.retiring = True
            removed = self._delete_children(session, query.query_id, turn=turn)
            if removed < self._reap_batch_size:
                turn.deleted.append((Query, (query.query_id,)))
                session.delete(query)
                removed += 1
            turn.commit_started = True
            session.commit()
            turn.commit_received = True
            self._receive(turn)
            return removed
        except BaseException:
            self._receive_after_failure(turn)
            raise
        finally:
            self._release_or_retain(turn)

    def _delete_children(self, session: Session, query_id: str, *, turn: _Turn) -> int:
        removed = 0
        for model in (Link, Node, Hit):
            remaining = self._reap_batch_size - removed
            if not remaining:
                break
            table = cast(Table, model.__table__)
            columns = tuple(table.primary_key.columns)
            rows = session.execute(
                select(*columns)
                .where(model.query_id == query_id)
                .order_by(*columns)
                .limit(remaining)
            ).all()
            for row in rows:
                turn.deleted.append((model, tuple(row)))
                session.execute(
                    table.delete().where(
                        and_(*(column == value for column, value in zip(columns, row, strict=True)))
                    )
                )
            removed += len(rows)
        return removed

    def _admit(self) -> _Turn:
        self.receive_pending()
        with self._lock:
            if self._closing:
                raise ServiceUnavailable("discovery query owner is closing")
            if len(self._turns) >= self._concurrency:
                raise ServiceUnavailable("discovery query capacity is awaiting original receiving")
            turn = _Turn()
            self._turns.add(turn)
            return turn

    def _begin(self, turn: _Turn, *, write: bool) -> Session:
        # Retain the original before it acquires any database connection.
        turn.session = self._sessions()
        session = turn.session
        dialect = session.get_bind().dialect.name
        options: dict[str, Any] = {}
        if dialect == "postgresql":
            options["isolation_level"] = "REPEATABLE READ"
        elif dialect == "sqlite" and write:
            options.update(sqlite_immediate_writer=True, sqlite_defer_if_busy=True)
        connection = session.connection(execution_options=options)
        if dialect == "postgresql" and not write:
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
        elif dialect == "sqlite":
            driver = connection.connection.driver_connection
            if driver is None:
                raise ServiceUnavailable("discovery database connection is unavailable")
            if not driver.in_transaction:
                connection.exec_driver_sql("BEGIN IMMEDIATE" if write else "BEGIN")
        return session

    def _receive(self, turn: _Turn) -> None:
        if not turn.original_closed:
            if turn.session is not None:
                # close receives the same original transaction, including a
                # rollback after an interrupted/ambiguous commit.
                turn.session.close()
            turn.original_closed = True
        if turn.commit_started and not turn.commit_received and not turn.probe_received:
            if turn.probe is not None:
                # Receive a failed original read before trying its observation
                # again. This never repeats the write or signs another token.
                turn.probe.close()
                turn.probe = None
            turn.probe = self._sessions()
            applied = all(turn.probe.get(model, key) is None for model, key in turn.deleted)
            if turn.expected is not None:
                expected = turn.expected
                actual = turn.probe.get(Query, expected.query_id)
                applied = (
                    applied
                    and actual is not None
                    and (
                        actual.complete
                        and actual.query_identity == expected.query_identity
                        and actual.read_identity == expected.read_identity
                        and actual.result_count == expected.result_count
                        and actual.result_sha256 == expected.result_sha256
                        and (actual.max_token_expiry or 0) >= (expected.max_token_expiry or 0)
                    )
                )
            # A received postimage classifies the failed attempt; it never
            # acknowledges a response or replays the original write.
            turn.observed = "applied" if applied else "not-retained"
            turn.probe_received = True
        if turn.probe is not None:
            turn.probe.close()
            turn.probe = None

    def _receive_after_failure(self, turn: _Turn) -> None:
        try:
            self._receive(turn)
        except BaseException:
            # A later receive turn owns these exact objects. Losing the request
            # stack never transfers ownership to a fresh Session or a replay.
            pass

    def _release_or_retain(self, turn: _Turn) -> None:
        with self._lock:
            turn.busy = False
            if (
                turn.original_closed
                and turn.probe is None
                and (not turn.commit_started or turn.commit_received or turn.probe_received)
            ):
                self._turns.discard(turn)

    def receive_pending(self) -> None:
        with self._lock:
            pending = [turn for turn in self._turns if not turn.busy]
            for turn in pending:
                turn.busy = True
        for turn in pending:
            self._receive_after_failure(turn)
            self._release_or_retain(turn)

    def close(self) -> None:
        with self._lock:
            self._closing = True
        self.receive_pending()
        with self._lock:
            if self._turns:
                raise ServiceUnavailable("discovery originals have not completed receiving")


__all__ = ["DiscoveryQueries", "DiscoveryTokenIssuer"]
