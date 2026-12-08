from __future__ import annotations

import base64
import hashlib
import hmac
import json
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from threading import Lock
from typing import Any, Literal, cast

from http_api_contracts import canonical_json_bytes
from riverhog_canonical_json import format_scalar
from riverhog_protocol import (
    CATALOG_SYNC_CURSOR_BYTES_MAX,
    CATALOG_SYNC_PAGE_SIZE_MAX,
    MAX_CATALOG_SYNC_REVISION,
    CatalogSyncChange,
    CatalogSyncChangePage,
    CatalogSyncCheckpoint,
    CatalogSyncCollectionPage,
    CatalogSyncDeparture,
    CatalogSyncDescriptor,
    CatalogSyncUpsert,
    decode_collection_tag_node,
)
from riverhog_protocol.errors import (
    BadRequest,
    CatalogSyncCursorExpired,
    CatalogSyncHistoryExpired,
    CatalogSyncSourceChanged,
    CatalogSyncViewChanged,
    Forbidden,
)
from sqlalchemy import and_, case, delete, exists, or_, select, tuple_
from sqlalchemy.orm import Session
from sqlalchemy.sql import Select
from sqlalchemy.sql.elements import ColumnElement
from state_schema import read_snapshot
from time_formats import format_utc_timestamp, utc_now

from riverhog_core.app_permissions import CATALOG_READ, Principal
from riverhog_core.catalog_archive_write_models import ArchiveUploadTerminalTagRecord
from riverhog_core.catalog_db import SessionFactory, make_session_factory, session_scope
from riverhog_core.catalog_events import catalog_event_projection
from riverhog_core.catalog_models import (
    CatalogEventRecord,
    CatalogSyncStateRecord,
    CollectionMutableDocumentPublicationAttemptRecord,
    CollectionRecord,
    CollectionTagMembershipRecord,
    CollectionTagMutationNodeReferenceRecord,
    CollectionTagMutationRecord,
    CollectionTagNodeEdgeRecord,
    CollectionTagNodeReclamationRecord,
    CollectionTagNodeRecord,
    CollectionTagPublicationFrontierRecord,
    CollectionTagPublicationRecord,
    CollectionTagPublishedNodeRecord,
    CollectionTagRecord,
    CollectionTagRevisionRecord,
    CollectionTagVisibilityRecord,
    CollectionUploadTagNodeReferenceRecord,
    CollectionUploadTagPublicationFrontierRecord,
)
from riverhog_core.collection_access import collection_access_filter
from riverhog_core.runtime_config import RuntimeConfig

_CURSOR_DOMAIN = b"riverhog-catalog-sync-cursor/v1\x00"
_CursorMode = Literal["catalog", "changes"]
_TAG_HISTORY_LOCK_ROWS = 128


@dataclass(frozen=True, slots=True)
class _TagHistoryCleanupMetrics:
    selected_rows: int = 0
    locked_rows: int = 0
    changed_rows: int = 0
    deleted_rows: int = 0
    candidate_rows: int = 0
    candidate_lock_targets: int = 0
    candidate_page_queries: int = 0
    candidate_upper_queries: int = 0


@dataclass(frozen=True, slots=True)
class _TagHistoryCleanupAction:
    changed_rows: int
    deleted_rows: int


@dataclass(frozen=True, slots=True)
class _TagHistorySearchPosition:
    after: tuple[Any, ...] | None = None
    upper: tuple[Any, ...] | None = None


class _TagHistorySearch:
    """One invocation's candidate allowance and disposable search continuation."""

    def __init__(
        self,
        limit: int,
        positions: Mapping[str, _TagHistorySearchPosition] | None = None,
    ) -> None:
        self.limit = max(0, limit)
        self.positions = dict(positions or {})
        self.candidates: dict[str, deque[tuple[Any, ...]]] = {}
        self.examined_rows = 0
        self.lock_candidates = 0
        self.page_queries = 0
        self.upper_queries = 0


def _tag_history_search_rows(
    session: Session,
    *,
    family: str,
    model: type[Any],
    eligible: ColumnElement[bool],
    search: _TagHistorySearch,
    limit: int,
) -> list[Any]:
    if search.limit < 1 or limit < 1:
        return []
    columns = tuple(model.__table__.primary_key.columns)
    if family not in search.candidates:
        position = search.positions.get(family, _TagHistorySearchPosition())
        statement = select(*columns).select_from(model)
        key = columns[0] if len(columns) == 1 else tuple_(*columns)
        if position.after is not None:
            after = position.after[0] if len(columns) == 1 else position.after
            statement = statement.where(key > after)
        if position.upper is not None:
            upper = position.upper[0] if len(columns) == 1 else position.upper
            statement = statement.where(key <= upper)
        # Receive the narrow ordered key page before evaluating eligibility.
        # A bounded projection can otherwise scan and sort the remaining range.
        page = statement.order_by(*columns).limit(search.limit).subquery("tag_history_candidates")
        eligibility = (
            select(case((eligible, True), else_=False))
            .select_from(model)
            .where(*(column == page.c[column.key] for column in columns))
            .correlate(page)
            .scalar_subquery()
        )
        rows = list(
            session.execute(
                select(*page.c, eligibility.label("tag_history_eligible"))
                .select_from(page)
                .order_by(*page.c)
            )
        )
        search.examined_rows += len(rows)
        search.page_queries += 1
        search.candidates[family] = deque(tuple(row[:-1]) for row in rows if row[-1])
        if len(rows) < search.limit:
            search.positions[family] = _TagHistorySearchPosition()
        else:
            upper = position.upper
            if upper is None:
                last = session.execute(
                    select(*columns)
                    .select_from(model)
                    .order_by(*(column.desc() for column in columns))
                    .limit(1)
                ).first()
                search.upper_queries += 1
                upper = tuple(last) if last is not None else None
            after = tuple(rows[-1][:-1])
            search.positions[family] = (
                _TagHistorySearchPosition()
                if upper is None or after == upper
                else _TagHistorySearchPosition(after=after, upper=upper)
            )
    candidates = search.candidates[family]
    while candidates:
        keys = [
            candidates.popleft() for _ in range(min(limit, len(candidates), _TAG_HISTORY_LOCK_ROWS))
        ]
        search.lock_candidates += len(keys)
        selected_keys = (
            columns[0].in_([key[0] for key in keys])
            if len(columns) == 1
            else tuple_(*columns).in_(keys)
        )
        rows = list(
            session.scalars(
                select(model)
                .where(selected_keys, eligible)
                .order_by(*columns)
                .limit(limit)
                .with_for_update(skip_locked=True, of=model)
            )
        )
        if rows:
            return rows
    return []


class _CatalogSyncCursorCodec:
    def __init__(self, secret: str) -> None:
        self._key = secret.encode("utf-8")

    def issue(self, payload: Mapping[str, object]) -> str:
        body = base64.urlsafe_b64encode(canonical_json_bytes(dict(payload))).rstrip(b"=")
        signature = hmac.new(self._key, _CURSOR_DOMAIN + body, hashlib.sha256).digest()
        token = (body + b"." + base64.urlsafe_b64encode(signature).rstrip(b"=")).decode("ascii")
        if len(token.encode("ascii")) > CATALOG_SYNC_CURSOR_BYTES_MAX:
            raise RuntimeError("catalog synchronization cursor exceeds its wire bound")
        return token

    def decode(self, token: str) -> dict[str, object]:
        try:
            if (
                not token.isascii()
                or not 1 <= len(token.encode("ascii")) <= CATALOG_SYNC_CURSOR_BYTES_MAX
            ):
                raise ValueError
            body, encoded_signature = token.split(".")
            signature = base64.b64decode(
                encoded_signature + "=" * (-len(encoded_signature) % 4),
                altchars=b"-_",
                validate=True,
            )
            expected = hmac.new(
                self._key,
                _CURSOR_DOMAIN + body.encode("ascii"),
                hashlib.sha256,
            ).digest()
            if not hmac.compare_digest(signature, expected):
                raise ValueError
            decoded = base64.b64decode(
                body + "=" * (-len(body) % 4),
                altchars=b"-_",
                validate=True,
            )
            value = json.loads(decoded)
            if not isinstance(value, dict) or self.issue(value) != token:
                raise ValueError
            return cast(dict[str, object], value)
        except (UnicodeError, ValueError, TypeError, AttributeError, json.JSONDecodeError):
            raise BadRequest("catalog synchronization cursor is invalid") from None


class SqlAlchemyCatalogSyncService:
    """Three bounded read operations over one transactionally published catalog log."""

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        session_factory: SessionFactory | None = None,
    ) -> None:
        self._session_factory = session_factory or make_session_factory(config.database_url)
        self._tokens = _CatalogSyncCursorCodec(config.browse_token_signing_key)
        self._bootstrap_lifetime = config.catalog_sync_bootstrap_lifetime
        self._cursor_lifetime = config.catalog_sync_cursor_lifetime
        self._browse_token_lifetime = config.browse_token_lifetime
        self._history_retention = config.catalog_sync_history_retention
        self._page_size_max = config.catalog_sync_page_size_max
        self._history_reap_batch_size = config.catalog_sync_history_reap_batch_size
        self._tag_history_positions: dict[str, _TagHistorySearchPosition] = {}
        self._tag_history_positions_lock = Lock()

    def checkpoint(self, *, principal: Principal) -> CatalogSyncCheckpoint:
        view = _authorization_view(principal)
        principal_identity = _principal_identity(principal)
        visible = collection_access_filter(
            CollectionRecord.id,
            principal,
            CATALOG_READ,
            published_filter=CollectionRecord.is_published.is_(True),
        )
        with read_snapshot(self._session_factory) as session:
            state = _state(session)
            upper = int(
                session.scalar(
                    select(CollectionRecord.id)
                    .where(visible)
                    .order_by(CollectionRecord.id.desc())
                    .limit(1)
                )
                or 0
            )
            cursor = self._tokens.issue(
                {
                    "after": 0,
                    "deadline": _deadline(self._bootstrap_lifetime),
                    "mode": "catalog",
                    "principal": principal_identity,
                    "source": state.source_identity,
                    "start": state.committed_revision,
                    "upper": upper,
                    "version": 1,
                    "view": view,
                }
            )
            return CatalogSyncCheckpoint(
                source_identity=state.source_identity,
                authorization_view_identity=view,
                catalog_cursor=cursor,
            )

    def collections(
        self,
        *,
        cursor: str,
        limit: int,
        principal: Principal,
    ) -> CatalogSyncCollectionPage:
        self._validate_limit(limit)
        view = _authorization_view(principal)
        principal_identity = _principal_identity(principal)
        visible = collection_access_filter(
            CollectionRecord.id,
            principal,
            CATALOG_READ,
            published_filter=CollectionRecord.is_published.is_(True),
        )
        with read_snapshot(self._session_factory) as session:
            state = _state(session)
            payload = self._decode_cursor(
                cursor,
                mode="catalog",
                state=state,
                view=view,
                principal_identity=principal_identity,
            )
            after = _cursor_integer(payload, "after")
            upper = _cursor_integer(payload, "upper")
            start = _cursor_integer(payload, "start")
            _require_retained(state, start)
            rows = list(
                session.execute(
                    _catalog_collection_page_statement(
                        visible=visible,
                        after=after,
                        upper=upper,
                        limit=limit,
                    )
                )
            )
            has_more = len(rows) > limit
            page_rows = rows[:limit]
            descriptors = [
                _descriptor(
                    collection_id=int(row.id),
                    archive_root_sha256=row.archive_root_sha256,
                    artifact_set_identity=row.artifact_set_identity,
                    description=row.description,
                    description_revision=row.description_revision,
                    description_identity=row.description_identity,
                    tag_revision=row.tag_revision,
                    tag_set_identity=row.tag_set_identity,
                    revision=row.catalog_revision,
                )
                for row in page_rows
            ]
            if has_more:
                next_cursor = self._tokens.issue(
                    {
                        **payload,
                        "after": int(page_rows[-1].id),
                    }
                )
                changes_cursor = None
            else:
                next_cursor = None
                changes_cursor = self._tokens.issue(
                    {
                        "after": start,
                        "bootstrap": True,
                        "deadline": _cursor_integer(payload, "deadline"),
                        "mode": "changes",
                        "principal": principal_identity,
                        "source": state.source_identity,
                        "through": state.committed_revision,
                        "version": 1,
                        "view": view,
                    }
                )
            return CatalogSyncCollectionPage(
                source_identity=state.source_identity,
                authorization_view_identity=view,
                collections=descriptors,
                next_cursor=next_cursor,
                changes_cursor=changes_cursor,
            )

    def changes(
        self,
        *,
        cursor: str,
        limit: int,
        principal: Principal,
    ) -> CatalogSyncChangePage:
        self._validate_limit(limit)
        view = _authorization_view(principal)
        principal_identity = _principal_identity(principal)
        with read_snapshot(self._session_factory) as session:
            state = _state(session)
            payload = self._decode_cursor(
                cursor,
                mode="changes",
                state=state,
                view=view,
                principal_identity=principal_identity,
            )
            after = _cursor_integer(payload, "after")
            _require_retained(state, after)
            raw_through = payload.get("through")
            through = (
                state.committed_revision
                if raw_through is None
                else _cursor_integer(payload, "through")
            )
            if through > state.committed_revision:
                raise CatalogSyncSourceChanged(
                    "catalog synchronization horizon is ahead of the current source"
                )
            scanned = list(
                session.scalars(
                    _catalog_change_revision_statement(
                        after=after,
                        through=through,
                        limit=limit,
                    )
                )
            )
            has_more = len(scanned) > limit
            page_revisions = [int(value) for value in scanned[:limit] if value is not None]
            if (not page_revisions and after < through) or any(
                revision != after + offset
                for offset, revision in enumerate(page_revisions, start=1)
            ):
                raise CatalogSyncHistoryExpired(
                    "catalog synchronization history has a gap before its horizon"
                )
            page_through = page_revisions[-1] if has_more else through
            if page_revisions:
                visibility, projected_change = catalog_event_projection(principal, CATALOG_READ)
                rows = session.execute(
                    select(CatalogEventRecord, projected_change.label("projected_change"))
                    .where(
                        CatalogEventRecord.revision.in_(page_revisions),
                        visibility,
                    )
                    .order_by(CatalogEventRecord.revision)
                ).all()
            else:
                rows = []
            changes: list[CatalogSyncChange] = []
            for event, projected in rows:
                if event.revision is None:
                    raise RuntimeError("published catalog event has no revision")
                if projected == "departure":
                    if event.change == "deleted":
                        cause = "collection_deleted"
                    elif event.change == "updated":
                        cause = "visibility_lost"
                    else:
                        raise RuntimeError("catalog departure has no verified native cause")
                    changes.append(
                        CatalogSyncDeparture.model_validate(
                            dict(
                                cause=cause,
                                collection_id=format_scalar("sequence63", event.collection_id),
                                revision=str(event.revision),
                            )
                        )
                    )
                else:
                    changes.append(
                        CatalogSyncUpsert.model_validate(
                            dict(
                                collection_id=format_scalar("sequence63", event.collection_id),
                                archive_root_sha256=event.archive_root_sha256,
                                artifact_set_identity=event.artifact_set_identity,
                                description=event.description,
                                description_revision=event.description_revision,
                                description_identity=event.description_identity,
                                tag_revision=event.tag_revision,
                                tag_set_identity=event.tag_set_identity,
                                revision=str(event.revision),
                            )
                        )
                    )
            bootstrap = bool(payload.get("bootstrap"))
            next_cursor = self._tokens.issue(
                {
                    "after": page_through,
                    "bootstrap": bootstrap and has_more,
                    "deadline": (
                        _cursor_integer(payload, "deadline")
                        if bootstrap and has_more
                        else _deadline(self._cursor_lifetime)
                    ),
                    "mode": "changes",
                    "principal": principal_identity,
                    "source": state.source_identity,
                    "through": through if has_more else None,
                    "version": 1,
                    "view": view,
                }
            )
            return CatalogSyncChangePage(
                source_identity=state.source_identity,
                authorization_view_identity=view,
                changes=changes,
                next_cursor=next_cursor,
                caught_up=not has_more,
                through_revision=str(page_through),
            )

    def reap_expired_history(self, *, limit: int | None = None) -> int:
        limit = self._history_reap_batch_size if limit is None else limit
        if limit < 1:
            raise ValueError("catalog synchronization reaper limit must be positive")
        now = utc_now()
        cutoff = format_utc_timestamp(now - self._history_retention)
        cleanup_before = format_utc_timestamp(now - self._browse_token_lifetime)
        cleanup_started_at = format_utc_timestamp(now)
        with self._tag_history_positions_lock:
            previous_positions = self._tag_history_positions
        search = _TagHistorySearch(limit, previous_positions)
        with session_scope(self._session_factory) as session:
            state = session.scalar(
                select(CatalogSyncStateRecord)
                .where(CatalogSyncStateRecord.singleton == 1)
                .with_for_update()
            )
            if state is None:
                raise RuntimeError("catalog synchronization state is unavailable")
            rows = list(
                session.scalars(
                    select(CatalogEventRecord)
                    .where(
                        CatalogEventRecord.published.is_(True),
                        CatalogEventRecord.revision > state.retained_revision,
                    )
                    .order_by(CatalogEventRecord.revision)
                    .limit(limit)
                )
            )
            expired = []
            for event in rows:
                if event.committed_at is None or event.committed_at >= cutoff:
                    break
                expired.append(event)
            if expired:
                last_revision = expired[-1].revision
                if last_revision is None:
                    raise RuntimeError("published catalog event has no revision")
                session.execute(
                    delete(CatalogEventRecord).where(
                        CatalogEventRecord.sequence.in_([event.sequence for event in expired])
                    )
                )
                state.retained_revision = int(last_revision)
                session.flush()
            _reap_unreferenced_tag_history(
                session,
                limit=limit - len(expired),
                cleanup_before=cleanup_before,
                cleanup_started_at=cleanup_started_at,
                search=search,
            )
        with self._tag_history_positions_lock:
            if self._tag_history_positions is previous_positions:
                self._tag_history_positions = search.positions
        return len(expired)

    def _decode_cursor(
        self,
        token: str,
        *,
        mode: _CursorMode,
        state: CatalogSyncStateRecord,
        view: str,
        principal_identity: str,
    ) -> dict[str, object]:
        payload = self._tokens.decode(token)
        expected = (
            {
                "after",
                "deadline",
                "mode",
                "principal",
                "source",
                "start",
                "upper",
                "version",
                "view",
            }
            if mode == "catalog"
            else {
                "after",
                "bootstrap",
                "deadline",
                "mode",
                "principal",
                "source",
                "through",
                "version",
                "view",
            }
        )
        if set(payload) != expected or payload.get("version") != 1 or payload.get("mode") != mode:
            raise BadRequest("catalog synchronization cursor is invalid")
        if payload.get("source") != state.source_identity:
            raise CatalogSyncSourceChanged("catalog synchronization source identity changed")
        if payload.get("principal") != principal_identity:
            raise Forbidden("catalog synchronization cursor belongs to another principal")
        if payload.get("view") != view:
            raise CatalogSyncViewChanged("catalog synchronization authorization view changed")
        if int(utc_now().timestamp()) >= _cursor_integer(payload, "deadline"):
            raise CatalogSyncCursorExpired("catalog synchronization cursor expired")
        return payload

    def _validate_limit(self, limit: int) -> None:
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= min(self._page_size_max, CATALOG_SYNC_PAGE_SIZE_MAX)
        ):
            raise BadRequest("catalog synchronization page size is outside the configured bound")


def _state(session: Session) -> CatalogSyncStateRecord:
    state = session.get(CatalogSyncStateRecord, 1)
    if state is None:
        raise RuntimeError("catalog synchronization state is unavailable")
    return state


def _reap_unreferenced_tag_history(
    session: Session,
    *,
    limit: int,
    cleanup_before: str,
    cleanup_started_at: str,
    search: _TagHistorySearch | None = None,
) -> _TagHistoryCleanupMetrics:
    """Apply at most ``limit`` durable row changes to retired tag history."""

    search = search or _TagHistorySearch(limit)
    changed = 0
    deleted = 0
    while changed < max(0, limit):
        action = _reap_unreferenced_tag_history_rows(
            session,
            limit=limit - changed,
            cleanup_before=cleanup_before,
            cleanup_started_at=cleanup_started_at,
            search=search,
        )
        if action is None:
            break
        session.flush()
        changed += action.changed_rows
        deleted += action.deleted_rows
    return _TagHistoryCleanupMetrics(
        selected_rows=changed,
        locked_rows=changed,
        changed_rows=changed,
        deleted_rows=deleted,
        candidate_rows=search.examined_rows,
        candidate_lock_targets=search.lock_candidates,
        candidate_page_queries=search.page_queries,
        candidate_upper_queries=search.upper_queries,
    )


def _reap_unreferenced_tag_history_rows(
    session: Session,
    *,
    limit: int,
    cleanup_before: str,
    cleanup_started_at: str,
    search: _TagHistorySearch,
) -> _TagHistoryCleanupAction | None:
    reclamation = session.scalar(
        select(CollectionTagNodeReclamationRecord)
        .order_by(CollectionTagNodeReclamationRecord.node_digest)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    if reclamation is not None:
        node = session.scalar(
            select(CollectionTagNodeRecord)
            .where(CollectionTagNodeRecord.digest == reclamation.node_digest)
            .with_for_update()
        )
        if node is None:
            session.delete(reclamation)
            return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)
        if _tag_node_has_live_owner(session, reclamation.node_digest):
            expected_children = {
                child.digest for child in decode_collection_tag_node(node.encoded).children
            }
            actual_children = set(
                session.scalars(
                    select(CollectionTagNodeEdgeRecord.child_digest).where(
                        CollectionTagNodeEdgeRecord.parent_digest == reclamation.node_digest
                    )
                )
            )
            if actual_children != expected_children:
                raise RuntimeError("a partially reclaimed catalog tag node gained an owner")
            session.delete(reclamation)
            return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)
        edge = session.scalar(
            select(CollectionTagNodeEdgeRecord)
            .where(CollectionTagNodeEdgeRecord.parent_digest == reclamation.node_digest)
            .order_by(CollectionTagNodeEdgeRecord.child_digest)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if edge is not None:
            session.delete(edge)
            return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)
        session.delete(node)
        return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)

    construction_eligible = exists(
        select(1).where(
            CollectionTagMutationRecord.collection_id
            == CollectionTagMutationNodeReferenceRecord.collection_id,
            CollectionTagMutationRecord.operation_id
            == CollectionTagMutationNodeReferenceRecord.operation_id,
            CollectionTagMutationRecord.state == "succeeded",
            ~exists(
                select(1)
                .select_from(CollectionTagPublicationRecord)
                .join(
                    CollectionTagPublicationFrontierRecord,
                    and_(
                        CollectionTagPublicationFrontierRecord.collection_id
                        == CollectionTagPublicationRecord.collection_id,
                        CollectionTagPublicationFrontierRecord.store
                        == CollectionTagPublicationRecord.store,
                    ),
                )
                .where(
                    CollectionTagPublicationRecord.collection_id
                    == CollectionTagMutationRecord.collection_id,
                    CollectionTagPublicationRecord.desired_head_identity
                    == CollectionTagMutationRecord.result_head_identity,
                    CollectionTagPublicationFrontierRecord.head_identity
                    == CollectionTagMutationRecord.result_head_identity,
                    CollectionTagPublicationFrontierRecord.expanded.is_(False),
                )
            ),
        )
    )
    construction = _tag_history_search_rows(
        session,
        family="construction",
        model=CollectionTagMutationNodeReferenceRecord,
        eligible=construction_eligible,
        search=search,
        limit=limit,
    )
    if construction:
        for construction_reference in construction:
            session.delete(construction_reference)
        return _TagHistoryCleanupAction(
            changed_rows=len(construction), deleted_rows=len(construction)
        )

    frontier_eligible = and_(
        exists(
            select(1).where(
                CollectionTagRevisionRecord.collection_id
                == CollectionTagPublicationFrontierRecord.collection_id,
                CollectionTagRevisionRecord.head_identity
                == CollectionTagPublicationFrontierRecord.head_identity,
                CollectionTagRevisionRecord.cleanup_started_at.is_not(None),
                CollectionTagRevisionRecord.cleanup_started_at < cleanup_before,
            )
        ),
        ~exists(
            select(1).where(
                CollectionMutableDocumentPublicationAttemptRecord.collection_id
                == CollectionTagPublicationFrontierRecord.collection_id,
                CollectionMutableDocumentPublicationAttemptRecord.store
                == CollectionTagPublicationFrontierRecord.store,
                CollectionMutableDocumentPublicationAttemptRecord.document_kind == "tag_head",
                CollectionMutableDocumentPublicationAttemptRecord.document_identity
                == CollectionTagPublicationFrontierRecord.head_identity,
            )
        ),
    )
    frontier = _tag_history_search_rows(
        session,
        family="frontier",
        model=CollectionTagPublicationFrontierRecord,
        eligible=frontier_eligible,
        search=search,
        limit=limit,
    )
    if frontier:
        for frontier_row in frontier:
            session.delete(frontier_row)
        return _TagHistoryCleanupAction(changed_rows=len(frontier), deleted_rows=len(frontier))

    mutation_eligible = and_(
        CollectionTagMutationRecord.state == "succeeded",
        exists(
            select(1).where(
                CollectionTagRevisionRecord.collection_id
                == CollectionTagMutationRecord.collection_id,
                CollectionTagRevisionRecord.revision == CollectionTagMutationRecord.result_revision,
                CollectionTagRevisionRecord.cleanup_started_at.is_not(None),
                CollectionTagRevisionRecord.cleanup_started_at < cleanup_before,
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagMutationNodeReferenceRecord.collection_id
                == CollectionTagMutationRecord.collection_id,
                CollectionTagMutationNodeReferenceRecord.operation_id
                == CollectionTagMutationRecord.operation_id,
            )
        ),
    )
    mutation = _tag_history_search_rows(
        session,
        family="mutation",
        model=CollectionTagMutationRecord,
        eligible=mutation_eligible,
        search=search,
        limit=limit,
    )
    if mutation:
        for mutation_row in mutation:
            session.delete(mutation_row)
        return _TagHistoryCleanupAction(changed_rows=len(mutation), deleted_rows=len(mutation))

    retiring_eligible = and_(
        CollectionTagRevisionRecord.cleanup_started_at.is_not(None),
        CollectionTagRevisionRecord.cleanup_started_at < cleanup_before,
        ~exists(
            select(1).where(
                CollectionTagPublicationFrontierRecord.collection_id
                == CollectionTagRevisionRecord.collection_id,
                CollectionTagPublicationFrontierRecord.head_identity
                == CollectionTagRevisionRecord.head_identity,
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagMutationRecord.collection_id
                == CollectionTagRevisionRecord.collection_id,
                CollectionTagMutationRecord.result_revision == CollectionTagRevisionRecord.revision,
                CollectionTagMutationRecord.state == "succeeded",
            )
        ),
    )
    retiring_rows = _tag_history_search_rows(
        session,
        family="retiring",
        model=CollectionTagRevisionRecord,
        eligible=retiring_eligible,
        search=search,
        limit=1,
    )
    retiring = retiring_rows[0] if retiring_rows else None
    if retiring is not None:
        session.delete(retiring)
        return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)

    revision_eligible = and_(
        CollectionTagRevisionRecord.cleanup_started_at.is_(None),
        exists(
            select(1).where(
                CollectionRecord.id == CollectionTagRevisionRecord.collection_id,
                CollectionTagRevisionRecord.revision != CollectionRecord.tag_revision,
            )
        ),
        ~or_(
            *(
                exists(
                    select(1).where(
                        CatalogEventRecord.collection_id
                        == CollectionTagRevisionRecord.collection_id,
                        column == CollectionTagRevisionRecord.revision,
                    )
                )
                for column in (
                    CatalogEventRecord.tag_revision,
                    CatalogEventRecord.before_tag_revision,
                    CatalogEventRecord.after_tag_revision,
                )
            )
        ),
    )
    revision_rows = _tag_history_search_rows(
        session,
        family="revision",
        model=CollectionTagRevisionRecord,
        eligible=revision_eligible,
        search=search,
        limit=1,
    )
    eligible = revision_rows[0] if revision_rows else None
    if eligible is not None:
        eligible.cleanup_started_at = cleanup_started_at
        return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=0)

    visibility_eligible = and_(
        or_(
            CollectionTagVisibilityRecord.end_revision.is_not(None),
            ~exists(
                select(1).where(CollectionRecord.id == CollectionTagVisibilityRecord.collection_id)
            ),
        ),
        ~case(
            (
                CollectionTagVisibilityRecord.end_revision.is_(None),
                or_(
                    *(
                        exists(
                            select(1).where(
                                CatalogEventRecord.collection_id
                                == CollectionTagVisibilityRecord.collection_id,
                                column >= CollectionTagVisibilityRecord.start_revision,
                            )
                        )
                        for column in (
                            CatalogEventRecord.before_tag_revision,
                            CatalogEventRecord.after_tag_revision,
                        )
                    )
                ),
            ),
            else_=or_(
                *(
                    exists(
                        select(1).where(
                            CatalogEventRecord.collection_id
                            == CollectionTagVisibilityRecord.collection_id,
                            column >= CollectionTagVisibilityRecord.start_revision,
                            column < CollectionTagVisibilityRecord.end_revision,
                        )
                    )
                    for column in (
                        CatalogEventRecord.before_tag_revision,
                        CatalogEventRecord.after_tag_revision,
                    )
                )
            ),
        ),
    )
    visibility_rows = _tag_history_search_rows(
        session,
        family="visibility",
        model=CollectionTagVisibilityRecord,
        eligible=visibility_eligible,
        search=search,
        limit=1,
    )
    visibility = visibility_rows[0] if visibility_rows else None
    if visibility is not None:
        session.delete(visibility)
        return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)

    node_eligible = and_(
        ~exists(
            select(1).where(
                CollectionTagNodeReclamationRecord.node_digest == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagPublicationFrontierRecord.node_digest == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionUploadTagPublicationFrontierRecord.node_digest
                == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionUploadTagNodeReferenceRecord.node_digest == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                ArchiveUploadTerminalTagRecord.root_sha256 == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagMutationNodeReferenceRecord.node_digest
                == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagPublishedNodeRecord.node_digest == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagNodeEdgeRecord.child_digest == CollectionTagNodeRecord.digest
            )
        ),
        ~exists(
            select(1).where(
                CollectionTagRevisionRecord.root_sha256 == CollectionTagNodeRecord.digest
            )
        ),
    )
    nodes = _tag_history_search_rows(
        session,
        family="nodes",
        model=CollectionTagNodeRecord,
        eligible=node_eligible,
        search=search,
        limit=1,
    )
    node = nodes[0] if nodes else None
    if node is not None:
        session.add(
            CollectionTagNodeReclamationRecord(
                node_digest=node.digest,
                claimed_at=cleanup_started_at,
            )
        )
        return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=0)

    unused_tag_eligible = and_(
        CollectionTagRecord.collection_count == 0,
        ~exists(
            select(1).where(
                CollectionTagMembershipRecord.tag_sha256 == CollectionTagRecord.tag_sha256
            )
        ),
    )
    unused_tag_rows = _tag_history_search_rows(
        session,
        family="unused_tag",
        model=CollectionTagRecord,
        eligible=unused_tag_eligible,
        search=search,
        limit=1,
    )
    unused_tag = unused_tag_rows[0] if unused_tag_rows else None
    if unused_tag is not None:
        session.delete(unused_tag)
        return _TagHistoryCleanupAction(changed_rows=1, deleted_rows=1)
    return None


def _tag_node_has_live_owner(session: Session, digest: str) -> bool:
    columns = (
        CollectionTagPublicationFrontierRecord.node_digest,
        CollectionUploadTagPublicationFrontierRecord.node_digest,
        CollectionUploadTagNodeReferenceRecord.node_digest,
        ArchiveUploadTerminalTagRecord.root_sha256,
        CollectionTagMutationNodeReferenceRecord.node_digest,
        CollectionTagPublishedNodeRecord.node_digest,
    )
    if any(session.scalar(select(exists().where(column == digest))) is True for column in columns):
        return True
    return any(
        (
            session.scalar(
                select(exists().where(CollectionTagNodeEdgeRecord.child_digest == digest))
            ),
            session.scalar(
                select(exists().where(CollectionTagRevisionRecord.root_sha256 == digest))
            ),
        )
    )


def _catalog_collection_page_statement(
    *,
    visible: ColumnElement[bool],
    after: int,
    upper: int,
    limit: int,
) -> Select[tuple[Any, ...]]:
    return (
        select(
            CollectionRecord.id,
            CollectionRecord.archive_root_sha256,
            CollectionRecord.artifact_set_identity,
            CollectionRecord.description,
            CollectionRecord.description_revision,
            CollectionRecord.description_identity,
            CollectionRecord.tag_revision,
            CollectionRecord.tag_set_identity,
            CollectionRecord.catalog_revision,
        )
        .where(
            visible,
            CollectionRecord.id > after,
            CollectionRecord.id <= upper,
        )
        .order_by(CollectionRecord.id)
        .limit(limit + 1)
    )


def _catalog_change_revision_statement(
    *,
    after: int,
    through: int,
    limit: int,
) -> Select[tuple[int | None]]:
    return (
        select(CatalogEventRecord.revision)
        .where(
            CatalogEventRecord.published.is_(True),
            CatalogEventRecord.revision.is_not(None),
            CatalogEventRecord.revision > after,
            CatalogEventRecord.revision <= through,
        )
        .order_by(CatalogEventRecord.revision)
        .limit(limit + 1)
    )


def _authorization_view(principal: Principal) -> str:
    if principal.authorization_view_identity is not None:
        return principal.authorization_view_identity
    return hashlib.sha256(
        canonical_json_bytes(
            {
                "access": sorted([[item.permission, item.resource] for item in principal.access]),
                "principal_id": principal.id,
                "key_id": principal.key_id,
            }
        )
    ).hexdigest()


def _principal_identity(principal: Principal) -> str:
    return hashlib.sha256(
        canonical_json_bytes({"principal_id": principal.id, "key_id": principal.key_id})
    ).hexdigest()


def _deadline(lifetime: timedelta) -> int:
    return int((utc_now() + lifetime).timestamp())


def _cursor_integer(payload: Mapping[str, object], name: str) -> int:
    value = payload.get(name)
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 0 <= value <= MAX_CATALOG_SYNC_REVISION
    ):
        raise BadRequest("catalog synchronization cursor is invalid")
    return value


def _require_retained(state: CatalogSyncStateRecord, position: int) -> None:
    if position < state.retained_revision:
        raise CatalogSyncHistoryExpired("catalog synchronization history expired")
    if position > state.committed_revision:
        raise CatalogSyncSourceChanged(
            "catalog synchronization position is ahead of the current source"
        )


def _descriptor(
    *,
    collection_id: int,
    archive_root_sha256: str | None,
    artifact_set_identity: str,
    description: str | None,
    description_revision: int,
    description_identity: str,
    tag_revision: int,
    tag_set_identity: str,
    revision: int | None,
) -> CatalogSyncDescriptor:
    if archive_root_sha256 is None or revision is None:
        raise RuntimeError("published collection has no synchronization identity")
    return CatalogSyncDescriptor.model_validate(
        dict(
            collection_id=format_scalar("sequence63", collection_id),
            archive_root_sha256=archive_root_sha256,
            artifact_set_identity=artifact_set_identity,
            description=description,
            description_revision=description_revision,
            description_identity=description_identity,
            tag_revision=tag_revision,
            tag_set_identity=tag_set_identity,
            revision=str(revision),
        )
    )


__all__ = ["SqlAlchemyCatalogSyncService"]
