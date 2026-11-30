"""Permission-checked discovery over one complete canonical index generation."""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from typing import Any, cast

from riverhog_canonical_json import canonical_json_bytes, format_scalar
from riverhog_protocol import ArtifactDiscoveryRequest, AssertionClause, ValuePredicate
from riverhog_protocol.collection_tags import collection_tag_sha256
from riverhog_protocol.errors import BadRequest, Conflict, ServiceUnavailable
from riverhog_provenance_contracts import core_contract
from sqlalchemy import and_, exists, func, not_, or_, select
from sqlalchemy.orm import Session, aliased
from sqlalchemy.sql.elements import ColumnElement

from riverhog_core.app_permissions import CATALOG_READ, PROVENANCE_READ, Principal
from riverhog_core.artifact_access import artifact_scope_filter, artifact_scope_identity
from riverhog_core.canonical_discovery_compact import CompactQuery, clause_lane
from riverhog_core.canonical_discovery_extraction import ascii_fold
from riverhog_core.canonical_discovery_index import EXTRACTION_CONTRACT_SHA256
from riverhog_core.catalog_models import (
    CatalogSyncStateRecord,
    CollectionArtifactRecord,
    CollectionRecord,
    CollectionTagMembershipRecord,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexGenerationRecord as Generation,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexProfileRecord as Profile,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexStateRecord as IndexState,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexTextChunkRecord as TextChunk,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexValueRecord as Value,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryHitRecord as Hit,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryLinkRecord as WorkLink,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryNodeRecord as Work,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryRecord as Query,
)
from riverhog_core.collection_access import collection_access_filter
from riverhog_core.services.app_keys import require_current_principal

_MAX_CANDIDATE_BATCH = 256


def _selected_collections(
    session: Session, request: ArtifactDiscoveryRequest, principal: Principal | None
) -> Any:
    allowed = collection_access_filter(CollectionRecord.id, principal, CATALOG_READ)
    filters: list[ColumnElement[bool]] = [allowed]
    if request.provenance_all:
        filters.append(collection_access_filter(CollectionRecord.id, principal, PROVENANCE_READ))
    if request.collections:
        filters.append(CollectionRecord.id.in_(tuple(map(int, request.collections))))
    for tag in request.tags_all:
        filters.append(_has_tag(collection_tag_sha256(tag)))
    if request.tags_any:
        filters.append(_has_any_tag(tuple(map(collection_tag_sha256, request.tags_any))))
    if request.tags_none:
        filters.append(not_(_has_any_tag(tuple(map(collection_tag_sha256, request.tags_none)))))
    if request.description_contains is not None:
        description = func.coalesce(CollectionRecord.description, "")
        if session.get_bind().dialect.name == "sqlite":
            filters.append(func.instr(description, request.description_contains) > 0)
        else:
            filters.append(func.strpos(description, request.description_contains) > 0)
    return (
        select(
            CollectionRecord.id.label("collection_id"),
            CollectionRecord.archive_root_sha256,
            CollectionRecord.provenance_identity,
            CollectionRecord.tag_revision,
            CollectionRecord.description_revision,
            IndexState.active_build_id,
            Generation.generation_id,
            Generation.archive_root_sha256.label("index_root_sha256"),
            Generation.provenance_identity.label("index_provenance_identity"),
            Generation.core_contract_sha256,
            Generation.extraction_contract_sha256,
        )
        .outerjoin(IndexState, IndexState.collection_id == CollectionRecord.id)
        .outerjoin(
            Generation,
            and_(
                Generation.build_id == IndexState.active_build_id,
                Generation.complete.is_(True),
            ),
        )
        .where(*filters)
    )


def _has_tag(tag_sha256: str) -> ColumnElement[bool]:
    return exists(
        select(1).where(
            CollectionTagMembershipRecord.collection_id == CollectionRecord.id,
            CollectionTagMembershipRecord.tag_sha256 == tag_sha256,
        )
    )


def _has_any_tag(tag_sha256s: tuple[str, ...]) -> ColumnElement[bool]:
    return exists(
        select(1).where(
            CollectionTagMembershipRecord.collection_id == CollectionRecord.id,
            CollectionTagMembershipRecord.tag_sha256.in_(tag_sha256s),
        )
    )


def _read_identity(
    session: Session,
    selected: Any,
    *,
    request: ArtifactDiscoveryRequest,
    principal: Principal | None,
    source_identity: str,
) -> str:
    if principal is not None:
        require_current_principal(session, principal)
    member_scope = artifact_scope_identity(session, principal) if principal else None
    header = {
        "format": "riverhog-discovery-read/v2",
        "query_identity": request.identity(),
        "source_identity": source_identity,
        "principal": str(principal.id) if principal else None,
        "key_id": principal.key_id if principal else None,
        "authorization_view": principal.authorization_view_identity if principal else None,
        "member_scope": member_scope,
    }
    digest = hashlib.sha256(canonical_json_bytes(header))
    expected_core = core_contract().contract_sha256
    for row in session.execute(
        selected.order_by(selected.selected_columns.collection_id)
    ).yield_per(128):
        if request.provenance_all and (
            row.active_build_id is None
            or row.generation_id is None
            or row.index_root_sha256 != row.archive_root_sha256
            or row.index_provenance_identity != row.provenance_identity
            or row.core_contract_sha256 != expected_core
            or row.extraction_contract_sha256 != EXTRACTION_CONTRACT_SHA256
        ):
            raise ServiceUnavailable(
                "canonical discovery index is unavailable for a selected collection"
            )
        record = {
            "collection_id": format_scalar("sequence63", row.collection_id),
            "archive_root_sha256": row.archive_root_sha256,
            "index_generation": row.generation_id,
            "tag_revision": format_scalar("nonnegative", row.tag_revision),
            "description_revision": format_scalar("nonnegative", row.description_revision),
        }
        encoded = canonical_json_bytes(record)
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


def _literal_pattern(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _value_filters(
    value: Any,
    predicate: ValuePredicate,
    *,
    profile: Any | None,
) -> list[ColumnElement[bool]]:
    filters: list[ColumnElement[bool]] = []
    if predicate.pointer is not None:
        filters.append(value.pointer == predicate.pointer)
    if profile is not None:
        data_pointer = profile.pointer.concat("/data")
        filters.append(
            or_(value.pointer == data_pointer, value.pointer.startswith(data_pointer + "/"))
        )
    if predicate.operator == "bytes-equals":
        filters.extend(
            (
                value.representation == "exact-bytes",
                value.exact_json == canonical_json_bytes(predicate.value),
            )
        )
    elif predicate.operator == "equals":
        filters.append(value.representation != "exact-bytes")
        if type(predicate.value) is str:
            field = value.folded_text if predicate.text_mode == "ascii-fold" else value.text_value
            wanted = (
                ascii_fold(predicate.value)
                if predicate.text_mode == "ascii-fold"
                else predicate.value
            )
            filters.append(field == wanted)
        else:
            filters.append(value.exact_json == canonical_json_bytes(predicate.value))
    else:
        assert isinstance(predicate.value, str)
        chunk = aliased(TextChunk)
        wanted = (
            ascii_fold(predicate.value) if predicate.text_mode == "ascii-fold" else predicate.value
        )
        field = chunk.folded_chunk if predicate.text_mode == "ascii-fold" else chunk.text_chunk
        filters.extend(
            (
                value.representation != "exact-bytes",
                exists(
                    select(1).where(
                        chunk.build_id == value.build_id,
                        chunk.row_key == value.row_key,
                        chunk.value_ordinal == value.ordinal,
                        field.like(_literal_pattern(wanted), escape="\\"),
                    )
                ),
            )
        )
    return filters


def _value_exists(assertion: Any, predicate: ValuePredicate) -> ColumnElement[bool]:
    value = aliased(Value)
    return exists(
        select(1)
        .where(
            value.build_id == assertion.build_id,
            value.row_key == assertion.row_key,
            *_value_filters(value, predicate, profile=None),
        )
        .correlate(assertion)
    )


def _clause_predicate(assertion: Any, clause: AssertionClause) -> ColumnElement[bool]:
    filters: list[ColumnElement[bool]] = []
    if clause.kind is not None:
        filters.append(assertion.kind == clause.kind)
    if clause.profile is None:
        filters.extend(_value_exists(assertion, predicate) for predicate in clause.values)
    else:
        # Select value postings first, then point-check their exact profile.
        # The correlated profile probe must not become a whole-relation hash
        # merely because the requested profile pin is common.
        filters.extend(_value_exists(assertion, predicate) for predicate in clause.values)
        profile = aliased(Profile)
        statement = select(1).select_from(profile)
        profile_filters = [
            profile.build_id == assertion.build_id,
            profile.row_key == assertion.row_key,
            profile.contract_id == clause.profile.contract_id,
            profile.contract_sha256 == clause.profile.contract_sha256,
            profile.schema_id == clause.profile.schema_id,
        ]
        for predicate in clause.values:
            value = aliased(Value)
            statement = statement.join(
                value,
                and_(value.build_id == profile.build_id, value.row_key == profile.row_key),
            )
            profile_filters.extend(_value_filters(value, predicate, profile=profile))
        filters.append(exists(statement.where(*profile_filters).correlate(assertion).offset(0)))
    return and_(*filters)


def _discovery_candidate_statement(
    selected: Any, *, request: ArtifactDiscoveryRequest, principal: Principal | None
) -> Any:
    """The indexed candidate statement used before exact support validation."""
    collections = selected.subquery()
    artifacts = CollectionArtifactRecord
    statement = select(
        artifacts.collection_id,
        artifacts.artifact_id,
        artifacts.bytes,
        artifacts.sha256,
        collections.c.archive_root_sha256,
        collections.c.provenance_identity,
        collections.c.active_build_id,
        collections.c.generation_id,
        collections.c.tag_revision,
        collections.c.description_revision,
    ).join(collections, collections.c.collection_id == artifacts.collection_id)
    statement = statement.where(
        artifact_scope_filter(artifacts.collection_id, artifacts.artifact_id, principal)
    )
    if request.collections:
        # Expose the explicit bound on both sides of the selected-view join
        # so planning retains indexed collection/member lookups.
        statement = statement.where(
            artifacts.collection_id.in_(tuple(map(int, request.collections)))
        )
    if request.artifact_id is not None:
        statement = statement.where(artifacts.artifact_id == request.artifact_id)
    if request.payload_sha256 is not None:
        statement = statement.where(artifacts.sha256 == request.payload_sha256)

    return statement


def current_read_identity(
    session: Session,
    *,
    request: ArtifactDiscoveryRequest,
    principal: Principal | None,
) -> str:
    source = session.get(CatalogSyncStateRecord, 1)
    if source is None:
        raise ServiceUnavailable("catalog source identity is unavailable")
    return _read_identity(
        session,
        _selected_collections(session, request, principal),
        request=request,
        principal=principal,
        source_identity=source.source_identity,
    )


def clear_query_work_page(session: Session, *, query_id: str, limit: int = 128) -> int:
    """Receive one bounded deletion page before the query owner can retire."""
    if not 1 <= limit <= 128:
        raise ValueError("query work retirement limit must be 1 to 128")
    for model in (WorkLink, Work):
        rows = list(session.scalars(select(model).where(model.query_id == query_id).limit(limit)))
        if rows:
            for row in rows:
                session.delete(row)
            session.flush()
            return len(rows)
    return 0


def _build_query(
    session: Session,
    *,
    request: ArtifactDiscoveryRequest,
    principal: Principal | None,
    selected: Any,
    read_identity: str,
    source_identity: str,
) -> Query:
    query = Query(
        query_id=str(uuid.uuid4()),
        query_identity=request.identity(),
        read_identity=read_identity,
        complete=False,
        created_at=int(time.time()),
        expires_at=0,
        max_token_expiry=None,
        result_count=0,
        retiring=False,
    )
    session.add(query)
    session.flush()
    totals: dict[str, int] = {}
    distinct_clauses = {clause_lane(clause): clause for clause in request.provenance_all}
    for selected_root in session.execute(
        selected.order_by(selected.selected_columns.collection_id)
    ).yield_per(32):
        if not distinct_clauses:
            continue
        evaluator = CompactQuery(
            session,
            query_id=query.query_id,
            build_id=selected_root.active_build_id,
            lexical_predicate=_clause_predicate,
        )
        for clause in distinct_clauses.values():
            lane = evaluator.evaluate(clause)
            # A conjunction that has an empty clause cannot yield this root.
            if (
                session.scalar(
                    select(Work.node_key)
                    .where(
                        Work.query_id == query.query_id,
                        Work.build_id == selected_root.active_build_id,
                        Work.lane == lane,
                    )
                    .limit(1)
                )
                is None
            ):
                break
        for name, value in evaluator.counts.items():
            totals[name] = totals.get(name, 0) + value
    statement = _discovery_candidate_statement(selected, request=request, principal=principal)
    for lane in distinct_clauses:
        matched = aliased(Work)
        statement = statement.join(
            matched,
            and_(
                matched.query_id == query.query_id,
                matched.build_id == statement.selected_columns.active_build_id,
                matched.lane == lane,
                matched.node_key == CollectionArtifactRecord.artifact_id,
            ),
        )
    digest = hashlib.sha256(b"riverhog-discovery-complete-result/v1\n")
    for row in session.execute(
        statement.order_by(
            CollectionArtifactRecord.collection_id, CollectionArtifactRecord.artifact_id
        )
    ).yield_per(16):
        support: list[dict[str, Any]] = []
        for clause in request.provenance_all:
            selected_support = session.get(
                Work, (query.query_id, row.active_build_id, clause_lane(clause), row.artifact_id)
            )
            if selected_support is None:
                raise ServiceUnavailable("completed discovery conjunction lost its witness")
            support.extend(json.loads(selected_support.payload)["support"])
        hit = {
            "source_identity": source_identity,
            "collection_id": format_scalar("sequence63", row.collection_id),
            "archive_root_sha256": row.archive_root_sha256,
            "provenance_identity": row.provenance_identity,
            "artifact": {
                "artifact_id": row.artifact_id,
                "bytes": format_scalar("nonnegative", row.bytes),
                "sha256": row.sha256,
            },
            "index_generation": row.generation_id,
            "tag_revision": format_scalar("nonnegative", row.tag_revision),
            "description_revision": format_scalar("nonnegative", row.description_revision),
            "matches": support,
        }
        payload = canonical_json_bytes(hit)
        session.add(
            Hit(
                query_id=query.query_id,
                collection_id=row.collection_id,
                artifact_id=row.artifact_id,
                ordinal=query.result_count,
                payload=payload,
            )
        )
        query.result_count += 1
        digest.update(len(payload).to_bytes(8, "big"))
        digest.update(payload)
        session.flush()
    query.result_sha256 = digest.hexdigest()
    query.work_json = canonical_json_bytes(totals)
    query.complete = True
    session.flush()
    while clear_query_work_page(session, query_id=query.query_id):
        pass
    return query


def _completed_hit_page_statement(*, query_id: str, first_ordinal: int, page_size: int) -> Any:
    """Seek directly into the completed collection/artifact-ordered result."""
    return (
        select(Hit)
        .where(Hit.query_id == query_id, Hit.ordinal >= first_ordinal)
        .order_by(Hit.ordinal)
        .limit(page_size + 1)
    )


def discover_artifacts(
    session: Session,
    *,
    request: ArtifactDiscoveryRequest,
    principal: Principal | None,
    position: tuple[object, ...] | None,
) -> dict[str, object]:
    """Build once, then page one completed root-qualified private result.

    The enclosing query owner receives this exact transaction and must persist
    the actual codec-issued expiry before it returns a continuation token.
    This borrower never commits, rolls back, signs, or closes that original.
    """
    source = session.get(CatalogSyncStateRecord, 1)
    if source is None:
        raise ServiceUnavailable("catalog source identity is unavailable")
    selected = _selected_collections(session, request, principal)
    read_identity = _read_identity(
        session,
        selected,
        request=request,
        principal=principal,
        source_identity=source.source_identity,
    )
    if not request.provenance_all:
        return _metadata_page(
            session,
            request=request,
            principal=principal,
            selected=selected,
            read_identity=read_identity,
            source_identity=source.source_identity,
            position=position,
        )
    if position is None:
        query = _build_query(
            session,
            request=request,
            principal=principal,
            selected=selected,
            read_identity=read_identity,
            source_identity=source.source_identity,
        )
        previous_collection, previous_artifact = 0, ""
        first_ordinal = 0
    else:
        if len(position) != 4 or any(type(value) is not str for value in position):
            raise BadRequest("discovery page position is invalid")
        if position[0] != read_identity:
            raise Conflict("discovery read changed; restart from the first page")
        try:
            previous_collection = int(cast(str, position[2]))
            if format_scalar("sequence63", previous_collection) != position[2]:
                raise ValueError("noncanonical collection")
        except ValueError as exc:
            raise BadRequest("discovery page position is invalid") from exc
        previous_artifact = cast(str, position[3])
        existing_query = session.get(Query, position[1], with_for_update=True)
        if (
            existing_query is None
            or existing_query.retiring
            or not existing_query.complete
            or existing_query.query_identity != request.identity()
            or existing_query.read_identity != read_identity
        ):
            raise Conflict("completed discovery query is unavailable; restart from the first page")
        query = existing_query
        previous = session.get(Hit, (query.query_id, previous_collection, previous_artifact))
        if previous is None:
            raise Conflict("completed discovery result lost its continuation anchor")
        first_ordinal = previous.ordinal + 1
    rows = list(
        session.scalars(
            _completed_hit_page_statement(
                query_id=query.query_id,
                first_ordinal=first_ordinal,
                page_size=request.page_size,
            )
        )
    )
    more = len(rows) > request.page_size
    if any(row.ordinal != first_ordinal + offset for offset, row in enumerate(rows)) or (
        not more and first_ordinal + len(rows) != query.result_count
    ):
        raise Conflict("completed discovery result is incomplete; restart from the first page")
    page = [json.loads(row.payload) for row in rows[: request.page_size]]
    next_position: tuple[object, ...] | None = None
    if more:
        last = page[-1]
        next_position = (
            read_identity,
            query.query_id,
            last["collection_id"],
            last["artifact"]["artifact_id"],
        )
    if current_read_identity(session, request=request, principal=principal) != read_identity:
        raise Conflict("discovery read changed; restart from the first page")
    return {
        "format": "riverhog-artifact-discovery-page/v1",
        "query_identity": request.identity(),
        "read_identity": read_identity,
        "artifacts": page,
        "complete": not more,
        "_next_position": next_position,
        "_query_id": query.query_id,
    }


def _metadata_page(
    session: Session,
    *,
    request: ArtifactDiscoveryRequest,
    principal: Principal | None,
    selected: Any,
    read_identity: str,
    source_identity: str,
    position: tuple[object, ...] | None,
) -> dict[str, object]:
    """Metadata-only discovery retains its ordinary bounded indexed page."""
    previous_collection, previous_artifact = 0, ""
    if position is not None:
        if len(position) != 3 or any(type(value) is not str for value in position):
            raise BadRequest("discovery page position is invalid")
        if position[0] != read_identity:
            raise Conflict("discovery read changed; restart from the first page")
        try:
            previous_collection = int(cast(str, position[1]))
            if format_scalar("sequence63", previous_collection) != position[1]:
                raise ValueError("noncanonical collection")
        except ValueError as exc:
            raise BadRequest("discovery page position is invalid") from exc
        previous_artifact = cast(str, position[2])
    artifacts = CollectionArtifactRecord
    statement = _discovery_candidate_statement(selected, request=request, principal=principal)
    rows = list(
        session.execute(
            statement.where(
                or_(
                    artifacts.collection_id > previous_collection,
                    and_(
                        artifacts.collection_id == previous_collection,
                        artifacts.artifact_id > previous_artifact,
                    ),
                )
            )
            .order_by(artifacts.collection_id, artifacts.artifact_id)
            .limit(request.page_size + 1)
        )
    )
    more = len(rows) > request.page_size
    page = [
        {
            "source_identity": source_identity,
            "collection_id": format_scalar("sequence63", row.collection_id),
            "archive_root_sha256": row.archive_root_sha256,
            "provenance_identity": row.provenance_identity,
            "artifact": {
                "artifact_id": row.artifact_id,
                "bytes": format_scalar("nonnegative", row.bytes),
                "sha256": row.sha256,
            },
            "index_generation": row.generation_id,
            "tag_revision": format_scalar("nonnegative", row.tag_revision),
            "description_revision": format_scalar("nonnegative", row.description_revision),
            "matches": [],
        }
        for row in rows[: request.page_size]
    ]
    next_position = None
    if more:
        last = rows[request.page_size - 1]
        next_position = (
            read_identity,
            format_scalar("sequence63", last.collection_id),
            last.artifact_id,
        )
    return {
        "format": "riverhog-artifact-discovery-page/v1",
        "query_identity": request.identity(),
        "read_identity": read_identity,
        "artifacts": page,
        "complete": not more,
        "_next_position": next_position,
    }


__all__ = ["discover_artifacts", "current_read_identity", "clear_query_work_page"]
