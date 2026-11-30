"""Transactional staging of a non-authoritative canonical discovery generation.

The caller supplies already validated exact journal snapshots. Small committed
batches may be retried; the active generation is changed only by a separate
complete-generation publication step.
"""

from __future__ import annotations

import base64
import hashlib
import json
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, cast

from riverhog_canonical_json import canonical_json_bytes
from riverhog_provenance_contracts import core_contract
from sqlalchemy import Table, func, or_, select
from sqlalchemy.orm import Session
from time_formats import utc_timestamp_now

from riverhog_core.canonical_discovery_extraction import (
    ascii_fold,
    assertion_postings,
    declared_profile_sections,
    literal_chunks,
)
from riverhog_core.canonical_discovery_rows import IndexedAssertion, core_edges
from riverhog_core.catalog_models import CollectionDeletionRecord, CollectionRecord
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexAssertionRecord,
    CollectionProvenanceIndexEdgeRecord,
    CollectionProvenanceIndexEntryRecord,
    CollectionProvenanceIndexFactRecord,
    CollectionProvenanceIndexGenerationRecord,
    CollectionProvenanceIndexLinkRecord,
    CollectionProvenanceIndexMemberRecord,
    CollectionProvenanceIndexProfileRecord,
    CollectionProvenanceIndexSnapshotRecord,
    CollectionProvenanceIndexStateRecord,
    CollectionProvenanceIndexTextChunkRecord,
    CollectionProvenanceIndexValueRecord,
)

_EXTRACTION_POLICY = {
    "format": "riverhog-canonical-discovery-extraction/v2",
    "representation": "accepted-direct-history-facts/original-assertion-intervals",
    "support_order": "journal/entry-sequence/assertion/scope",
    "text": "literal/exact-or-ascii-fold",
    "name_bytes": "escape-and-explicit-codec",
    "scope": "member/input-history/collection/recorded-history",
    "profile_data": "lexical-only",
    "record_state": "effective-or-retracted",
}


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


EXTRACTION_CONTRACT_SHA256 = _sha256(canonical_json_bytes(_EXTRACTION_POLICY))
_MAX_ROWS_PER_BATCH = 32
_MAX_POSTINGS_PER_ASSERTION = 20_000
_MAX_POSTINGS_PER_PAGE = 50_000
_MAX_TEXT_CHUNKS_PER_POSTING = 10_000
_MAX_TEXT_CHUNKS_PER_PAGE = 10_000


class StaleIndexBuild(RuntimeError):
    pass


class IndexResourceLimit(RuntimeError):
    pass


def _indexable_collection(session: Session, collection_id: int) -> CollectionRecord | None:
    collection = session.get(CollectionRecord, collection_id, with_for_update=True)
    if collection is not None and session.get(CollectionDeletionRecord, collection_id) is not None:
        raise StaleIndexBuild("collection deletion fenced discovery indexing")
    return collection


def begin_index_build(session: Session, *, collection_id: int) -> str:
    """Fence one rebuild against the current archive root and prior worker epoch."""

    collection = _indexable_collection(session, collection_id)
    if (
        collection is None
        or collection.archive_root_sha256 is None
        or collection.provenance_identity is None
        or collection.artifact_set_identity is None
    ):
        raise StaleIndexBuild("collection has no sealed canonical archive root")
    state = session.get(CollectionProvenanceIndexStateRecord, collection_id, with_for_update=True)
    if state is None:
        state = CollectionProvenanceIndexStateRecord(collection_id=collection_id, epoch=1)
        session.add(state)
    else:
        state.epoch += 1
    build_id = str(uuid.uuid4())
    state.pending_build_id = build_id
    state.phase = "indexing"
    state.failure = None
    session.add(
        CollectionProvenanceIndexGenerationRecord(
            build_id=build_id,
            collection_id=collection_id,
            archive_generation=collection.archive_generation,
            archive_root_sha256=collection.archive_root_sha256,
            provenance_identity=collection.provenance_identity,
            core_contract_sha256=core_contract().contract_sha256,
            extraction_contract_sha256=EXTRACTION_CONTRACT_SHA256,
            complete=False,
            expected_epoch=state.epoch,
            created_at=utc_timestamp_now(),
        )
    )
    return build_id


def _require_pending(session: Session, build_id: str) -> CollectionProvenanceIndexGenerationRecord:
    build = session.get(CollectionProvenanceIndexGenerationRecord, build_id)
    if build is None or build.complete:
        raise StaleIndexBuild("discovery build is absent or already complete")
    collection = _indexable_collection(session, build.collection_id)
    state = session.get(
        CollectionProvenanceIndexStateRecord, build.collection_id, with_for_update=True
    )
    if (
        state is None
        or state.pending_build_id != build_id
        or state.epoch != build.expected_epoch
        or collection is None
        or collection.archive_generation != build.archive_generation
        or collection.archive_root_sha256 != build.archive_root_sha256
        or collection.provenance_identity != build.provenance_identity
    ):
        raise StaleIndexBuild("discovery worker lost its archive-root fence")
    return build


def _same_record(existing: Any, proposed: Any, fields: tuple[str, ...]) -> bool:
    return all(getattr(existing, field) == getattr(proposed, field) for field in fields)


def _stage_anchor(
    session: Session, *, build_id: str, node_key: str, anchor: Mapping[str, Any]
) -> None:
    proposed = CollectionProvenanceIndexSnapshotRecord(
        build_id=build_id,
        journal_id=anchor["journal_id"],
        prefix_sha256=anchor["prefix_sha256"],
        prefix_bytes=int(anchor["prefix_bytes"]),
        through_entry_id=anchor["through"]["entry_id"],
        through_sequence=int(anchor["through"]["sequence"]),
        through_json_sha256=anchor["through"]["json_sha256"],
        node_key=node_key,
    )
    existing = session.get(
        CollectionProvenanceIndexSnapshotRecord,
        (build_id, proposed.journal_id, proposed.prefix_sha256),
    )
    if existing is None:
        session.add(proposed)
    elif not _same_record(
        existing,
        proposed,
        ("prefix_bytes", "through_entry_id", "through_sequence", "through_json_sha256", "node_key"),
    ):
        raise StaleIndexBuild("exact selected prefix changed during discovery staging")


def _scalar_type(value: object) -> str:
    if value is None:
        return "null"
    if type(value) is bool:
        return "boolean"
    if type(value) is int:
        return "integer"
    if type(value) is str:
        return "string"
    raise TypeError("nonportable index scalar")


def stage_assertion_page(
    session: Session,
    *,
    build_id: str,
    rows: Sequence[IndexedAssertion],
    retired: Mapping[str, int | None],
) -> None:
    """Stage <=32 complete rows; a retry cannot alter existing exact support."""

    _require_pending(session, build_id)
    if not 1 <= len(rows) <= _MAX_ROWS_PER_BATCH:
        raise ValueError("discovery assertion page must contain 1 to 32 rows")
    if len({row.row_key for row in rows}) != len(rows):
        raise ValueError("discovery assertion page repeats a row key")
    if sum(len(row.postings) for row in rows) > _MAX_POSTINGS_PER_PAGE:
        raise IndexResourceLimit("discovery page exceeds scalar posting budget")
    new_rows: list[IndexedAssertion] = []
    for row in rows:
        if len(row.postings) > _MAX_POSTINGS_PER_ASSERTION:
            raise IndexResourceLimit("assertion exceeds scalar posting budget")
        entry = session.get(
            CollectionProvenanceIndexEntryRecord,
            (build_id, row.journal_id, row.entry_sequence),
        )
        if entry is None or (entry.entry_id, entry.json_sha256) != (
            row.entry_id,
            row.entry_sha256,
        ):
            raise StaleIndexBuild("assertion has no exact staged journal entry")
        existing = session.get(CollectionProvenanceIndexAssertionRecord, (build_id, row.row_key))
        if existing is not None:
            if not _same_record(
                existing,
                row,
                ("assertion_id", "referent_id", "kind", "canonical_json"),
            ) or (existing.journal_id, existing.sequence, existing.retired_sequence) != (
                row.journal_id,
                row.entry_sequence,
                retired[row.row_key],
            ):
                raise StaleIndexBuild("assertion row changed during retry")
            continue
        new_rows.append(row)
        session.add(
            CollectionProvenanceIndexAssertionRecord(
                build_id=build_id,
                row_key=row.row_key,
                journal_id=row.journal_id,
                sequence=row.entry_sequence,
                entry_id=row.entry_id,
                assertion_id=row.assertion_id,
                referent_id=row.referent_id,
                kind=row.kind,
                retired_sequence=retired[row.row_key],
                assertion_sha256=_sha256(row.canonical_json),
                canonical_json=row.canonical_json,
            )
        )
    session.flush()
    for row in new_rows:
        for pointer in row.profiles:
            session.add(
                CollectionProvenanceIndexProfileRecord(
                    build_id=build_id,
                    row_key=row.row_key,
                    pointer=pointer.pointer,
                    contract_id=pointer.profile.contract_id,
                    contract_sha256=pointer.profile.contract_sha256,
                    schema_id=pointer.profile.schema_id,
                )
            )
        for ordinal, edge in enumerate(row.edges):
            session.add(
                CollectionProvenanceIndexEdgeRecord(
                    build_id=build_id,
                    row_key=row.row_key,
                    ordinal=ordinal,
                    role=edge.role,
                    target_id=edge.target_id,
                    target_type=edge.target_type,
                    target_scope=edge.target_scope,
                    exact_foreign_reference_json=edge.exact_foreign_reference,
                )
            )
        for ordinal, posting in enumerate(row.postings):
            value = posting.value
            text = value if type(value) is str else None
            session.add(
                CollectionProvenanceIndexValueRecord(
                    build_id=build_id,
                    row_key=row.row_key,
                    ordinal=ordinal,
                    pointer=posting.pointer,
                    representation=posting.representation,
                    scalar_type=_scalar_type(value),
                    source_value_sha256=posting.source_value_sha256,
                    exact_json=canonical_json_bytes(value),
                    text_value=text,
                    folded_text=ascii_fold(text) if text is not None else None,
                )
            )
    session.flush()
    chunk_count = 0
    for row in new_rows:
        for ordinal, posting in enumerate(row.postings):
            text = posting.value if type(posting.value) is str else None
            if text is None or posting.representation == "exact-bytes":
                continue
            for chunk_ordinal, (offset, content) in enumerate(literal_chunks(text)):
                if chunk_ordinal >= _MAX_TEXT_CHUNKS_PER_POSTING:
                    raise IndexResourceLimit("scalar exceeds literal text chunk budget")
                chunk_count += 1
                if chunk_count > _MAX_TEXT_CHUNKS_PER_PAGE:
                    raise IndexResourceLimit("discovery page exceeds literal text chunk budget")
                session.add(
                    CollectionProvenanceIndexTextChunkRecord(
                        build_id=build_id,
                        row_key=row.row_key,
                        value_ordinal=ordinal,
                        chunk_ordinal=chunk_ordinal,
                        codepoint_offset=offset,
                        text_chunk=content,
                        folded_chunk=ascii_fold(content),
                    )
                )
                if chunk_count % 256 == 0:
                    session.flush()
    session.flush()


def stage_compact_member(
    session: Session,
    *,
    build_id: str,
    artifact_id: str,
    bytes: int,
    sha256: str,
    journal_id: str,
    prefix_sha256: str,
    delivery_association_id: str,
    history_node: str,
    selected_state: Mapping[str, Any],
    delivery_context_id: str,
) -> None:
    """Keep only a member's direct exact selections; build_id qualifies its root."""
    _require_pending(session, build_id)
    proposed = CollectionProvenanceIndexMemberRecord(
        build_id=build_id,
        artifact_id=artifact_id,
        bytes=bytes,
        sha256=sha256,
        journal_id=journal_id,
        prefix_sha256=prefix_sha256,
        delivery_association_id=delivery_association_id,
        history_node=history_node,
        selected_state_json=canonical_json_bytes(dict(selected_state)),
        delivery_context_id=delivery_context_id,
    )
    existing = session.get(CollectionProvenanceIndexMemberRecord, (build_id, artifact_id))
    if existing is None:
        session.add(proposed)
    elif not _same_record(
        existing,
        proposed,
        (
            "bytes",
            "sha256",
            "journal_id",
            "prefix_sha256",
            "delivery_association_id",
            "history_node",
            "selected_state_json",
            "delivery_context_id",
        ),
    ):
        raise StaleIndexBuild("member's exact selected history changed")


def source_assertion_key(journal_id: str, assertion_id: str) -> str:
    return _sha256(canonical_json_bytes({"journal_id": journal_id, "assertion_id": assertion_id}))


def authority_key(authority: Mapping[str, Any]) -> str:
    return _sha256(canonical_json_bytes(dict(authority)))


def stage_history_fact_page(session: Session, *, build_id: str, facts: Sequence[Any]) -> int:
    """Install bounded pages from the shared accepted Native history program.

    The fact payload is retained in full. Derived selector columns and lexical
    postings are deterministic acceleration; they do not establish authority.
    No member-to-assertion or transitive reach relation is admitted here.
    """
    _require_pending(session, build_id)
    if not 1 <= len(facts) <= 128:
        raise ValueError("discovery fact pages require 1 to 128 rows")
    admitted = 0
    for fact in facts:
        kind, key, value = fact.kind, fact.key, dict(fact.payload)
        encoded = canonical_json_bytes(value)
        admitted += len(encoded)
        if admitted > 16 * 1024 * 1024:
            raise IndexResourceLimit("discovery fact page exceeds admitted output bytes")
        existing = session.get(CollectionProvenanceIndexFactRecord, (build_id, kind, key))
        if existing is not None:
            if existing.payload != encoded:
                raise StaleIndexBuild("accepted direct fact differs during retry")
            continue
        owner = (
            authority_key(value["authority"])
            if kind == "record"
            else authority_key(value["imported"])
            if kind == "import"
            else None
        )
        session.add(
            CollectionProvenanceIndexFactRecord(
                build_id=build_id,
                kind=kind,
                fact_key=key,
                payload=encoded,
                owner_key=owner,
            )
        )
        if kind == "prefix":
            _stage_anchor(session, build_id=build_id, node_key=key, anchor=value["anchor"])
        elif kind == "entry":
            anchor = value["anchor"]
            through = anchor["through"]
            session.add(
                CollectionProvenanceIndexEntryRecord(
                    build_id=build_id,
                    journal_id=value["journal_id"],
                    sequence=int(through["sequence"]),
                    entry_id=through["entry_id"],
                    json_sha256=through["json_sha256"],
                    entry_kind=value["kind"],
                    prefix_sha256=anchor["prefix_sha256"],
                    prefix_bytes=int(anchor["prefix_bytes"]),
                )
            )
        elif kind == "assertion":
            raw, entry = value["row"], value["entry"]
            journal = value["journal_id"]
            row_key = source_assertion_key(journal, raw["assertion_id"])
            row = IndexedAssertion(
                row_key=row_key,
                journal_id=journal,
                prefix_sha256="",
                entry_id=entry["entry_id"],
                entry_sequence=int(value["born"]),
                entry_sha256=entry["json_sha256"],
                assertion_id=raw["assertion_id"],
                referent_id=raw["id"],
                kind=raw["type"],
                assertion_state="effective",
                canonical_json=canonical_json_bytes(raw),
                postings=tuple(assertion_postings(raw)),
                profiles=tuple(declared_profile_sections(raw)),
                edges=core_edges(raw),
            )
            session.flush()
            stage_assertion_page(
                session,
                build_id=build_id,
                rows=(row,),
                retired={row_key: int(value["retired"]) if value["retired"] is not None else None},
            )
        elif kind == "edge":
            link = (build_id, value["source"], value["target"], value["role"])
            if session.get(CollectionProvenanceIndexLinkRecord, link) is None:
                session.add(
                    CollectionProvenanceIndexLinkRecord(
                        build_id=build_id,
                        source=value["source"],
                        target=value["target"],
                        role=value["role"],
                    )
                )
        session.flush()
    return int(facts[-1].ordinal)


_DATASET_TABLES = (
    CollectionProvenanceIndexSnapshotRecord,
    CollectionProvenanceIndexEntryRecord,
    CollectionProvenanceIndexAssertionRecord,
    CollectionProvenanceIndexProfileRecord,
    CollectionProvenanceIndexValueRecord,
    CollectionProvenanceIndexTextChunkRecord,
    CollectionProvenanceIndexEdgeRecord,
    CollectionProvenanceIndexMemberRecord,
    CollectionProvenanceIndexFactRecord,
    CollectionProvenanceIndexLinkRecord,
)


def _dataset_sha256(session: Session, build_id: str) -> str:
    """Commit logical rows in deterministic order without materializing the dataset."""

    digest = hashlib.sha256(b"riverhog-canonical-discovery-dataset/v2\n")
    for model in _DATASET_TABLES:
        table = cast(Table, model.__table__)
        columns = [column for column in table.columns if column.name != "build_id"]
        keys = [column for column in table.primary_key.columns if column.name != "build_id"]
        statement = (
            select(*columns)
            .where(table.c.build_id == build_id)
            .order_by(*keys)
            .execution_options(yield_per=128)
        )
        for row in session.execute(statement):
            values = {
                str(column.name): (
                    {"base64": base64.b64encode(value).decode("ascii")}
                    if isinstance(value, bytes)
                    else str(value)
                    if type(value) is int
                    else value
                )
                for column, value in zip(columns, row, strict=True)
            }
            encoded = canonical_json_bytes({"table": str(table.name), "values": values})
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)
    return digest.hexdigest()


def complete_index_build(
    session: Session,
    *,
    build_id: str,
    expected_facts: int,
    expected_members: int,
) -> str:
    """Seal the complete direct program and all exact member selections."""
    build = _require_pending(session, build_id)
    session.flush()
    facts = int(
        session.scalar(
            select(func.count())
            .select_from(CollectionProvenanceIndexFactRecord)
            .where(CollectionProvenanceIndexFactRecord.build_id == build_id)
        )
        or 0
    )
    members = int(
        session.scalar(
            select(func.count())
            .select_from(CollectionProvenanceIndexMemberRecord)
            .where(CollectionProvenanceIndexMemberRecord.build_id == build_id)
        )
        or 0
    )
    if (facts, members) != (expected_facts, expected_members):
        raise StaleIndexBuild("discovery direct generation is incomplete")
    for payload in session.scalars(
        select(CollectionProvenanceIndexFactRecord.payload)
        .where(
            CollectionProvenanceIndexFactRecord.build_id == build_id,
            CollectionProvenanceIndexFactRecord.kind == "journal",
        )
        .execution_options(yield_per=32)
    ):
        coverage = json.loads(payload)
        anchor = coverage["anchor"]
        journal = anchor["journal_id"]
        count = session.scalar(
            select(func.count())
            .select_from(CollectionProvenanceIndexEntryRecord)
            .where(
                CollectionProvenanceIndexEntryRecord.build_id == build_id,
                CollectionProvenanceIndexEntryRecord.journal_id == journal,
            )
        )
        end = session.get(
            CollectionProvenanceIndexEntryRecord,
            (build_id, journal, int(anchor["through"]["sequence"])),
        )
        if (
            count != int(anchor["through"]["sequence"]) + 1
            or end is None
            or (end.entry_id, end.json_sha256, end.prefix_sha256, end.prefix_bytes)
            != (
                anchor["through"]["entry_id"],
                anchor["through"]["json_sha256"],
                anchor["prefix_sha256"],
                int(anchor["prefix_bytes"]),
            )
        ):
            raise StaleIndexBuild("original source entries are incomplete")
        assertion_count = session.scalar(
            select(func.count())
            .select_from(CollectionProvenanceIndexAssertionRecord)
            .where(
                CollectionProvenanceIndexAssertionRecord.build_id == build_id,
                CollectionProvenanceIndexAssertionRecord.journal_id == journal,
            )
        )
        if count != coverage["entry_count"] or assertion_count != coverage["assertion_count"]:
            raise StaleIndexBuild("original source fact coverage is incomplete")
    for member in session.scalars(
        select(CollectionProvenanceIndexMemberRecord)
        .where(
            CollectionProvenanceIndexMemberRecord.build_id == build_id,
        )
        .execution_options(yield_per=32)
    ):
        history = session.get(
            CollectionProvenanceIndexFactRecord, (build_id, "history", member.history_node)
        )
        prefix = session.get(
            CollectionProvenanceIndexSnapshotRecord,
            (build_id, member.journal_id, member.prefix_sha256),
        )
        if history is None or prefix is None:
            raise StaleIndexBuild("member's direct history or primary selection is absent")
        selected = json.loads(history.payload)
        if canonical_json_bytes(selected["selected_state"]) != member.selected_state_json:
            raise StaleIndexBuild("member State differs from accepted history selection")
        identity, primary = selected["binding"], selected["descriptor"]["primary"]
        if (
            identity["artifact_id"],
            int(identity["bytes"]),
            identity["sha256"],
            primary["journal"]["journal_id"],
            primary["journal"]["prefix_sha256"],
            primary["delivery_association_id"],
        ) != (
            member.artifact_id,
            member.bytes,
            member.sha256,
            member.journal_id,
            member.prefix_sha256,
            member.delivery_association_id,
        ):
            raise StaleIndexBuild("member identity differs from accepted exact history")
        association = session.scalar(
            select(CollectionProvenanceIndexAssertionRecord.canonical_json).where(
                CollectionProvenanceIndexAssertionRecord.build_id == build_id,
                CollectionProvenanceIndexAssertionRecord.journal_id == member.journal_id,
                CollectionProvenanceIndexAssertionRecord.referent_id
                == member.delivery_association_id,
                CollectionProvenanceIndexAssertionRecord.sequence <= prefix.through_sequence,
                or_(
                    CollectionProvenanceIndexAssertionRecord.retired_sequence.is_(None),
                    CollectionProvenanceIndexAssertionRecord.retired_sequence
                    > prefix.through_sequence,
                ),
            )
        )
        if association is None or json.loads(association).get("delivery_context_id") != (
            member.delivery_context_id
        ):
            raise StaleIndexBuild("member delivery context differs from its published root")
    dataset_sha256 = _dataset_sha256(session, build_id)
    generation_id = _sha256(
        canonical_json_bytes(
            {
                "format": "riverhog-canonical-discovery-generation/v2",
                "archive_root_sha256": build.archive_root_sha256,
                "provenance_identity": build.provenance_identity,
                "core_contract_sha256": build.core_contract_sha256,
                "extraction_contract_sha256": build.extraction_contract_sha256,
                "dataset_sha256": dataset_sha256,
            }
        )
    )
    build.dataset_sha256 = dataset_sha256
    build.generation_id = generation_id
    build.complete = True
    build.completed_at = utc_timestamp_now()
    return generation_id


def publish_index_build(session: Session, *, build_id: str) -> str:
    """Atomically switch one root-fenced completed generation pointer."""

    build = session.get(CollectionProvenanceIndexGenerationRecord, build_id)
    if build is None or not build.complete or build.generation_id is None:
        raise StaleIndexBuild("discovery generation is not complete")
    collection = _indexable_collection(session, build.collection_id)
    state = session.get(
        CollectionProvenanceIndexStateRecord, build.collection_id, with_for_update=True
    )
    if (
        state is None
        or state.pending_build_id != build_id
        or state.epoch != build.expected_epoch
        or collection is None
        or collection.archive_generation != build.archive_generation
        or collection.archive_root_sha256 != build.archive_root_sha256
        or collection.provenance_identity != build.provenance_identity
    ):
        raise StaleIndexBuild("completed discovery worker lost its publication fence")
    state.active_build_id = build_id
    state.pending_build_id = None
    state.phase = "ready"
    state.failure = None
    return build.generation_id


__all__ = [
    "EXTRACTION_CONTRACT_SHA256",
    "IndexResourceLimit",
    "StaleIndexBuild",
    "begin_index_build",
    "complete_index_build",
    "publish_index_build",
    "stage_compact_member",
    "stage_history_fact_page",
    "source_assertion_key",
    "authority_key",
]
