"""Rebuildable, versioned canonical provenance discovery projection.

Archive roots and exact journals remain authority. These rows may be discarded
and reconstructed from authenticated archive contents without changing a member.
"""

from __future__ import annotations

import builtins

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    ForeignKeyConstraint,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
)
from sqlalchemy.orm import Mapped, mapped_column

from riverhog_core.catalog_base import Base
from riverhog_core.catalog_models import COLLECTION_ID_TYPE


class CollectionProvenanceIndexStateRecord(Base):
    __tablename__ = "collection_provenance_index_state"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    active_build_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    pending_build_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    phase: Mapped[str] = mapped_column(String, nullable=False, default="indexing")
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        CheckConstraint("epoch >= 1", name="ck_provenance_index_state_epoch"),
        CheckConstraint(
            "phase IN ('indexing','ready','failed')",
            name="ck_provenance_index_state_phase",
        ),
    )


class CollectionProvenanceIndexGenerationRecord(Base):
    __tablename__ = "collection_provenance_index_generations"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, nullable=False)
    archive_generation: Mapped[str] = mapped_column(String(64), nullable=False)
    archive_root_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    provenance_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    core_contract_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    extraction_contract_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    dataset_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    generation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    expected_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[str] = mapped_column(String, nullable=False)
    completed_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        CheckConstraint("expected_epoch >= 1", name="ck_provenance_index_generation_epoch"),
        CheckConstraint(
            "complete = false OR dataset_sha256 IS NOT NULL AND generation_id IS NOT NULL",
            name="ck_provenance_index_generation_complete",
        ),
        Index("ix_provenance_index_generations_collection", "collection_id", "complete"),
        Index("ix_provenance_index_generations_retirement", "collection_id", "build_id"),
    )


class CollectionProvenanceIndexSnapshotRecord(Base):
    __tablename__ = "collection_provenance_index_snapshots"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    journal_id: Mapped[str] = mapped_column(String(45), primary_key=True)
    prefix_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    prefix_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    through_entry_id: Mapped[str] = mapped_column(String(45), nullable=False)
    through_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    through_json_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    node_key: Mapped[str] = mapped_column(String(160), nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id"],
            ["collection_provenance_index_generations.build_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint("prefix_bytes > 0", name="ck_provenance_index_snapshot_bytes"),
        Index("ix_provenance_index_snapshots_journal", "journal_id", "prefix_sha256"),
        Index("ix_provenance_index_snapshot_node", "build_id", "node_key"),
    )


class CollectionProvenanceIndexEntryRecord(Base):
    __tablename__ = "collection_provenance_index_entries"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    journal_id: Mapped[str] = mapped_column(String(45), primary_key=True)
    sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    entry_id: Mapped[str] = mapped_column(String(45), nullable=False)
    json_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    entry_kind: Mapped[str] = mapped_column(String, nullable=False)
    prefix_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id"],
            ["collection_provenance_index_generations.build_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint("sequence >= 0", name="ck_provenance_index_entry_sequence"),
        Index("ix_provenance_index_entries_identity", "build_id", "entry_id"),
    )


class CollectionProvenanceIndexAssertionRecord(Base):
    __tablename__ = "collection_provenance_index_assertions"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    row_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    journal_id: Mapped[str] = mapped_column(String(45), nullable=False)
    sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    retired_sequence: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    entry_id: Mapped[str] = mapped_column(String(45), nullable=False)
    assertion_id: Mapped[str] = mapped_column(String(45), nullable=False)
    referent_id: Mapped[str] = mapped_column(String(45), nullable=False)
    kind: Mapped[str] = mapped_column(String(160), nullable=False)
    assertion_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    canonical_json: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id", "journal_id", "sequence"],
            [
                "collection_provenance_index_entries.build_id",
                "collection_provenance_index_entries.journal_id",
                "collection_provenance_index_entries.sequence",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "retired_sequence IS NULL OR retired_sequence >= sequence",
            name="ck_provenance_index_assertion_retirement",
        ),
        Index("ix_provenance_index_assertion_kind", "build_id", "journal_id", "kind", "row_key"),
        Index(
            "ix_provenance_index_assertion_referent",
            "build_id",
            "journal_id",
            "referent_id",
            "sequence",
        ),
        Index("ix_provenance_index_assertion_identity", "build_id", "journal_id", "assertion_id"),
    )


class CollectionProvenanceIndexProfileRecord(Base):
    __tablename__ = "collection_provenance_index_profiles"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    row_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    pointer: Mapped[str] = mapped_column(String(4096), primary_key=True)
    contract_id: Mapped[str] = mapped_column(String(1024), nullable=False)
    contract_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    schema_id: Mapped[str] = mapped_column(String(1024), nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id", "row_key"],
            [
                "collection_provenance_index_assertions.build_id",
                "collection_provenance_index_assertions.row_key",
            ],
            ondelete="CASCADE",
        ),
        Index(
            "ix_provenance_index_profile_pin", "build_id", "contract_sha256", "schema_id", "row_key"
        ),
    )


class CollectionProvenanceIndexValueRecord(Base):
    __tablename__ = "collection_provenance_index_values"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    row_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    ordinal: Mapped[int] = mapped_column(Integer, primary_key=True)
    pointer: Mapped[str] = mapped_column(String(4096), nullable=False)
    representation: Mapped[str] = mapped_column(String(32), nullable=False)
    scalar_type: Mapped[str] = mapped_column(String(16), nullable=False)
    source_value_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    exact_json: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    text_value: Mapped[str | None] = mapped_column(Text, nullable=True)
    folded_text: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id", "row_key"],
            [
                "collection_provenance_index_assertions.build_id",
                "collection_provenance_index_assertions.row_key",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint("ordinal >= 0", name="ck_provenance_index_value_ordinal"),
        CheckConstraint(
            "representation IN ('json-scalar','declared-text','byte-escape','exact-bytes')",
            name="ck_provenance_index_value_representation",
        ),
        CheckConstraint(
            "scalar_type IN ('string','integer','boolean','null')",
            name="ck_provenance_index_value_type",
        ),
        Index("ix_provenance_index_value_pointer", "build_id", "pointer", "representation"),
        Index("ix_provenance_index_value_type", "build_id", "scalar_type", "source_value_sha256"),
    )


class CollectionProvenanceIndexTextChunkRecord(Base):
    __tablename__ = "collection_provenance_index_text_chunks"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    row_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value_ordinal: Mapped[int] = mapped_column(Integer, primary_key=True)
    chunk_ordinal: Mapped[int] = mapped_column(Integer, primary_key=True)
    codepoint_offset: Mapped[int] = mapped_column(BigInteger, nullable=False)
    text_chunk: Mapped[str] = mapped_column(Text, nullable=False)
    folded_chunk: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id", "row_key", "value_ordinal"],
            [
                "collection_provenance_index_values.build_id",
                "collection_provenance_index_values.row_key",
                "collection_provenance_index_values.ordinal",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint("chunk_ordinal >= 0", name="ck_provenance_index_text_ordinal"),
        CheckConstraint("codepoint_offset >= 0", name="ck_provenance_index_text_offset"),
        Index(
            "ix_provenance_index_text_trgm",
            "text_chunk",
            postgresql_using="gin",
            postgresql_ops={"text_chunk": "gin_trgm_ops"},
        ),
        Index(
            "ix_provenance_index_folded_trgm",
            "folded_chunk",
            postgresql_using="gin",
            postgresql_ops={"folded_chunk": "gin_trgm_ops"},
        ),
    )


class CollectionProvenanceIndexEdgeRecord(Base):
    __tablename__ = "collection_provenance_index_edges"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    row_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    ordinal: Mapped[int] = mapped_column(Integer, primary_key=True)
    role: Mapped[str] = mapped_column(String(80), nullable=False)
    target_id: Mapped[str] = mapped_column(String(45), nullable=False)
    target_type: Mapped[str] = mapped_column(String(80), nullable=False)
    target_scope: Mapped[str] = mapped_column(String(16), nullable=False)
    exact_foreign_reference_json: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id", "row_key"],
            [
                "collection_provenance_index_assertions.build_id",
                "collection_provenance_index_assertions.row_key",
            ],
            ondelete="CASCADE",
        ),
        Index("ix_provenance_index_edge_target", "build_id", "target_id", "role"),
    )


class CollectionProvenanceIndexMemberRecord(Base):
    __tablename__ = "collection_provenance_index_members"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    journal_id: Mapped[str] = mapped_column(String(45), nullable=False)
    prefix_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    delivery_association_id: Mapped[str] = mapped_column(String(45), nullable=False)
    history_node: Mapped[str] = mapped_column(String(80), nullable=False)
    selected_state_json: Mapped[builtins.bytes] = mapped_column(LargeBinary, nullable=False)
    delivery_context_id: Mapped[str] = mapped_column(String(45), nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id"],
            ["collection_provenance_index_generations.build_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint("bytes >= 0", name="ck_provenance_index_member_bytes"),
        Index("ix_provenance_index_member_digest", "build_id", "sha256"),
        Index("ix_provenance_index_member_history", "build_id", "history_node", "artifact_id"),
    )


class CollectionProvenanceIndexFactRecord(Base):
    """One admitted immutable direct fact, independent of the number of members."""

    __tablename__ = "collection_provenance_index_facts"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    kind: Mapped[str] = mapped_column(String(32), primary_key=True)
    fact_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    payload: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    owner_key: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id"],
            ["collection_provenance_index_generations.build_id"],
            ondelete="CASCADE",
        ),
        Index("ix_provenance_index_fact_owner", "build_id", "kind", "owner_key", "fact_key"),
    )


class CollectionProvenanceIndexLinkRecord(Base):
    """A direct dependency edge; there is deliberately no reachability table."""

    __tablename__ = "collection_provenance_index_links"

    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    source: Mapped[str] = mapped_column(String(160), primary_key=True)
    target: Mapped[str] = mapped_column(String(160), primary_key=True)
    role: Mapped[str] = mapped_column(String(32), primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["build_id"],
            ["collection_provenance_index_generations.build_id"],
            ondelete="CASCADE",
        ),
        Index("ix_provenance_index_link_reverse", "build_id", "target", "role", "source"),
    )


class CollectionProvenanceQueryRecord(Base):
    """Completed, private query spool and exact continuation-token lease."""

    __tablename__ = "collection_provenance_queries"

    query_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    query_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    read_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[int] = mapped_column(BigInteger, nullable=False)
    expires_at: Mapped[int] = mapped_column(BigInteger, nullable=False)
    max_token_expiry: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    result_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    result_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    retiring: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    work_json: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)

    __table_args__ = (Index("ix_provenance_query_expiry", "expires_at", "query_id"),)


class CollectionProvenanceQueryHitRecord(Base):
    __tablename__ = "collection_provenance_query_hits"

    query_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    ordinal: Mapped[int] = mapped_column(BigInteger, nullable=False)
    payload: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["query_id"], ["collection_provenance_queries.query_id"], ondelete="CASCADE"
        ),
        CheckConstraint("ordinal >= 0", name="ck_provenance_query_hit_ordinal"),
        Index("ix_provenance_query_hit_ordinal", "query_id", "ordinal", unique=True),
    )


class CollectionProvenanceQueryNodeRecord(Base):
    """Disk-backed query work, including queues, minima and exact State factors."""

    __tablename__ = "collection_provenance_query_nodes"

    query_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    lane: Mapped[str] = mapped_column(String(80), primary_key=True)
    node_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    payload: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    done: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    rank_journal: Mapped[str] = mapped_column(String(45), nullable=False, default="")
    rank_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    rank_assertion: Mapped[str] = mapped_column(String(45), nullable=False, default="")
    rank_scope: Mapped[str] = mapped_column(String(24), nullable=False, default="")

    __table_args__ = (
        ForeignKeyConstraint(
            ["query_id"], ["collection_provenance_queries.query_id"], ondelete="CASCADE"
        ),
        Index(
            "ix_provenance_query_pending",
            "query_id",
            "build_id",
            "lane",
            "done",
            "rank_journal",
            "rank_sequence",
            "rank_assertion",
            "rank_scope",
            "node_key",
        ),
    )


class CollectionProvenanceQueryLinkRecord(Base):
    __tablename__ = "collection_provenance_query_links"

    query_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    build_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    lane: Mapped[str] = mapped_column(String(80), primary_key=True)
    source: Mapped[str] = mapped_column(String(160), primary_key=True)
    target: Mapped[str] = mapped_column(String(160), primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["query_id"], ["collection_provenance_queries.query_id"], ondelete="CASCADE"
        ),
        Index(
            "ix_provenance_query_link_reverse", "query_id", "build_id", "lane", "target", "source"
        ),
    )


__all__ = [
    "CollectionProvenanceIndexAssertionRecord",
    "CollectionProvenanceIndexEdgeRecord",
    "CollectionProvenanceIndexEntryRecord",
    "CollectionProvenanceIndexGenerationRecord",
    "CollectionProvenanceIndexMemberRecord",
    "CollectionProvenanceIndexFactRecord",
    "CollectionProvenanceIndexLinkRecord",
    "CollectionProvenanceIndexProfileRecord",
    "CollectionProvenanceIndexSnapshotRecord",
    "CollectionProvenanceIndexStateRecord",
    "CollectionProvenanceIndexTextChunkRecord",
    "CollectionProvenanceIndexValueRecord",
    "CollectionProvenanceQueryRecord",
    "CollectionProvenanceQueryHitRecord",
    "CollectionProvenanceQueryNodeRecord",
    "CollectionProvenanceQueryLinkRecord",
]
