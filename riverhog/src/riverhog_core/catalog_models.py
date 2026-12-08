from __future__ import annotations

import secrets
import uuid

from riverhog_protocol import (
    COLLECTION_DESCRIPTION_DOCUMENT_BYTES_MAX,
    COLLECTION_DESCRIPTION_UTF8_BYTES_MAX,
    COLLECTION_TAG_NODE_BYTES_MAX,
    COLLECTION_TAG_UTF8_BYTES_MAX,
    MAX_COLLECTION_DESCRIPTION_REVISION,
    MAX_COLLECTION_TAG_REVISION,
    collection_tag_set_identity,
)
from riverhog_protocol.paths import text_search_key
from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Computed,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from riverhog_core.catalog_base import Base
from riverhog_core.catalog_types import (
    archive_object_order_type,
    archive_sequence_type,
    authority_ordinal_type,
)

COLLECTION_ID_TYPE = BigInteger().with_variant(Integer, "sqlite")
_ARCHIVE_SEQUENCE_ZERO = "0" * 64
_AUTHORITY_ORDINAL_ZERO = "0" * 64
_MUTABLE_DOCUMENT_PUBLICATION_BYTES_MAX = COLLECTION_DESCRIPTION_DOCUMENT_BYTES_MAX


def _fixed_lowercase_integer_check(column: str, width: int) -> str:
    remainder = column
    for character in "0123456789abcdef":
        remainder = f"replace({remainder}, '{character}', '')"
    return f"length({column}) = {width} AND lower({column}) = {column} AND length({remainder}) = 0"


class StorageIncarnationRecord(Base):
    """Durable owner of one storage authority and its reserved operator name."""

    __tablename__ = "storage_incarnations"

    id: Mapped[str] = mapped_column(String(36), nullable=False)
    kind: Mapped[str] = mapped_column(String, primary_key=True)
    name: Mapped[str] = mapped_column(String, primary_key=True)
    state: Mapped[str] = mapped_column(String, nullable=False)
    binding_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    created_at: Mapped[str] = mapped_column(String, nullable=False)
    last_bound_at: Mapped[str | None] = mapped_column(String, nullable=True)
    last_read_mode: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        UniqueConstraint("id", "name", name="uq_storage_incarnations_id_name"),
        CheckConstraint("kind IN ('archive','cache')", name="ck_storage_incarnations_kind"),
        CheckConstraint(
            "state IN ('bound','disabled','retired')",
            name="ck_storage_incarnations_state",
        ),
        CheckConstraint("binding_generation >= 1", name="ck_storage_incarnations_generation"),
        CheckConstraint(
            "last_read_mode IS NULL OR last_read_mode IN ('immediate','restore_required')",
            name="ck_storage_incarnations_read_mode",
        ),
        CheckConstraint(
            "length(id) = 36 AND substr(id, 9, 1) = '-' AND "
            "substr(id, 14, 1) = '-' AND substr(id, 19, 1) = '-' AND "
            "substr(id, 24, 1) = '-' AND substr(id, 15, 1) = '4' AND "
            "substr(id, 20, 1) >= '8' AND substr(id, 20, 1) <= 'b' AND "
            + _fixed_lowercase_integer_check("replace(id, '-', '')", 32),
            name="ck_storage_incarnations_uuid4",
        ),
        Index("ix_storage_incarnations_state", "kind", "state", "name"),
    )


class CollectionTagRecord(Base):
    """Rebuildable catalog projection of one exact canonical tag value."""

    __tablename__ = "collection_tags"

    tag_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    tag: Mapped[str] = mapped_column(Text, unique=True)
    search_text: Mapped[str] = mapped_column(Text)
    created_at: Mapped[str] = mapped_column(String)
    updated_at: Mapped[str] = mapped_column(String)
    collection_count: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    memberships: Mapped[list[CollectionTagMembershipRecord]] = relationship(
        back_populates="tag_record",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )

    __table_args__ = (
        CheckConstraint("collection_count >= 0", name="ck_collection_tags_collection_count"),
        CheckConstraint(
            f"octet_length(tag) > 0 AND octet_length(tag) <= {COLLECTION_TAG_UTF8_BYTES_MAX}",
            name="ck_collection_tags_bytes",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_sha256", 64),
            name="ck_collection_tags_sha256",
        ),
        Index("ix_collection_tags_created_at", "created_at", "tag_sha256"),
        Index("ix_collection_tags_updated_at", "updated_at", "tag_sha256"),
        Index("ix_collection_tags_count", "collection_count", "tag_sha256"),
        Index(
            "ix_collection_tags_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
    )


class CollectionRecord(Base):
    __tablename__ = "collections"

    id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    search_text: Mapped[str] = mapped_column(
        String,
        Computed("CAST(id AS TEXT)"),
    )
    creation_idempotency_key: Mapped[str] = mapped_column(String)
    creation_identity_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    creation_custody_mode: Mapped[str] = mapped_column(String, nullable=False)
    creation_archive_store: Mapped[str] = mapped_column(String, nullable=False, default="archive")
    creation_use_cache: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    creation_copy_to_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    completion_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    archive_generation: Mapped[str] = mapped_column(
        String(64), nullable=False, default=lambda: secrets.token_hex(32)
    )
    delivery_context_id: Mapped[str] = mapped_column(String, nullable=False)
    artifact_set_identity: Mapped[str] = mapped_column(String(64))
    encryption_format: Mapped[str] = mapped_column(String, nullable=False)
    passphrase_id: Mapped[str] = mapped_column(String, nullable=False)
    provenance_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    inventory_identity: Mapped[str] = mapped_column(String(64))
    archive_root_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    catalog_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    ingest_source: Mapped[str | None] = mapped_column(String, nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    description_search: Mapped[str] = mapped_column(
        Text,
        default="",
        server_default=text("''"),
    )
    description_revision: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    description_identity: Mapped[str] = mapped_column(
        String(64),
        default="0" * 64,
        server_default=text(f"'{'0' * 64}'"),
    )
    description_mutation_state: Mapped[str] = mapped_column(
        String,
        default="idle",
        server_default=text("'idle'"),
    )
    pending_description: Mapped[str | None] = mapped_column(Text, nullable=True)
    pending_description_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    pending_description_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    description_attempt_count: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
    )
    description_next_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    description_last_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    description_failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    tag_revision: Mapped[int] = mapped_column(BigInteger, default=1, server_default=text("1"))
    tag_root_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tag_set_identity: Mapped[str] = mapped_column(
        String(64),
        default=lambda: collection_tag_set_identity(None),
        server_default=text(f"'{collection_tag_set_identity(None)}'"),
    )
    tag_head_identity: Mapped[str] = mapped_column(
        String(64), default="0" * 64, server_default=text(f"'{'0' * 64}'")
    )
    tag_mutation_operation_id: Mapped[str | None] = mapped_column(String, nullable=True)
    created_by_principal_id: Mapped[str] = mapped_column(String, default="riverhog")
    created_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[str] = mapped_column(String)
    is_published: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
    )
    artifact_count: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    artifact_bytes: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    artifacts: Mapped[list[CollectionArtifactRecord]] = relationship(
        back_populates="collection",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    archive_copies: Mapped[list[CollectionArchiveCopyRecord]] = relationship(
        back_populates="collection",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    tags: Mapped[list[CollectionTagMembershipRecord]] = relationship(
        back_populates="collection",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    provenance_journals: Mapped[list[CollectionProvenanceJournalRecord]] = relationship(
        back_populates="collection",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )

    __table_args__ = (
        UniqueConstraint(
            "created_by_principal_id",
            "creation_idempotency_key",
            name="uq_collections_application_idempotency_key",
        ),
        Index("ix_collections_encryption_format", "encryption_format", "id"),
        Index("ix_collections_passphrase_id", "passphrase_id", "id"),
        Index("ix_collections_created_at_id", "created_at", "id"),
        Index("ix_collections_artifact_count_id", "artifact_count", "id"),
        Index("ix_collections_artifact_bytes_id", "artifact_bytes", "id"),
        Index(
            "ix_collections_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
        Index(
            "ix_collections_description_search_trgm",
            "description_search",
            postgresql_using="gin",
            postgresql_ops={"description_search": "gin_trgm_ops"},
        ),
        CheckConstraint("artifact_count >= 0", name="ck_collections_artifact_count"),
        CheckConstraint("artifact_bytes >= 0", name="ck_collections_artifact_bytes"),
        CheckConstraint(
            _fixed_lowercase_integer_check("provenance_identity", 64),
            name="ck_collections_provenance_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("artifact_set_identity", 64),
            name="ck_collections_artifact_set_identity",
        ),
        CheckConstraint(
            "length(inventory_identity) = 64", name="ck_collections_inventory_identity"
        ),
        CheckConstraint(
            "archive_root_sha256 IS NULL OR length(archive_root_sha256) = 64",
            name="ck_collections_archive_root_sha256",
        ),
        CheckConstraint(
            "catalog_revision IS NULL OR catalog_revision > 0",
            name="ck_collections_catalog_revision",
        ),
        CheckConstraint(
            f"description IS NULL OR octet_length(description) <= "
            f"{COLLECTION_DESCRIPTION_UTF8_BYTES_MAX}",
            name="ck_collections_description_bytes",
        ),
        CheckConstraint(
            "description IS NULL AND description_search = '' OR "
            "description IS NOT NULL AND length(description_search) > 0",
            name="ck_collections_description_search",
        ),
        CheckConstraint(
            f"description_revision >= 0 AND description_revision <= "
            f"{MAX_COLLECTION_DESCRIPTION_REVISION}",
            name="ck_collections_description_revision",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("description_identity", 64),
            name="ck_collections_description_identity",
        ),
        CheckConstraint(
            "description_revision > 0 OR description IS NULL",
            name="ck_collections_initial_description",
        ),
        CheckConstraint(
            "description_mutation_state IN ('idle','pending','publishing','retry_wait')",
            name="ck_collections_description_mutation_state",
        ),
        CheckConstraint(
            "description_mutation_state = 'idle' AND pending_description_revision IS NULL "
            "AND pending_description_identity IS NULL AND description_next_attempt_at IS NULL OR "
            "description_mutation_state != 'idle' AND pending_description_revision IS NOT NULL "
            "AND pending_description_revision = description_revision + 1 "
            "AND pending_description_identity IS NOT NULL "
            "AND description_next_attempt_at IS NOT NULL",
            name="ck_collections_description_pending",
        ),
        CheckConstraint(
            f"pending_description_revision IS NULL OR pending_description_revision <= "
            f"{MAX_COLLECTION_DESCRIPTION_REVISION}",
            name="ck_collections_pending_description_revision",
        ),
        CheckConstraint(
            f"pending_description IS NULL OR octet_length(pending_description) <= "
            f"{COLLECTION_DESCRIPTION_UTF8_BYTES_MAX}",
            name="ck_collections_pending_description_bytes",
        ),
        CheckConstraint(
            "pending_description_identity IS NULL OR "
            + _fixed_lowercase_integer_check("pending_description_identity", 64),
            name="ck_collections_pending_description_identity",
        ),
        CheckConstraint(
            "description_attempt_count >= 0",
            name="ck_collections_description_attempt_count",
        ),
        CheckConstraint(
            f"tag_revision >= 1 AND tag_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collections_tag_revision",
        ),
        CheckConstraint(
            "tag_root_sha256 IS NULL OR " + _fixed_lowercase_integer_check("tag_root_sha256", 64),
            name="ck_collections_tag_root_sha256",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_set_identity", 64),
            name="ck_collections_tag_set_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_head_identity", 64),
            name="ck_collections_tag_head_identity",
        ),
    )


class CollectionTagMembershipRecord(Base):
    __tablename__ = "collection_tag_memberships"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    tag_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    added_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        ForeignKeyConstraint(["tag_sha256"], ["collection_tags.tag_sha256"], ondelete="CASCADE"),
        Index("ix_collection_tag_memberships_tag", "tag_sha256", "collection_id"),
    )

    collection: Mapped[CollectionRecord] = relationship(back_populates="tags")
    tag_record: Mapped[CollectionTagRecord] = relationship(back_populates="memberships")


class CollectionTagNodeRecord(Base):
    __tablename__ = "collection_tag_nodes"

    digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    encoded: Mapped[bytes] = mapped_column(LargeBinary)
    created_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        CheckConstraint(
            _fixed_lowercase_integer_check("digest", 64),
            name="ck_collection_tag_nodes_digest",
        ),
        CheckConstraint(
            f"length(encoded) > 0 AND length(encoded) <= {COLLECTION_TAG_NODE_BYTES_MAX}",
            name="ck_collection_tag_nodes_bytes",
        ),
    )


class CollectionTagNodeReclamationRecord(Base):
    """Durable fence while one unowned catalog tag node is dismantled."""

    __tablename__ = "collection_tag_node_reclamations"

    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    claimed_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_tag_node_reclamations_digest",
        ),
    )


class CollectionTagNodeEdgeRecord(Base):
    """One immutable structural edge in the content-addressed tag tree."""

    __tablename__ = "collection_tag_node_edges"

    parent_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    child_digest: Mapped[str] = mapped_column(String(64), primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["parent_digest"],
            ["collection_tag_nodes.digest"],
        ),
        ForeignKeyConstraint(["child_digest"], ["collection_tag_nodes.digest"]),
        CheckConstraint(
            _fixed_lowercase_integer_check("parent_digest", 64),
            name="ck_collection_tag_node_edges_parent_digest",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("child_digest", 64),
            name="ck_collection_tag_node_edges_child_digest",
        ),
        Index(
            "ix_collection_tag_node_edges_child",
            "child_digest",
            "parent_digest",
        ),
    )


class CollectionTagRevisionRecord(Base):
    __tablename__ = "collection_tag_revisions"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    root_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tag_set_identity: Mapped[str] = mapped_column(String(64))
    head_identity: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[str] = mapped_column(String)
    cleanup_started_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        CheckConstraint(
            f"revision >= 1 AND revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collection_tag_revisions_revision",
        ),
        CheckConstraint(
            "root_sha256 IS NULL OR " + _fixed_lowercase_integer_check("root_sha256", 64),
            name="ck_collection_tag_revisions_root",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_set_identity", 64),
            name="ck_collection_tag_revisions_set_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("head_identity", 64),
            name="ck_collection_tag_revisions_head_identity",
        ),
        Index(
            "ix_collection_tag_revisions_cleanup",
            "cleanup_started_at",
            "collection_id",
            "revision",
        ),
        Index("ix_collection_tag_revisions_root", "root_sha256"),
    )


class CollectionTagMutationRecord(Base):
    __tablename__ = "collection_tag_mutations"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    operation_id: Mapped[str] = mapped_column(String, primary_key=True)
    action: Mapped[str] = mapped_column(String)
    tag: Mapped[str] = mapped_column(Text)
    tag_sha256: Mapped[str] = mapped_column(String(64))
    expected_revision: Mapped[int] = mapped_column(BigInteger)
    expected_tag_set_identity: Mapped[str] = mapped_column(String(64))
    result_revision: Mapped[int] = mapped_column(BigInteger)
    result_root_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    result_tag_set_identity: Mapped[str] = mapped_column(String(64))
    result_head_identity: Mapped[str] = mapped_column(String(64))
    changed: Mapped[bool] = mapped_column(Boolean)
    state: Mapped[str] = mapped_column(String)
    initiated_by_app: Mapped[str] = mapped_column(String)
    initiated_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[str] = mapped_column(String)
    updated_at: Mapped[str] = mapped_column(String)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        CheckConstraint("action IN ('add','remove')", name="ck_collection_tag_mutations_action"),
        CheckConstraint(
            "state IN ('pending','retry_wait','succeeded')",
            name="ck_collection_tag_mutations_state",
        ),
        CheckConstraint(
            f"octet_length(tag) > 0 AND octet_length(tag) <= {COLLECTION_TAG_UTF8_BYTES_MAX}",
            name="ck_collection_tag_mutations_tag_bytes",
        ),
        CheckConstraint(
            f"expected_revision >= 1 AND expected_revision < {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collection_tag_mutations_expected_revision",
        ),
        CheckConstraint(
            "changed AND result_revision = expected_revision + 1 OR "
            "NOT changed AND result_revision = expected_revision",
            name="ck_collection_tag_mutations_result_revision",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_sha256", 64),
            name="ck_collection_tag_mutations_tag_sha256",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("expected_tag_set_identity", 64),
            name="ck_collection_tag_mutations_expected_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("result_tag_set_identity", 64),
            name="ck_collection_tag_mutations_result_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("result_head_identity", 64),
            name="ck_collection_tag_mutations_head_identity",
        ),
        Index("ix_collection_tag_mutations_work", "state", "updated_at", "collection_id"),
    )


class CollectionTagMutationNodeReferenceRecord(Base):
    """Construction protection for nodes introduced by one unsettled mutation."""

    __tablename__ = "collection_tag_mutation_node_references"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    operation_id: Mapped[str] = mapped_column(String, primary_key=True)
    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "operation_id"],
            ["collection_tag_mutations.collection_id", "collection_tag_mutations.operation_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(["node_digest"], ["collection_tag_nodes.digest"]),
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_tag_mutation_node_references_digest",
        ),
        Index(
            "ix_collection_tag_mutation_node_references_digest",
            "node_digest",
            "collection_id",
            "operation_id",
        ),
    )


class CollectionDeletionRecord(Base):
    __tablename__ = "collection_deletions"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    challenge: Mapped[str] = mapped_column(String)
    plan_json: Mapped[str] = mapped_column(Text)
    started_at: Mapped[str] = mapped_column(String)


class ArchiveCopyRetirementRecord(Base):
    __tablename__ = "archive_copy_retirements"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    challenge: Mapped[str] = mapped_column(String)
    plan_json: Mapped[str] = mapped_column(Text)
    started_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["incarnation_id", "store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
    )


class CollectionArtifactRecord(Base):
    __tablename__ = "collection_artifacts"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    # Operational custody evidence is not reconstructible from archive authority.
    # Keep it across index rebuilds, without loading it during ordinary catalog reads.
    custody_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True, deferred=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collections.id"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "bytes >= 0 AND bytes < 9223372036854775808", name="ck_collection_artifacts_bytes"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("artifact_id", 64), name="ck_collection_artifacts_id"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("sha256", 64), name="ck_collection_artifacts_sha256"
        ),
        Index(
            "ix_collection_artifacts_collection_bytes",
            "collection_id",
            "bytes",
            "artifact_id",
        ),
        Index(
            "ix_collection_artifacts_digest",
            "collection_id",
            "sha256",
            "artifact_id",
        ),
        Index("ix_collection_artifacts_id", "artifact_id", "collection_id"),
        Index("ix_collection_artifacts_bytes", "bytes", "collection_id", "artifact_id"),
        Index(
            "ix_collection_artifacts_id_trgm",
            "artifact_id",
            postgresql_using="gin",
            postgresql_ops={"artifact_id": "gin_trgm_ops"},
        ),
        Index(
            "ix_collection_artifacts_sha_trgm",
            "sha256",
            postgresql_using="gin",
            postgresql_ops={"sha256": "gin_trgm_ops"},
        ),
    )

    collection: Mapped[CollectionRecord] = relationship(back_populates="artifacts")


class CollectionProvenanceJournalRecord(Base):
    __tablename__ = "collection_provenance_journals"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    entries: Mapped[int] = mapped_column(BigInteger)
    terminal_entry_id: Mapped[str] = mapped_column(String)
    terminal_sequence: Mapped[int] = mapped_column(BigInteger)
    terminal_json_sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        Index("ix_collection_provenance_journals_sha256", "sha256", "collection_id"),
        CheckConstraint("bytes >= 0", name="ck_provenance_journals_bytes"),
        CheckConstraint("entries >= 0", name="ck_provenance_journals_entries"),
        CheckConstraint("terminal_sequence >= 0", name="ck_provenance_journals_terminal_sequence"),
        CheckConstraint("length(sha256) = 64", name="ck_provenance_journals_sha256"),
    )

    collection: Mapped[CollectionRecord] = relationship(back_populates="provenance_journals")
    segments: Mapped[list[CollectionProvenanceJournalSegmentRecord]] = relationship(
        back_populates="journal",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    agents: Mapped[list[CollectionProvenanceJournalAgentRecord]] = relationship(
        back_populates="journal",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class CollectionProvenanceJournalSegmentRecord(Base):
    """Rebuildable location of an exact encrypted canonical journal segment."""

    __tablename__ = "collection_provenance_journal_segments"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    sequence: Mapped[int] = mapped_column(archive_sequence_type(), primary_key=True)
    byte_offset: Mapped[int] = mapped_column(BigInteger)
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    object_id: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_provenance_journals.collection_id",
                "collection_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("sequence", 64),
            name="ck_provenance_journal_segments_sequence",
        ),
        CheckConstraint("byte_offset >= 0", name="ck_provenance_journal_segments_offset"),
        CheckConstraint("bytes > 0", name="ck_provenance_journal_segments_bytes"),
        CheckConstraint("length(sha256) = 64", name="ck_provenance_journal_segments_sha256"),
        UniqueConstraint(
            "collection_id",
            "journal_id",
            "byte_offset",
            name="uq_provenance_journal_segment_offset",
        ),
    )

    journal: Mapped[CollectionProvenanceJournalRecord] = relationship(back_populates="segments")


class CollectionProvenanceJournalAgentRecord(Base):
    __tablename__ = "collection_provenance_journal_agents"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    agent_id: Mapped[str] = mapped_column(String, primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_provenance_journals.collection_id",
                "collection_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        Index("ix_collection_provenance_journal_agents_agent", "agent_id", "collection_id"),
    )

    journal: Mapped[CollectionProvenanceJournalRecord] = relationship(back_populates="agents")


class CollectionProvenanceVerificationRecord(Base):
    __tablename__ = "collection_provenance_verifications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    state: Mapped[str] = mapped_column(String)
    requested_by_principal_id: Mapped[str] = mapped_column(String)
    requested_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    requested_at: Mapped[str] = mapped_column(String)
    started_at: Mapped[str | None] = mapped_column(String, nullable=True)
    finished_at: Mapped[str | None] = mapped_column(String, nullable=True)
    next_attempt_at: Mapped[str] = mapped_column(String)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    cancel_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    result_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    phase: Mapped[str] = mapped_column(
        String, default="metadata", server_default=text("'metadata'")
    )
    checkpoint_json: Mapped[str] = mapped_column(Text, default="{}", server_default=text("'{}'"))

    __table_args__ = (
        ForeignKeyConstraint(["collection_id"], ["collections.id"], ondelete="CASCADE"),
        CheckConstraint(
            "state IN ('queued','running','canceling','succeeded','failed','canceled')",
            name="ck_collection_provenance_verifications_state",
        ),
        CheckConstraint("attempts >= 0", name="ck_collection_provenance_verifications_attempts"),
        CheckConstraint(
            "phase IN ('metadata','identity-tree','identity-bindings','identity-journals',"
            "'journal-entries','references','reachability','cleanup','complete')",
            name="ck_collection_provenance_verifications_phase",
        ),
        Index("ix_collection_provenance_verifications_due", "state", "next_attempt_at"),
    )


class CollectionProvenanceVerificationReachabilityRecord(Base):
    __tablename__ = "collection_provenance_verification_reachability"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    expanded: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    after_to_journal_id: Mapped[str | None] = mapped_column(String, nullable=True)
    after_entry_id: Mapped[str | None] = mapped_column(String, nullable=True)
    after_state_id: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_provenance_verifications.collection_id"],
            ondelete="CASCADE",
        ),
        Index(
            "ix_provenance_verification_reachability_work",
            "collection_id",
            "expanded",
            "journal_id",
        ),
    )


class CollectionProvenanceVerificationAgentRecord(Base):
    __tablename__ = "collection_provenance_verification_agents"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    agent_id: Mapped[str] = mapped_column(String, primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_provenance_verifications.collection_id"],
            ondelete="CASCADE",
        ),
    )


class CollectionProvenanceVerificationEntryRecord(Base):
    __tablename__ = "collection_provenance_verification_entries"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_id: Mapped[str] = mapped_column(String, primary_key=True)
    json_sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_provenance_verifications.collection_id"],
            ondelete="CASCADE",
        ),
    )


class CollectionProvenanceVerificationEntityRecord(Base):
    __tablename__ = "collection_provenance_verification_entities"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    entity_type: Mapped[str] = mapped_column(String, primary_key=True)
    entity_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_id: Mapped[str] = mapped_column(String)
    document_json: Mapped[str] = mapped_column(Text)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_provenance_verifications.collection_id"],
            ondelete="CASCADE",
        ),
        Index(
            "ix_provenance_verification_entities_entry",
            "collection_id",
            "journal_id",
            "entry_id",
        ),
    )


class CollectionProvenanceVerificationExternalStateRecord(Base):
    __tablename__ = "collection_provenance_verification_external_states"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    from_journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    to_journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_id: Mapped[str] = mapped_column(String, primary_key=True)
    state_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_json_sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_provenance_verifications.collection_id"],
            ondelete="CASCADE",
        ),
        Index(
            "ix_provenance_verification_external_states_target",
            "collection_id",
            "to_journal_id",
        ),
    )


class CollectionProvenanceExternalStateReferenceRecord(Base):
    __tablename__ = "collection_provenance_external_state_references"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    from_journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    to_journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_id: Mapped[str] = mapped_column(String, primary_key=True)
    state_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_json_sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "from_journal_id"],
            [
                "collection_provenance_journals.collection_id",
                "collection_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["collection_id", "to_journal_id"],
            [
                "collection_provenance_journals.collection_id",
                "collection_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        Index(
            "ix_collection_provenance_external_state_references_target",
            "collection_id",
            "to_journal_id",
        ),
    )


class CollectionArtifactProvenanceRecord(Base):
    __tablename__ = "collection_artifact_provenance"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, nullable=False)
    through_entry_id: Mapped[str] = mapped_column(String, nullable=False)
    through_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    through_json_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    delivery_association_id: Mapped[str] = mapped_column(String, nullable=False)
    history_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    history_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            ["collection_artifacts.collection_id", "collection_artifacts.artifact_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_provenance_journals.collection_id",
                "collection_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        Index("ix_collection_artifact_provenance_journal", "collection_id", "journal_id"),
        CheckConstraint(
            "through_sequence >= 0 AND prefix_bytes > 0",
            name="ck_collection_artifact_provenance_anchor_extent",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("through_json_sha256", 64)
            + " AND "
            + _fixed_lowercase_integer_check("prefix_sha256", 64)
            + " AND "
            + _fixed_lowercase_integer_check("history_sha256", 64),
            name="ck_collection_artifact_provenance_hashes",
        ),
        CheckConstraint(
            "history_bytes > 0 AND history_bytes <= 65536", name="ck_member_history_bytes"
        ),
    )


class CollectionProvenanceEntityRecord(Base):
    __tablename__ = "collection_provenance_entities"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    entity_type: Mapped[str] = mapped_column(String, primary_key=True)
    entity_id: Mapped[str] = mapped_column(String, primary_key=True)
    entry_id: Mapped[str] = mapped_column(String)
    document_json: Mapped[str] = mapped_column(Text)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_provenance_journals.collection_id",
                "collection_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        Index(
            "ix_collection_provenance_entities_type",
            "collection_id",
            "entity_type",
            "entity_id",
        ),
    )


class CollectionArchiveCopyRecord(Base):
    __tablename__ = "collection_archive_copies"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    state: Mapped[str] = mapped_column(String, default="pending")
    archive_storage_prefix: Mapped[str | None] = mapped_column(String, nullable=True)
    last_uploaded_at: Mapped[str | None] = mapped_column(String, nullable=True)
    last_verified_at: Mapped[str | None] = mapped_column(String, nullable=True)
    failure: Mapped[str | None] = mapped_column(String, nullable=True)
    objects: Mapped[list[CollectionArchiveObjectRecord]] = relationship(
        back_populates="copy",
        cascade="all, delete-orphan",
        passive_deletes=True,
        order_by="CollectionArchiveObjectRecord.object_order",
    )

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collections.id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["incarnation_id", "store"], ["storage_incarnations.id", "storage_incarnations.name"]
        ),
        CheckConstraint(
            "state IN ('pending','uploading','uploaded','retrying','failed')",
            name="ck_collection_archive_copies_state",
        ),
    )

    collection: Mapped[CollectionRecord] = relationship(back_populates="archive_copies")
    description_publication: Mapped[CollectionDescriptionPublicationRecord | None] = relationship(
        back_populates="copy",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    tag_publication: Mapped[CollectionTagPublicationRecord | None] = relationship(
        back_populates="copy",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class CollectionDescriptionPublicationRecord(Base):
    __tablename__ = "collection_description_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    desired_revision: Mapped[int] = mapped_column(BigInteger)
    desired_identity: Mapped[str] = mapped_column(String(64))
    published_revision: Mapped[int] = mapped_column(BigInteger)
    published_identity: Mapped[str] = mapped_column(String(64))
    state: Mapped[str] = mapped_column(String)
    attempt_count: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    next_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    last_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    object_path: Mapped[str | None] = mapped_column(String, nullable=True)
    provider_revision: Mapped[str | None] = mapped_column(String, nullable=True)
    stored_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    stored_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    published_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["incarnation_id", "store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
        Index(
            "ix_collection_description_publications_due",
            "state",
            "next_attempt_at",
            "collection_id",
            "store",
        ),
        CheckConstraint(
            f"desired_revision >= 0 AND desired_revision <= {MAX_COLLECTION_DESCRIPTION_REVISION}",
            name="ck_description_publications_desired_revision",
        ),
        CheckConstraint(
            f"published_revision >= 0 AND published_revision <= "
            f"{MAX_COLLECTION_DESCRIPTION_REVISION}",
            name="ck_description_publications_published_revision",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("desired_identity", 64),
            name="ck_description_publications_desired_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("published_identity", 64),
            name="ck_description_publications_published_identity",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_description_publications_attempt_count"),
        CheckConstraint(
            "state IN ('pending','publishing','published','retry_wait')",
            name="ck_description_publications_state",
        ),
        CheckConstraint(
            "state = 'published' AND next_attempt_at IS NULL OR "
            "state != 'published' AND next_attempt_at IS NOT NULL",
            name="ck_description_publications_next_attempt",
        ),
        CheckConstraint(
            "published_revision = 0 AND object_path IS NULL AND stored_bytes IS NULL "
            "AND stored_sha256 IS NULL OR published_revision > 0 AND object_path IS NOT NULL "
            "AND stored_bytes IS NOT NULL AND stored_sha256 IS NOT NULL",
            name="ck_description_publications_receipt",
        ),
    )

    copy: Mapped[CollectionArchiveCopyRecord] = relationship(
        back_populates="description_publication"
    )


class CollectionMutableDocumentReclamationRecord(Base):
    """Exact provider revision retained until superseded sidecar reclamation."""

    __tablename__ = "collection_mutable_document_reclamations"

    receipt_identity: Mapped[str] = mapped_column(String(64), primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE)
    store: Mapped[str] = mapped_column(String)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    document_kind: Mapped[str] = mapped_column(String)
    object_path: Mapped[str] = mapped_column(String)
    provider_revision: Mapped[str] = mapped_column(String)
    stored_bytes: Mapped[int] = mapped_column(BigInteger)
    stored_sha256: Mapped[str] = mapped_column(String(64))
    state: Mapped[str] = mapped_column(String, default="pending")
    next_attempt_at: Mapped[str] = mapped_column(String)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["incarnation_id", "store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("receipt_identity", 64),
            name="ck_mutable_document_reclamations_identity",
        ),
        CheckConstraint(
            "document_kind IN ('description','tag_head')",
            name="ck_mutable_document_reclamations_kind",
        ),
        CheckConstraint("stored_bytes > 0", name="ck_mutable_document_reclamations_bytes"),
        CheckConstraint(
            _fixed_lowercase_integer_check("stored_sha256", 64),
            name="ck_mutable_document_reclamations_stored_sha256",
        ),
        CheckConstraint(
            "state IN ('pending','deleting','retry_wait')",
            name="ck_mutable_document_reclamations_state",
        ),
        Index(
            "ix_collection_mutable_document_reclamations_due",
            "state",
            "next_attempt_at",
            "receipt_identity",
        ),
        Index(
            "ix_collection_mutable_document_reclamations_owner",
            "collection_id",
            "store",
            "document_kind",
        ),
    )


class CollectionMutableDocumentPublicationAttemptRecord(Base):
    """One exact provider write retained independently of newer desired state."""

    __tablename__ = "collection_mutable_document_publication_attempts"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    document_kind: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_identity: Mapped[str] = mapped_column(String(64), unique=True)
    document_revision: Mapped[int] = mapped_column(BigInteger)
    document_identity: Mapped[str] = mapped_column(String(64))
    document_bytes: Mapped[bytes] = mapped_column(LargeBinary)
    archive_storage_prefix: Mapped[str] = mapped_column(String)
    passphrase_id: Mapped[str] = mapped_column(String)
    prior_object_path: Mapped[str | None] = mapped_column(String, nullable=True)
    prior_provider_revision: Mapped[str | None] = mapped_column(String, nullable=True)
    prior_stored_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    prior_stored_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["incarnation_id", "store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "document_kind IN ('description','tag_head')",
            name="ck_mutable_document_publication_attempts_kind",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("attempt_identity", 64),
            name="ck_mutable_document_publication_attempts_identity",
        ),
        CheckConstraint(
            f"document_revision >= 1 AND document_revision <= "
            f"{MAX_COLLECTION_DESCRIPTION_REVISION}",
            name="ck_mutable_document_publication_attempts_revision",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("document_identity", 64),
            name="ck_mutable_document_publication_attempts_document_identity",
        ),
        CheckConstraint(
            f"octet_length(document_bytes) > 0 AND "
            f"octet_length(document_bytes) <= {_MUTABLE_DOCUMENT_PUBLICATION_BYTES_MAX}",
            name="ck_mutable_document_publication_attempts_bytes",
        ),
        CheckConstraint(
            "prior_object_path IS NULL AND prior_provider_revision IS NULL "
            "AND prior_stored_bytes IS NULL AND prior_stored_sha256 IS NULL OR "
            "prior_object_path IS NOT NULL AND prior_stored_bytes IS NOT NULL "
            "AND prior_stored_bytes > 0 AND prior_stored_sha256 IS NOT NULL",
            name="ck_mutable_document_publication_attempts_prior_receipt",
        ),
        CheckConstraint(
            "prior_stored_sha256 IS NULL OR "
            + _fixed_lowercase_integer_check("prior_stored_sha256", 64),
            name="ck_mutable_document_publication_attempts_prior_sha256",
        ),
        Index(
            "ix_mutable_document_publication_attempts_created",
            "created_at",
            "collection_id",
            "store",
            "document_kind",
        ),
    )


class CollectionTagPublicationRecord(Base):
    __tablename__ = "collection_tag_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    desired_revision: Mapped[int] = mapped_column(BigInteger)
    desired_tag_set_identity: Mapped[str] = mapped_column(String(64))
    desired_head_identity: Mapped[str] = mapped_column(String(64))
    published_revision: Mapped[int] = mapped_column(BigInteger, default=0)
    published_tag_set_identity: Mapped[str] = mapped_column(
        String(64), default=lambda: collection_tag_set_identity(None)
    )
    published_head_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    state: Mapped[str] = mapped_column(String)
    next_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    head_object_path: Mapped[str | None] = mapped_column(String, nullable=True)
    head_provider_revision: Mapped[str | None] = mapped_column(String, nullable=True)
    head_stored_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    head_stored_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    published_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["incarnation_id", "store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            f"desired_revision >= 1 AND desired_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collection_tag_publications_desired_revision",
        ),
        CheckConstraint(
            f"published_revision >= 0 AND published_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collection_tag_publications_published_revision",
        ),
        CheckConstraint(
            "state IN ('pending','publishing_nodes','publishing_head','published','retry_wait')",
            name="ck_collection_tag_publications_state",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("desired_tag_set_identity", 64),
            name="ck_collection_tag_publications_desired_set_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("desired_head_identity", 64),
            name="ck_collection_tag_publications_desired_head_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("published_tag_set_identity", 64),
            name="ck_collection_tag_publications_published_set_identity",
        ),
        Index(
            "ix_collection_tag_publications_due",
            "state",
            "next_attempt_at",
            "collection_id",
            "store",
        ),
    )

    copy: Mapped[CollectionArchiveCopyRecord] = relationship(back_populates="tag_publication")


class CollectionTagPublicationFrontierRecord(Base):
    __tablename__ = "collection_tag_publication_frontier"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    head_identity: Mapped[str] = mapped_column(String(64), primary_key=True)
    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    expanded: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    published: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_tag_publications.collection_id", "collection_tag_publications.store"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("head_identity", 64),
            name="ck_collection_tag_publication_frontier_head",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_tag_publication_frontier_node",
        ),
        Index(
            "ix_collection_tag_publication_frontier_work",
            "collection_id",
            "store",
            "head_identity",
            "published",
            "expanded",
            "node_digest",
        ),
        Index("ix_collection_tag_publication_frontier_node", "node_digest"),
        Index(
            "ix_collection_tag_publication_frontier_head",
            "head_identity",
            "expanded",
            "collection_id",
            "store",
        ),
    )


class CollectionTagPublishedNodeRecord(Base):
    __tablename__ = "collection_tag_published_nodes"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    object_path: Mapped[str] = mapped_column(String)
    provider_revision: Mapped[str | None] = mapped_column(String, nullable=True)
    stored_bytes: Mapped[int] = mapped_column(BigInteger)
    stored_sha256: Mapped[str] = mapped_column(String(64))
    published_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_tag_published_nodes_digest",
        ),
        CheckConstraint("stored_bytes > 0", name="ck_collection_tag_published_nodes_bytes"),
        CheckConstraint(
            _fixed_lowercase_integer_check("stored_sha256", 64),
            name="ck_collection_tag_published_nodes_stored_sha256",
        ),
        Index("ix_collection_tag_published_nodes_digest", "node_digest"),
    )


class CollectionTagNodeGcRecord(Base):
    """One fenced exact obsolete-node reclamation effect."""

    __tablename__ = "collection_tag_node_gc"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    expected_head_identity: Mapped[str] = mapped_column(String(64))
    object_path: Mapped[str] = mapped_column(String)
    provider_revision: Mapped[str | None] = mapped_column(String, nullable=True)
    state: Mapped[str] = mapped_column(String, default="pending")
    next_attempt_at: Mapped[str] = mapped_column(String)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["incarnation_id", "store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "store", "node_digest"],
            [
                "collection_tag_published_nodes.collection_id",
                "collection_tag_published_nodes.store",
                "collection_tag_published_nodes.node_digest",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_tag_node_gc_digest",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("expected_head_identity", 64),
            name="ck_collection_tag_node_gc_head",
        ),
        CheckConstraint(
            "state IN ('pending','deleting','retry_wait')",
            name="ck_collection_tag_node_gc_state",
        ),
        Index(
            "ix_collection_tag_node_gc_due",
            "state",
            "next_attempt_at",
            "collection_id",
            "store",
            "node_digest",
        ),
    )


class CollectionArchiveObjectRecord(Base):
    __tablename__ = "collection_archive_objects"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    object_order: Mapped[int] = mapped_column(archive_object_order_type())
    kind: Mapped[str] = mapped_column(String)
    object_path: Mapped[str] = mapped_column(String)
    plaintext_bytes: Mapped[int] = mapped_column(BigInteger)
    stored_bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    stored_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    revision: Mapped[str | None] = mapped_column(String, nullable=True)
    age_state_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    archive_parts_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    plan_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    index_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    uploaded_at: Mapped[str] = mapped_column(String)
    verified_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
        Index(
            "idx_collection_archive_objects_order",
            "collection_id",
            "store",
            "object_order",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("object_order", 65),
            name="ck_collection_archive_objects_order",
        ),
        CheckConstraint("plaintext_bytes >= 0", name="ck_collection_archive_objects_plaintext"),
        CheckConstraint("stored_bytes >= 0", name="ck_collection_archive_objects_stored"),
    )

    copy: Mapped[CollectionArchiveCopyRecord] = relationship(back_populates="objects")
    placements: Mapped[list[CollectionArchiveArtifactObjectRecord]] = relationship(
        back_populates="object",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class CollectionArchiveArtifactObjectRecord(Base):
    __tablename__ = "collection_archive_artifact_objects"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    store: Mapped[str] = mapped_column(String, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    sequence: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String)
    artifact_offset: Mapped[int] = mapped_column(BigInteger)
    object_offset: Mapped[int] = mapped_column(BigInteger, default=0)
    bytes: Mapped[int] = mapped_column(BigInteger)
    member: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "store", "object_id"],
            [
                "collection_archive_objects.collection_id",
                "collection_archive_objects.store",
                "collection_archive_objects.object_id",
            ],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            ["collection_artifacts.collection_id", "collection_artifacts.artifact_id"],
            ondelete="CASCADE",
        ),
        Index(
            "idx_collection_archive_artifact_objects_object",
            "collection_id",
            "store",
            "object_id",
        ),
        CheckConstraint("sequence >= 0", name="ck_archive_artifact_objects_sequence"),
        CheckConstraint("artifact_offset >= 0", name="ck_archive_artifact_objects_offset"),
        CheckConstraint("object_offset >= 0", name="ck_archive_artifact_objects_object_offset"),
        CheckConstraint("bytes >= 0", name="ck_archive_artifact_objects_bytes"),
    )

    object: Mapped[CollectionArchiveObjectRecord] = relationship(back_populates="placements")


class ArchiveDownloadUsageRecord(Base):
    __tablename__ = "archive_download_usage"

    store: Mapped[str] = mapped_column(String, primary_key=True)
    month_started_at: Mapped[str] = mapped_column(String)
    accounted_bytes: Mapped[int] = mapped_column(BigInteger)
    updated_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        CheckConstraint("accounted_bytes >= 0", name="ck_archive_download_usage_bytes"),
    )


class ArchiveDownloadReservationRecord(Base):
    __tablename__ = "archive_download_reservations"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    store: Mapped[str] = mapped_column(String)
    month_started_at: Mapped[str] = mapped_column(String)
    reserved_bytes: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[str] = mapped_column(String)
    expires_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["store"],
            ["archive_download_usage.store"],
            ondelete="CASCADE",
        ),
        Index("ix_archive_download_reservations_expiry", "store", "expires_at"),
        CheckConstraint("reserved_bytes >= 0", name="ck_archive_download_reservations_bytes"),
    )


class ArchiveCopyJobRecord(Base):
    __tablename__ = "archive_copy_jobs"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    destination_store: Mapped[str] = mapped_column(String, primary_key=True)
    destination_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    destination_storage_prefix: Mapped[str] = mapped_column(String)
    source_store: Mapped[str] = mapped_column(String)
    source_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    use_cache: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    initiated_by_app: Mapped[str] = mapped_column(String)
    initiated_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    event_context_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    state: Mapped[str] = mapped_column(String)
    requested_at: Mapped[str] = mapped_column(String)
    read_requested_at: Mapped[str | None] = mapped_column(String, nullable=True)
    ready_at: Mapped[str | None] = mapped_column(String, nullable=True)
    expires_at: Mapped[str | None] = mapped_column(String, nullable=True)
    batch_start_order: Mapped[int | None] = mapped_column(
        archive_object_order_type(), nullable=True
    )
    batch_end_order: Mapped[int | None] = mapped_column(archive_object_order_type(), nullable=True)
    destination_discarded_at: Mapped[str | None] = mapped_column(String, nullable=True)
    next_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    finished_at: Mapped[str | None] = mapped_column(String, nullable=True)
    failure: Mapped[str | None] = mapped_column(String, nullable=True)
    search_text: Mapped[str] = mapped_column(
        String,
        Computed(
            "lower(CAST(collection_id AS TEXT) || ' ' || source_store || ' ' || "
            "destination_store || ' ' || state)"
        ),
    )

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_incarnation_id", "source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["destination_incarnation_id", "destination_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "source_store"],
            ["collection_archive_copies.collection_id", "collection_archive_copies.store"],
            ondelete="CASCADE",
        ),
        Index("ix_archive_copy_jobs_due", "state", "next_attempt_at", "requested_at"),
        Index("ix_archive_copy_jobs_requested", "requested_at", "collection_id"),
        Index("ix_archive_copy_jobs_source", "source_store", "collection_id"),
        Index("ix_archive_copy_jobs_destination", "destination_store", "collection_id"),
        Index("ix_archive_copy_jobs_state", "state", "collection_id"),
        Index(
            "ix_archive_copy_jobs_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
        CheckConstraint(
            "state IN ('requested','waiting','checking','copying','canceling','completed',"
            "'failed','canceled')",
            name="ck_archive_copy_jobs_state",
        ),
        CheckConstraint(
            "batch_start_order IS NULL AND batch_end_order IS NULL OR "
            "batch_start_order IS NOT NULL AND batch_end_order >= batch_start_order",
            name="ck_archive_copy_jobs_batch",
        ),
        CheckConstraint(
            "batch_start_order IS NULL OR "
            f"{_fixed_lowercase_integer_check('batch_start_order', 65)}",
            name="ck_archive_copy_jobs_batch_start_order",
        ),
        CheckConstraint(
            f"batch_end_order IS NULL OR {_fixed_lowercase_integer_check('batch_end_order', 65)}",
            name="ck_archive_copy_jobs_batch_end_order",
        ),
    )


class ArchiveCopyObjectUploadRecord(Base):
    __tablename__ = "archive_copy_object_uploads"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    destination_store: Mapped[str] = mapped_column(String, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    kind: Mapped[str] = mapped_column(String)
    object_path: Mapped[str] = mapped_column(String)
    plaintext_bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    write_token: Mapped[str | None] = mapped_column(String, nullable=True)
    expected_stored_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    uploaded_bytes: Mapped[int] = mapped_column(BigInteger, default=0)
    uploaded_segments: Mapped[int] = mapped_column(BigInteger, default=0)
    total_segments: Mapped[int] = mapped_column(BigInteger, default=0)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "destination_store"],
            ["archive_copy_jobs.collection_id", "archive_copy_jobs.destination_store"],
            ondelete="CASCADE",
        ),
        CheckConstraint("plaintext_bytes >= 0", name="ck_archive_copy_uploads_plaintext"),
        CheckConstraint("uploaded_bytes >= 0", name="ck_archive_copy_uploads_uploaded_bytes"),
        CheckConstraint("uploaded_segments >= 0", name="ck_archive_copy_uploads_uploaded_segments"),
        CheckConstraint("total_segments >= 0", name="ck_archive_copy_uploads_total_segments"),
        CheckConstraint(
            "uploaded_segments <= total_segments",
            name="ck_archive_copy_uploads_segment_progress",
        ),
    )


class CatalogEventRecord(Base):
    __tablename__ = "catalog_events"

    sequence: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True, autoincrement=True)
    revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True, unique=True)
    change: Mapped[str] = mapped_column(String)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE)
    occurred_at: Mapped[str] = mapped_column(String)
    inventory_identity: Mapped[str] = mapped_column(String(64))
    archive_root_sha256: Mapped[str] = mapped_column(String(64))
    artifact_set_identity: Mapped[str] = mapped_column(String(64))
    provenance_identity: Mapped[str] = mapped_column(String(64))
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    description_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    description_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    tag_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    tag_set_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    before_tag_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    after_tag_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    committed_at: Mapped[str | None] = mapped_column(String, nullable=True)
    published: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
    )

    __table_args__ = (
        Index("ix_catalog_events_collection", "collection_id", "sequence"),
        Index("ix_catalog_events_published", "published", "sequence"),
        Index("ix_catalog_events_revision", "revision"),
        Index("ix_catalog_events_committed", "committed_at", "revision"),
        Index("ix_catalog_events_tag_revision", "collection_id", "tag_revision"),
        Index("ix_catalog_events_before_tag_revision", "collection_id", "before_tag_revision"),
        Index("ix_catalog_events_after_tag_revision", "collection_id", "after_tag_revision"),
        CheckConstraint(
            "revision IS NULL OR revision > 0",
            name="ck_catalog_events_revision",
        ),
        CheckConstraint(
            f"description IS NULL OR octet_length(description) <= "
            f"{COLLECTION_DESCRIPTION_UTF8_BYTES_MAX}",
            name="ck_catalog_events_description_bytes",
        ),
        CheckConstraint(
            f"description_revision >= 0 AND description_revision <= "
            f"{MAX_COLLECTION_DESCRIPTION_REVISION}",
            name="ck_catalog_events_description_revision",
        ),
        CheckConstraint(
            f"tag_revision >= 1 AND tag_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_catalog_events_tag_revision",
        ),
        CheckConstraint(
            f"before_tag_revision IS NULL OR before_tag_revision >= 1 AND "
            f"before_tag_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_catalog_events_before_tag_revision",
        ),
        CheckConstraint(
            f"after_tag_revision IS NULL OR after_tag_revision >= 1 AND "
            f"after_tag_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_catalog_events_after_tag_revision",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_set_identity", 64),
            name="ck_catalog_events_tag_set_identity",
        ),
    )


class CatalogSyncStateRecord(Base):
    __tablename__ = "catalog_sync_state"

    singleton: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_identity: Mapped[str] = mapped_column(String(64))
    committed_revision: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    retained_revision: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))

    __table_args__ = (
        CheckConstraint("singleton = 1", name="ck_catalog_sync_state_singleton"),
        CheckConstraint("committed_revision >= 0", name="ck_catalog_sync_state_committed_revision"),
        CheckConstraint(
            "retained_revision >= 0 AND retained_revision <= committed_revision",
            name="ck_catalog_sync_state_retained_revision",
        ),
    )


class CollectionTagVisibilityRecord(Base):
    """One half-open tag-revision interval used by historical authorization."""

    __tablename__ = "collection_tag_visibility"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    tag_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    start_revision: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    end_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    __table_args__ = (
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_sha256", 64),
            name="ck_collection_tag_visibility_sha256",
        ),
        CheckConstraint(
            f"start_revision >= 1 AND start_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collection_tag_visibility_start",
        ),
        CheckConstraint(
            f"end_revision IS NULL OR end_revision > start_revision AND "
            f"end_revision <= {MAX_COLLECTION_TAG_REVISION}",
            name="ck_collection_tag_visibility_end",
        ),
        Index(
            "ix_collection_tag_visibility_lookup",
            "collection_id",
            "tag_sha256",
            "start_revision",
            "end_revision",
        ),
    )


class LifecycleEventRecord(Base):
    __tablename__ = "lifecycle_events"

    sequence: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String, unique=True)
    owner_principal_id: Mapped[str] = mapped_column(String)
    subject: Mapped[str | None] = mapped_column(String, nullable=True)
    event_json: Mapped[str] = mapped_column(Text)
    context_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    context_expires_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        Index("ix_lifecycle_events_owner_sequence", "owner_principal_id", "sequence"),
        Index(
            "ix_lifecycle_events_owner_subject_context",
            "owner_principal_id",
            "subject",
            "context_expires_at",
        ),
        Index(
            "ix_lifecycle_events_context_expiry",
            "context_expires_at",
            "sequence",
        ),
    )


class AppKeyRecord(Base):
    __tablename__ = "app_keys"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    app: Mapped[str] = mapped_column(String)
    token_sha256: Mapped[str] = mapped_column(String(64))
    access_generation: Mapped[str] = mapped_column(
        String(64), nullable=False, default=lambda: secrets.token_hex(32)
    )
    monthly_download_quota_bytes: Mapped[int | None] = mapped_column(
        BigInteger,
        default=0,
        nullable=True,
    )
    created_at: Mapped[str] = mapped_column(String)
    expires_at: Mapped[str | None] = mapped_column(String, nullable=True)
    revoked_at: Mapped[str | None] = mapped_column(String, nullable=True)
    last_used_at: Mapped[str | None] = mapped_column(String, nullable=True)
    search_text: Mapped[str] = mapped_column(
        String,
        Computed("lower(app || ' ' || id)"),
    )

    __table_args__ = (
        Index("ix_app_keys_app", "app", "id"),
        Index("ux_app_keys_token_sha256", "token_sha256", unique=True),
        Index("ix_app_keys_app_created", "app", "created_at", "id"),
        Index("ix_app_keys_app_expires", "app", "expires_at", "id"),
        Index("ix_app_keys_app_last_used", "app", "last_used_at", "id"),
        Index(
            "ix_app_keys_app_active",
            "app",
            "revoked_at",
            "expires_at",
            "id",
        ),
        Index(
            "ix_app_keys_active",
            "revoked_at",
            "expires_at",
            "id",
        ),
        Index(
            "ix_app_keys_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
        Index(
            "ix_app_keys_app_trgm",
            "app",
            postgresql_using="gin",
            postgresql_ops={"app": "gin_trgm_ops"},
        ),
        Index(
            "ix_app_keys_id_trgm",
            "id",
            postgresql_using="gin",
            postgresql_ops={"id": "gin_trgm_ops"},
        ),
        CheckConstraint(
            "monthly_download_quota_bytes IS NULL OR monthly_download_quota_bytes >= 0",
            name="ck_app_keys_download_quota",
        ),
        CheckConstraint("length(token_sha256) = 64", name="ck_app_keys_token_sha256"),
    )


class AppKeyAccessGrantRecord(Base):
    __tablename__ = "app_key_access_grants"

    key_id: Mapped[str] = mapped_column(String, primary_key=True)
    permission: Mapped[str] = mapped_column(String, primary_key=True)
    resource: Mapped[str] = mapped_column(String, primary_key=True)
    created_at: Mapped[str] = mapped_column(String)
    search_text: Mapped[str] = mapped_column(
        String,
        Computed("lower(permission || ' ' || resource)"),
    )

    __table_args__ = (
        ForeignKeyConstraint(["key_id"], ["app_keys.id"], ondelete="CASCADE"),
        Index("ix_app_key_access_grants_permission", "permission", "resource", "key_id"),
        Index("ix_app_key_access_grants_resource", "resource", "permission", "key_id"),
        Index(
            "ix_app_key_access_grants_created",
            "created_at",
            "key_id",
            "permission",
            "resource",
        ),
        Index(
            "ix_app_key_access_grants_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
    )


class KeyDownloadUsageRecord(Base):
    __tablename__ = "key_download_usage"

    key_id: Mapped[str] = mapped_column(String, primary_key=True)
    month_started_at: Mapped[str] = mapped_column(String)
    accounted_bytes: Mapped[int] = mapped_column(BigInteger)
    updated_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(["key_id"], ["app_keys.id"], ondelete="CASCADE"),
        CheckConstraint("accounted_bytes >= 0", name="ck_key_download_usage_bytes"),
    )


class KeyDownloadReservationRecord(Base):
    __tablename__ = "key_download_reservations"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    key_id: Mapped[str] = mapped_column(String)
    job_id: Mapped[str] = mapped_column(String)
    kind: Mapped[str] = mapped_column(String)
    month_started_at: Mapped[str] = mapped_column(String)
    reserved_bytes: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[str] = mapped_column(String)
    expires_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(["key_id"], ["app_keys.id"], ondelete="CASCADE"),
        Index(
            "ix_key_download_reservations_key_month",
            "key_id",
            "month_started_at",
        ),
        Index("ix_key_download_reservations_job", "job_id", "kind"),
        Index("ix_key_download_reservations_expiry", "expires_at", "key_id"),
        CheckConstraint("kind IN ('job','stream')", name="ck_key_download_reservations_kind"),
        CheckConstraint("reserved_bytes >= 0", name="ck_key_download_reservations_bytes"),
    )


class RetrievalPlanRecord(Base):
    __tablename__ = "retrieval_plans"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    principal_id: Mapped[str] = mapped_column(String)
    initiated_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    idempotency_key: Mapped[str] = mapped_column(String)
    creation_identity_sha256: Mapped[str] = mapped_column(String(64))
    state: Mapped[str] = mapped_column(String)
    request_json: Mapped[str] = mapped_column(Text)
    lease_seconds: Mapped[int] = mapped_column(BigInteger)
    restore_policy: Mapped[str] = mapped_column(String)
    source_store: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[str] = mapped_column(String)
    ready_at: Mapped[str | None] = mapped_column(String, nullable=True)
    expires_at: Mapped[str] = mapped_column(String)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    next_artifact_order: Mapped[int] = mapped_column(Integer, default=0)
    next_placement_sequence: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)
    object_count: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)
    retrieval_bytes: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)
    requires_restore: Mapped[bool] = mapped_column(Boolean, default=False)
    artifact_commitment_sha256: Mapped[str] = mapped_column(String(64))
    segment_commitment_sha256: Mapped[str] = mapped_column(String(64))
    etag: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        Index("ix_retrieval_plans_owner", "principal_id", "initiated_by_key_id", "id"),
        UniqueConstraint(
            "principal_id",
            "initiated_by_key_id",
            "idempotency_key",
            name="uq_retrieval_plans_key_idempotency",
        ),
        CheckConstraint(
            "state IN ('planning','ready','consumed','expired','failed')",
            name="ck_retrieval_plans_state",
        ),
        CheckConstraint("lease_seconds > 0", name="ck_retrieval_plans_lease"),
        CheckConstraint(
            "restore_policy IN ('allow','never')",
            name="ck_retrieval_plans_restore_policy",
        ),
        CheckConstraint("next_artifact_order >= 0", name="ck_retrieval_plans_artifact_order"),
    )

    artifacts: Mapped[list[RetrievalPlanArtifactRecord]] = relationship(
        back_populates="plan",
        cascade="all, delete-orphan",
    )
    objects: Mapped[list[RetrievalPlanObjectRecord]] = relationship(
        back_populates="plan",
        cascade="all, delete-orphan",
    )
    jobs: Mapped[list[RetrievalJobRecord]] = relationship(back_populates="plan")


class RetrievalPlanArtifactRecord(Base):
    __tablename__ = "retrieval_plan_artifacts"

    plan_id: Mapped[str] = mapped_column(String, primary_key=True)
    artifact_order: Mapped[int] = mapped_column(Integer, primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE)
    artifact_id: Mapped[str] = mapped_column(String(64))
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    source_store: Mapped[str] = mapped_column(String)
    source_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    requires_restore: Mapped[bool] = mapped_column(Boolean, default=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_incarnation_id", "source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(["plan_id"], ["retrieval_plans.id"], ondelete="CASCADE"),
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            ["collection_artifacts.collection_id", "collection_artifacts.artifact_id"],
        ),
        UniqueConstraint("plan_id", "collection_id", "artifact_id"),
        Index("ix_retrieval_plan_artifacts_collection", "collection_id", "plan_id"),
        CheckConstraint("artifact_order >= 0", name="ck_retrieval_plan_artifacts_order"),
        CheckConstraint("bytes >= 0", name="ck_retrieval_plan_artifacts_bytes"),
    )

    plan: Mapped[RetrievalPlanRecord] = relationship(back_populates="artifacts")


class RetrievalPlanObjectRecord(Base):
    __tablename__ = "retrieval_plan_objects"

    plan_id: Mapped[str] = mapped_column(String, primary_key=True)
    object_order: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE)
    source_store: Mapped[str] = mapped_column(String)
    source_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    object_id: Mapped[str] = mapped_column(String)
    kind: Mapped[str] = mapped_column(String)
    plaintext_bytes: Mapped[int] = mapped_column(BigInteger)
    stored_bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    read_mode: Mapped[str] = mapped_column(String)
    cache_store: Mapped[str | None] = mapped_column(String, nullable=True)
    cache_incarnation_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    cache_source_store: Mapped[str | None] = mapped_column(String, nullable=True)
    cache_source_incarnation_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    retrieval_bytes: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_incarnation_id", "source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["cache_incarnation_id", "cache_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["cache_source_incarnation_id", "cache_source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(["plan_id"], ["retrieval_plans.id"], ondelete="CASCADE"),
        ForeignKeyConstraint(
            ["collection_id", "source_store", "object_id"],
            [
                "collection_archive_objects.collection_id",
                "collection_archive_objects.store",
                "collection_archive_objects.object_id",
            ],
        ),
        UniqueConstraint("plan_id", "collection_id", "source_store", "object_id"),
        Index(
            "ix_retrieval_plan_objects_copy",
            "collection_id",
            "source_store",
            "plan_id",
        ),
        Index(
            "ix_retrieval_plan_objects_cache_source",
            "collection_id",
            "cache_source_store",
            "plan_id",
        ),
        Index("ix_retrieval_plan_objects_object", "collection_id", "object_id", "plan_id"),
        CheckConstraint("kind IN ('pack','segment')", name="ck_retrieval_plan_objects_kind"),
        CheckConstraint(
            "read_mode IN ('immediate','restore_required','cache')",
            name="ck_retrieval_plan_objects_read_mode",
        ),
        CheckConstraint("plaintext_bytes >= 0", name="ck_retrieval_plan_objects_plaintext"),
        CheckConstraint("stored_bytes > 0", name="ck_retrieval_plan_objects_stored"),
        CheckConstraint(
            "read_mode = 'cache' AND cache_store IS NOT NULL AND "
            "cache_incarnation_id IS NOT NULL AND cache_source_store IS NOT NULL AND "
            "cache_source_incarnation_id IS NOT NULL OR "
            "read_mode <> 'cache' AND cache_store IS NULL AND cache_incarnation_id IS NULL "
            "AND cache_source_store IS NULL AND cache_source_incarnation_id IS NULL",
            name="ck_retrieval_plan_objects_cache_identity",
        ),
    )

    plan: Mapped[RetrievalPlanRecord] = relationship(back_populates="objects")


class RetrievalPlanPlacementRecord(Base):
    __tablename__ = "retrieval_plan_placements"

    plan_id: Mapped[str] = mapped_column(String, primary_key=True)
    artifact_order: Mapped[int] = mapped_column(Integer, primary_key=True)
    sequence: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    object_order: Mapped[int] = mapped_column(authority_ordinal_type())
    artifact_offset: Mapped[int] = mapped_column(BigInteger)
    object_offset: Mapped[int] = mapped_column(BigInteger)
    bytes: Mapped[int] = mapped_column(BigInteger)
    member: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["plan_id", "artifact_order"],
            ["retrieval_plan_artifacts.plan_id", "retrieval_plan_artifacts.artifact_order"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["plan_id", "object_order"],
            ["retrieval_plan_objects.plan_id", "retrieval_plan_objects.object_order"],
        ),
        Index("ix_retrieval_plan_placements_object", "plan_id", "object_order"),
        CheckConstraint(
            "artifact_offset >= 0", name="ck_retrieval_plan_placements_artifact_offset"
        ),
        CheckConstraint("object_offset >= 0", name="ck_retrieval_plan_placements_object_offset"),
        CheckConstraint("bytes >= 0", name="ck_retrieval_plan_placements_bytes"),
    )


class RetrievalJobRecord(Base):
    __tablename__ = "retrieval_jobs"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    plan_id: Mapped[str] = mapped_column(String, unique=True)
    principal_id: Mapped[str] = mapped_column(String)
    initiated_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    event_context_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    state: Mapped[str] = mapped_column(String)
    plan_etag: Mapped[str] = mapped_column(String(64))
    lease_seconds: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[str] = mapped_column(String)
    requested_at: Mapped[str | None] = mapped_column(String, nullable=True)
    restore_requested_at: Mapped[str | None] = mapped_column(String, nullable=True)
    ready_at: Mapped[str | None] = mapped_column(String, nullable=True)
    expires_at: Mapped[str | None] = mapped_column(String, nullable=True)
    next_poll_at: Mapped[str | None] = mapped_column(String, nullable=True)
    completed_at: Mapped[str | None] = mapped_column(String, nullable=True)
    canceled_at: Mapped[str | None] = mapped_column(String, nullable=True)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(["plan_id"], ["retrieval_plans.id"]),
        UniqueConstraint("id", "plan_id"),
        Index("ix_retrieval_jobs_due", "state", "next_poll_at", "id"),
        CheckConstraint(
            "state IN ('requested','ready','completed','canceled','expired','failed')",
            name="ck_retrieval_jobs_state",
        ),
        CheckConstraint("length(plan_etag) = 64", name="ck_retrieval_jobs_plan_etag"),
        CheckConstraint("lease_seconds > 0", name="ck_retrieval_jobs_lease"),
    )

    plan: Mapped[RetrievalPlanRecord] = relationship(back_populates="jobs")
    progress: Mapped[list[RetrievalJobObjectProgressRecord]] = relationship(
        back_populates="job",
        cascade="all, delete-orphan",
    )


class RetrievalJobObjectProgressRecord(Base):
    __tablename__ = "retrieval_job_object_progress"

    job_id: Mapped[str] = mapped_column(String, primary_key=True)
    object_order: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    plan_id: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String)
    prepare_requested_at: Mapped[str | None] = mapped_column(String, nullable=True)
    next_poll_at: Mapped[str] = mapped_column(String)
    cache_store: Mapped[str | None] = mapped_column(String, nullable=True)
    cache_incarnation_id: Mapped[str | None] = mapped_column(String(36), nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["cache_incarnation_id", "cache_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["job_id", "plan_id"],
            ["retrieval_jobs.id", "retrieval_jobs.plan_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["plan_id", "object_order"],
            ["retrieval_plan_objects.plan_id", "retrieval_plan_objects.object_order"],
        ),
        CheckConstraint(
            "state IN ('preparing','requested','ready')",
            name="ck_retrieval_job_object_progress_state",
        ),
        Index("ix_retrieval_job_object_progress_due", "state", "next_poll_at", "job_id"),
    )

    job: Mapped[RetrievalJobRecord] = relationship(back_populates="progress")


class RetrievalCacheObjectRecord(Base):
    __tablename__ = "retrieval_cache_objects"

    source_store: Mapped[str] = mapped_column(String, primary_key=True)
    source_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    cache_store: Mapped[str] = mapped_column(String)
    cache_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    object_path: Mapped[str] = mapped_column(String)
    revision: Mapped[str | None] = mapped_column(String, nullable=True)
    stored_bytes: Mapped[int] = mapped_column(BigInteger)
    stored_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    cached_at: Mapped[str] = mapped_column(String)
    verified_at: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String, default="ready")
    search_text: Mapped[str] = mapped_column(
        String,
        Computed("lower(source_store || ' ' || cache_store || ' ' || object_id)"),
    )

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_incarnation_id", "source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["cache_incarnation_id", "cache_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["collection_id", "source_store", "object_id"],
            [
                "collection_archive_objects.collection_id",
                "collection_archive_objects.store",
                "collection_archive_objects.object_id",
            ],
            ondelete="RESTRICT",
        ),
        Index("ix_retrieval_cache_objects_cleanup", "state", "cached_at"),
        Index(
            "ix_retrieval_cache_objects_store_cleanup",
            "cache_store",
            "state",
            "cached_at",
            "collection_id",
            "source_store",
            "object_id",
        ),
        Index(
            "ix_retrieval_cache_objects_collection", "collection_id", "source_store", "object_id"
        ),
        Index(
            "ix_retrieval_cache_objects_object",
            "object_id",
            "collection_id",
            "source_store",
        ),
        Index(
            "ix_retrieval_cache_objects_bytes",
            "stored_bytes",
            "collection_id",
            "source_store",
            "object_id",
        ),
        Index(
            "ix_retrieval_cache_objects_cached",
            "cached_at",
            "collection_id",
            "source_store",
            "object_id",
        ),
        Index(
            "ix_retrieval_cache_objects_verified",
            "verified_at",
            "collection_id",
            "source_store",
            "object_id",
        ),
        Index(
            "ix_retrieval_cache_objects_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
        CheckConstraint("stored_bytes >= 0", name="ck_retrieval_cache_objects_bytes"),
        CheckConstraint(
            "stored_sha256 IS NULL OR length(stored_sha256) = 64",
            name="ck_retrieval_cache_objects_sha256",
        ),
        CheckConstraint(
            "state IN ('ready','delete_pending','deleting')",
            name="ck_retrieval_cache_objects_state",
        ),
    )


class RetrievalCachePopulationRecord(Base):
    __tablename__ = "retrieval_cache_populations"

    generation: Mapped[str] = mapped_column(String(64), default=lambda: secrets.token_hex(32))
    begin_call_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    closed_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    abandonment_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    publication_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    source_store: Mapped[str] = mapped_column(String, primary_key=True)
    source_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    cache_store: Mapped[str | None] = mapped_column(String, nullable=True)
    cache_incarnation_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    object_path: Mapped[str | None] = mapped_column(String, nullable=True)
    write_token: Mapped[str | None] = mapped_column(String, nullable=True)
    expected_bytes: Mapped[int] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(String)
    initiated_at: Mapped[str] = mapped_column(String)
    updated_at: Mapped[str] = mapped_column(String)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_incarnation_id", "source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["cache_incarnation_id", "cache_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        Index(
            "ix_retrieval_cache_populations_store_state",
            "cache_store",
            "state",
            "updated_at",
            "collection_id",
            "source_store",
            "object_id",
        ),
        CheckConstraint(
            "expected_bytes >= 1",
            name="ck_retrieval_cache_populations_expected_bytes",
        ),
        Index(
            "ix_retrieval_cache_populations_native_cleanup_due",
            "updated_at",
            "source_store",
            "collection_id",
            "object_id",
            sqlite_where=text("state = 'abandoning' AND abandonment_receipt_json IS NOT NULL"),
            postgresql_where=text(
                "((state) = 'abandoning') AND abandonment_receipt_json IS NOT NULL"
            ),
        ),
        Index(
            "ix_retrieval_cache_populations_reap",
            "begin_call_id",
            "updated_at",
            "source_store",
            "collection_id",
            "object_id",
        ),
        Index(
            "ix_retrieval_cache_populations_source_reap",
            "begin_call_id",
            "source_store",
            "collection_id",
            "object_id",
        ),
        CheckConstraint(
            "state IN ('waiting','admitting','admitted','writing',"
            "'sealed','published','abandoning')",
            name="ck_retrieval_cache_populations_state",
        ),
        CheckConstraint(
            "cache_store IS NULL AND object_path IS NULL AND write_token IS NULL "
            "AND state IN ('waiting','abandoning') OR "
            "cache_store IS NOT NULL AND object_path IS NOT NULL AND "
            "(write_token IS NULL AND state = 'admitting' OR "
            "write_token IS NOT NULL AND state IN ('admitted','writing','sealed','published') OR "
            "state = 'abandoning')",
            name="ck_retrieval_cache_populations_session",
        ),
        CheckConstraint(
            "state NOT IN ('sealed','published') OR "
            "begin_call_id IS NOT NULL AND closed_receipt_json IS NOT NULL",
            name="ck_retrieval_cache_populations_closed_receipt",
        ),
        CheckConstraint(
            "publication_json IS NULL OR state = 'published' AND closed_receipt_json IS NOT NULL",
            name="ck_retrieval_cache_populations_publication",
        ),
        CheckConstraint(
            "abandonment_receipt_json IS NULL OR state = 'abandoning' AND "
            "begin_call_id IS NOT NULL AND closed_receipt_json IS NULL "
            "AND publication_json IS NULL",
            name="ck_retrieval_cache_populations_abandonment",
        ),
    )


class RetrievalCachePopulationClaimRecord(Base):
    __tablename__ = "retrieval_cache_population_claims"

    owner: Mapped[str] = mapped_column(String, primary_key=True)
    source_store: Mapped[str] = mapped_column(String, primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    created_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_store", "collection_id", "object_id"],
            [
                "retrieval_cache_populations.source_store",
                "retrieval_cache_populations.collection_id",
                "retrieval_cache_populations.object_id",
            ],
            ondelete="CASCADE",
        ),
        Index(
            "ix_retrieval_cache_population_claims_object",
            "source_store",
            "collection_id",
            "object_id",
            "owner",
        ),
    )


class RetrievalCacheStoreAccountingRecord(Base):
    __tablename__ = "retrieval_cache_store_accounting"

    cache_store: Mapped[str] = mapped_column(String, primary_key=True)
    cache_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    reserved_bytes: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    committed_bytes: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    generation: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    updated_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["cache_incarnation_id", "cache_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        CheckConstraint(
            "reserved_bytes >= 0",
            name="ck_retrieval_cache_store_accounting_reserved",
        ),
        CheckConstraint(
            "committed_bytes >= 0",
            name="ck_retrieval_cache_store_accounting_committed",
        ),
        CheckConstraint(
            "generation >= 0",
            name="ck_retrieval_cache_store_accounting_generation",
        ),
    )


class RetrievalCacheAccountingReconciliationRecord(Base):
    __tablename__ = "retrieval_cache_accounting_reconciliations"

    cache_store: Mapped[str] = mapped_column(String, primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger)
    after_source_store: Mapped[str | None] = mapped_column(String, nullable=True)
    after_collection_id: Mapped[int | None] = mapped_column(
        COLLECTION_ID_TYPE,
        nullable=True,
    )
    after_object_id: Mapped[str | None] = mapped_column(String, nullable=True)
    accumulated_bytes: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    started_at: Mapped[str] = mapped_column(String)
    updated_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["cache_store"],
            ["retrieval_cache_store_accounting.cache_store"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "generation >= 0",
            name="ck_cache_accounting_reconciliations_generation",
        ),
        CheckConstraint(
            "accumulated_bytes >= 0",
            name="ck_cache_accounting_reconciliations_bytes",
        ),
    )


class RetrievalCacheLeaseRecord(Base):
    __tablename__ = "retrieval_cache_leases"

    owner: Mapped[str] = mapped_column(String, primary_key=True)
    source_store: Mapped[str] = mapped_column(String, primary_key=True)
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    expires_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_store", "collection_id", "object_id"],
            [
                "retrieval_cache_objects.source_store",
                "retrieval_cache_objects.collection_id",
                "retrieval_cache_objects.object_id",
            ],
            ondelete="CASCADE",
        ),
        Index("ix_retrieval_cache_leases_expiry", "expires_at", "owner"),
        Index(
            "ix_retrieval_cache_leases_object_expiry",
            "source_store",
            "collection_id",
            "object_id",
            "expires_at",
            "owner",
        ),
    )


class CollectionUploadCopyIntentRecord(Base):
    """Durable handoff from one accepted upload to one ordinary archive copy job."""

    __tablename__ = "collection_upload_copy_intents"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    destination_store: Mapped[str] = mapped_column(String, primary_key=True)
    destination_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    source_store: Mapped[str] = mapped_column(String, nullable=False)
    source_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    initiated_by_app: Mapped[str] = mapped_column(String, nullable=False)
    initiated_by_key_id: Mapped[str] = mapped_column(String, nullable=False)
    event_context_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    use_cache: Mapped[bool] = mapped_column(Boolean, nullable=False)
    state: Mapped[str] = mapped_column(String, nullable=False)
    accepted_at: Mapped[str] = mapped_column(String, nullable=False)
    next_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    handed_off_at: Mapped[str | None] = mapped_column(String, nullable=True)
    job_created: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    failure_code: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["source_incarnation_id", "source_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        ForeignKeyConstraint(
            ["destination_incarnation_id", "destination_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        CheckConstraint(
            "state IN ('accepted','pending','handed_off','failed','canceled')",
            name="ck_collection_upload_copy_intents_state",
        ),
        CheckConstraint("attempts >= 0", name="ck_collection_upload_copy_intents_attempts"),
        Index("ix_collection_upload_copy_intents_due", "state", "next_attempt_at"),
        Index(
            "ix_collection_upload_copy_intents_terminal_cleanup",
            "collection_id",
            "state",
            "destination_store",
        ),
    )


class CollectionUploadRecord(Base):
    __tablename__ = "collection_uploads"

    collection_id: Mapped[int] = mapped_column(
        COLLECTION_ID_TYPE,
        Identity(),
        primary_key=True,
    )
    idempotency_key: Mapped[str] = mapped_column(String)
    creation_identity_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    initial_tag_set_identity: Mapped[str] = mapped_column(String(64), nullable=False)
    archive_generation: Mapped[str] = mapped_column(
        String(64), nullable=False, default=lambda: secrets.token_hex(32)
    )
    ingest_source: Mapped[str | None] = mapped_column(String, nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    description_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    description_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    description_publication_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    tag_revision: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    tag_staging_root_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tag_staging_set_identity: Mapped[str] = mapped_column(
        String(64),
        default=lambda: collection_tag_set_identity(None),
        server_default=text(f"'{collection_tag_set_identity(None)}'"),
    )
    tag_root_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tag_set_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tag_head_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    tag_publication_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    provenance_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    completion_requirement_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    completion_journal_id: Mapped[str | None] = mapped_column(String(45), nullable=True)
    completion_recorded_at: Mapped[str | None] = mapped_column(String, nullable=True)
    completion_records_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    completion_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    encryption_format: Mapped[str] = mapped_column(String, nullable=False)
    passphrase_id: Mapped[str] = mapped_column(String, nullable=False)
    initiated_by_principal_id: Mapped[str] = mapped_column(String, default="riverhog")
    initiated_by_key_id: Mapped[str | None] = mapped_column(String, nullable=True)
    event_context_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    state: Mapped[str] = mapped_column(String, default="open")
    custody_mode: Mapped[str] = mapped_column(String, default="producer-retained")
    lease_expires_at: Mapped[str | None] = mapped_column(String, nullable=True)
    orphaned_at: Mapped[str | None] = mapped_column(String, nullable=True)
    archive_store: Mapped[str] = mapped_column(String, nullable=False)
    archive_incarnation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    use_cache: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    copy_to_json: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    opened_at: Mapped[str] = mapped_column(String)
    last_activity_at: Mapped[str] = mapped_column(String)
    closed_at: Mapped[str | None] = mapped_column(String, nullable=True)
    archive_phase: Mapped[str] = mapped_column(String, default="planning")
    archive_phase_updated_at: Mapped[str] = mapped_column(String)
    archive_attempt_count: Mapped[int] = mapped_column(Integer, default=0)
    archive_next_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    archive_last_attempt_at: Mapped[str | None] = mapped_column(String, nullable=True)
    archive_claim_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    archive_failure: Mapped[str | None] = mapped_column(String, nullable=True)
    archive_storage_prefix: Mapped[str] = mapped_column(String)
    delivery_context_id: Mapped[str] = mapped_column(
        String, nullable=False, default=lambda: f"urn:uuid:{uuid.uuid4()}"
    )
    planner_checkpoint_json: Mapped[str] = mapped_column(Text)
    planner_next_sequence: Mapped[int] = mapped_column(
        archive_sequence_type(), default=0, server_default=text(f"'{_ARCHIVE_SEQUENCE_ZERO}'")
    )
    registration_revision: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    active_registration_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    archive_tree_next_artifact_order: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    archive_tree_after_artifact_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    archive_tree_hash_state: Mapped[str | None] = mapped_column(Text, nullable=True)
    archive_tree_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    archive_volume_next_sequence: Mapped[int] = mapped_column(
        archive_sequence_type(), default=0, server_default=text(f"'{_ARCHIVE_SEQUENCE_ZERO}'")
    )
    archive_volume_hash_state: Mapped[str | None] = mapped_column(Text, nullable=True)
    archive_ordered_volume_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    archive_terminal_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    provenance_validation_next_artifact_order: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    provenance_validation_after_artifact_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )
    provenance_closure_validated: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    provenance_history_after_artifact_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )
    provenance_histories_sealed: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    provenance_archive_next_artifact_order: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    provenance_archive_after_artifact_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )
    provenance_archive_last_journal_id: Mapped[str | None] = mapped_column(String, nullable=True)
    provenance_archive_current_journal_id: Mapped[str | None] = mapped_column(String, nullable=True)
    provenance_archive_current_journal_offset: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    provenance_archive_next_sequence: Mapped[int] = mapped_column(
        archive_sequence_type(), default=0, server_default=text(f"'{_ARCHIVE_SEQUENCE_ZERO}'")
    )
    provenance_archive_hash_state: Mapped[str | None] = mapped_column(Text, nullable=True)
    provenance_archive_binding_tree_state: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Each completed journal consumes at least one v1 archive sequence.
    provenance_archive_journal_count: Mapped[int] = mapped_column(
        archive_sequence_type(), default=0, server_default=text(f"'{_ARCHIVE_SEQUENCE_ZERO}'")
    )
    provenance_archive_ordered_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    provenance_archive_terminal_receipt_json: Mapped[str | None] = mapped_column(
        Text, nullable=True
    )
    provenance_archive_root_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    archive_root_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    final_authority_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    catalog_phase: Mapped[str] = mapped_column(
        String, default="artifact-set-identity", server_default=text("'artifact-set-identity'")
    )
    catalog_cursor_json: Mapped[str] = mapped_column(
        Text, default="{}", server_default=text("'{}'")
    )
    catalog_hash_state: Mapped[str | None] = mapped_column(Text, nullable=True)
    catalog_artifact_set_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    catalog_inventory_identity: Mapped[str | None] = mapped_column(String(64), nullable=True)
    artifact_count: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    artifact_bytes: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    payload_sealed_artifact_count: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    payload_sealed_artifact_bytes: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    safe_release_artifact_count: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    safe_release_artifact_bytes: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    uploaded_payload_bytes: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    search_text: Mapped[str] = mapped_column(
        String,
        default=lambda context: text_search_key(
            str(context.get_current_parameters().get("ingest_source") or "")
        ),
    )

    artifacts: Mapped[list[CollectionUploadArtifactRecord]] = relationship(
        back_populates="upload",
        cascade="all, delete-orphan",
    )
    archive_objects: Mapped[list[CollectionArchiveObjectUploadRecord]] = relationship(
        back_populates="upload",
        cascade="all, delete-orphan",
    )
    provenance_journals: Mapped[list[CollectionUploadProvenanceJournalRecord]] = relationship(
        back_populates="upload",
        cascade="all, delete-orphan",
    )
    provenance_archive_volumes: Mapped[list[CollectionUploadProvenanceArchiveVolumeRecord]] = (
        relationship(
            back_populates="upload",
            cascade="all, delete-orphan",
            passive_deletes=True,
        )
    )
    member_histories: Mapped[list[CollectionUploadMemberHistoryRecord]] = relationship(
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    provenance_structure: Mapped[list[CollectionUploadProvenanceStructureRecord]] = relationship(
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    __table_args__ = (
        ForeignKeyConstraint(
            ["archive_incarnation_id", "archive_store"],
            ["storage_incarnations.id", "storage_incarnations.name"],
        ),
        Index(
            "ux_collection_uploads_principal_idempotency_key",
            "initiated_by_principal_id",
            "idempotency_key",
            unique=True,
        ),
        Index("ix_collection_uploads_opened_at", "opened_at", "collection_id"),
        Index("ix_collection_uploads_state", "state", "collection_id"),
        Index(
            "ix_collection_uploads_finalization_due",
            "state",
            "archive_next_attempt_at",
            "collection_id",
            sqlite_where=text(
                "state = 'finalizing' AND "
                "archive_phase IN ('finalization_queued', 'retry_wait') AND "
                "archive_next_attempt_at IS NOT NULL"
            ),
            postgresql_where=text(
                "((state) = 'finalizing') AND "
                "((archive_phase) = ANY ((ARRAY['finalization_queued', 'retry_wait']))) AND "
                "archive_next_attempt_at IS NOT NULL"
            ),
        ),
        Index("ix_collection_uploads_artifact_count", "artifact_count", "collection_id"),
        Index("ix_collection_uploads_artifact_bytes", "artifact_bytes", "collection_id"),
        Index(
            "ix_collection_uploads_search_trgm",
            "search_text",
            postgresql_using="gin",
            postgresql_ops={"search_text": "gin_trgm_ops"},
        ),
        CheckConstraint("artifact_count >= 0", name="ck_collection_uploads_artifact_count"),
        CheckConstraint(
            _fixed_lowercase_integer_check("planner_next_sequence", 64),
            name="ck_collection_uploads_planner_sequence",
        ),
        CheckConstraint(
            "registration_revision >= 0",
            name="ck_collection_uploads_registration_revision",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("active_registration_id", 64),
            name="ck_collection_uploads_active_registration",
        ),
        CheckConstraint(
            "archive_tree_next_artifact_order >= 0",
            name="ck_collection_uploads_tree_progress",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("archive_volume_next_sequence", 64),
            name="ck_collection_uploads_volume_progress",
        ),
        CheckConstraint(
            "provenance_validation_next_artifact_order >= 0 AND "
            "provenance_archive_next_artifact_order >= 0 AND "
            "provenance_archive_current_journal_offset >= 0 AND "
            f"{_fixed_lowercase_integer_check('provenance_archive_next_sequence', 64)} AND "
            f"{_fixed_lowercase_integer_check('provenance_archive_journal_count', 64)}",
            name="ck_collection_uploads_provenance_progress",
        ),
        CheckConstraint(
            "catalog_phase IN ("
            "'artifact-set-identity','inventory-identity','collection','tags','artifacts','journals',"
            "'bindings','provenance-segments','archive-objects','artifact-objects',"
            "'index','terminal','complete')",
            name="ck_collection_uploads_catalog_phase",
        ),
        CheckConstraint("artifact_bytes >= 0", name="ck_collection_uploads_artifact_bytes"),
        CheckConstraint(
            "payload_sealed_artifact_count >= 0 AND "
            "payload_sealed_artifact_count <= artifact_count",
            name="ck_collection_uploads_payload_sealed_artifact_count",
        ),
        CheckConstraint(
            "payload_sealed_artifact_bytes >= 0 AND "
            "payload_sealed_artifact_bytes <= artifact_bytes",
            name="ck_collection_uploads_payload_sealed_artifact_bytes",
        ),
        CheckConstraint(
            "payload_sealed_artifact_count > 0 OR payload_sealed_artifact_bytes = 0",
            name="ck_collection_uploads_empty_payload_seal",
        ),
        CheckConstraint(
            "safe_release_artifact_count >= 0 AND "
            "safe_release_artifact_count <= payload_sealed_artifact_count AND "
            "safe_release_artifact_bytes >= 0 AND "
            "safe_release_artifact_bytes <= payload_sealed_artifact_bytes",
            name="ck_collection_uploads_safe_release_progress",
        ),
        CheckConstraint(
            "uploaded_payload_bytes >= 0",
            name="ck_collection_uploads_uploaded_payload_bytes",
        ),
        CheckConstraint(
            "state IN ('open','closing','uploading','finalizing','orphaned','discarding')",
            name="ck_collection_uploads_state",
        ),
        CheckConstraint(
            "custody_mode IN ('producer-retained','custody-transfer')",
            name="ck_collection_uploads_custody_mode",
        ),
        CheckConstraint(
            "archive_phase IN ('planning','uploading','finalization_queued','finalizing',"
            "'retry_wait','orphaned','discarding')",
            name="ck_collection_uploads_archive_phase",
        ),
        CheckConstraint(
            f"description IS NULL OR octet_length(description) <= "
            f"{COLLECTION_DESCRIPTION_UTF8_BYTES_MAX}",
            name="ck_collection_uploads_description_bytes",
        ),
        CheckConstraint(
            "description_revision IS NULL AND description_identity IS NULL OR "
            f"description_revision >= 0 AND description_revision <= "
            f"{MAX_COLLECTION_DESCRIPTION_REVISION} AND description_identity IS NOT NULL",
            name="ck_collection_uploads_description_state",
        ),
        CheckConstraint(
            "tag_revision IS NULL AND tag_set_identity IS NULL AND tag_head_identity IS NULL OR "
            f"tag_revision >= 1 AND tag_revision <= {MAX_COLLECTION_TAG_REVISION} "
            "AND tag_set_identity IS NOT NULL AND tag_head_identity IS NOT NULL",
            name="ck_collection_uploads_tag_state",
        ),
        CheckConstraint(
            "tag_root_sha256 IS NULL OR " + _fixed_lowercase_integer_check("tag_root_sha256", 64),
            name="ck_collection_uploads_tag_root",
        ),
        CheckConstraint(
            "tag_staging_root_sha256 IS NULL OR "
            + _fixed_lowercase_integer_check("tag_staging_root_sha256", 64),
            name="ck_collection_uploads_tag_staging_root",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_staging_set_identity", 64),
            name="ck_collection_uploads_tag_staging_identity",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("initial_tag_set_identity", 64),
            name="ck_collection_uploads_initial_tag_set_identity",
        ),
        CheckConstraint("archive_attempt_count >= 0", name="ck_collection_uploads_attempt_count"),
        {"sqlite_autoincrement": True},
    )


class CollectionUploadTagRecord(Base):
    __tablename__ = "collection_upload_tags"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    tag_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    tag: Mapped[str] = mapped_column(Text)
    added_at: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        CheckConstraint(
            f"octet_length(tag) > 0 AND octet_length(tag) <= {COLLECTION_TAG_UTF8_BYTES_MAX}",
            name="ck_collection_upload_tags_bytes",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("tag_sha256", 64),
            name="ck_collection_upload_tags_sha256",
        ),
        UniqueConstraint("collection_id", "tag", name="uq_collection_upload_tags_value"),
    )


class CollectionUploadTagPublicationFrontierRecord(Base):
    __tablename__ = "collection_upload_tag_publication_frontier"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)
    expanded: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    published: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    object_path: Mapped[str | None] = mapped_column(String, nullable=True)
    provider_revision: Mapped[str | None] = mapped_column(String, nullable=True)
    stored_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    stored_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    published_at: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_upload_tag_frontier_digest",
        ),
        CheckConstraint(
            "published = false AND object_path IS NULL AND stored_bytes IS NULL "
            "AND stored_sha256 IS NULL AND published_at IS NULL OR "
            "published = true AND object_path IS NOT NULL AND stored_bytes > 0 "
            "AND stored_sha256 IS NOT NULL AND published_at IS NOT NULL",
            name="ck_collection_upload_tag_frontier_receipt",
        ),
        Index(
            "ix_upload_tag_frontier_receipts",
            "collection_id",
            "node_digest",
            sqlite_where=text("published IS 1"),
            postgresql_where=text("published IS true"),
        ),
        Index(
            "ix_upload_tag_frontier_expand_pending",
            "collection_id",
            "node_digest",
            sqlite_where=text("expanded IS 0"),
            postgresql_where=text("expanded IS false"),
        ),
        Index(
            "ix_upload_tag_frontier_publish_pending",
            "collection_id",
            "node_digest",
            sqlite_where=text("published IS 0"),
            postgresql_where=text("published IS false"),
        ),
    )


class CollectionUploadTagNodeReferenceRecord(Base):
    """Keep immutable staging nodes available until upload publication settles."""

    __tablename__ = "collection_upload_tag_node_references"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    node_digest: Mapped[str] = mapped_column(String(64), primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        ForeignKeyConstraint(["node_digest"], ["collection_tag_nodes.digest"], ondelete="RESTRICT"),
        CheckConstraint(
            _fixed_lowercase_integer_check("node_digest", 64),
            name="ck_collection_upload_tag_node_references_digest",
        ),
        Index(
            "ix_collection_upload_tag_node_references_digest",
            "node_digest",
            "collection_id",
        ),
    )


class CollectionUploadArtifactRecord(Base):
    __tablename__ = "collection_upload_artifacts"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    artifact_order: Mapped[int] = mapped_column(BigInteger)
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    raw_part_plaintext_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    raw_part_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    raw_part_ordered_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    raw_parts_accepted: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
    )
    raw_part_commitment_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    payload_sealed_at: Mapped[str | None] = mapped_column(String, nullable=True)
    custody_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    custody_schedule_stage: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0")
    )

    registration_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        CheckConstraint(
            "custody_schedule_stage IN (0,1,2)", name="ck_upload_members_custody_schedule"
        ),
        Index(
            "ix_upload_members_custody_primary",
            "collection_id",
            "artifact_id",
            sqlite_where=text("custody_schedule_stage >= 1"),
            postgresql_where=text("custody_schedule_stage >= 1"),
        ),
        Index(
            "ix_upload_members_custody_history",
            "collection_id",
            "artifact_id",
            sqlite_where=text("custody_schedule_stage = 2"),
            postgresql_where=text("custody_schedule_stage = 2"),
        ),
        Index(
            "ix_upload_members_registration", "collection_id", "registration_id", "artifact_order"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("registration_id", 64),
            name="ck_upload_members_registration",
        ),
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_uploads.collection_id"],
            ondelete="CASCADE",
        ),
        Index("idx_collection_upload_artifacts_collection_id", "collection_id", "artifact_id"),
        Index(
            "ux_collection_upload_artifacts_order",
            "collection_id",
            "artifact_order",
            unique=True,
        ),
        CheckConstraint("artifact_order >= 0", name="ck_collection_upload_artifacts_order"),
        CheckConstraint(
            "bytes >= 0 AND bytes < 9223372036854775808",
            name="ck_collection_upload_artifacts_bytes",
        ),
        CheckConstraint("raw_parts_accepted >= 0", name="ck_collection_upload_artifacts_raw_parts"),
        CheckConstraint(
            _fixed_lowercase_integer_check("artifact_id", 64),
            name="ck_collection_upload_artifacts_id",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("sha256", 64),
            name="ck_collection_upload_artifacts_sha256",
        ),
    )

    upload: Mapped[CollectionUploadRecord] = relationship(back_populates="artifacts")


class CollectionUploadRawPartDigestRecord(Base):
    __tablename__ = "collection_upload_raw_part_digests"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    part_number: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            [
                "collection_upload_artifacts.collection_id",
                "collection_upload_artifacts.artifact_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint("part_number >= 0", name="ck_upload_raw_part_digest_number"),
        CheckConstraint("length(sha256) = 64", name="ck_upload_raw_part_digest_sha256"),
    )


class CollectionUploadArtifactProvenanceBindingRecord(Base):
    """Exact primary snapshot and delivery association for a staged member."""

    __tablename__ = "collection_upload_artifact_provenance_bindings"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, nullable=False)
    through_entry_id: Mapped[str] = mapped_column(String, nullable=False)
    through_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    through_json_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    delivery_association_id: Mapped[str] = mapped_column(String, nullable=False)
    completion_output_id: Mapped[str | None] = mapped_column(String, nullable=True)
    history_imports_ref_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        UniqueConstraint(
            "collection_id", "completion_output_id", name="uq_upload_completion_output"
        ),
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            [
                "collection_upload_artifacts.collection_id",
                "collection_upload_artifacts.artifact_id",
            ],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        Index(
            "ix_collection_upload_artifact_provenance_journal",
            "collection_id",
            "journal_id",
        ),
        CheckConstraint(
            "through_sequence >= 0 AND prefix_bytes > 0",
            name="ck_upload_artifact_provenance_anchor_extent",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("through_json_sha256", 64)
            + " AND "
            + _fixed_lowercase_integer_check("prefix_sha256", 64),
            name="ck_upload_artifact_provenance_hashes",
        ),
    )


class CollectionUploadMemberHistoryRecord(Base):
    """Immutable final selection, separate from each member's early primary."""

    __tablename__ = "collection_upload_member_histories"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    history_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    history_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    binding_json: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            [
                "collection_upload_artifacts.collection_id",
                "collection_upload_artifacts.artifact_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "history_bytes > 0 AND history_bytes <= 65536", name="ck_upload_history_bytes"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("history_sha256", 64), name="ck_upload_history_sha256"
        ),
    )


class CollectionUploadProvenanceStructureRecord(Base):
    """Durably staged bounded descriptor, selection page or source proof."""

    __tablename__ = "collection_upload_provenance_structure"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    kind: Mapped[str] = mapped_column(String, nullable=False)
    relative_path: Mapped[str] = mapped_column(String, nullable=False)
    content: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        UniqueConstraint(
            "collection_id", "relative_path", name="uq_upload_provenance_structure_path"
        ),
        CheckConstraint(
            "kind IN ('history','record-page','source-proof')", name="ck_upload_structure_kind"
        ),
        CheckConstraint(
            "length(content) > 0 AND length(content) <= 4194304", name="ck_upload_structure_bytes"
        ),
        Index(
            "ix_upload_structure_publication",
            "collection_id",
            "object_id",
            postgresql_where=text("(receipt_json IS NULL)"),
            sqlite_where=text("receipt_json IS NULL"),
        ),
    )


class CollectionUploadArtifactMaterializationDecisionRecord(Base):
    """Accepted upload decision, separate from immutable canonical history."""

    __tablename__ = "collection_upload_artifact_materialization_decisions"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    hint_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    allow_missing_materialization_hint: Mapped[bool] = mapped_column(Boolean, nullable=False)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            [
                "collection_upload_artifacts.collection_id",
                "collection_upload_artifacts.artifact_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "hint_json IS NULL AND allow_missing_materialization_hint OR "
            "hint_json IS NOT NULL AND NOT allow_missing_materialization_hint",
            name="ck_upload_artifact_materialization_decision_choice",
        ),
    )


class CollectionUploadProvenanceJournalRecord(Base):
    __tablename__ = "collection_upload_provenance_journals"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    state: Mapped[str] = mapped_column(String, default="accepting")
    history_dependency: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false")
    )
    accepted_bytes: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    next_chunk_ordinal: Mapped[int] = mapped_column(
        authority_ordinal_type(),
        default=0,
        server_default=text(f"'{_AUTHORITY_ORDINAL_ZERO}'"),
    )
    content_hash_state: Mapped[str] = mapped_column(Text)
    validation_byte_offset: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    validation_sequence: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    capture_attempt_id: Mapped[str | None] = mapped_column(String, nullable=True)
    capture_directory_id: Mapped[str | None] = mapped_column(String, nullable=True)
    capture_algorithm: Mapped[str | None] = mapped_column(String, nullable=True)
    capture_source_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    capture_source_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    capture_version: Mapped[int] = mapped_column(
        authority_ordinal_type(),
        default=0,
        server_default=text(f"'{_AUTHORITY_ORDINAL_ZERO}'"),
    )
    capture_phase: Mapped[str] = mapped_column(
        String,
        default="pending",
        server_default=text("'pending'"),
    )
    capture_byte_offset: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0")
    )
    capture_frame_start: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    capture_frame_count: Mapped[int] = mapped_column(
        authority_ordinal_type(),
        default=0,
        server_default=text(f"'{_AUTHORITY_ORDINAL_ZERO}'"),
    )
    capture_failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    validation_previous_entry_id: Mapped[str | None] = mapped_column(String, nullable=True)
    validation_previous_json_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    primary_lineage_id: Mapped[str | None] = mapped_column(String, nullable=True)
    entity_counts_json: Mapped[str] = mapped_column(Text, default="{}", server_default=text("'{}'"))
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    terminal_entry_id: Mapped[str | None] = mapped_column(String, nullable=True)
    terminal_sequence: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    terminal_json_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_uploads.collection_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint("bytes >= 0", name="ck_upload_provenance_journals_bytes"),
        CheckConstraint(
            "capture_phase IN ('pending','extending','scanning','complete','deferred')",
            name="ck_upload_provenance_journals_capture_phase",
        ),
        CheckConstraint(
            "capture_byte_offset >= 0 AND capture_byte_offset <= accepted_bytes",
            name="ck_upload_provenance_journals_capture_offset",
        ),
        CheckConstraint(
            "capture_frame_start IS NULL OR capture_frame_start >= 0 AND "
            "capture_frame_start < capture_byte_offset",
            name="ck_upload_provenance_journals_capture_start",
        ),
        CheckConstraint(
            "capture_source_bytes IS NULL OR capture_source_bytes >= 0",
            name="ck_upload_provenance_journals_capture_source_bytes",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("capture_version", 64),
            name="ck_upload_provenance_journals_capture_version",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("capture_frame_count", 64),
            name="ck_upload_provenance_journals_capture_count",
        ),
        CheckConstraint(
            "accepted_bytes >= 0 AND accepted_bytes <= bytes",
            name="ck_upload_provenance_journals_accepted_bytes",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("next_chunk_ordinal", 64),
            name="ck_upload_provenance_journals_next_chunk_ordinal",
        ),
        CheckConstraint(
            "validation_byte_offset >= 0 AND validation_byte_offset <= accepted_bytes",
            name="ck_upload_provenance_journals_validation_offset",
        ),
        CheckConstraint(
            "validation_sequence >= 0",
            name="ck_upload_provenance_journals_validation_sequence",
        ),
        CheckConstraint(
            "state IN ('accepting','generating','validating','sealed','failed')",
            name="ck_upload_provenance_journals_state",
        ),
        CheckConstraint(
            "terminal_sequence IS NULL OR terminal_sequence >= 0",
            name="ck_upload_provenance_journals_terminal_sequence",
        ),
        CheckConstraint("length(sha256) = 64", name="ck_upload_provenance_journals_sha256"),
        Index("ix_upload_provenance_journals_validation", "state", "collection_id", "journal_id"),
    )

    upload: Mapped[CollectionUploadRecord] = relationship(back_populates="provenance_journals")
    chunks: Mapped[list[CollectionUploadProvenanceJournalChunkRecord]] = relationship(
        back_populates="journal",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class CollectionUploadProvenanceJournalChunkRecord(Base):
    __tablename__ = "collection_upload_provenance_journal_chunks"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    ordinal: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    byte_offset: Mapped[int] = mapped_column(BigInteger)
    content: Mapped[bytes] = mapped_column(LargeBinary)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("ordinal", 64),
            name="ck_upload_provenance_journal_chunks_ordinal",
        ),
        CheckConstraint("byte_offset >= 0", name="ck_upload_provenance_journal_chunks_offset"),
        CheckConstraint(
            "length(content) > 0",
            name="ck_upload_provenance_journal_chunks_content",
        ),
        Index(
            "ux_upload_provenance_journal_chunk_offsets",
            "collection_id",
            "journal_id",
            "byte_offset",
            unique=True,
        ),
    )

    journal: Mapped[CollectionUploadProvenanceJournalRecord] = relationship(back_populates="chunks")


class CollectionUploadProvenanceCaptureSegmentRecord(Base):
    """Private exact source pages retained with the framing checkpoint."""

    __tablename__ = "collection_upload_provenance_capture_segments"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    directory_id: Mapped[str] = mapped_column(String, primary_key=True)
    ordinal: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    content: Mapped[bytes] = mapped_column(LargeBinary)
    sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("ordinal", 64), name="ck_upload_capture_segments_ordinal"
        ),
        CheckConstraint(
            "length(content) > 0 AND length(content) <= 65536",
            name="ck_upload_capture_segments_extent",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("sha256", 64), name="ck_upload_capture_segments_digest"
        ),
    )


class CollectionUploadProvenanceEpochScanRecord(Base):
    """Attempt-fenced private epoch and topology progress, never semantic acceptance."""

    __tablename__ = "collection_upload_provenance_epoch_scans"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String)
    directory_id: Mapped[str] = mapped_column(String)
    algorithm: Mapped[str] = mapped_column(String)
    version: Mapped[int] = mapped_column(authority_ordinal_type())
    next_frame: Mapped[int] = mapped_column(authority_ordinal_type())
    byte_offset: Mapped[int] = mapped_column(BigInteger)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type())
    state: Mapped[str] = mapped_column(String)
    topology_algorithm: Mapped[str] = mapped_column(
        String, default="riverhog-journal-topology-facts/v1"
    )
    topology_next_frame: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)
    topology_state: Mapped[str] = mapped_column(String, default="scanning")
    topology_cursor_json: Mapped[str] = mapped_column(
        Text, default='{"active":null,"facts":"0","last":null}'
    )

    union_algorithm: Mapped[str] = mapped_column(String, default="riverhog-journal-epoch-union/v1")
    union_next_frame: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)
    union_state: Mapped[str] = mapped_column(String, default="building")
    union_cursor_json: Mapped[str] = mapped_column(
        Text,
        default=(
            '{"active":"0","consumed":"0","epoch":"0","item":"0",'
            '"last_arc":null,"last_source":null,"phase":"frame",'
            '"seed_after":null,"seeded":"0"}'
        ),
    )

    rank_algorithm: Mapped[str] = mapped_column(String, default="riverhog-journal-epoch-rank/v1")
    rank_state: Mapped[str] = mapped_column(String, default="ranking")
    rank_cursor_json: Mapped[str] = mapped_column(
        Text,
        default='{"active":null,"arcs":"0","edge_after":null,"epoch":"0","kind":"derivation","last_arc":null,"last_graph":null,"last_vertex":null,"phase":"graph","ready":"0","seed_after":null,"seeded":"0","settled":"0","vertices":"0","visited":"0"}',
    )

    replay_binding_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        CheckConstraint("rank_state IN ('ranking','complete')", name="ck_upload_rank_state"),
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("version", 64), name="ck_upload_epoch_version"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("next_frame", 64), name="ck_upload_epoch_frame"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_epoch_ordinal"
        ),
        CheckConstraint("byte_offset >= 0", name="ck_upload_epoch_offset"),
        CheckConstraint(
            _fixed_lowercase_integer_check("union_next_frame", 64), name="ck_upload_union_frame"
        ),
        CheckConstraint(
            "union_state IN ('building','complete','deferred')", name="ck_upload_union_state"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("topology_next_frame", 64),
            name="ck_upload_topology_frame",
        ),
        CheckConstraint(
            "topology_state IN ('scanning','complete','deferred')",
            name="ck_upload_topology_state",
        ),
        CheckConstraint(
            "state IN ('scanning','complete','deferred')", name="ck_upload_epoch_state"
        ),
    )


class CollectionUploadProvenanceRetiredPreparationRecord(Base):
    """Private attempt retirement queue; source custody is retained separately."""

    __tablename__ = "collection_upload_provenance_retired_preparations"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    retired_attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    directory_id: Mapped[str] = mapped_column(String)
    algorithm: Mapped[str] = mapped_column(String)
    version: Mapped[int] = mapped_column(authority_ordinal_type(), default=0)
    phase: Mapped[int] = mapped_column(Integer, default=0)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("version", 64),
            name="ck_upload_retired_preparation_version",
        ),
        CheckConstraint("phase >= 0 AND phase < 7", name="ck_upload_retired_preparation_phase"),
    )


class CollectionUploadProvenanceFrameRecord(Base):
    """Private framing positions; no row supplies semantic acceptance authority."""

    __tablename__ = "collection_upload_provenance_frames"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    directory_id: Mapped[str] = mapped_column(String, primary_key=True)
    ordinal: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    byte_offset: Mapped[int] = mapped_column(BigInteger)
    json_bytes: Mapped[int] = mapped_column(BigInteger)
    epoch_attempt_id: Mapped[str | None] = mapped_column(String, nullable=True)
    epoch_ordinal: Mapped[int | None] = mapped_column(authority_ordinal_type(), nullable=True)
    epoch_entry_kind: Mapped[str | None] = mapped_column(String, nullable=True)
    epoch_json_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("ordinal", 64),
            name="ck_upload_provenance_frames_ordinal",
        ),
        CheckConstraint("byte_offset >= 0", name="ck_upload_provenance_frames_offset"),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch_ordinal", 64),
            name="ck_upload_provenance_frames_epoch",
        ),
        CheckConstraint(
            "epoch_attempt_id IS NULL AND epoch_ordinal IS NULL AND "
            "epoch_entry_kind IS NULL AND epoch_json_sha256 IS NULL OR "
            "epoch_attempt_id IS NOT NULL AND epoch_ordinal IS NOT NULL AND "
            "epoch_json_sha256 IS NOT NULL AND epoch_entry_kind IS NOT NULL AND "
            "epoch_entry_kind IN ('journal_init','assertion','correction','checkpoint')",
            name="ck_upload_provenance_frames_epoch_binding",
        ),
        CheckConstraint(
            "json_bytes >= 0 AND json_bytes <= 8388608",
            name="ck_upload_provenance_frames_json_bytes",
        ),
    )


class CollectionUploadProvenanceTopologyFactRecord(Base):
    """Private documentary occurrences and original positions, never acceptance."""

    __tablename__ = "collection_upload_provenance_topology_facts"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    frame_ordinal: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    array_kind: Mapped[str] = mapped_column(String, primary_key=True)
    item_ordinal: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    directory_id: Mapped[str] = mapped_column(String)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type())
    byte_offset: Mapped[int] = mapped_column(BigInteger)
    json_bytes: Mapped[int] = mapped_column(BigInteger)
    json_sha256: Mapped[str] = mapped_column(String(64))
    assertion_id: Mapped[str] = mapped_column(String)
    kind: Mapped[str] = mapped_column(String)
    source_id: Mapped[str | None] = mapped_column(String, nullable=True)
    target_id: Mapped[str | None] = mapped_column(String, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("frame_ordinal", 64),
            name="ck_upload_topology_fact_frame",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("item_ordinal", 64),
            name="ck_upload_topology_fact_item",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_topology_fact_epoch"
        ),
        CheckConstraint(
            "byte_offset >= 0 AND json_bytes > 0 AND json_bytes <= 8388608",
            name="ck_upload_topology_fact_extent",
        ),
        CheckConstraint(
            "array_kind IN ('retracts','relations')", name="ck_upload_topology_fact_array"
        ),
        CheckConstraint(
            "kind = 'retraction' AND array_kind = 'retracts' AND source_id IS NULL "
            "AND target_id IS NULL OR kind IN ('derivation','specialization') "
            "AND array_kind = 'relations' AND source_id IS NOT NULL AND target_id IS NOT NULL",
            name="ck_upload_topology_fact_binding",
        ),
    )


class CollectionUploadProvenanceActiveEdgeRecord(Base):
    """Private documentary edge identities, retained after speculative retirement."""

    __tablename__ = "collection_upload_provenance_active_edges"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    assertion_id: Mapped[str] = mapped_column(String, primary_key=True)
    frame_ordinal: Mapped[int] = mapped_column(authority_ordinal_type())
    item_ordinal: Mapped[int] = mapped_column(authority_ordinal_type())
    kind: Mapped[str] = mapped_column(String)
    source_id: Mapped[str] = mapped_column(String)
    target_id: Mapped[str] = mapped_column(String)
    active: Mapped[bool] = mapped_column(Boolean)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("frame_ordinal", 64), name="ck_upload_active_edge_frame"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("item_ordinal", 64), name="ck_upload_active_edge_item"
        ),
        CheckConstraint(
            "kind IN ('derivation','specialization')", name="ck_upload_active_edge_kind"
        ),
        Index(
            "ix_upload_active_edge_seed",
            "collection_id",
            "journal_id",
            "attempt_id",
            "active",
            "assertion_id",
        ),
    )


class CollectionUploadProvenanceEpochGraphRecord(Base):
    """Private union counters; completion does not accept journal semantics."""

    __tablename__ = "collection_upload_provenance_epoch_graphs"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    kind: Mapped[str] = mapped_column(String, primary_key=True)
    vertex_count: Mapped[int] = mapped_column(authority_ordinal_type())
    arc_count: Mapped[int] = mapped_column(authority_ordinal_type())
    state: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_epoch_graph_ordinal"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("vertex_count", 64),
            name="ck_upload_epoch_graph_vertices",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("arc_count", 64), name="ck_upload_epoch_graph_arcs"
        ),
        CheckConstraint(
            "kind IN ('derivation','specialization')", name="ck_upload_epoch_graph_kind"
        ),
        CheckConstraint("state IN ('building','complete')", name="ck_upload_epoch_graph_state"),
    )


class CollectionUploadProvenanceEpochArcRecord(Base):
    """One unique private directed arc in one real correction epoch."""

    __tablename__ = "collection_upload_provenance_epoch_arcs"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    kind: Mapped[str] = mapped_column(String, primary_key=True)
    source_id: Mapped[str] = mapped_column(String, primary_key=True)
    target_id: Mapped[str] = mapped_column(String, primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_epoch_arc_ordinal"
        ),
        CheckConstraint("kind IN ('derivation','specialization')", name="ck_upload_epoch_arc_kind"),
    )


class CollectionUploadProvenanceEpochVertexRecord(Base):
    """Private endpoint degrees updated only for newly unique arcs."""

    __tablename__ = "collection_upload_provenance_epoch_vertices"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    kind: Mapped[str] = mapped_column(String, primary_key=True)
    vertex_id: Mapped[str] = mapped_column(String, primary_key=True)
    indegree: Mapped[int] = mapped_column(authority_ordinal_type())

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_epoch_vertex_ordinal"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("indegree", 64), name="ck_upload_epoch_vertex_degree"
        ),
        CheckConstraint(
            "kind IN ('derivation','specialization')", name="ck_upload_epoch_vertex_kind"
        ),
    )


class CollectionUploadProvenanceEpochRankGraphRecord(Base):
    """Completed private Kahn work, including cyclic unions with no usable rank."""

    __tablename__ = "collection_upload_provenance_epoch_rank_graphs"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    kind: Mapped[str] = mapped_column(String, primary_key=True)
    vertex_count: Mapped[int] = mapped_column(authority_ordinal_type())
    arc_count: Mapped[int] = mapped_column(authority_ordinal_type())
    settled_vertices: Mapped[int] = mapped_column(authority_ordinal_type())
    visited_arcs: Mapped[int] = mapped_column(authority_ordinal_type())
    state: Mapped[str] = mapped_column(String)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_rank_graph_epoch"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("vertex_count", 64), name="ck_upload_rank_graph_vertices"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("arc_count", 64), name="ck_upload_rank_graph_arcs"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("settled_vertices", 64),
            name="ck_upload_rank_graph_settled",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("visited_arcs", 64), name="ck_upload_rank_graph_visited"
        ),
        CheckConstraint(
            "kind IN ('derivation','specialization')", name="ck_upload_rank_graph_kind"
        ),
        CheckConstraint("state IN ('acyclic','cyclic')", name="ck_upload_rank_graph_state"),
    )


class CollectionUploadProvenanceEpochRankVertexRecord(Base):
    """Private remaining degree, indexed readiness and quarantined rank per vertex."""

    __tablename__ = "collection_upload_provenance_epoch_rank_vertices"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    attempt_id: Mapped[str] = mapped_column(String, primary_key=True)
    epoch: Mapped[int] = mapped_column(authority_ordinal_type(), primary_key=True)
    kind: Mapped[str] = mapped_column(String, primary_key=True)
    vertex_id: Mapped[str] = mapped_column(String, primary_key=True)
    remaining_degree: Mapped[int] = mapped_column(authority_ordinal_type())
    rank: Mapped[int | None] = mapped_column(authority_ordinal_type(), nullable=True)
    ready: Mapped[bool] = mapped_column(Boolean)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("epoch", 64), name="ck_upload_rank_vertex_epoch"
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("remaining_degree", 64),
            name="ck_upload_rank_vertex_degree",
        ),
        CheckConstraint(
            "rank IS NULL OR " + _fixed_lowercase_integer_check("rank", 64),
            name="ck_upload_rank_vertex_rank",
        ),
        CheckConstraint(
            "kind IN ('derivation','specialization')", name="ck_upload_rank_vertex_kind"
        ),
        Index(
            "ix_upload_epoch_rank_ready",
            "collection_id",
            "journal_id",
            "attempt_id",
            "epoch",
            "kind",
            "ready",
            "vertex_id",
        ),
    )


class CollectionUploadProvenanceCustodyObjectRecord(Base):
    """Resumable encrypted journal custody, shared by early receipts and final corpus."""

    __tablename__ = "collection_upload_provenance_custody_objects"
    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    journal_id: Mapped[str] = mapped_column(String, primary_key=True)
    byte_offset: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    plaintext_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    plaintext_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    relative_path: Mapped[str] = mapped_column(String, nullable=False)
    receipt_json: Mapped[str] = mapped_column(Text, nullable=False)
    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "journal_id"],
            [
                "collection_upload_provenance_journals.collection_id",
                "collection_upload_provenance_journals.journal_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "byte_offset >= 0 AND plaintext_bytes > 0 AND plaintext_bytes <= 8388608",
            name="ck_provenance_custody_segment_extent",
        ),
        Index("ix_provenance_custody_objects_path", "collection_id", "relative_path"),
    )


class CollectionUploadProvenanceArchiveVolumeRecord(Base):
    __tablename__ = "collection_upload_provenance_archive_volumes"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    sequence: Mapped[int] = mapped_column(archive_sequence_type(), primary_key=True)
    kind: Mapped[str] = mapped_column(String)
    document_json: Mapped[str] = mapped_column(Text)
    payload_receipt_json: Mapped[str] = mapped_column(Text)
    metadata_receipt_json: Mapped[str] = mapped_column(Text)

    upload: Mapped[CollectionUploadRecord] = relationship(
        back_populates="provenance_archive_volumes"
    )

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_uploads.collection_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("sequence", 64),
            name="ck_upload_provenance_archive_volumes_sequence",
        ),
        CheckConstraint(
            "kind IN ('bindings','journal')",
            name="ck_upload_provenance_archive_volumes_kind",
        ),
    )


class CollectionArchiveObjectUploadRecord(Base):
    __tablename__ = "collection_archive_object_uploads"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    sequence: Mapped[int] = mapped_column(archive_sequence_type())
    kind: Mapped[str] = mapped_column(String)
    relative_path: Mapped[str] = mapped_column(String)
    object_path: Mapped[str] = mapped_column(String)
    plaintext_bytes: Mapped[int] = mapped_column(BigInteger)
    source_bytes: Mapped[int] = mapped_column(BigInteger)
    source_artifact_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_first_part: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    source_part_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    source_last_part: Mapped[int | None] = mapped_column(
        BigInteger, Computed("source_first_part + source_part_count", persisted=True)
    )
    unit_plaintext_bytes: Mapped[int] = mapped_column(BigInteger)
    plan_json: Mapped[str] = mapped_column(Text)
    plan_sha256: Mapped[str] = mapped_column(String(64))
    state: Mapped[str] = mapped_column(String, default="planned")
    work_ready: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    checkpoint_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    sealed_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    metadata_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    cache_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    cache_abandonment_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    cache_publication_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    failure: Mapped[str | None] = mapped_column(Text, nullable=True)
    uploaded_bytes: Mapped[int] = mapped_column(BigInteger, default=0)
    uploaded_units: Mapped[int] = mapped_column(Integer, default=0)
    next_unit: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    total_units: Mapped[int] = mapped_column(Integer, default=0)
    updated_at: Mapped[str] = mapped_column(String)
    sealed_at: Mapped[str | None] = mapped_column(String, nullable=True)

    registration_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        CheckConstraint(
            "cache_abandonment_json IS NULL OR cache_receipt_json IS NULL",
            name="ck_archive_object_uploads_cache_abandonment",
        ),
        Index("ix_upload_plans_registration", "collection_id", "registration_id", "sequence"),
        CheckConstraint(
            _fixed_lowercase_integer_check("registration_id", 64),
            name="ck_upload_plans_registration",
        ),
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_uploads.collection_id"],
            ondelete="CASCADE",
        ),
        Index(
            "ux_collection_archive_object_uploads_sequence",
            "collection_id",
            "sequence",
            unique=True,
        ),
        Index(
            "ix_collection_archive_object_uploads_ready_sequence",
            "collection_id",
            "sequence",
            postgresql_where=text("((state) != 'sealed') AND (work_ready IS true)"),
            sqlite_where=text("state != 'sealed' AND work_ready IS 1"),
        ),
        Index(
            "ix_collection_archive_object_uploads_sealed",
            "collection_id",
            "object_id",
            postgresql_where=text("(state) = 'sealed'"),
            sqlite_where=text("state = 'sealed'"),
        ),
        Index(
            "ix_collection_archive_object_uploads_receiving",
            "collection_id",
            "sequence",
            postgresql_where=text("((state) = 'sealed') AND sealed_receipt_json IS NULL"),
            sqlite_where=text("state = 'sealed' AND sealed_receipt_json IS NULL"),
        ),
        Index(
            "ix_collection_archive_object_uploads_raw_boundary",
            "collection_id",
            "source_artifact_id",
            "source_last_part",
        ),
        Index(
            "ix_collection_archive_object_uploads_pending_source",
            "collection_id",
            "source_artifact_id",
            postgresql_where=text("((state) != 'sealed') OR (sealed_receipt_json IS NULL)"),
            sqlite_where=text("state != 'sealed' OR sealed_receipt_json IS NULL"),
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("sequence", 64),
            name="ck_archive_object_uploads_sequence",
        ),
        CheckConstraint(
            "cache_publication_json IS NULL OR cache_receipt_json IS NOT NULL",
            name="ck_archive_object_uploads_cache_publication",
        ),
        CheckConstraint("plaintext_bytes >= 0", name="ck_archive_object_uploads_plaintext"),
        CheckConstraint("source_bytes >= 0", name="ck_archive_object_uploads_source"),
        CheckConstraint(
            "kind = 'pack' AND source_artifact_id IS NULL AND source_first_part IS NULL "
            "AND source_part_count IS NULL OR "
            "kind = 'segment' AND source_artifact_id IS NOT NULL AND source_first_part >= 0 "
            "AND source_part_count > 0",
            name="ck_archive_object_uploads_source_parts",
        ),
        CheckConstraint("unit_plaintext_bytes > 0", name="ck_archive_object_uploads_unit"),
        CheckConstraint(
            "state IN ('planned','uploading','sealed')",
            name="ck_archive_object_uploads_state",
        ),
        CheckConstraint("uploaded_bytes >= 0", name="ck_archive_object_uploads_uploaded_bytes"),
        CheckConstraint("uploaded_units >= 0", name="ck_archive_object_uploads_uploaded_units"),
        CheckConstraint("total_units >= 0", name="ck_archive_object_uploads_total_units"),
        CheckConstraint(
            "next_unit >= 0 AND next_unit <= uploaded_units",
            name="ck_archive_object_uploads_next_unit",
        ),
        CheckConstraint(
            "uploaded_units <= total_units",
            name="ck_archive_object_uploads_unit_progress",
        ),
    )

    upload: Mapped[CollectionUploadRecord] = relationship(back_populates="archive_objects")


class CollectionArchiveObjectUploadUnitRecord(Base):
    """Exact committed-unit facts projected atomically from the owning checkpoint."""

    __tablename__ = "collection_archive_object_upload_units"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    unit: Mapped[int] = mapped_column(Integer, primary_key=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "object_id"],
            [
                "collection_archive_object_uploads.collection_id",
                "collection_archive_object_uploads.object_id",
            ],
            ondelete="CASCADE",
        ),
        CheckConstraint("unit >= 0", name="ck_archive_object_upload_units_unit"),
    )


class CollectionUploadArtifactVolumeRecord(Base):
    """Bounded construction-time coverage from a member to its payload volumes."""

    __tablename__ = "collection_upload_artifact_volumes"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    artifact_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)

    registration_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        Index(
            "ix_upload_coverage_registration",
            "collection_id",
            "registration_id",
            "artifact_id",
            "object_id",
        ),
        CheckConstraint(
            _fixed_lowercase_integer_check("registration_id", 64),
            name="ck_upload_coverage_registration",
        ),
        ForeignKeyConstraint(
            ["collection_id", "artifact_id"],
            [
                "collection_upload_artifacts.collection_id",
                "collection_upload_artifacts.artifact_id",
            ],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["collection_id", "object_id"],
            [
                "collection_archive_object_uploads.collection_id",
                "collection_archive_object_uploads.object_id",
            ],
            ondelete="CASCADE",
        ),
        Index(
            "ix_collection_upload_artifact_volumes_object",
            "collection_id",
            "object_id",
            "artifact_id",
        ),
    )
