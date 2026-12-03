"""Original physical provenance source facts and their receiving checkpoints."""

from __future__ import annotations

from sqlalchemy import (
    CheckConstraint,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from riverhog_core.catalog_base import Base
from riverhog_core.catalog_models import COLLECTION_ID_TYPE
from riverhog_core.catalog_types import archive_sequence_type


class CollectionUploadProvenanceJournalPublicationRecord(Base):
    __tablename__ = "collection_upload_provenance_journal_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    plaintext_sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_json: Mapped[str] = mapped_column(Text)
    source_sha256: Mapped[str] = mapped_column(String(64))
    receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        CheckConstraint("length(source_json) > 0", name="ck_provenance_journal_publication_source"),
    )


class CollectionUploadProvenanceVolumePublicationRecord(Base):
    __tablename__ = "collection_upload_provenance_volume_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    sequence: Mapped[int] = mapped_column(archive_sequence_type(), primary_key=True)
    document_json: Mapped[str] = mapped_column(Text)
    source_json: Mapped[str] = mapped_column(Text)
    source_sha256: Mapped[str] = mapped_column(String(64))
    binding_payload_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    payload_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    metadata_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    progress_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        UniqueConstraint(
            "collection_id",
            "binding_payload_sha256",
            name="uq_provenance_volume_publication_binding_payload",
        ),
        CheckConstraint(
            "length(document_json) > 0 AND length(source_json) > 0",
            name="ck_provenance_volume_publication_source",
        ),
    )


class CollectionUploadProvenanceAuthorityPublicationRecord(Base):
    __tablename__ = "collection_upload_provenance_authority_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    role: Mapped[str] = mapped_column(String, primary_key=True)
    document_json: Mapped[str] = mapped_column(Text)
    source_json: Mapped[str] = mapped_column(Text)
    source_sha256: Mapped[str] = mapped_column(String(64))
    receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    progress_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        CheckConstraint("role IN ('terminal','root')", name="ck_provenance_authority_role"),
        CheckConstraint(
            "length(document_json) > 0 AND length(source_json) > 0",
            name="ck_provenance_authority_source",
        ),
    )


class CollectionUploadProvenancePackPublicationRecord(Base):
    """A bounded original pack plan and its actual physical receiving proof."""

    __tablename__ = "collection_upload_provenance_pack_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    pack_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_json: Mapped[str] = mapped_column(Text)
    source_sha256: Mapped[str] = mapped_column(String(64))
    receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        CheckConstraint("length(source_json) > 0", name="ck_provenance_pack_publication_source"),
        Index(
            "ix_provenance_pack_pending",
            "collection_id",
            "pack_id",
            sqlite_where=receipt_json.is_(None),
            postgresql_where=receipt_json.is_(None),
        ),
    )


class CollectionUploadProvenancePackedObjectRecord(Base):
    """Exact point locators received with one original physical container plan."""

    __tablename__ = "collection_upload_provenance_packed_objects"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    object_id: Mapped[str] = mapped_column(String, primary_key=True)
    pack_id: Mapped[str] = mapped_column(String(64))
    relative_path: Mapped[str] = mapped_column(String)
    plaintext_offset: Mapped[int] = mapped_column(Integer)
    plaintext_bytes: Mapped[int] = mapped_column(Integer)
    plaintext_sha256: Mapped[str] = mapped_column(String(64))

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id", "pack_id"],
            [
                "collection_upload_provenance_pack_publications.collection_id",
                "collection_upload_provenance_pack_publications.pack_id",
            ],
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "collection_id", "relative_path", name="uq_provenance_packed_logical_path"
        ),
        CheckConstraint(
            "plaintext_offset >= 0 AND plaintext_bytes > 0 "
            "AND (plaintext_offset + plaintext_bytes) <= 8388608",
            name="ck_provenance_packed_logical_extent",
        ),
    )


class CollectionUploadProvenancePackDirectoryRecord(Base):
    """Frozen physical pack set and once-only received directory cursor."""

    __tablename__ = "collection_upload_provenance_pack_directories"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    source_json: Mapped[str] = mapped_column(Text)
    source_sha256: Mapped[str] = mapped_column(String(64))
    next_sequence: Mapped[int] = mapped_column(archive_sequence_type())
    after_pack_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    hash_state: Mapped[str] = mapped_column(Text)
    last_progress_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    completion_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"], ["collection_uploads.collection_id"], ondelete="CASCADE"
        ),
        CheckConstraint("length(source_json) > 0", name="ck_provenance_pack_directory_source"),
    )


class CollectionUploadProvenancePackIndexPublicationRecord(Base):
    """One bounded original directory page with physical and cursor receipts."""

    __tablename__ = "collection_upload_provenance_pack_index_publications"

    collection_id: Mapped[int] = mapped_column(COLLECTION_ID_TYPE, primary_key=True)
    sequence: Mapped[int] = mapped_column(archive_sequence_type(), primary_key=True)
    document_json: Mapped[str] = mapped_column(Text)
    source_json: Mapped[str] = mapped_column(Text)
    source_sha256: Mapped[str] = mapped_column(String(64))
    receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    progress_receipt_json: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        ForeignKeyConstraint(
            ["collection_id"],
            ["collection_upload_provenance_pack_directories.collection_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "length(document_json) > 0 AND length(source_json) > 0",
            name="ck_provenance_pack_index_source",
        ),
    )
