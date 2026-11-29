"""Canonical direct collection-upload request documents."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)
from riverhog_archive_contracts import MEMBER_HISTORY_IMPORTS_SCHEMA
from riverhog_canonical_json import format_scalar
from riverhog_provenance_contracts import ProvenanceJournalId

from riverhog_protocol.artifact_identity import ArtifactId, ArtifactMemberIdentityDocument
from riverhog_protocol.collection_workflows import (
    canonical_json_bytes,
    canonical_json_sha256,
)
from riverhog_protocol.exact_scalar import NonnegativeDecimal, Sequence256Hex
from riverhog_protocol.paths import CollectionId, validate_collection_id
from riverhog_protocol.provenance_transport import (
    ArchiveRecordSetReferenceDocument,
    CollectionArtifactProvenanceBindingDocument,
    JournalAnchorDocument,
)
from riverhog_protocol.raw_ingress import (
    RAW_SOURCE_DIGEST_BATCH_MAX,
    RawSourceDigestSummary,
)
from riverhog_protocol.transport import (
    COLLECTION_UPLOAD_ARTIFACT_BATCH_MAX,
    COLLECTION_UPLOAD_UNIT_SOURCE_MAX,
    COLLECTION_UPLOAD_WORK_BATCH_MAX,
)

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
CollectionUploadVolumeId = Annotated[
    str,
    StringConstraints(pattern=r"^(?:pack|segment)-[0-9a-f]{64}$"),
]
CollectionUploadUnitNumber = NonnegativeDecimal
CollectionUploadCustodyMode = Literal["producer-retained", "custody-transfer"]
CollectionUploadVolumeKind = Literal["pack", "segment"]
CollectionUploadUnitState = Literal["pending", "committed"]
CollectionUploadProvenanceJournalState = Literal["accepting", "validating", "sealed", "failed"]


class CollectionUploadDocument(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class CollectionUploadRawPartsIn(CollectionUploadDocument):
    part_plaintext_bytes: NonnegativeDecimal = Field(ge=65536)
    part_count: NonnegativeDecimal = Field(ge=1)
    ordered_sha256: Sha256


class CollectionUploadRawDigestBatchDocument(CollectionUploadDocument):
    """One append-only bounded slice of a registered raw source digest sequence."""

    artifact_id: ArtifactId
    first_part: NonnegativeDecimal
    sha256s: list[Sha256] = Field(
        min_length=1,
        max_length=RAW_SOURCE_DIGEST_BATCH_MAX,
        json_schema_extra={
            "x-riverhog-extent": {
                "policy": "segmented_no_total_max",
                "reason": "bounded-raw-digest-append",
                "progression": "first_part",
            }
        },
    )


class CollectionUploadRawDigestProgressDocument(CollectionUploadDocument):
    artifact_id: ArtifactId
    accepted_parts: NonnegativeDecimal
    expected_parts: NonnegativeDecimal = Field(ge=1)
    complete: bool

    @model_validator(mode="after")
    def validate_completion(self) -> Self:
        if self.accepted_parts > self.expected_parts:
            raise ValueError("accepted raw digests exceed the registered part count")
        if self.complete != (self.accepted_parts == self.expected_parts):
            raise ValueError("raw digest completion differs from its exact counts")
        return self


class CollectionUploadProvenanceJournalCreateDocument(CollectionUploadDocument):
    bytes: NonnegativeDecimal = Field(ge=1)
    sha256: Sha256
    selection_role: Literal["completion", "history-dependency"] | None = None


class CollectionUploadProvenanceJournalStatusDocument(CollectionUploadDocument):
    journal_id: ProvenanceJournalId
    state: CollectionUploadProvenanceJournalState
    bytes: NonnegativeDecimal = Field(ge=1)
    sha256: Sha256
    accepted_bytes: NonnegativeDecimal
    failure: str | None = None
    anchor: JournalAnchorDocument | None = None

    @model_validator(mode="after")
    def validate_progress(self) -> Self:
        if self.accepted_bytes > self.bytes:
            raise ValueError("accepted provenance bytes exceed the declared authority")
        if self.state in {"validating", "sealed"} and self.accepted_bytes != self.bytes:
            raise ValueError("closed provenance content is incomplete")
        if self.state == "sealed":
            if self.anchor is None or self.failure is not None:
                raise ValueError("sealed provenance journal requires its exact anchor")
            if self.anchor.journal_id != self.journal_id:
                raise ValueError("sealed provenance journal anchor has another journal ID")
        elif self.anchor is not None:
            raise ValueError("unsealed provenance journal cannot expose an anchor")
        if (self.state == "failed") != (self.failure is not None):
            raise ValueError("provenance journal failure differs from its state")
        return self


class CollectionUploadRegistrationConstraintsDocument(CollectionUploadDocument):
    """Producer constraints issued by Riverhog for one upload session."""

    pack_member_bytes: NonnegativeDecimal = Field(ge=1)
    raw_part_plaintext_bytes: NonnegativeDecimal = Field(ge=65536, multiple_of=65536)


class CollectionUploadUnitSourceDocument(CollectionUploadDocument):
    """One exact source range supplied in a server-planned upload unit."""

    artifact_id: ArtifactId
    offset: NonnegativeDecimal
    bytes: NonnegativeDecimal
    artifact_sha256: Sha256


class CollectionUploadUnitDocument(CollectionUploadDocument):
    """Protocol-owned identity of one server-planned plaintext upload unit."""

    unit: CollectionUploadUnitNumber
    payload_bytes: NonnegativeDecimal
    plaintext_bytes: NonnegativeDecimal
    sources: list[CollectionUploadUnitSourceDocument] = Field(
        max_length=COLLECTION_UPLOAD_UNIT_SOURCE_MAX,
        json_schema_extra={
            "x-riverhog-extent": {
                "policy": "segmented_no_total_max",
                "reason": "bounded-upload-unit-source-map",
                "progression": "collection-volume-sequence",
            }
        },
    )

    @model_validator(mode="after")
    def validate_sources(self) -> Self:
        if sum(source.bytes for source in self.sources) != self.payload_bytes:
            raise ValueError("upload unit source bytes differ from its payload bytes")
        identities = [(source.artifact_id, source.offset) for source in self.sources]
        if len(identities) != len(set(identities)):
            raise ValueError("upload unit source ranges must be unique")
        return self


class CollectionUploadVolumeSummaryDocument(CollectionUploadDocument):
    """Protocol-owned identity of one immutable collection archive volume."""

    volume_id: CollectionUploadVolumeId
    sequence: Sequence256Hex
    kind: CollectionUploadVolumeKind

    @model_validator(mode="after")
    def validate_volume_identity(self) -> Self:
        expected_prefix = "pack" if self.kind == "pack" else "segment"
        if self.sequence >= 1 << 256:
            raise ValueError("upload volume sequence exceeds its v1 representation")
        if self.volume_id != f"{expected_prefix}-{self.sequence:064x}":
            raise ValueError("upload volume ID differs from its kind and sequence")
        return self


class CollectionUploadUnitWorkDocument(CollectionUploadUnitDocument):
    """One exact unit and its durable upload checkpoint state."""

    state: CollectionUploadUnitState


class CollectionUploadUnitAssignmentDocument(CollectionUploadDocument):
    """One bounded, immutable unit offered by an exact upload session."""

    volume: CollectionUploadVolumeSummaryDocument
    plan_sha256: Sha256
    unit: CollectionUploadUnitWorkDocument


class CollectionUploadWorkBatchDocument(CollectionUploadDocument):
    """A bounded acquisition step over currently actionable upload units."""

    collection_id: CollectionId
    planning_complete: bool
    complete: bool
    committed_payload_bytes: NonnegativeDecimal
    work: list[CollectionUploadUnitAssignmentDocument] = Field(
        max_length=COLLECTION_UPLOAD_WORK_BATCH_MAX,
        json_schema_extra={
            "x-riverhog-extent": {
                "policy": "segmented_no_total_max",
                "reason": "bounded-actionable-work-acquisition",
                "progression": "repeated-acquisition-until-complete",
            }
        },
    )

    @field_validator("collection_id")
    @classmethod
    def canonical_collection_id(cls, value: int) -> int:
        return validate_collection_id(value)

    @model_validator(mode="after")
    def validate_completion(self) -> Self:
        if self.complete != (self.planning_complete and not self.work):
            raise ValueError("upload work completion differs from planning and actionable work")
        identities = [(item.volume.volume_id, item.unit.unit) for item in self.work]
        if len(identities) != len(set(identities)):
            raise ValueError("upload work assignments must be unique")
        return self


class CollectionUploadArtifactIn(ArtifactMemberIdentityDocument):
    raw_parts: CollectionUploadRawPartsIn | None = None


class CollectionUploadArtifactBatchDocument(CollectionUploadDocument):
    artifacts: list[CollectionUploadArtifactIn] = Field(
        min_length=1,
        max_length=COLLECTION_UPLOAD_ARTIFACT_BATCH_MAX,
        json_schema_extra={
            "x-riverhog-extent": {
                "policy": "segmented_no_total_max",
                "reason": "bounded-upload-registration",
                "progression": "repeated-artifact-registration",
            }
        },
    )

    @model_validator(mode="after")
    def validate_unique_artifact_ids(self) -> Self:
        artifact_ids = [item.artifact_id for item in self.artifacts]
        if len(artifact_ids) != len(set(artifact_ids)):
            raise ValueError("collection upload artifact IDs must be unique")
        return self


class CollectionUploadCustodyObjectDocument(CollectionUploadDocument):
    volume_id: CollectionUploadVolumeId
    sealed_receipt_sha256: Sha256


class CollectionUploadProvenanceCustodyObjectDocument(CollectionUploadDocument):
    object_id: str
    relative_path: str
    plaintext_bytes: NonnegativeDecimal = Field(ge=1)
    plaintext_sha256: Sha256
    sealed_receipt_sha256: Sha256


class CollectionUploadArtifactCustodyReceiptDocument(CollectionUploadDocument):
    """Durable custody of one exact destination and Native history selection."""

    format: Literal["riverhog-artifact-custody-receipt/v2"] = "riverhog-artifact-custody-receipt/v2"
    collection_id: CollectionId
    archive_generation: Sha256
    artifact_id: ArtifactId
    bytes: NonnegativeDecimal
    sha256: Sha256
    primary: CollectionArtifactProvenanceBindingDocument
    completion_requirement_sha256: Sha256 | None
    early_inputs: ArchiveRecordSetReferenceDocument | None
    selection_policy: Literal["riverhog-early-custody-selection/v1"]
    selection_sha256: Sha256
    archive_object_count: NonnegativeDecimal = Field(ge=1)
    archive_object_set_sha256: Sha256
    receipt_sha256: Sha256

    @field_validator("collection_id")
    @classmethod
    def canonical_collection_id(cls, value: int) -> int:
        return validate_collection_id(value)

    @field_validator("early_inputs")
    @classmethod
    def exact_input_schema(
        cls, value: ArchiveRecordSetReferenceDocument | None
    ) -> ArchiveRecordSetReferenceDocument | None:
        if value is not None and value.schema_id != MEMBER_HISTORY_IMPORTS_SCHEMA:
            raise ValueError("custody inputs require the member-history import schema")
        return value

    @staticmethod
    def _selection_digest(payload: Mapping[str, object]) -> str:
        selected = {
            name: payload[name]
            for name in (
                "collection_id",
                "archive_generation",
                "artifact_id",
                "bytes",
                "sha256",
                "primary",
                "completion_requirement_sha256",
                "early_inputs",
                "selection_policy",
            )
        }
        return hashlib.sha256(
            b"riverhog-custody-selection/v1\0" + canonical_json_bytes(selected)
        ).hexdigest()

    @model_validator(mode="after")
    def validate_receipt(self) -> Self:
        if self.primary.artifact_id != self.artifact_id:
            raise ValueError("custody primary names another artifact")
        payload = self.model_dump(mode="json", exclude={"receipt_sha256"})
        if self._selection_digest(payload) != self.selection_sha256:
            raise ValueError("artifact custody selection differs from its declaration")
        if canonical_json_sha256(payload) != self.receipt_sha256:
            raise ValueError("artifact custody receipt identity differs from its payload")
        return self

    @classmethod
    def seal(
        cls,
        *,
        collection_id: int,
        archive_generation: str,
        artifact_id: ArtifactId,
        bytes: int,
        sha256: str,
        primary: CollectionArtifactProvenanceBindingDocument,
        completion_requirement_sha256: str | None,
        early_inputs: ArchiveRecordSetReferenceDocument | None,
        archive_objects: Iterable[CollectionUploadCustodyObjectDocument],
    ) -> CollectionUploadArtifactCustodyReceiptDocument:
        digest = hashlib.sha256()
        count = 0
        previous: str | None = None
        for item in archive_objects:
            if previous is not None and item.volume_id <= previous:
                raise ValueError("custody receipt archive objects must be unique and ordered")
            encoded = canonical_json_bytes(item.model_dump(mode="json"))
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)
            previous = item.volume_id
            count += 1
        if count < 1:
            raise ValueError("custody receipt requires at least one archive object")
        payload = {
            "format": "riverhog-artifact-custody-receipt/v2",
            "collection_id": format_scalar("sequence63", validate_collection_id(collection_id)),
            "archive_generation": archive_generation,
            "artifact_id": str(artifact_id),
            "bytes": format_scalar("nonnegative", bytes),
            "sha256": sha256,
            "primary": primary.model_dump(mode="json"),
            "completion_requirement_sha256": completion_requirement_sha256,
            "early_inputs": None if early_inputs is None else early_inputs.model_dump(mode="json"),
            "selection_policy": "riverhog-early-custody-selection/v1",
            "archive_object_count": format_scalar("nonnegative", count),
            "archive_object_set_sha256": digest.hexdigest(),
        }
        payload["selection_sha256"] = cls._selection_digest(payload)
        return cls.model_validate({**payload, "receipt_sha256": canonical_json_sha256(payload)})


def validate_collection_upload_artifact_custody_receipt(
    collection_id: int,
    artifact: ArtifactMemberIdentityDocument,
    receipt: CollectionUploadArtifactCustodyReceiptDocument,
) -> CollectionUploadArtifactCustodyReceiptDocument:
    """Bind one safe-release receipt to its exact session artifact."""

    expected_collection_id = validate_collection_id(collection_id)
    if (
        receipt.collection_id != expected_collection_id
        or receipt.artifact_id != artifact.artifact_id
        or receipt.bytes != artifact.bytes
        or receipt.sha256 != artifact.sha256
    ):
        raise ValueError("artifact custody receipt differs from its upload member identity")
    return receipt


def validate_collection_upload_batch_against_registration_constraints(
    batch: CollectionUploadArtifactBatchDocument,
    constraints: CollectionUploadRegistrationConstraintsDocument,
) -> CollectionUploadArtifactBatchDocument:
    """Validate registration identities against server-issued constraints."""

    for item in batch.artifacts:
        collection_upload_raw_digest_summary(item, constraints)
    return batch


def collection_upload_raw_digest_summary(
    item: CollectionUploadArtifactIn,
    constraints: CollectionUploadRegistrationConstraintsDocument,
) -> RawSourceDigestSummary | None:
    """Return the bounded raw digest authority required for one large member."""

    raw = item.raw_parts
    if item.bytes < constraints.pack_member_bytes:
        if raw is not None:
            raise ValueError(
                f"raw part digests are only valid for large member: {item.artifact_id}"
            )
        return None
    if raw is None:
        raise ValueError(f"raw part digests are required for large member: {item.artifact_id}")
    if raw.part_plaintext_bytes != constraints.raw_part_plaintext_bytes:
        raise ValueError(f"raw part digest policy does not match the session: {item.artifact_id}")
    return RawSourceDigestSummary(
        artifact_id=item.artifact_id,
        bytes=item.bytes,
        sha256=item.sha256,
        part_plaintext_bytes=raw.part_plaintext_bytes,
        part_count=raw.part_count,
        ordered_part_sha256=raw.ordered_sha256,
    )


__all__ = [
    "CollectionUploadArtifactBatchDocument",
    "CollectionUploadArtifactIn",
    "CollectionUploadArtifactCustodyReceiptDocument",
    "CollectionUploadCustodyMode",
    "CollectionUploadCustodyObjectDocument",
    "CollectionUploadProvenanceCustodyObjectDocument",
    "CollectionUploadRegistrationConstraintsDocument",
    "CollectionUploadRawDigestBatchDocument",
    "CollectionUploadRawDigestProgressDocument",
    "CollectionUploadRawPartsIn",
    "CollectionUploadProvenanceJournalCreateDocument",
    "CollectionUploadProvenanceJournalState",
    "CollectionUploadProvenanceJournalStatusDocument",
    "CollectionUploadUnitDocument",
    "CollectionUploadUnitAssignmentDocument",
    "CollectionUploadUnitNumber",
    "CollectionUploadUnitSourceDocument",
    "CollectionUploadUnitState",
    "CollectionUploadUnitWorkDocument",
    "CollectionUploadWorkBatchDocument",
    "CollectionUploadVolumeId",
    "CollectionUploadVolumeKind",
    "CollectionUploadVolumeSummaryDocument",
    "collection_upload_raw_digest_summary",
    "validate_collection_upload_artifact_custody_receipt",
    "validate_collection_upload_batch_against_registration_constraints",
]
