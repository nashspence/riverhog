"""Exact current controls for application-owned prepared-primary state."""

from __future__ import annotations

from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    StringConstraints,
    field_validator,
    model_validator,
)
from riverhog_canonical_json import canonical_json_bytes
from riverhog_protocol import (
    ArtifactId,
    ArtifactMemberIdentityDocument,
    CollectionArtifactProvenanceBindingDocument,
    CollectionUploadArtifactCustodyReceiptDocument,
    validate_collection_upload_artifact_custody_receipt,
)
from riverhog_protocol.exact_scalar import NonnegativeDecimal
from riverhog_protocol.paths import CollectionId
from riverhog_provenance_contracts import ProvenanceId

from riverhog_client._prepared_primary_types import PrimaryByteFile, primary_file_name

Sha256 = Annotated[str, StringConstraints(strict=True, pattern=r"^[0-9a-f]{64}$")]
Identifier = Annotated[str, StringConstraints(strict=True, min_length=1)]


class PrimaryControl(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    format: Literal["riverhog-prepared-primary/v1"] = "riverhog-prepared-primary/v1"


class ByteCommitment(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    bytes: NonnegativeDecimal
    sha256: Sha256


class ByteFile(ByteCommitment):
    name: str

    @field_validator("name")
    @classmethod
    def exact_name(cls, value: str) -> str:
        return primary_file_name(value)

    def byte_file(self) -> PrimaryByteFile:
        return PrimaryByteFile(self.name, self.bytes, self.sha256)

    def commitment(self) -> ByteCommitment:
        return ByteCommitment.model_validate({"bytes": str(self.bytes), "sha256": self.sha256})


class PrimaryScope(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    service: Identifier
    account: Identifier


class PrimaryAllocation(PrimaryControl):
    kind: Literal["allocation"] = "allocation"
    allocation_id: Identifier
    scope: PrimaryScope
    control_record_bytes: NonnegativeDecimal


class PrimaryCreating(PrimaryControl):
    kind: Literal["creating"] = "creating"
    allocation_sha256: Sha256
    request: ByteFile


class PrimarySession(PrimaryControl):
    kind: Literal["session"] = "session"
    allocation_sha256: Sha256
    create_request: ByteCommitment
    collection_id: CollectionId
    archive_generation: Sha256
    delivery_context_id: ProvenanceId
    server_construction_identity_sha256: Sha256
    attribution_construction_identity_sha256: Sha256
    completion_requirement_sha256: Sha256 | None


class PrimaryObservation(PrimaryControl):
    kind: Literal["observation"] = "observation"
    artifact_id: ProvenanceId
    occurrence_id: ProvenanceId
    state_id: ProvenanceId
    capture_id: ProvenanceId
    observation_id: ProvenanceId
    observer_agent_id: ProvenanceId
    catalog_sha256: Sha256
    graph: ByteFile


class _PreparedPrimaryManifest(PrimaryControl):
    kind: Literal["prepared"] = "prepared"
    session_sha256: Sha256
    member: ArtifactMemberIdentityDocument
    request: ByteFile
    observation: ByteFile
    graph: ByteFile
    journal: ByteFile
    decision: ByteFile
    primary: CollectionArtifactProvenanceBindingDocument
    completion_requirement_sha256: Sha256 | None

    @model_validator(mode="after")
    def exact_primary(self) -> Self:
        if (
            self.primary.artifact_id != self.member.artifact_id
            or self.primary.journal.prefix_bytes != self.journal.bytes
            or self.primary.journal.prefix_sha256 != self.journal.sha256
        ):
            raise ValueError("prepared-primary binding differs from its member or journal")
        if len({file.name for file in self.byte_files}) != len(self.byte_files):
            raise ValueError("prepared-primary byte files must be distinct")
        return self

    @property
    def byte_files(self) -> tuple[ByteFile, ...]:
        return self.request, self.observation, self.graph, self.journal, self.decision


class PreparedPrimary(_PreparedPrimaryManifest):
    """Original manifest sealed before its atomic publication; never sealed on read."""

    manifest_sha256: Sha256

    @model_validator(mode="after")
    def exact_manifest(self) -> Self:
        import hashlib

        payload = self.model_dump(mode="json", exclude={"manifest_sha256"})
        if hashlib.sha256(canonical_json_bytes(payload)).hexdigest() != self.manifest_sha256:
            raise ValueError("prepared-primary original manifest integrity differs")
        return self

    @classmethod
    def seal(cls, **value: Any) -> Self:
        import hashlib

        manifest = _PreparedPrimaryManifest.model_validate(value)
        payload = manifest.model_dump(mode="json")
        return cls.model_validate(
            {
                **payload,
                "manifest_sha256": hashlib.sha256(canonical_json_bytes(payload)).hexdigest(),
            }
        )


class PrimaryDecisionAccepted(PrimaryControl):
    kind: Literal["decision-accepted"] = "decision-accepted"
    prepared_sha256: Sha256
    decision: ByteCommitment
    response: ByteCommitment

    @model_validator(mode="after")
    def exact_response(self) -> Self:
        if self.response != self.decision:
            raise ValueError("materialization acknowledgement differs from its exact decision")
        return self


class PrimaryCustody(PrimaryControl):
    """Durable receipt proof bound to the separately retained original manifest."""

    kind: Literal["custody"] = "custody"
    collection_id: CollectionId
    prepared_sha256: Sha256
    receipt_sha256: Sha256
    proof_sha256: Sha256

    @model_validator(mode="after")
    def exact_proof(self) -> Self:
        import hashlib

        payload = self.model_dump(mode="json", exclude={"proof_sha256"})
        if hashlib.sha256(canonical_json_bytes(payload)).hexdigest() != self.proof_sha256:
            raise ValueError("prepared-primary custody proof identity differs")
        return self

    @classmethod
    def from_receipt(
        cls,
        collection_id: int,
        prepared: PreparedPrimary,
        receipt: CollectionUploadArtifactCustodyReceiptDocument,
        *,
        archive_generation: str,
    ) -> Self:
        """Validate the whole authenticated receipt before retaining its commitment."""
        import hashlib

        prepared = PreparedPrimary.model_validate_json(primary_control_bytes(prepared))
        receipt = CollectionUploadArtifactCustodyReceiptDocument.model_validate_json(
            primary_control_bytes(receipt)
        )
        validate_collection_upload_artifact_custody_receipt(collection_id, prepared.member, receipt)
        if (
            receipt.archive_generation != archive_generation
            or receipt.primary != prepared.primary
            or receipt.completion_requirement_sha256 != prepared.completion_requirement_sha256
        ):
            raise ValueError("custody differs from the retained primary construction")
        payload = {
            "format": "riverhog-prepared-primary/v1",
            "kind": "custody",
            "collection_id": str(collection_id),
            "prepared_sha256": hashlib.sha256(primary_control_bytes(prepared)).hexdigest(),
            "receipt_sha256": receipt.receipt_sha256,
        }
        return cls.model_validate(
            {
                **payload,
                "proof_sha256": hashlib.sha256(canonical_json_bytes(payload)).hexdigest(),
            }
        )


class PrimaryInventory(BaseModel):
    """Canonical newline rows committed by an ordered, length-framed hash chain."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    format: Literal["riverhog-prepared-inventory-chain/v1"] = "riverhog-prepared-inventory-chain/v1"
    name: Literal["inventory"] = "inventory"
    bytes: NonnegativeDecimal
    chain_sha256: Sha256


class PrimaryInventoryEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    member: ArtifactMemberIdentityDocument
    prepared_sha256: Sha256


class PrimaryInventoryCursor(PrimaryControl):
    session_sha256: Sha256
    inventory: PrimaryInventory
    members: NonnegativeDecimal
    after_member: NonnegativeDecimal
    after_offset: NonnegativeDecimal
    last_member: ArtifactId | None
    manifest_chain_sha256: Sha256

    @model_validator(mode="after")
    def within_inventory(self) -> Self:
        if self.after_member > self.members or self.after_offset > self.inventory.bytes:
            raise ValueError("primary closing cursor exceeds its exact inventory")
        if (self.last_member is None) != (self.after_member == 0):
            raise ValueError("primary closing member cursor has no exact last identity")
        return self


class PrimaryClosing(PrimaryInventoryCursor):
    kind: Literal["closing"] = "closing"


class PrimaryCustodyClosing(PrimaryInventoryCursor):
    kind: Literal["custody-closing"] = "custody-closing"


class PrimaryCustodySettled(PrimaryControl):
    kind: Literal["custody-settled"] = "custody-settled"
    session_sha256: Sha256
    inventory: PrimaryInventory
    members: NonnegativeDecimal
    manifest_chain_sha256: Sha256


class PrimaryFinishReady(PrimaryControl):
    kind: Literal["finish-ready"] = "finish-ready"
    session_sha256: Sha256
    inventory: PrimaryInventory
    members: NonnegativeDecimal
    manifest_chain_sha256: Sha256


def primary_control_bytes(document: BaseModel) -> bytes:
    return canonical_json_bytes(document.model_dump(mode="json"))


class PrimaryUsage(PrimaryControl):
    kind: Literal["usage"] = "usage"
    sequence: NonnegativeDecimal = 0
    pending_bytes: NonnegativeDecimal = 0
    inventory_bytes: NonnegativeDecimal = 0
    inventory_reserved_bytes: NonnegativeDecimal = 0
    inventory_selected: bool = False
    control_bytes: NonnegativeDecimal = 0
    members: NonnegativeDecimal = 0


class PrimaryTransition(PrimaryControl):
    kind: Literal["transition"] = "transition"
    operation: Literal["prepare", "reclaim"]
    member: ArtifactMemberIdentityDocument
    before: PrimaryUsage
    after: PrimaryUsage

    @model_validator(mode="after")
    def advances_once(self) -> Self:
        if self.after.sequence != self.before.sequence + 1:
            raise ValueError("prepared-primary transition must advance once")
        return self


class PrimaryReclaimed(PrimaryControl):
    kind: Literal["reclaimed"] = "reclaimed"
    prepared_sha256: Sha256


class PrimaryClosingIntent(PrimaryControl):
    kind: Literal["closing-intent"] = "closing-intent"
    session_sha256: Sha256
    members: NonnegativeDecimal
    inventory: PrimaryInventory | None = None
    before: PrimaryUsage | None = None
    after: PrimaryUsage | None = None

    @model_validator(mode="after")
    def exact_accounting(self) -> Self:
        if self.inventory is None:
            if self.before is not None or self.after is not None:
                raise ValueError("unselected inventory cannot change admission")
        elif self.before is None or self.after is None:
            raise ValueError("selected inventory requires complete admission accounting")
        elif (
            self.before.members != self.members
            or self.after.members != self.members
            or self.after.sequence != self.before.sequence + 1
            or self.before.inventory_bytes != 0
            or self.before.inventory_selected
            or not self.after.inventory_selected
            or self.after.inventory_bytes != self.inventory.bytes
            or self.after.inventory_reserved_bytes != 0
            or self.after.inventory_bytes > self.before.inventory_reserved_bytes
            or self.before.pending_bytes != self.after.pending_bytes
            or self.before.control_bytes != self.after.control_bytes
        ):
            raise ValueError("inventory admission changed the prepared allocation")
        return self
