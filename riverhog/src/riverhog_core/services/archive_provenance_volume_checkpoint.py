"""Original corpus volume staging and independent physical receipt receiving."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any, Literal

from riverhog_archive_contracts import (
    PROVENANCE_BINDING_PAGE_MEMBERS_MAX,
    PROVENANCE_BINDINGS_FORMAT,
    PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX,
    PROVENANCE_SEQUENCE_DOMAIN,
    ProvenanceVolumeDocument,
    parse_archive_sequence,
    update_provenance_commitment,
    validate_member_history_binding_page,
)
from riverhog_canonical_json import canonical_json_bytes
from riverhog_protocol.errors import Conflict, NotFound
from riverhog_storage_adapter_protocol import ImmutableObjectReceipt as AdapterReceipt
from riverhog_storage_adapter_protocol import PutObjectOperation
from sqlalchemy import select
from sqlalchemy.orm import Session

from riverhog_core import provenance_volume_source as volumes
from riverhog_core.archive_provenance import ArchiveProvenancePublication
from riverhog_core.archive_write_grants import ArchiveWriteGrants
from riverhog_core.catalog_models import CollectionUploadMemberHistoryRecord as History
from riverhog_core.catalog_models import (
    CollectionUploadProvenanceArchiveVolumeRecord as FinalVolume,
)
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenanceVolumePublicationRecord as Volume,
)
from riverhog_core.checkpoint_sha256 import CheckpointSHA256
from riverhog_core.collection_construction import upload_construction
from riverhog_core.domain.archive import (
    SealedPackedProvenanceObject,
    SealedProvenanceObject,
    sealed_provenance_object_from_mapping,
)
from riverhog_core.immutable_archive_identity import require_immutable_archive_receipt
from riverhog_core.ports.archive_objects import ImmutableObjectReceipt
from riverhog_core.services.archive_provenance_journal_checkpoint import (
    ArchiveProvenanceJournalSource,
    ProvenanceJournalRange,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission, Guard, _writer
from riverhog_core.services.immutable_archive_preparation import (
    ImmutableArchivePreparation,
    PreparedImmutableArchiveObject,
)

if TYPE_CHECKING:
    from .archive_provenance_pack_checkpoint import ArchiveProvenancePackSource


Role = Literal["bindings", "metadata"]


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _upload(session: Session, collection_id: int) -> Upload:
    upload = session.scalar(
        select(Upload)
        .where(Upload.collection_id == collection_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if upload is None:
        raise NotFound("provenance volume receiving parent is unavailable")
    return upload


def _claim(upload: Upload, sequence: int) -> None:
    if (
        upload.state != "finalizing"
        or upload.archive_phase != "finalizing"
        or not upload.provenance_closure_validated
        or upload.archive_tree_sha256 is None
        or upload.provenance_archive_next_sequence != sequence
        or upload.provenance_archive_terminal_receipt_json is not None
    ):
        raise Conflict("provenance volume finalizer claim is not current")


def _bindings(
    session: Session, collection_id: int, after: str | None
) -> tuple[bytes, list[History]]:
    statement = select(History).where(History.collection_id == collection_id)
    if after is not None:
        statement = statement.where(History.artifact_id > after)
    rows = list(
        session.scalars(
            statement.order_by(History.artifact_id).limit(PROVENANCE_BINDING_PAGE_MEMBERS_MAX)
        )
    )
    bindings = [volumes.member_history_binding_row(row) for row in rows]
    if any(
        (row.artifact_id, row.history_sha256, row.history_bytes)
        != (binding.artifact_id, binding.history_sha256, binding.history_bytes)
        for row, binding in zip(rows, bindings, strict=True)
    ):
        raise Conflict("provenance volume original binding row changed")
    values = [binding.to_mapping() for binding in bindings]
    validate_member_history_binding_page(values, max_members=PROVENANCE_BINDING_PAGE_MEMBERS_MAX)
    return canonical_json_bytes({"format": PROVENANCE_BINDINGS_FORMAT, "bindings": values}), rows


def _context(upload: Upload) -> dict[str, Any]:
    return {
        "construction_sha256": _sha(upload_construction(upload)),
        "archive_incarnation_id": upload.archive_incarnation_id,
        "artifact_set_sha256": upload.archive_tree_sha256,
        "artifact_count": upload.artifact_count,
        "after_artifact_id": upload.provenance_archive_after_artifact_id,
        "next_artifact_order": upload.provenance_archive_next_artifact_order,
        "last_journal_id": upload.provenance_archive_last_journal_id,
        "current_journal_id": upload.provenance_archive_current_journal_id,
        "current_journal_offset": upload.provenance_archive_current_journal_offset,
        "hash_state": upload.provenance_archive_hash_state,
        "binding_tree_state": upload.provenance_archive_binding_tree_state,
        "journal_count": upload.provenance_archive_journal_count,
    }


@dataclass(frozen=True, slots=True)
class ArchiveProvenanceVolumeSource:
    """Each logical role retains its original proof; receipts grant no next-step authority."""

    collection_id: int
    sequence: int
    role: Role
    source_json: str = field(repr=False)
    document_json: str = field(repr=False)
    publication: ArchiveProvenancePublication = field(repr=False)
    forward_guard: Guard | None = field(default=None, repr=False, compare=False)

    @classmethod
    def stage_next(
        cls,
        session: Session,
        collection_id: int,
        *,
        grants: ArchiveWriteGrants,
        forward_guard: Guard | None = None,
    ) -> ArchiveProvenanceVolumeSource | None:
        _writer(session)
        if forward_guard is not None:
            forward_guard(session)
        upload = _upload(session, collection_id)
        sequence = upload.provenance_archive_next_sequence
        ArchiveWriteAdmission.require_no_unresolved_calls(session, collection_id)
        if upload.provenance_archive_terminal_receipt_json is not None:
            from .archive_provenance_authority_checkpoint import ArchiveProvenanceAuthoritySource

            ArchiveProvenanceAuthoritySource.load(
                session, collection_id, role="terminal"
            ).verify_progress(session)
            return None
        _claim(upload, sequence)
        assert upload.archive_tree_sha256 is not None
        try:
            volumes.provenance_commitment(upload)
        except (ValueError, RuntimeError) as exc:
            raise Conflict("provenance volume current commitment is invalid") from exc
        volumes.provenance_binding_checkpoint(
            state=upload.provenance_archive_binding_tree_state,
            count=upload.provenance_archive_next_artifact_order,
            after_artifact_id=upload.provenance_archive_after_artifact_id,
        )
        if not 0 <= upload.provenance_archive_journal_count <= sequence:
            raise Conflict("provenance volume journal count is invalid")
        control = ArchiveWriteAdmission._control(session, upload)
        ArchiveWriteAdmission._terminal_lock(session, control)
        if control.gate != "open":
            raise Conflict("provenance volume admission is closed")
        source = cls._stage_at(
            session, upload, sequence, _context(upload), forward_guard=forward_guard
        )
        if source is None:
            return None
        if source.source_json != _json(_context(upload)):
            raise Conflict("provenance volume original cursor changed")
        source.write_grants(grants)
        return source

    @classmethod
    def _stage_at(
        cls,
        session: Session,
        upload: Upload,
        sequence: int,
        context: dict[str, Any],
        *,
        forward_guard: Guard | None,
    ) -> ArchiveProvenanceVolumeSource | None:
        # A predicted source is immutable preparation, not cursor progress or
        # permission. Its physical owner checks the current initial cursor and
        # the complete bounded chain before dispatch.
        assert upload.archive_tree_sha256 is not None
        existing = session.get(Volume, (upload.collection_id, sequence), with_for_update=True)
        if existing is None:
            if context["next_artifact_order"] < upload.artifact_count:
                payload, rows = _bindings(
                    session, upload.collection_id, context["after_artifact_id"]
                )
                if not rows or len(rows) > (upload.artifact_count - context["next_artifact_order"]):
                    raise Conflict("provenance volume bindings do not cover the selected page")
                document = volumes.provenance_volume_document(
                    archive_generation=upload.archive_generation,
                    artifact_set_sha256=upload.archive_tree_sha256,
                    sequence=sequence,
                    payload=payload,
                    first_artifact_id=rows[0].artifact_id,
                    last_artifact_id=rows[-1].artifact_id,
                    binding_count=len(rows),
                )
            else:
                if context["next_artifact_order"] != upload.artifact_count:
                    raise Conflict("provenance volume binding cursor exceeds its construction")
                journal = volumes.provenance_publication_journal(
                    session,
                    collection_id=upload.collection_id,
                    current_journal_id=context["current_journal_id"],
                    last_journal_id=context["last_journal_id"],
                )
                if journal is None:
                    return None
                selected, payload = ProvenanceJournalRange.capture(
                    session,
                    upload.collection_id,
                    journal.journal_id,
                    offset=context["current_journal_offset"],
                    size=min(
                        PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX,
                        journal.bytes - context["current_journal_offset"],
                    ),
                )
                document = volumes.provenance_volume_document(
                    archive_generation=upload.archive_generation,
                    artifact_set_sha256=upload.archive_tree_sha256,
                    sequence=sequence,
                    payload=payload,
                    journal=journal,
                    journal_offset=selected.offset,
                )
            source_json = _json(context)
            session.add(
                Volume(
                    collection_id=upload.collection_id,
                    sequence=sequence,
                    document_json=document.to_json_bytes().decode(),
                    source_json=source_json,
                    source_sha256=_sha(source_json),
                    binding_payload_sha256=document.payload.sha256
                    if document.payload.kind == "bindings"
                    else None,
                )
            )
            session.flush()
        source = cls.load(
            session, upload.collection_id, sequence, role="metadata", forward_guard=forward_guard
        )
        if source.source_json != _json(context):
            raise Conflict("provenance volume original cursor changed")
        return source

    @classmethod
    def load(
        cls,
        session: Session,
        collection_id: int,
        sequence: int,
        *,
        role: Role,
        forward_guard: Guard | None = None,
    ) -> ArchiveProvenanceVolumeSource:
        source, _, _ = cls._load(
            session, collection_id, sequence, role=role, forward_guard=forward_guard
        )
        return source

    @classmethod
    def _load(
        cls,
        session: Session,
        collection_id: int,
        sequence: int,
        *,
        role: Role,
        forward_guard: Guard | None = None,
    ) -> tuple[ArchiveProvenanceVolumeSource, Upload, Volume]:
        upload = _upload(session, collection_id)
        row = session.get(
            Volume, (collection_id, sequence), with_for_update=True, populate_existing=True
        )
        if row is None:
            raise NotFound("provenance volume original source is unavailable")
        context: dict[str, Any] = json.loads(row.source_json)
        if (
            set(context) != set(_context(upload))
            or _json(context) != row.source_json
            or row.source_sha256 != _sha(row.source_json)
            or context["construction_sha256"] != _sha(upload_construction(upload))
            or context["artifact_set_sha256"] != upload.archive_tree_sha256
            or context["artifact_count"] != upload.artifact_count
            or context["archive_incarnation_id"] != upload.archive_incarnation_id
        ):
            raise Conflict("provenance volume original construction changed")
        try:
            document = ProvenanceVolumeDocument.from_json_bytes(row.document_json.encode())
        except ValueError as exc:
            raise Conflict("provenance volume original document changed") from exc
        if (
            document.sequence != sequence
            or document.archive_generation != upload.archive_generation
            or document.artifact_set_sha256 != upload.archive_tree_sha256
            or document.to_json_bytes().decode() != row.document_json
        ):
            raise Conflict("provenance volume original document changed")
        if document.payload.kind == "bindings":
            payload, rows = _bindings(session, collection_id, context["after_artifact_id"])
            if (
                not rows
                or document.first_artifact_id != rows[0].artifact_id
                or document.last_artifact_id != rows[-1].artifact_id
                or document.binding_count != len(rows)
                or row.binding_payload_sha256 != document.payload.sha256
                or context["next_artifact_order"] + len(rows) > context["artifact_count"]
            ):
                raise Conflict("provenance volume original bindings changed")
        else:
            if row.binding_payload_sha256 is not None:
                raise Conflict("provenance journal volume has a binding payload locator")
            assert document.journal_id is not None and document.journal_offset is not None
            selected, payload = ProvenanceJournalRange.capture(
                session,
                collection_id,
                document.journal_id,
                offset=document.journal_offset,
                size=document.payload.bytes,
            )
            if (
                selected.journal_bytes != document.journal_bytes
                or selected.journal_sha256 != document.journal_sha256
                or context["next_artifact_order"] != context["artifact_count"]
                or selected.offset != context["current_journal_offset"]
                or context["current_journal_id"] not in {None, document.journal_id}
            ):
                raise Conflict("provenance volume original journal range changed")
        try:
            payload_publication = ArchiveProvenancePublication.from_volume_payload(
                archive_storage_prefix=upload.archive_storage_prefix,
                document=document,
                payload=payload,
            )
        except ValueError as exc:
            raise Conflict("provenance volume original payload changed") from exc
        if role == "bindings":
            if document.payload.kind != "bindings":
                raise Conflict("journal volume payload retains its original journal owner")
            publication = payload_publication
        elif role == "metadata":
            publication = ArchiveProvenancePublication.from_volume_metadata(
                archive_storage_prefix=upload.archive_storage_prefix, document=document
            )
        else:
            raise Conflict("unsupported provenance volume physical source role")
        source = cls(
            collection_id,
            sequence,
            role,
            row.source_json,
            row.document_json,
            publication,
            forward_guard,
        )
        return source, upload, row

    @property
    def document(self) -> ProvenanceVolumeDocument:
        return ProvenanceVolumeDocument.from_json_bytes(self.document_json.encode())

    @property
    def reserved_source_bytes(self) -> int:
        document = self.document
        return (
            len(self.source_json.encode())
            + len(self.document_json.encode())
            + 64
            + len(str(self.collection_id).encode())
            + 64
            + (64 if document.payload.kind == "bindings" else 0)
        )

    def write_grants(self, grants: ArchiveWriteGrants) -> ArchiveWriteGrants:
        remaining = grants.metadata_preparation_bytes - self.reserved_source_bytes
        if remaining < 1:
            raise Conflict("provenance volume source exceeds its preparation grant")
        return replace(grants, metadata_preparation_bytes=remaining)

    def _source(self, session: Session) -> tuple[Upload, Volume]:
        current, upload, row = self._load(
            session, self.collection_id, self.sequence, role=self.role
        )
        if current != self:
            raise Conflict("provenance volume original source changed")
        return upload, row

    def _forward(self, session: Session) -> Volume:
        if self.forward_guard is not None:
            self.forward_guard(session)
        upload, row = self._source(session)
        _claim(upload, self.sequence)
        if self.source_json != _json(_context(upload)):
            raise Conflict("provenance volume original cursor changed")
        ArchiveWriteAdmission.require_no_unresolved_calls(session, self.collection_id)
        return row

    def guard_cohort_anchor(self, session: Session) -> None:
        """Require the actual starting cursor without rereading a payload per child."""
        if self.forward_guard is not None:
            self.forward_guard(session)
        upload = _upload(session, self.collection_id)
        _claim(upload, self.sequence)
        if self.source_json != _json(_context(upload)):
            raise Conflict("provenance volume original cursor changed")
        ArchiveWriteAdmission.require_no_unresolved_calls(session, self.collection_id)

    def pack_journal_cohort(
        self, session: Session, *, grants: ArchiveWriteGrants
    ) -> ArchiveProvenancePackSource | None:
        """Pack a fitting sealed journal prefix; keep each actual progress commit."""
        from riverhog_archive_contracts.provenance_packing import (
            PROVENANCE_PACK_BYTES_MAX,
            PROVENANCE_PACK_OBJECTS_MAX,
        )

        from .archive_provenance_pack_checkpoint import ArchiveProvenancePackSource

        if (
            self.role != "metadata"
            or self.document.payload.kind != "journal"
            or grants.metadata_preparation_bytes < 128 * 1024
        ):
            return None
        _writer(session)
        budget = grants.metadata_preparation_bytes // 8
        byte_limit = min(PROVENANCE_PACK_BYTES_MAX, budget)
        if self.document.payload.bytes + len(self.publication.plaintext) > byte_limit:
            # This is only a route to the existing standalone path. Do not
            # reread a large unreceived payload to discover that it cannot fit.
            received = session.scalar(
                select(Volume.payload_receipt_json).where(
                    Volume.collection_id == self.collection_id, Volume.sequence == self.sequence
                )
            )
            if received is None:
                return None
        self._forward(session)
        upload, _ = self._source(session)
        count_limit = min(PROVENANCE_PACK_OBJECTS_MAX, budget // 2048)
        sources: dict[str, ArchiveProvenanceJournalSource | ArchiveProvenanceVolumeSource] = {}
        plaintext_bytes = source_bytes = 0
        known_payloads: list[ArchiveProvenanceVolumeSource] = []
        volume: ArchiveProvenanceVolumeSource | None = self
        while volume is not None and len(sources) < count_limit:
            if volume.received(session) is not None:
                break
            document = volume.document
            assert document.journal_id is not None and document.journal_offset is not None
            journal = ArchiveProvenanceJournalSource.stage(
                session,
                self.collection_id,
                journal_id=document.journal_id,
                offset=document.journal_offset,
                size=document.payload.bytes,
                grants=grants,
                forward_guard=self.guard_cohort_anchor,
            )
            pending: list[ArchiveProvenanceJournalSource | ArchiveProvenanceVolumeSource] = []
            path = journal.publication.relative_path
            received_journal = journal.received(session)
            if received_journal is None:
                if path not in sources:
                    pending.append(journal)
                elif sources[path] != journal:
                    raise Conflict("provenance cohort journal original source changed")
            pending.append(volume)
            added_bytes = sum(len(source.publication.plaintext) for source in pending)
            added_source = (
                sum(source.reserved_source_bytes for source in pending) + document.payload.bytes
            )
            if (
                len(sources) + len(pending) > count_limit
                or plaintext_bytes + added_bytes > byte_limit
                or source_bytes + added_source > budget
            ):
                break
            sources.update((source.publication.relative_path, source) for source in pending)
            plaintext_bytes += added_bytes
            source_bytes += added_source
            if received_journal is not None:
                known_payloads.append(volume)
            context = volume._next_context(session)
            volume = self._stage_at(
                session,
                upload,
                volume.sequence + 1,
                context,
                forward_guard=self.forward_guard,
            )
        # One already-received payload needs only its existing metadata path.
        if len(sources) < 2:
            return None
        for original in known_payloads:
            original.receive_journal_payload(session)
        return ArchiveProvenancePackSource.capture(session, tuple(sources.values()), grants=grants)

    def guard_journal_payload(self, session: Session) -> None:
        row = self._forward(session)
        if self.document.payload.kind != "journal" or row.payload_receipt_json is not None:
            raise Conflict("provenance volume journal payload cannot start writes")

    def stage_journal_payload(
        self, session: Session, *, grants: ArchiveWriteGrants
    ) -> ArchiveProvenanceJournalSource:
        document = self.document
        if document.payload.kind != "journal":
            raise Conflict("binding payload has its own original physical receiver")
        assert document.journal_id is not None and document.journal_offset is not None
        return ArchiveProvenanceJournalSource.stage(
            session,
            self.collection_id,
            journal_id=document.journal_id,
            offset=document.journal_offset,
            size=document.payload.bytes,
            grants=self.write_grants(grants),
            forward_guard=self.guard_journal_payload,
        )

    def require_pair_payload(
        self, payload: ArchiveProvenanceJournalSource | ArchiveProvenanceVolumeSource
    ) -> None:
        """Bind only this volume's exact payload and metadata, without new authority."""
        if self.role != "metadata" or payload.collection_id != self.collection_id:
            raise Conflict("provenance volume pair has another logical owner")
        document = self.document
        if document.payload.kind == "journal":
            if not isinstance(payload, ArchiveProvenanceJournalSource):
                raise Conflict("provenance journal pair requires its original journal source")
        elif not (
            isinstance(payload, ArchiveProvenanceVolumeSource)
            and payload.role == "bindings"
            and payload.sequence == self.sequence
            and payload.source_json == self.source_json
            and payload.document_json == self.document_json
        ):
            raise Conflict("provenance binding pair requires its original volume source")
        try:
            expected = ArchiveProvenancePublication.from_volume_payload(
                archive_storage_prefix=self.publication.archive_storage_prefix,
                document=document,
                payload=payload.publication.plaintext,
            )
        except ValueError as exc:
            raise Conflict("provenance volume pair payload changed") from exc
        if payload.publication != expected:
            raise Conflict("provenance volume pair payload differs from its original")

    def guard_pair_payload(
        self,
        session: Session,
        payload: ArchiveProvenanceJournalSource | ArchiveProvenanceVolumeSource,
    ) -> None:
        """Authorize one current pair; its payload receipt is received before metadata."""
        self.require_pair_payload(payload)
        payload.guard(session)
        row = self._forward(session)
        if row.payload_receipt_json is not None or row.metadata_receipt_json is not None:
            raise Conflict("provenance volume pair already has original receiving")

    def pack_current_payload(
        self,
        session: Session,
        payload: ArchiveProvenanceJournalSource | ArchiveProvenanceVolumeSource,
        *,
        grants: ArchiveWriteGrants,
    ) -> ArchiveProvenancePackSource | None:
        """Try one fitting current pair, preserving the standalone large-source path."""
        from riverhog_archive_contracts.provenance_packing import PROVENANCE_PACK_BYTES_MAX

        from .archive_provenance_pack_checkpoint import ArchiveProvenancePackSource

        # Keep separate headroom for source contexts, logical plaintext and
        # transient payload verification before ciphertext preparation. This
        # selects packing only; larger sources retain their standalone path.
        budget = grants.metadata_preparation_bytes // 8
        plaintext_bytes = len(payload.publication.plaintext) + len(self.publication.plaintext)
        source_bytes = (
            self.reserved_source_bytes + payload.reserved_source_bytes + self.document.payload.bytes
        )
        if (
            grants.metadata_preparation_bytes < 128 * 1024
            or plaintext_bytes > min(PROVENANCE_PACK_BYTES_MAX, budget)
            or source_bytes > budget
        ):
            return None
        return ArchiveProvenancePackSource.capture(session, (payload, self), grants=grants)

    def guard(self, session: Session) -> None:
        row = self._forward(session)
        if self.role == "metadata":
            self._require_payload(session, row)
        if self._encoded_receipt(row) is not None:
            raise Conflict("provenance volume original receipt is already received")

    def validate_metadata(
        self, session: Session, upload: Upload, operation: PutObjectOperation
    ) -> None:
        if upload.collection_id != self.collection_id:
            raise Conflict("provenance volume belongs to another construction")
        self._source(session)
        try:
            self.publication.require_request(operation.request)
        except ValueError as exc:
            raise Conflict("provenance volume request differs from its source") from exc

    def _require_prepared(self, prepared: PreparedImmutableArchiveObject) -> None:
        value = prepared._value()
        if (
            prepared.collection_id != self.collection_id
            or prepared.object_id
            != ImmutableArchivePreparation.object_id(self.publication.object_path)
            or value["construction_sha256"] != json.loads(self.source_json)["construction_sha256"]
            or value["target_incarnation"] != json.loads(self.source_json)["archive_incarnation_id"]
        ):
            raise Conflict("provenance volume preparation belongs to another original source")
        try:
            self.publication.require_request(prepared.operation.request)
        except ValueError as exc:
            raise Conflict("provenance volume request differs from its source") from exc

    @classmethod
    def from_prepared(
        cls, session: Session, prepared: PreparedImmutableArchiveObject, *, role: Role
    ) -> ArchiveProvenanceVolumeSource:
        upload = _upload(session, prepared.collection_id)
        if role == "bindings":
            digest = prepared.operation.request.required_identity_assertions.get(
                "riverhog-plaintext-sha256"
            )
            row = (
                session.scalar(
                    select(Volume)
                    .where(
                        Volume.collection_id == prepared.collection_id,
                        Volume.binding_payload_sha256 == digest,
                    )
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
                if digest is not None
                else None
            )
            if row is None:
                raise NotFound("provenance binding original physical source is unavailable")
            sequence = row.sequence
        else:
            path = prepared.operation.request.object_path
            prefix = upload.archive_storage_prefix + "/provenance/metadata/volume-"
            if not path.startswith(prefix) or not path.endswith(".json.age"):
                raise Conflict("provenance volume original metadata path changed")
            try:
                sequence = parse_archive_sequence(path[len(prefix) : -len(".json.age")])
            except ValueError as exc:
                raise Conflict("provenance volume original metadata sequence changed") from exc
        source = cls.load(session, prepared.collection_id, sequence, role=role)
        source._require_prepared(prepared)
        return source

    def _encoded_receipt(self, row: Volume) -> str | None:
        return row.payload_receipt_json if self.role == "bindings" else row.metadata_receipt_json

    def _projection(
        self, receipt: SealedProvenanceObject, *, session: Session | None = None
    ) -> str:
        expected = self.publication.project_receipt(receipt)
        if isinstance(receipt, SealedPackedProvenanceObject):
            if session is None:
                raise Conflict(
                    "packed provenance receiving requires its exact physical point proof"
                )
            from .archive_provenance_pack_checkpoint import require_packed_receipt

            require_packed_receipt(session, self.collection_id, self.publication, receipt)
        if receipt != expected:
            raise Conflict("provenance volume receipt differs from its source")
        return _json(asdict(receipt))

    def _require_payload(self, session: Session, row: Volume) -> SealedProvenanceObject:
        if row.payload_receipt_json is None:
            raise Conflict("provenance volume original payload is not received")
        receipt = sealed_provenance_object_from_mapping(json.loads(row.payload_receipt_json))
        if self.document.payload.kind == "bindings":
            source = self.load(session, self.collection_id, self.sequence, role="bindings")
            if source._projection(receipt, session=session) != row.payload_receipt_json:
                raise Conflict("provenance volume original payload proof changed")
        else:
            document = self.document
            assert document.journal_id is not None and document.journal_offset is not None
            source_journal = ArchiveProvenanceJournalSource.load(
                session, self.collection_id, document.payload.sha256
            )
            selected, _ = ProvenanceJournalRange.capture(
                session,
                self.collection_id,
                document.journal_id,
                offset=document.journal_offset,
                size=document.payload.bytes,
            )
            if source_journal.received_association(session, selected) != receipt:
                raise Conflict("provenance volume original journal payload proof changed")
        return receipt

    def received_payload(self, session: Session) -> SealedProvenanceObject | None:
        """Return an exact original payload fact without acquiring forward authority."""
        _, row = self._source(session)
        if row.payload_receipt_json is None:
            return None
        return self._require_payload(session, row)

    def receive_journal_payload(self, session: Session) -> SealedProvenanceObject:
        _, row = self._source(session)
        document = self.document
        if document.payload.kind != "journal":
            raise Conflict("binding payload has its own original physical receiver")
        assert document.journal_id is not None and document.journal_offset is not None
        source = ArchiveProvenanceJournalSource.load(
            session, self.collection_id, document.payload.sha256
        )
        selected, _ = ProvenanceJournalRange.capture(
            session,
            self.collection_id,
            document.journal_id,
            offset=document.journal_offset,
            size=document.payload.bytes,
        )
        receipt = source.receive_association(session, selected)
        encoded = _json(asdict(receipt))
        if row.payload_receipt_json not in {None, encoded}:
            raise Conflict("provenance volume original journal payload proof changed")
        row.payload_receipt_json = encoded
        session.flush()
        return self._require_payload(session, row)

    def _receive(self, session: Session, receipt: SealedProvenanceObject, *, apply: bool) -> None:
        encoded = self._projection(receipt, session=session)
        _, row = self._source(session)
        self._receive_current(session, row, encoded, apply=apply)

    def apply_receipt(self, session: Session, receipt: SealedProvenanceObject) -> None:
        self._receive(session, receipt, apply=True)

    def verify_receipt(self, session: Session, receipt: SealedProvenanceObject) -> None:
        self._receive(session, receipt, apply=False)

    def _receive_current(self, session: Session, row: Volume, encoded: str, *, apply: bool) -> None:
        # The caller freshly locked and validated this point source in this
        # transaction. Keep its row through the remaining receipt checks.
        if self.role == "metadata":
            self._require_payload(session, row)
        existing = self._encoded_receipt(row)
        if existing is not None:
            if existing != encoded:
                raise Conflict("provenance volume original receiving proof changed")
        elif apply:
            if self.role == "bindings":
                row.payload_receipt_json = encoded
            else:
                row.metadata_receipt_json = encoded
        else:
            raise Conflict("provenance volume original receipt is not received")
        session.flush()

    def received(self, session: Session) -> SealedProvenanceObject | None:
        _, row = self._source(session)
        return self._received_current(session, row)

    def _received_current(self, session: Session, row: Volume) -> SealedProvenanceObject | None:
        encoded = self._encoded_receipt(row)
        if encoded is None:
            return None
        receipt = sealed_provenance_object_from_mapping(json.loads(encoded))
        self._receive_current(session, row, self._projection(receipt, session=session), apply=False)
        return receipt

    def _receive_prepared(
        self,
        session: Session,
        prepared: PreparedImmutableArchiveObject,
        receipt: AdapterReceipt,
        *,
        apply: bool,
    ) -> None:
        self._require_prepared(prepared)
        require_immutable_archive_receipt(prepared.operation.request, receipt)
        projected = self.publication.sealed_receipt(
            ImmutableObjectReceipt(
                object_path=receipt.object_path,
                revision=receipt.revision,
                entity_token=receipt.entity_token,
                stored_bytes=receipt.stored_bytes,
                stored_sha256=receipt.stored_sha256,
                completed_at=receipt.completed_at,
            )
        )
        self._receive(session, projected, apply=apply)

    def apply_prepared_receipt(
        self, session: Session, prepared: PreparedImmutableArchiveObject, receipt: AdapterReceipt
    ) -> None:
        self._receive_prepared(session, prepared, receipt, apply=True)

    def verify_prepared_receipt(
        self, session: Session, prepared: PreparedImmutableArchiveObject, receipt: AdapterReceipt
    ) -> None:
        self._receive_prepared(session, prepared, receipt, apply=False)

    def _next_context(self, session: Session) -> dict[str, Any]:
        """Derive an exact successor from a verified document, without receiving it."""
        original = json.loads(self.source_json)
        before = original["hash_state"]
        try:
            if before is None:
                if self.sequence != 0:
                    raise ValueError("original commitment is missing")
                digest = CheckpointSHA256()
                digest.update(PROVENANCE_SEQUENCE_DOMAIN)
            else:
                digest = CheckpointSHA256.from_state(before)
        except (ValueError, TypeError) as exc:
            raise Conflict("provenance volume original commitment is invalid") from exc
        document = self.document
        update_provenance_commitment(digest, document)
        cursor = {
            name: original[name]
            for name in (
                "after_artifact_id",
                "next_artifact_order",
                "last_journal_id",
                "current_journal_id",
                "current_journal_offset",
                "binding_tree_state",
                "journal_count",
            )
        }
        checkpoint = volumes.provenance_binding_checkpoint(
            state=original["binding_tree_state"],
            count=original["next_artifact_order"],
            after_artifact_id=original["after_artifact_id"],
        )
        if document.payload.kind == "bindings":
            assert document.binding_count is not None
            _, rows = _bindings(session, self.collection_id, original["after_artifact_id"])
            if len(rows) != document.binding_count:
                raise Conflict("provenance volume binding tree page changed")
            for binding in rows:
                checkpoint = checkpoint.append(volumes.member_history_binding_row(binding))
            cursor["next_artifact_order"] += document.binding_count
            cursor["after_artifact_id"] = document.last_artifact_id
            cursor["binding_tree_state"] = checkpoint.to_json_bytes().decode()
        else:
            assert document.journal_offset is not None
            stop = document.journal_offset + document.payload.bytes
            if stop == document.journal_bytes:
                cursor["journal_count"] += 1
                cursor["last_journal_id"] = document.journal_id
                cursor["current_journal_id"] = None
                cursor["current_journal_offset"] = 0
            else:
                cursor["current_journal_id"] = document.journal_id
                cursor["current_journal_offset"] = stop
        return {**original, **cursor, "hash_state": digest.export_state()}

    def _progress_value(self, session: Session, row: Volume) -> dict[str, Any]:
        if self.role != "metadata":
            raise Conflict("provenance volume progress requires its metadata source")
        if self._received_current(session, row) is None:
            raise Conflict("provenance volume original metadata is not received")
        following = self._next_context(session)
        cursor = {
            name: following[name]
            for name in (
                "after_artifact_id",
                "next_artifact_order",
                "last_journal_id",
                "current_journal_id",
                "current_journal_offset",
                "binding_tree_state",
                "journal_count",
            )
        }
        assert row.payload_receipt_json is not None and row.metadata_receipt_json is not None
        return {
            "collection_id": self.collection_id,
            "sequence": self.sequence,
            "source_sha256": _sha(self.source_json),
            "document_sha256": _sha(self.document_json),
            "payload_receipt_sha256": _sha(row.payload_receipt_json),
            "metadata_receipt_sha256": _sha(row.metadata_receipt_json),
            "next_sequence": self.sequence + 1,
            "cursor": cursor,
            "hash_state": following["hash_state"],
        }

    def _verify_progress(
        self,
        session: Session,
        upload: Upload,
        row: Volume,
        *,
        expected: dict[str, Any] | None = None,
    ) -> None:
        # A new commit retains the fact built under its current transaction's
        # locks. Later receiving calls reconstruct it from fresh source checks.
        if expected is None:
            expected = self._progress_value(session, row)
        if row.progress_receipt_json != _json(expected):
            raise Conflict("provenance volume original progress proof changed")
        final = session.get(
            FinalVolume,
            (self.collection_id, self.sequence),
            with_for_update=True,
            populate_existing=True,
        )
        if final is None or (
            final.kind,
            final.document_json,
            final.payload_receipt_json,
            final.metadata_receipt_json,
        ) != (
            self.document.payload.kind,
            self.document_json,
            row.payload_receipt_json,
            row.metadata_receipt_json,
        ):
            raise Conflict("provenance volume original final row changed")
        if upload.provenance_archive_next_sequence < expected["next_sequence"]:
            raise Conflict("provenance volume original progress cursor regressed")
        if upload.provenance_archive_next_sequence == expected["next_sequence"]:
            current = _context(upload)
            if (
                current["hash_state"] != expected["hash_state"]
                or {name: current[name] for name in expected["cursor"]} != expected["cursor"]
            ):
                raise Conflict("provenance volume original progress cursor changed")

    def verify_progress(self, session: Session) -> None:
        """Verify an original positive progress fact, without granting forward work."""
        upload, row = self._source(session)
        self._verify_progress(session, upload, row)

    def commit_volume(self, session: Session) -> bool:
        """Commit the original pair and cursor once, or acknowledge its exact old proof.

        Data can survive unknown execution and lost forward authority. Fresh
        cursor progression requires closure and the current accepted claim.
        """
        _writer(session)
        upload, row = self._source(session)
        if row.progress_receipt_json is not None:
            self._verify_progress(session, upload, row)
            return False
        if self.forward_guard is not None:
            self.forward_guard(session)
        _claim(upload, self.sequence)
        if self.source_json != _json(_context(upload)):
            raise Conflict("provenance volume original cursor changed")
        ArchiveWriteAdmission.require_no_unresolved_calls(session, self.collection_id)
        control = ArchiveWriteAdmission._control(session, upload)
        ArchiveWriteAdmission._terminal_lock(session, control)
        if control.gate != "open":
            raise Conflict("provenance volume progress admission is closed")
        expected = self._progress_value(session, row)
        if session.get(FinalVolume, (self.collection_id, self.sequence)) is not None:
            raise Conflict("provenance volume final row has no original progress proof")
        assert row.payload_receipt_json is not None and row.metadata_receipt_json is not None
        session.add(
            FinalVolume(
                collection_id=self.collection_id,
                sequence=self.sequence,
                kind=self.document.payload.kind,
                document_json=self.document_json,
                payload_receipt_json=row.payload_receipt_json,
                metadata_receipt_json=row.metadata_receipt_json,
            )
        )
        upload.provenance_archive_next_sequence = expected["next_sequence"]
        for name, value in expected["cursor"].items():
            setattr(upload, "provenance_archive_" + name, value)
        upload.provenance_archive_hash_state = expected["hash_state"]
        row.progress_receipt_json = _json(expected)
        session.flush()
        self._verify_progress(session, upload, row, expected=expected)
        return True
