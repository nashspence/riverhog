"""Exact multi-source plans and original receiving for physical provenance packs."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from riverhog_archive_contracts import format_archive_sequence, parse_archive_sequence
from riverhog_archive_contracts.provenance_packing import (
    PROVENANCE_PACK_BYTES_MAX,
    PROVENANCE_PACK_FORMAT,
    PROVENANCE_PACK_OBJECTS_MAX,
    ProvenancePackDescriptor,
    pack_provenance_objects,
)
from riverhog_protocol.errors import Conflict, NotFound
from riverhog_storage_adapter_protocol import ImmutableObjectReceipt as AdapterReceipt
from riverhog_storage_adapter_protocol import PutObjectOperation
from sqlalchemy import select
from sqlalchemy.orm import Session

from riverhog_core.archive_provenance import ArchiveProvenancePublication
from riverhog_core.archive_write_grants import ArchiveWriteGrants
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackedObjectRecord as Point,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackPublicationRecord as Pack,
)
from riverhog_core.collection_construction import upload_construction
from riverhog_core.domain.archive import SealedPackedProvenanceObject, SealedProvenanceObject
from riverhog_core.immutable_archive_identity import require_immutable_archive_receipt
from riverhog_core.ports.archive_objects import ImmutableObjectReceipt
from riverhog_core.services.archive_provenance_journal_checkpoint import (
    ArchiveProvenanceJournalSource as Journal,
)
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource as Structure,
)
from riverhog_core.services.archive_provenance_volume_checkpoint import (
    ArchiveProvenanceVolumeSource as Volume,
)
from riverhog_core.services.archive_write_admission import Guard, _writer
from riverhog_core.services.immutable_archive_preparation import (
    ImmutableArchivePreparation,
    PreparedImmutableArchiveObject,
)

LogicalSource = Journal | Structure | Volume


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
        raise NotFound("provenance pack original construction is unavailable")
    return upload


def _reference(source: LogicalSource) -> dict[str, str]:
    if isinstance(source, Journal):
        return {
            "kind": "journal",
            "identity": source.publication.plaintext_sha256,
            "context_sha256": _sha(source.source_json),
        }
    if isinstance(source, Volume):
        return {
            "kind": "volume-" + source.role,
            "identity": format_archive_sequence(source.sequence),
            "context_sha256": _sha(source.source_json),
        }
    return {
        "kind": "structure",
        "identity": source.object_id,
        "context_sha256": _sha(source.construction_json),
    }


def _current_pair(sources: tuple[LogicalSource, ...]) -> tuple[Journal | Volume, Volume] | None:
    if len(sources) == 2 and isinstance(sources[0], Journal) and isinstance(sources[1], Volume):
        sources[1].require_pair_payload(sources[0])
        return sources[0], sources[1]
    if not any(
        isinstance(source, Volume) and source.document.payload.kind == "bindings"
        for source in sources
    ):
        return None
    if len(sources) != 2:
        raise Conflict("provenance volume packing requires one exact current pair")
    payload, metadata = sources
    if not isinstance(payload, (Journal, Volume)) or not isinstance(metadata, Volume):
        raise Conflict("provenance volume packing requires one exact current pair")
    metadata.require_pair_payload(payload)
    return payload, metadata


def _journal_volumes(session: Session, sources: tuple[LogicalSource, ...]) -> tuple[Volume, ...]:
    if not any(isinstance(source, Volume) for source in sources) or _current_pair(sources):
        return ()
    volumes: list[Volume] = []
    journals: dict[str, Journal] = {}
    referenced: set[str] = set()
    earlier: set[str] = set()
    expected: dict[str, Any] | None = None
    for source in sources:
        if isinstance(source, Journal):
            if source.publication.plaintext_sha256 in journals:
                raise Conflict("provenance cohort journal source occurs more than once")
            if source.publication.plaintext_sha256 in earlier:
                raise Conflict("provenance cohort payload follows its metadata")
            journals[source.publication.plaintext_sha256] = source
            continue
        if not (
            isinstance(source, Volume)
            and source.role == "metadata"
            and source.document.payload.kind == "journal"
        ):
            raise Conflict("provenance cohort requires contiguous journal metadata")
        if volumes and (
            source.sequence != volumes[-1].sequence + 1 or source.source_json != _json(expected)
        ):
            raise Conflict("provenance cohort original cursor chain changed")
        volumes.append(source)
        digest = source.document.payload.sha256
        referenced.add(digest)
        if payload := journals.get(digest):
            source.require_pair_payload(payload)
        else:
            earlier.add(digest)
        expected = source._next_context(session)
    if not volumes or journals.keys() - referenced:
        raise Conflict("provenance cohort has unrelated logical sources")
    return tuple(volumes)


def _guard_sources(session: Session, sources: tuple[LogicalSource, ...]) -> None:
    if pair := _current_pair(sources):
        pair[1].guard_pair_payload(session, pair[0])
    elif volumes := _journal_volumes(session, sources):
        # Future documents are only bounded immutable preparation. The actual
        # initial claim/cursor and every selected source are checked under this
        # transaction's locks; individual progress still uses its current cursor.
        volumes[0].guard_cohort_anchor(session)
        payloads = {
            source.publication.plaintext_sha256 for source in sources if isinstance(source, Journal)
        }
        for source in sources:
            if isinstance(source, Journal):
                source.guard(session)
        for volume in volumes:
            if volume.forward_guard is not None:
                volume.forward_guard(session)
            _, row = volume._source(session)
            if row.metadata_receipt_json is not None:
                raise Conflict("provenance cohort metadata is already received")
            if volume.document.payload.sha256 not in payloads:
                volume._require_payload(session, row)
    else:
        for source in sources:
            source.guard(session)


def _publication(
    sources: tuple[LogicalSource, ...],
) -> tuple[ArchiveProvenancePublication, ProvenancePackDescriptor]:
    if sum(len(source.publication.plaintext) for source in sources) > PROVENANCE_PACK_BYTES_MAX:
        raise Conflict("physical provenance source exceeds one container byte bound")
    packs = list(
        pack_provenance_objects(
            (source.publication.relative_path, source.publication.plaintext) for source in sources
        )
    )
    if len(packs) != 1:
        raise Conflict("physical provenance source must select one bounded container")
    descriptor, content = packs[0]
    return ArchiveProvenancePublication(
        sources[0].publication.archive_storage_prefix,
        "provenance-pack-" + descriptor.identity,
        "provenance-pack",
        descriptor.relative_path,
        content,
        PROVENANCE_PACK_FORMAT + "+age",
    ), descriptor


def _require_retained_publication(
    sources: tuple[LogicalSource, ...],
    descriptor: ProvenancePackDescriptor,
    publication: ArchiveProvenancePublication,
) -> None:
    if (
        publication.archive_storage_prefix,
        publication.object_id,
        publication.kind,
        publication.relative_path,
        publication.storage_format,
        len(publication.plaintext),
        publication.plaintext_sha256,
    ) != (
        sources[0].publication.archive_storage_prefix,
        "provenance-pack-" + descriptor.identity,
        "provenance-pack",
        descriptor.relative_path,
        PROVENANCE_PACK_FORMAT + "+age",
        descriptor.bytes,
        descriptor.sha256,
    ):
        raise Conflict("provenance pack original physical bytes changed")
    # Consecutive descriptor extents cover the complete container. Compare the
    # immutable originals without constructing and hashing another pack.
    for source, item in zip(sources, descriptor.objects, strict=True):
        if not publication.plaintext.startswith(source.publication.plaintext, item.offset):
            raise Conflict("provenance pack original logical bytes changed")


def _point(
    session: Session,
    collection_id: int,
    publication: ArchiveProvenancePublication,
    pack_id: str,
    offset: int,
    *,
    create: bool,
) -> None:
    row = session.get(
        Point, (collection_id, publication.object_id), with_for_update=True, populate_existing=True
    )
    expected = (
        pack_id,
        publication.relative_path,
        offset,
        len(publication.plaintext),
        publication.plaintext_sha256,
    )
    if row is None:
        if not create:
            raise Conflict("provenance pack original point locator is unavailable")
        session.add(
            Point(
                collection_id=collection_id,
                object_id=publication.object_id,
                pack_id=pack_id,
                relative_path=publication.relative_path,
                plaintext_offset=offset,
                plaintext_bytes=len(publication.plaintext),
                plaintext_sha256=publication.plaintext_sha256,
            )
        )
    elif (
        row.pack_id,
        row.relative_path,
        row.plaintext_offset,
        row.plaintext_bytes,
        row.plaintext_sha256,
    ) != expected:
        raise Conflict("provenance pack original point locator changed")


def require_packed_receipt(
    session: Session,
    collection_id: int,
    publication: ArchiveProvenancePublication,
    receipt: SealedPackedProvenanceObject,
) -> None:
    """Verify one logical item by point keys, without scanning its container plan."""
    _point(session, collection_id, publication, receipt.pack_id, receipt.pack_offset, create=False)
    _physical_receipt(session, collection_id, receipt)


def received_packed_physical_object(
    session: Session, collection_id: int, receipt: SealedPackedProvenanceObject
) -> SealedProvenanceObject:
    """Resolve one exact logical locator to its actual received physical object."""
    point = session.get(Point, (collection_id, receipt.object_id))
    if point is None or (
        point.pack_id,
        point.relative_path,
        point.plaintext_offset,
        point.plaintext_bytes,
        point.plaintext_sha256,
    ) != (
        receipt.pack_id,
        receipt.relative_path,
        receipt.pack_offset,
        receipt.plaintext_bytes,
        receipt.plaintext_sha256,
    ):
        raise Conflict("packed provenance catalog locator differs from its original point")
    return _physical_receipt(session, collection_id, receipt)


def _physical_receipt(
    session: Session, collection_id: int, receipt: SealedPackedProvenanceObject
) -> SealedProvenanceObject:
    encoded = session.scalar(
        select(Pack.receipt_json).where(
            Pack.collection_id == collection_id, Pack.pack_id == receipt.pack_id
        )
    )
    if encoded is None:
        raise Conflict("packed provenance has no actual physical receiving proof")
    physical = SealedProvenanceObject(**json.loads(encoded))
    from riverhog_archive_contracts.provenance_packing import provenance_pack_object_path

    if (
        physical.object_id,
        physical.kind,
        physical.relative_path,
        physical.plaintext_bytes,
        physical.plaintext_sha256,
        physical.stored_bytes,
        physical.stored_sha256,
        physical.revision,
        physical.completed_at,
    ) != (
        "provenance-pack-" + receipt.pack_id,
        "provenance-pack",
        provenance_pack_object_path(receipt.pack_id),
        receipt.pack_bytes,
        receipt.pack_sha256,
        receipt.stored_bytes,
        receipt.stored_sha256,
        receipt.revision,
        receipt.completed_at,
    ):
        raise Conflict("packed provenance receipt differs from its actual physical proof")
    return physical


@dataclass(frozen=True, slots=True)
class ArchiveProvenancePackSource:
    """One actual physical receipt cannot invent logical source acknowledgements.

    Every original requires current permissions; an exact payload/metadata pair
    checks its dependent roles together. Receiving checks original bytes without renewing
    forward authority. The retained logical owners still own their associations
    and member safe-release decisions.
    """

    collection_id: int
    source_json: str = field(repr=False)
    sources: tuple[LogicalSource, ...] = field(repr=False)
    publication: ArchiveProvenancePublication = field(repr=False)
    descriptor: ProvenancePackDescriptor

    @classmethod
    def capture(
        cls, session: Session, sources: tuple[LogicalSource, ...], *, grants: ArchiveWriteGrants
    ) -> ArchiveProvenancePackSource:
        _writer(session)
        if type(sources) is not tuple or not 1 <= len(sources) <= PROVENANCE_PACK_OBJECTS_MAX:
            raise Conflict("provenance pack source exceeds its bounded object grant")
        collection_id = sources[0].collection_id
        prefix = sources[0].publication.archive_storage_prefix
        if any(
            source.collection_id != collection_id
            or source.publication.archive_storage_prefix != prefix
            for source in sources
        ):
            raise Conflict("provenance pack cannot combine archive constructions")
        _guard_sources(session, sources)
        upload = _upload(session, collection_id)
        from .archive_provenance_pack_index_checkpoint import require_pack_set_open

        require_pack_set_open(session, upload)
        publication, descriptor = _publication(sources)
        context = _json(
            {
                "construction_sha256": _sha(upload_construction(upload)),
                "archive_incarnation_id": upload.archive_incarnation_id,
                "descriptor": descriptor.to_mapping(),
                "sources": [_reference(source) for source in sources],
            }
        )
        original = cls(collection_id, context, sources, publication, descriptor)
        original.write_grants(grants)
        row = session.get(
            Pack, (collection_id, descriptor.identity), with_for_update=True, populate_existing=True
        )
        if row is None:
            session.add(
                Pack(
                    collection_id=collection_id,
                    pack_id=descriptor.identity,
                    source_json=context,
                    source_sha256=_sha(context),
                )
            )
            session.flush()
        elif row.source_json != context or row.source_sha256 != _sha(context):
            raise Conflict("provenance pack original plan changed")
        for source, item in zip(sources, descriptor.objects, strict=True):
            _point(
                session,
                collection_id,
                source.publication,
                descriptor.identity,
                item.offset,
                create=True,
            )
        session.flush()
        return original

    @classmethod
    def load(
        cls,
        session: Session,
        collection_id: int,
        pack_id: str,
        *,
        forward_guard: Guard | None = None,
    ) -> ArchiveProvenancePackSource:
        source, _ = cls._load(session, collection_id, pack_id, forward_guard=forward_guard)
        return source

    @classmethod
    def _load(
        cls,
        session: Session,
        collection_id: int,
        pack_id: str,
        *,
        forward_guard: Guard | None = None,
        retained: ArchiveProvenancePackSource | None = None,
    ) -> tuple[ArchiveProvenancePackSource, Pack]:
        upload = _upload(session, collection_id)
        row = session.get(
            Pack, (collection_id, pack_id), with_for_update=True, populate_existing=True
        )
        if row is None:
            raise NotFound("provenance pack original plan is unavailable")
        context: dict[str, Any] = json.loads(row.source_json)
        if (
            set(context)
            != {"construction_sha256", "archive_incarnation_id", "descriptor", "sources"}
            or row.source_sha256 != _sha(row.source_json)
            or _json(context) != row.source_json
        ):
            raise Conflict("provenance pack original plan changed")
        if (
            context["construction_sha256"] != _sha(upload_construction(upload))
            or context["archive_incarnation_id"] != upload.archive_incarnation_id
        ):
            raise Conflict("provenance pack original construction changed")
        references = context["sources"]
        if (
            not isinstance(references, list)
            or not 1 <= len(references) <= PROVENANCE_PACK_OBJECTS_MAX
        ):
            raise Conflict("provenance pack source count changed")
        expected = ProvenancePackDescriptor.from_mapping(context["descriptor"])
        if len(references) != len(expected.objects) or (
            retained is not None and len(retained.sources) != len(references)
        ):
            raise Conflict("provenance pack original logical coverage changed")
        sources: list[LogicalSource] = []
        for ordinal, (reference, item) in enumerate(zip(references, expected.objects, strict=True)):
            if not isinstance(reference, dict) or set(reference) != {
                "kind",
                "identity",
                "context_sha256",
            }:
                raise Conflict("provenance pack original reference changed")
            source: LogicalSource
            if retained is not None:
                source = retained.sources[ordinal]
                if source.collection_id != collection_id:
                    raise Conflict("provenance pack belongs to another original construction")
                # Fresh locked source checks grant no forward permission.
                source._source(session)
            elif reference["kind"] == "journal":
                source = Journal.load(
                    session, collection_id, reference["identity"], forward_guard=forward_guard
                )
            elif reference["kind"] == "structure":
                source = Structure.load(
                    session, collection_id, reference["identity"], forward_guard=forward_guard
                )
            elif reference["kind"] in {"volume-bindings", "volume-metadata"}:
                source = Volume.load(
                    session,
                    collection_id,
                    parse_archive_sequence(reference["identity"]),
                    role="bindings" if reference["kind"] == "volume-bindings" else "metadata",
                    forward_guard=forward_guard,
                )
            else:
                raise Conflict("provenance pack source kind changed")
            if (
                source.publication.relative_path,
                len(source.publication.plaintext),
                source.publication.plaintext_sha256,
            ) != (item.relative_path, item.bytes, item.sha256):
                raise Conflict("provenance pack original logical bytes changed")
            if _reference(source) != reference:
                raise Conflict("provenance pack original reference changed")
            sources.append(source)
        _current_pair(tuple(sources))
        _journal_volumes(session, tuple(sources))
        if retained is None:
            publication, descriptor = _publication(tuple(sources))
        else:
            publication, descriptor = retained.publication, expected
            _require_retained_publication(tuple(sources), descriptor, publication)
        if descriptor.to_mapping() != context["descriptor"] or descriptor.identity != pack_id:
            raise Conflict("provenance pack original logical bytes changed")
        for source, item in zip(sources, descriptor.objects, strict=True):
            _point(
                session,
                collection_id,
                source.publication,
                descriptor.identity,
                item.offset,
                create=False,
            )
        original = cls(collection_id, row.source_json, tuple(sources), publication, descriptor)
        return original, row

    def _source(self, session: Session) -> Pack:
        current, row = self._load(
            session, self.collection_id, self.descriptor.identity, retained=self
        )
        if current != self:
            raise Conflict("provenance pack original source changed")
        return row

    @property
    def reserved_source_bytes(self) -> int:
        return (
            len(self.source_json.encode())
            + len(self.publication.plaintext)
            + sum(source.reserved_source_bytes for source in self.sources)
        )

    def write_grants(self, grants: ArchiveWriteGrants) -> ArchiveWriteGrants:
        remaining = grants.metadata_preparation_bytes - self.reserved_source_bytes
        if remaining < 1:
            raise Conflict("provenance pack source exceeds its preparation grant")
        return replace(grants, metadata_preparation_bytes=remaining)

    def guard(self, session: Session) -> None:
        from .archive_provenance_pack_index_checkpoint import require_pack_set_open

        require_pack_set_open(session, _upload(session, self.collection_id))
        # Do not replace these exact current grants with a previous pack plan.
        _guard_sources(session, self.sources)
        row = self._source(session)
        if row.receipt_json is not None:
            raise Conflict("provenance pack original physical receipt is already received")

    def validate_metadata(
        self, session: Session, upload: Upload, operation: PutObjectOperation
    ) -> None:
        if upload.collection_id != self.collection_id:
            raise Conflict("provenance pack belongs to another construction")
        self._source(session)
        try:
            self.publication.require_request(operation.request)
        except ValueError as exc:
            raise Conflict("provenance pack request differs from its source") from exc

    def _require_prepared(self, prepared: PreparedImmutableArchiveObject) -> None:
        value = prepared._value()
        original = json.loads(self.source_json)
        if (
            prepared.collection_id != self.collection_id
            or prepared.object_id
            != ImmutableArchivePreparation.object_id(self.publication.object_path)
            or value["construction_sha256"] != original["construction_sha256"]
            or value["target_incarnation"] != original["archive_incarnation_id"]
        ):
            raise Conflict("provenance pack preparation belongs to another original source")
        try:
            self.publication.require_request(prepared.operation.request)
        except ValueError as exc:
            raise Conflict("provenance pack request differs from its source") from exc

    @classmethod
    def from_prepared(
        cls, session: Session, prepared: PreparedImmutableArchiveObject
    ) -> ArchiveProvenancePackSource:
        path = prepared.operation.request.object_path
        try:
            pack_id = path.rsplit("/", 1)[1].removesuffix(".bin.age")
        except IndexError as exc:
            raise Conflict("provenance pack original path is invalid") from exc
        source = cls.load(session, prepared.collection_id, pack_id)
        source._require_prepared(prepared)
        return source

    def _receive(
        self,
        session: Session,
        prepared: PreparedImmutableArchiveObject,
        receipt: AdapterReceipt,
        *,
        apply: bool,
    ) -> None:
        self._require_prepared(prepared)
        require_immutable_archive_receipt(prepared.operation.request, receipt)
        row = self._source(session)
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
        encoded = _json(asdict(projected))
        if row.receipt_json is not None:
            if row.receipt_json != encoded:
                raise Conflict("provenance pack original receiving proof changed")
        elif apply:
            row.receipt_json = encoded
            session.flush()
        else:
            raise Conflict("provenance pack original receipt is not received")

        for source, item in zip(self.sources, self.descriptor.objects, strict=True):
            if isinstance(source, Volume) and source.document.payload.kind == "journal":
                if apply:
                    source.receive_journal_payload(session)
                elif source.received_payload(session) is None:
                    raise Conflict("provenance volume pair original payload is not received")
            logical = source.publication.packed_receipt(self.descriptor, item, projected)
            if apply:
                source.apply_receipt(session, logical)
            else:
                source.verify_receipt(session, logical)

    def apply_prepared_receipt(
        self, session: Session, prepared: PreparedImmutableArchiveObject, receipt: AdapterReceipt
    ) -> None:
        self._receive(session, prepared, receipt, apply=True)

    def verify_prepared_receipt(
        self, session: Session, prepared: PreparedImmutableArchiveObject, receipt: AdapterReceipt
    ) -> None:
        self._receive(session, prepared, receipt, apply=False)

    def received(self, session: Session) -> SealedProvenanceObject | None:
        row = self._source(session)
        if row.receipt_json is None:
            return None
        receipt = SealedProvenanceObject(**json.loads(row.receipt_json))
        expected = self.publication.sealed_receipt(
            ImmutableObjectReceipt(
                object_path=self.publication.object_path,
                revision=receipt.revision,
                entity_token=None,
                stored_bytes=receipt.stored_bytes,
                stored_sha256=receipt.stored_sha256,
                completed_at=receipt.completed_at,
            )
        )
        if expected != receipt or _json(asdict(receipt)) != row.receipt_json:
            raise Conflict("provenance pack original receiving proof changed")
        return receipt
