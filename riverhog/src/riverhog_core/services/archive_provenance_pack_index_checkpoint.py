"""Bounded directory pages over a frozen, actually received physical pack set."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from riverhog_archive_contracts import format_archive_sequence, parse_archive_sequence
from riverhog_archive_contracts.provenance_packing import (
    PROVENANCE_PACK_INDEX_BYTES_MAX,
    PROVENANCE_PACK_INDEX_DOMAIN,
    PROVENANCE_PACK_INDEX_FORMAT,
    PROVENANCE_PACK_OBJECTS_MAX,
    ProvenancePackDescriptor,
    ProvenancePackIndexIdentity,
    ProvenancePackIndexPage,
    provenance_pack_index_object_path,
    update_provenance_pack_index_commitment,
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
    CollectionUploadProvenanceAuthorityPublicationRecord as Authority,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackDirectoryRecord as Directory,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackIndexPublicationRecord as Page,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackPublicationRecord as Pack,
)
from riverhog_core.checkpoint_sha256 import CheckpointSHA256
from riverhog_core.collection_construction import upload_construction
from riverhog_core.domain.archive import SealedProvenanceObject
from riverhog_core.immutable_archive_identity import require_immutable_archive_receipt
from riverhog_core.ports.archive_objects import ImmutableObjectReceipt
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission, Guard, _writer
from riverhog_core.services.immutable_archive_preparation import (
    ImmutableArchivePreparation,
    PreparedImmutableArchiveObject,
)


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
        raise NotFound("provenance directory original construction is unavailable")
    return upload


def _basis(upload: Upload) -> dict[str, Any]:
    return {
        "construction_sha256": _sha(upload_construction(upload)),
        "archive_incarnation_id": upload.archive_incarnation_id,
        "archive_storage_prefix": upload.archive_storage_prefix,
        "archive_generation": upload.archive_generation,
        "artifact_set_sha256": upload.archive_tree_sha256,
        "artifact_count": upload.artifact_count,
    }


def _claim(session: Session, upload: Upload) -> None:
    if (
        upload.state != "finalizing"
        or upload.archive_phase != "finalizing"
        or not upload.provenance_closure_validated
        or upload.archive_tree_sha256 is None
        or upload.final_authority_json is not None
        or upload.provenance_identity is not None
        or upload.provenance_archive_terminal_receipt_json is not None
        or session.get(Authority, (upload.collection_id, "terminal")) is not None
    ):
        raise Conflict("provenance directory finalizer claim is not current")
    ArchiveWriteAdmission.require_no_unresolved_calls(session, upload.collection_id)
    control = ArchiveWriteAdmission._control(session, upload)
    ArchiveWriteAdmission._terminal_lock(session, control)
    if control.gate != "open":
        raise Conflict("provenance directory admission is closed")


def _initial_state() -> str:
    digest = CheckpointSHA256()
    digest.update(PROVENANCE_PACK_INDEX_DOMAIN)
    return digest.export_state()


def _position(row: Directory) -> dict[str, Any]:
    return {
        "next_sequence": row.next_sequence,
        "after_pack_id": row.after_pack_id,
        "hash_state": row.hash_state,
    }


def _completion(row: Directory) -> dict[str, Any]:
    return {
        "source_sha256": row.source_sha256,
        "last_progress_sha256": row.last_progress_sha256,
        "identity": ProvenancePackIndexIdentity(
            row.next_sequence, CheckpointSHA256.from_state(row.hash_state).hexdigest()
        ).to_mapping(),
    }


def _directory(session: Session, upload: Upload) -> Directory:
    row = session.get(Directory, upload.collection_id, with_for_update=True, populate_existing=True)
    if row is None:
        raise Conflict("provenance directory freeze is unavailable")
    if row.source_json != _json(_basis(upload)) or row.source_sha256 != _sha(row.source_json):
        raise Conflict("provenance directory original construction changed")
    try:
        CheckpointSHA256.from_state(row.hash_state)
        if row.next_sequence == 0:
            if (
                row.after_pack_id is not None
                or row.last_progress_sha256 is not None
                or row.hash_state != _initial_state()
            ):
                raise Conflict("provenance directory initial cursor changed")
        else:
            # A point proof, not reconstruction of the published page prefix.
            tail = session.execute(
                select(Page.source_sha256, Page.receipt_json, Page.progress_receipt_json).where(
                    Page.collection_id == row.collection_id, Page.sequence == row.next_sequence - 1
                )
            ).one_or_none()
            if tail is None or tail.receipt_json is None or tail.progress_receipt_json is None:
                raise Conflict("provenance directory received cursor is unavailable")
            progress = json.loads(tail.progress_receipt_json)
            receipt = SealedProvenanceObject(**json.loads(tail.receipt_json))
            if (
                _sha(tail.progress_receipt_json) != row.last_progress_sha256
                or progress["projection"] != _position(row)
                or progress["source_sha256"] != tail.source_sha256
                or progress["receipt_sha256"] != _sha(tail.receipt_json)
                or progress["document_sha256"] != receipt.plaintext_sha256
                or receipt.object_id
                != "provenance-pack-index-" + format_archive_sequence(row.next_sequence - 1)
                or receipt.kind != "provenance-pack-index"
                or receipt.relative_path != provenance_pack_index_object_path(row.next_sequence - 1)
                or _json(asdict(receipt)) != tail.receipt_json
            ):
                raise Conflict("provenance directory received cursor changed")
        if row.completion_json is not None and row.completion_json != _json(_completion(row)):
            raise Conflict("provenance directory completion changed")
    except (KeyError, TypeError, ValueError) as exc:
        raise Conflict("provenance directory original cursor is invalid") from exc
    return row


def completed_pack_directory(session: Session, upload: Upload) -> dict[str, Any] | None:
    """Root-only constant-size commitment and actual completion proof."""
    if session.get(Directory, upload.collection_id) is None:
        if (
            session.scalar(
                select(Pack.pack_id).where(Pack.collection_id == upload.collection_id).limit(1)
            )
            is not None
        ):
            raise Conflict("provenance pack directory is not complete")
        return None
    row = _directory(session, upload)
    if row.completion_json is None:
        raise Conflict("provenance pack directory is not complete")
    return {
        "identity": _completion(row)["identity"],
        "completion_sha256": _sha(row.completion_json),
    }


def require_pack_set_open(session: Session, upload: Upload) -> None:
    """Called under the same parent lock used to freeze the physical pack set."""
    if (
        session.get(Directory, upload.collection_id) is not None
        or session.get(Authority, (upload.collection_id, "terminal")) is not None
    ):
        raise Conflict("provenance physical pack set is frozen")


def _pack(session: Session, upload: Upload, row: Pack) -> ProvenancePackDescriptor:
    try:
        context = json.loads(row.source_json)
        descriptor = ProvenancePackDescriptor.from_mapping(context["descriptor"])
        receipt = SealedProvenanceObject(**json.loads(row.receipt_json or "null"))
        if (
            row.source_sha256 != _sha(row.source_json)
            or _json(context) != row.source_json
            or context["construction_sha256"] != _sha(upload_construction(upload))
            or context["archive_incarnation_id"] != upload.archive_incarnation_id
            or descriptor.identity != row.pack_id
            or receipt.object_id != "provenance-pack-" + descriptor.identity
            or receipt.kind != "provenance-pack"
            or receipt.relative_path != descriptor.relative_path
            or receipt.plaintext_bytes != descriptor.bytes
            or receipt.plaintext_sha256 != descriptor.sha256
            or _json(asdict(receipt)) != row.receipt_json
        ):
            raise Conflict("provenance directory physical pack proof changed")
        return descriptor
    except (KeyError, TypeError, ValueError) as exc:
        raise Conflict("provenance directory physical pack proof is invalid") from exc


def _publication(upload: Upload, page: ProvenancePackIndexPage) -> ArchiveProvenancePublication:
    return ArchiveProvenancePublication(
        upload.archive_storage_prefix,
        "provenance-pack-index-" + format_archive_sequence(page.sequence),
        "provenance-pack-index",
        provenance_pack_index_object_path(page.sequence),
        page.to_json_bytes(),
        PROVENANCE_PACK_INDEX_FORMAT + "+age",
    )


@dataclass(frozen=True, slots=True)
class ArchiveProvenancePackIndexSource:
    collection_id: int
    sequence: int
    source_json: str = field(repr=False)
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
    ) -> ArchiveProvenancePackIndexSource | None:
        _writer(session)
        if forward_guard is not None:
            forward_guard(session)
        upload = _upload(session, collection_id)
        state = session.get(Directory, collection_id)
        if state is None:
            if (
                session.scalar(
                    select(Pack.pack_id).where(Pack.collection_id == collection_id).limit(1)
                )
                is None
            ):
                return None
            _claim(session, upload)
            # Indexed pending subset, never a walk over the growing received prefix.
            if (
                session.scalar(
                    select(Pack.pack_id)
                    .where(Pack.collection_id == collection_id, Pack.receipt_json.is_(None))
                    .limit(1)
                )
                is not None
            ):
                raise Conflict("provenance directory has unreceived physical packs")
            encoded = _json(_basis(upload))
            state = Directory(
                collection_id=collection_id,
                source_json=encoded,
                source_sha256=_sha(encoded),
                next_sequence=0,
                hash_state=_initial_state(),
            )
            session.add(state)
            session.flush()
        state = _directory(session, upload)
        if state.completion_json is not None:
            return None
        _claim(session, upload)
        existing = session.get(Page, (collection_id, state.next_sequence))
        if existing is not None:
            source = cls.load(
                session, collection_id, state.next_sequence, forward_guard=forward_guard
            )
            source.write_grants(grants)
            return source
        page_packs: list[ProvenancePackDescriptor] = []
        refs: list[dict[str, str]] = []
        after = state.after_pack_id
        count, size = 0, 128
        byte_limit = min(PROVENANCE_PACK_INDEX_BYTES_MAX, grants.metadata_preparation_bytes // 8)
        while True:
            query = select(Pack).where(Pack.collection_id == collection_id)
            if after is not None:
                query = query.where(Pack.pack_id > after)
            row = session.scalar(query.order_by(Pack.pack_id).limit(1))
            if row is None:
                break
            descriptor = _pack(session, upload, row)
            item_size = len(_json(descriptor.to_mapping()).encode()) + 1
            if (
                count + len(descriptor.objects) > PROVENANCE_PACK_OBJECTS_MAX
                or size + item_size > byte_limit
            ):
                if not page_packs:
                    raise Conflict("provenance directory page exceeds its preparation grant")
                break
            page_packs.append(descriptor)
            refs.append(
                {
                    "pack_id": row.pack_id,
                    "source_sha256": row.source_sha256,
                    "receipt_sha256": _sha(row.receipt_json or ""),
                }
            )
            count += len(descriptor.objects)
            size += item_size
            after = row.pack_id
        if not page_packs:
            if state.next_sequence < 1:
                raise Conflict("provenance directory frozen pack set disappeared")
            state.completion_json = _json(_completion(state))
            session.flush()
            return None
        page = ProvenancePackIndexPage(state.next_sequence, tuple(page_packs))
        publication = _publication(upload, page)
        context = _json(
            {
                "construction_sha256": _sha(upload_construction(upload)),
                "archive_incarnation_id": upload.archive_incarnation_id,
                "directory_sha256": state.source_sha256,
                "before": _position(state),
                "prior_progress_sha256": state.last_progress_sha256,
                "packs": refs,
            }
        )
        session.add(
            Page(
                collection_id=collection_id,
                sequence=page.sequence,
                document_json=publication.plaintext.decode(),
                source_json=context,
                source_sha256=_sha(context),
            )
        )
        session.flush()
        source = cls.load(session, collection_id, page.sequence, forward_guard=forward_guard)
        source.write_grants(grants)
        return source

    @classmethod
    def load(
        cls,
        session: Session,
        collection_id: int,
        sequence: int,
        *,
        forward_guard: Guard | None = None,
    ) -> ArchiveProvenancePackIndexSource:
        upload = _upload(session, collection_id)
        state = _directory(session, upload)
        row = session.get(
            Page, (collection_id, sequence), with_for_update=True, populate_existing=True
        )
        if row is None:
            raise NotFound("provenance directory original page is unavailable")
        try:
            context = json.loads(row.source_json)
            page = ProvenancePackIndexPage.from_json_bytes(row.document_json.encode())
            before = context["before"]
            if (
                set(context)
                != {
                    "construction_sha256",
                    "archive_incarnation_id",
                    "directory_sha256",
                    "before",
                    "prior_progress_sha256",
                    "packs",
                }
                or set(before) != {"next_sequence", "after_pack_id", "hash_state"}
                or page.sequence != sequence
                or before["next_sequence"] != sequence
                or row.source_sha256 != _sha(row.source_json)
                or _json(context) != row.source_json
                or context["construction_sha256"] != _sha(upload_construction(upload))
                or context["archive_incarnation_id"] != upload.archive_incarnation_id
                or context["directory_sha256"] != state.source_sha256
                or len(context["packs"]) != len(page.packs)
            ):
                raise Conflict("provenance directory original page changed")
            if sequence == 0:
                if (
                    before
                    != {"next_sequence": 0, "after_pack_id": None, "hash_state": _initial_state()}
                    or context["prior_progress_sha256"] is not None
                ):
                    raise Conflict("provenance directory original initial cursor changed")
            else:
                prior = session.scalar(
                    select(Page.progress_receipt_json).where(
                        Page.collection_id == collection_id, Page.sequence == sequence - 1
                    )
                )
                if (
                    prior is None
                    or _sha(prior) != context["prior_progress_sha256"]
                    or json.loads(prior)["projection"] != before
                ):
                    raise Conflict("provenance directory original prior cursor changed")
            after = before["after_pack_id"]
            for ref, descriptor in zip(context["packs"], page.packs, strict=True):
                if (
                    set(ref) != {"pack_id", "source_sha256", "receipt_sha256"}
                    or ref["pack_id"] != descriptor.identity
                    or (after is not None and descriptor.identity <= after)
                ):
                    raise Conflict("provenance directory original pack order changed")
                query = select(Pack).where(Pack.collection_id == collection_id)
                if after is not None:
                    query = query.where(Pack.pack_id > after)
                pack = session.scalar(query.order_by(Pack.pack_id).limit(1))
                if (
                    pack is None
                    or _pack(session, upload, pack) != descriptor
                    or pack.source_sha256 != ref["source_sha256"]
                    or _sha(pack.receipt_json or "") != ref["receipt_sha256"]
                ):
                    raise Conflict("provenance directory original physical pack changed")
                after = descriptor.identity
            publication = _publication(upload, page)
        except (KeyError, TypeError, ValueError) as exc:
            raise Conflict("provenance directory original page is invalid") from exc
        return cls(collection_id, sequence, row.source_json, publication, forward_guard)

    def _source(self, session: Session) -> tuple[Upload, Directory, Page]:
        if self.load(session, self.collection_id, self.sequence) != self:
            raise Conflict("provenance directory original source changed")
        upload = _upload(session, self.collection_id)
        state = _directory(session, upload)
        row = session.get(Page, (self.collection_id, self.sequence))
        assert row is not None
        return upload, state, row

    @property
    def reserved_source_bytes(self) -> int:
        return len(self.source_json.encode()) + len(self.publication.plaintext) + 128

    def write_grants(self, grants: ArchiveWriteGrants) -> ArchiveWriteGrants:
        remaining = grants.metadata_preparation_bytes - self.reserved_source_bytes
        if remaining < 1:
            raise Conflict("provenance directory source exceeds its preparation grant")
        return replace(grants, metadata_preparation_bytes=remaining)

    def _require_cursor(self, state: Directory) -> None:
        context = json.loads(self.source_json)
        if (
            state.completion_json is not None
            or _position(state) != context["before"]
            or state.last_progress_sha256 != context["prior_progress_sha256"]
        ):
            raise Conflict("provenance directory original cursor changed")

    def guard(self, session: Session) -> None:
        if self.forward_guard is not None:
            self.forward_guard(session)
        upload, state, row = self._source(session)
        _claim(session, upload)
        self._require_cursor(state)
        if row.receipt_json is not None:
            raise Conflict("provenance directory original receipt is already received")

    def validate_metadata(
        self, session: Session, upload: Upload, operation: PutObjectOperation
    ) -> None:
        if upload.collection_id != self.collection_id:
            raise Conflict("provenance directory belongs to another construction")
        self._source(session)
        try:
            self.publication.require_request(operation.request)
        except ValueError as exc:
            raise Conflict("provenance directory request differs from its source") from exc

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
            raise Conflict("provenance directory preparation belongs to another source")
        try:
            self.publication.require_request(prepared.operation.request)
        except ValueError as exc:
            raise Conflict("provenance directory preparation differs from its source") from exc

    @classmethod
    def from_prepared(
        cls, session: Session, prepared: PreparedImmutableArchiveObject
    ) -> ArchiveProvenancePackIndexSource:
        prefix = "provenance-pack-index-"
        request = prepared.operation.request
        relative = (
            request.object_path.rsplit("/", 1)[-1].removeprefix("page-").removesuffix(".json.age")
        )
        sequence = parse_archive_sequence(relative)
        source = cls.load(session, prepared.collection_id, sequence)
        if source.publication.object_id != prefix + relative:
            raise Conflict("provenance directory preparation sequence changed")
        source._require_prepared(prepared)
        return source

    def _projection(self, receipt: SealedProvenanceObject) -> str:
        if (
            receipt.object_id,
            receipt.kind,
            receipt.relative_path,
            receipt.plaintext_bytes,
            receipt.plaintext_sha256,
        ) != (
            self.publication.object_id,
            self.publication.kind,
            self.publication.relative_path,
            len(self.publication.plaintext),
            self.publication.plaintext_sha256,
        ):
            raise Conflict("provenance directory receipt differs from its source")
        return _json(asdict(receipt))

    def received(self, session: Session) -> SealedProvenanceObject | None:
        _, _, row = self._source(session)
        if row.receipt_json is None:
            return None
        try:
            receipt = SealedProvenanceObject(**json.loads(row.receipt_json))
            if self._projection(receipt) != row.receipt_json:
                raise Conflict("provenance directory original receipt changed")
            return receipt
        except (TypeError, ValueError) as exc:
            raise Conflict("provenance directory original receipt is invalid") from exc

    def _receive_prepared(
        self,
        session: Session,
        prepared: PreparedImmutableArchiveObject,
        receipt: AdapterReceipt,
        *,
        apply: bool,
    ) -> None:
        self._require_prepared(prepared)
        _, _, row = self._source(session)
        require_immutable_archive_receipt(prepared.operation.request, receipt)
        projected = self._projection(
            self.publication.sealed_receipt(
                ImmutableObjectReceipt(
                    object_path=receipt.object_path,
                    revision=receipt.revision,
                    entity_token=receipt.entity_token,
                    stored_bytes=receipt.stored_bytes,
                    stored_sha256=receipt.stored_sha256,
                    completed_at=receipt.completed_at,
                )
            )
        )
        if row.receipt_json is None:
            if not apply:
                raise Conflict("provenance directory original receipt is not received")
            row.receipt_json = projected
        elif row.receipt_json != projected:
            raise Conflict("provenance directory original receipt changed")
        session.flush()

    def apply_prepared_receipt(
        self, session: Session, prepared: PreparedImmutableArchiveObject, receipt: AdapterReceipt
    ) -> None:
        self._receive_prepared(session, prepared, receipt, apply=True)

    def verify_prepared_receipt(
        self, session: Session, prepared: PreparedImmutableArchiveObject, receipt: AdapterReceipt
    ) -> None:
        self._receive_prepared(session, prepared, receipt, apply=False)

    def _progress_value(self, row: Page) -> dict[str, Any]:
        if row.receipt_json is None:
            raise Conflict("provenance directory physical receipt is unavailable")
        receipt = SealedProvenanceObject(**json.loads(row.receipt_json))
        self._projection(receipt)
        context = json.loads(self.source_json)
        digest = CheckpointSHA256.from_state(context["before"]["hash_state"])
        page = ProvenancePackIndexPage.from_json_bytes(self.publication.plaintext)
        update_provenance_pack_index_commitment(digest, page)
        return {
            "source_sha256": _sha(self.source_json),
            "document_sha256": self.publication.plaintext_sha256,
            "receipt_sha256": _sha(row.receipt_json),
            "projection": {
                "next_sequence": self.sequence + 1,
                "after_pack_id": page.packs[-1].identity,
                "hash_state": digest.export_state(),
            },
        }

    def commit_progress(self, session: Session) -> bool:
        _writer(session)
        upload, state, row = self._source(session)
        expected = self._progress_value(row)
        if row.progress_receipt_json is not None:
            if row.progress_receipt_json != _json(expected):
                raise Conflict("provenance directory original progress changed")
            return False
        if self.forward_guard is not None:
            self.forward_guard(session)
        _claim(session, upload)
        self._require_cursor(state)
        for name, value in expected["projection"].items():
            setattr(state, name, value)
        row.progress_receipt_json = _json(expected)
        state.last_progress_sha256 = _sha(row.progress_receipt_json)
        session.flush()
        _directory(session, upload)
        return True
