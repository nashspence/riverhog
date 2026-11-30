"""Exact claim-scoped history transfer, with immutable prefix deduplication."""

from __future__ import annotations

import hashlib
import os
import shutil
from pathlib import Path
from tempfile import mkdtemp

from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryImport
from riverhog_canonical_json import canonical_json_bytes, parse_scalar, require_canonical_json
from riverhog_protocol.errors import NotFound

from riverhog_client.client import ApiClient
from riverhog_client.processing.provenance import ClaimedProvenance


class CanonicalHistoryTransfer:
    """Copy only an explicitly accepted closure; never discover ancestry by names."""

    def __init__(
        self,
        api: ApiClient,
        collection_id: int,
        *,
        expected_generation: tuple[object, object, object] | None = None,
    ) -> None:
        self.api = api
        self.collection_id = collection_id
        self._generation = (
            None if expected_generation is None else self._parse_generation(expected_generation)
        )
        self._pending: tuple[ClaimedProvenance, str] | None = None
        self._directory = Path(mkdtemp(prefix="riverhog-history-transfer-"))
        self._closed = False

    def close(self) -> None:
        if not self._closed:
            shutil.rmtree(self._directory)
            self._pending = None
            self._closed = True

    @staticmethod
    def _parse_generation(values: tuple[object, ...]) -> tuple[str, str, str]:
        def required(value: object) -> str:
            if not isinstance(value, str) or not value:
                raise ValueError(
                    "history transfer destination has no exact construction/generation"
                )
            return value

        if len(values) != 3:
            raise ValueError("history transfer destination generation fields changed")
        return required(values[0]), required(values[1]), required(values[2])

    def _current(self) -> None:
        if self._closed:
            raise RuntimeError("canonical history transfer is closed")
        session = self.api.get_collection_upload_session(self.collection_id)
        generation = self._parse_generation(
            tuple(
                session.get(key)
                for key in (
                    "construction_identity_sha256",
                    "archive_generation",
                    "delivery_context_id",
                )
            )
        )
        if session.get("state") != "open":
            raise ValueError("history transfer destination no longer accepts member history")
        if self._generation is None:
            self._generation = generation
        elif self._generation != generation:
            raise ValueError("history transfer destination construction or generation changed")

    def _path(self, kind: str, identity: str) -> Path:
        return self._directory / (kind + "-" + hashlib.sha256(identity.encode()).hexdigest())

    @staticmethod
    def _write(path: Path, value: object) -> None:
        temporary = path.with_suffix(".pending")
        with os.fdopen(
            os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
        ) as out:
            out.write(canonical_json_bytes(value))
        temporary.replace(path)

    def accept(self, source: ClaimedProvenance, *, extent: str) -> MemberHistoryImport:
        self._current()
        if self._pending is not None:
            original, original_extent = self._pending
            if (
                original.preparation is not source.preparation
                or original.artifact != source.artifact
                or original_extent != extent
            ):
                raise RuntimeError(
                    "history transfer must receive its original pending selection "
                    "before another admission"
                )
        else:
            self._pending = source, extent
        imported, _proof, program = source.prepared_history_import(extent=extent)
        preparation = source.preparation
        assert preparation is not None and preparation.source is not None
        # Ordinals belong to this original source-program lifetime. They are not
        # source authority and are never borrowed by a replacement preparation.
        cursor_path = self._path("source", preparation.identity)
        cursors = {"objects": "0", "journals": "0"}
        if cursor_path.exists():
            value = require_canonical_json(cursor_path.read_bytes())
            if not isinstance(value, dict) or set(value) != set(cursors):
                raise ValueError("history transfer acknowledgement cursor fields changed")
            cursors = {key: str(parse_scalar("nonnegative", value[key])) for key in cursors}
        while object_page := program.object_page(after=int(cursors["objects"]), limit=64):
            for selected_object in object_page:
                preparation.require_current()
                acknowledged = self._path("object", selected_object.path)
                if not acknowledged.exists():
                    content = b"".join(preparation.source.read_structure(selected_object.path))
                    self.api.stage_collection_upload_session_history_structure(
                        self.collection_id, content
                    )
                    self._write(acknowledged, {"path": selected_object.path})
                cursors["objects"] = str(selected_object.ordinal)
                self._write(cursor_path, cursors)
        while journal_page := program.journal_page(after=int(cursors["journals"]), limit=64):
            for selected in journal_page:
                preparation.require_current()
                identity = canonical_json_bytes(selected.anchor.to_mapping()).decode()
                acknowledged = self._path("journal", identity)
                if not acknowledged.exists():
                    self._journal(source, selected.anchor)
                    self._write(acknowledged, selected.anchor.to_mapping())
                cursors["journals"] = str(selected.ordinal)
                self._write(cursor_path, cursors)
        preparation.require_current()
        self._current()
        self._pending = None
        return imported

    def _journal(self, source: ClaimedProvenance, selected: HistoryJournalAnchor) -> None:
        try:
            old = self.api.get_collection_upload_session_provenance_journal(
                self.collection_id, selected.journal_id
            )
        except NotFound:
            old = None
        if old is not None and old.state == "sealed" and old.bytes >= selected.prefix_bytes:
            if old.bytes == selected.prefix_bytes:
                if old.sha256 != selected.prefix_sha256:
                    raise ValueError("imported journal conflicts with an already accepted prefix")
                return
            # The same source journal may serve multiple exact selected prefixes.
            # Authenticate overlap, preserving each import's independent extent.
            digest = hashlib.sha256()
            remaining = selected.prefix_bytes
            with self.api.stream_collection_upload_session_provenance_journal(
                self.collection_id, selected.journal_id
            ) as chunks:
                for chunk in chunks:
                    prefix = chunk[:remaining]
                    digest.update(prefix)
                    remaining -= len(prefix)
                    if remaining == 0:
                        break
            if remaining or digest.hexdigest() != selected.prefix_sha256:
                raise ValueError("imported journal conflicts with an already accepted prefix")
            return
        expected_bytes = selected.prefix_bytes
        expected_sha256 = selected.prefix_sha256
        if old is not None and old.bytes > expected_bytes:
            # Reconcile an interrupted, previously declared longer transfer.
            expected_bytes, expected_sha256 = old.bytes, old.sha256

        status = self.api.create_collection_upload_session_provenance_journal(
            self.collection_id,
            selected.journal_id,
            byte_count=expected_bytes,
            sha256=expected_sha256,
            selection_role="history-dependency",
        )
        offset = status.accepted_bytes
        # Reconcile the original destination append offset, then read only its
        # missing immutable source suffix. Earlier accepted bytes are not replayed.
        for chunk in source.journal_range(selected.journal_id, start=offset, end=expected_bytes):
            status = self.api.append_collection_upload_session_provenance_journal(
                self.collection_id,
                selected.journal_id,
                offset=offset,
                content=chunk,
            )
            offset += len(chunk)
            if status.accepted_bytes != offset:
                raise ValueError("history transfer append changed the original accepted offset")
        if offset != expected_bytes:
            raise ValueError("history transfer source ended before its declared exact prefix")
        while True:
            status = self.api.seal_collection_upload_session_provenance_journal(
                self.collection_id, selected.journal_id
            )
            if status.state != "validating":
                break
        if status.state != "sealed" or (status.bytes, status.sha256) != (
            expected_bytes,
            expected_sha256,
        ):
            raise ValueError("history transfer did not receive its original exact sealed prefix")


__all__ = ["CanonicalHistoryTransfer"]
