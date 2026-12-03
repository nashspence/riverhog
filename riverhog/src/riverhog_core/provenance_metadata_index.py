"""Disposable seek index for an exact verified archive metadata sequence."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import threading
from collections.abc import Callable, Iterator
from typing import Any, BinaryIO, Self, cast

from riverhog_archive_contracts import (
    ProvenanceTerminalDocument,
    ProvenanceVolumeDocument,
    format_archive_sequence,
)
from riverhog_archive_contracts.provenance_packing import (
    ProvenancePackDescriptor,
    ProvenancePackIndexIdentity,
    VerifiedProvenancePack,
    read_provenance_pack_directory,
)
from riverhog_canonical_json import canonical_json_bytes

from riverhog_core.scratch_workspace import capacity_errors, create_scratch_directory

Document = ProvenanceVolumeDocument | ProvenanceTerminalDocument


class ProvenanceMetadataIndex:
    """Retain actual cursors, connection and private scratch until confirmed close.

    A supplied factory owns any connection and directory it fails to return.
    The index is a disposable projection; only the caller's complete verified
    archive scan can make it ready for reads.
    """

    def __init__(
        self,
        *,
        connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_storage_open: Callable[[Self], None] | None = None,
    ) -> None:
        self._closing = False
        self._connection_closed = False
        self._directory_removed = False
        self._ready = False
        self._pack_lock = threading.RLock()
        self._packs_ready = False
        self._pack_identity: ProvenancePackIndexIdentity | None = None
        self._streams: list[Iterator[bytes]] = []
        self._files: set[BinaryIO] = set()
        self._cursors: set[sqlite3.Cursor] = set()
        self._root = create_scratch_directory(prefix="riverhog-provenance-metadata-")
        connect = sqlite3.connect if connection_factory is None else connection_factory
        try:
            with capacity_errors():
                self._db = connect(self._root / "metadata.sqlite3", check_same_thread=False)
        except BaseException:
            if connection_factory is None:
                self._remove_directory()
            raise
        try:
            if on_storage_open is not None:
                on_storage_open(self)
            self.require_open()
            self._run(
                "PRAGMA cache_size = -512; PRAGMA temp_store = FILE; "
                "CREATE TABLE volumes(sequence TEXT PRIMARY KEY, kind TEXT, "
                "journal TEXT, body BLOB); "
                "CREATE INDEX volume_journals ON volumes(journal, sequence); "
                "CREATE TABLE packs(identity TEXT PRIMARY KEY, body BLOB); "
                "CREATE TABLE packed_objects(path TEXT PRIMARY KEY, pack_id TEXT, "
                "offset INTEGER, bytes INTEGER, sha256 TEXT); "
                "CREATE INDEX volume_kinds ON volumes(kind, sequence);",
                script=True,
            )
        except BaseException:
            if not self._closing:
                self.close()
            raise

    @property
    def closing(self) -> bool:
        return self._closing

    @property
    def cleanup_complete(self) -> bool:
        return self._directory_removed

    def require_open(self) -> None:
        if self._closing:
            raise RuntimeError("provenance metadata index is closed")

    def __enter__(self) -> Self:
        self.require_open()
        return self

    def __exit__(self, *_exc: object) -> None:
        if not self._closing:
            self.close()

    def _remove_directory(self) -> None:
        with capacity_errors():
            try:
                shutil.rmtree(self._root)
            except FileNotFoundError:
                if self._root.exists():
                    raise

    def _close_cursor(self, cursor: sqlite3.Cursor) -> None:
        if cursor in self._cursors:
            try:
                cursor.close()
            except BaseException:
                self._closing = True
                raise
            self._cursors.remove(cursor)

    def close(self) -> None:
        self._closing = True
        with self._pack_lock:
            self._close_storage()

    def _close_storage(self) -> None:
        for stream in tuple(self._streams):
            self._close_stream(stream)
        for output in tuple(self._files):
            self._close_file(output)
        with capacity_errors():
            for cursor in tuple(self._cursors):
                self._close_cursor(cursor)
            if not self._connection_closed:
                self._db.close()
                self._connection_closed = True
            if not self._directory_removed:
                self._remove_directory()
                self._directory_removed = True

    def _run(
        self, statement: str, parameters: tuple[object, ...] = (), *, script: bool = False
    ) -> None:
        self.require_open()
        with capacity_errors():
            cursor = (
                self._db.executescript(statement)
                if script
                else self._db.execute(statement, parameters)
            )
            self._cursors.add(cursor)
            try:
                self.require_open()
            finally:
                if not self._closing:
                    self._close_cursor(cursor)
            self.require_open()

    def _one(self, statement: str, parameters: tuple[object, ...]) -> tuple[Any, ...] | None:
        self.require_open()
        cursor = self._db.execute(statement, parameters)
        self._cursors.add(cursor)
        try:
            self.require_open()
            row = cast(tuple[Any, ...] | None, cursor.fetchone())
        finally:
            if not self._closing:
                self._close_cursor(cursor)
        self.require_open()
        return row

    def _close_stream(self, stream: Iterator[bytes]) -> None:
        if any(original is stream for original in self._streams):
            try:
                close = getattr(stream, "close", None)
                if close is not None:
                    close()
            except BaseException:
                self._closing = True
                raise
            self._streams = [original for original in self._streams if original is not stream]

    def _close_file(self, stream: BinaryIO) -> None:
        if stream in self._files:
            try:
                stream.close()
            except BaseException:
                self._closing = True
                raise
            self._files.remove(stream)

    def original_object(
        self, read_object: Callable[[str], Iterator[bytes]], path: str
    ) -> Iterator[bytes]:
        """Retain the actual source iterator through an unconfirmed helper close."""
        self.require_open()
        stream = read_object(path)
        self._streams.append(stream)
        try:
            yield from stream
        finally:
            self._close_stream(stream)

    def prepare_packs(
        self,
        identity: ProvenancePackIndexIdentity | None,
        read_object: Callable[[str], Iterator[bytes]],
    ) -> None:
        self.require_open()
        if self._packs_ready:
            if identity != self._pack_identity:
                raise ValueError("provenance pack directory changed its selected root")
            return
        if identity is not None:
            read_provenance_pack_directory(
                identity,
                lambda path: self.original_object(read_object, path),
                self._remember_pack,
            )
        self._pack_identity = identity
        self._packs_ready = True

    def _remember_pack(self, descriptor: ProvenancePackDescriptor) -> None:
        self.require_open()
        if self._packs_ready or self._ready:
            raise RuntimeError("provenance pack directory is sealed")
        self._run(
            "INSERT INTO packs VALUES (?, ?)",
            (descriptor.identity, canonical_json_bytes(descriptor.to_mapping())),
        )
        for item in descriptor.objects:
            self._run(
                "INSERT INTO packed_objects VALUES (?, ?, ?, ?, ?)",
                (item.relative_path, descriptor.identity, item.offset, item.bytes, item.sha256),
            )

    @property
    def packing_selected(self) -> bool:
        self.require_open()
        return self._packs_ready and self._pack_identity is not None

    def packed_object(
        self, path: str, read_object: Callable[[str], Iterator[bytes]]
    ) -> bytes | None:
        with self._pack_lock:
            return self._packed_object(path, read_object)

    def _packed_object(
        self, path: str, read_object: Callable[[str], Iterator[bytes]]
    ) -> bytes | None:
        """Seek a root-bound item; materialize each physical container only once.

        Protected attempt-owned snapshots preserve verified immutable bytes, not
        a claim that external ciphertext has remained current. A fresh index
        reopens the source. Each returned slice still verifies its own fixity.
        """
        self.require_open()
        if not self._packs_ready:
            raise RuntimeError("provenance pack directory is not ready")
        row = self._one(
            "SELECT pack_id, offset, bytes, sha256 FROM packed_objects WHERE path = ?", (path,)
        )
        if row is None:
            return None
        pack_id, offset, size, sha256 = row
        target = self._root / ("pack-" + pack_id)
        if not target.exists():
            selected = self._one("SELECT body FROM packs WHERE identity = ?", (pack_id,))
            if selected is None:
                raise ValueError("provenance pack directory has no physical descriptor")
            descriptor = ProvenancePackDescriptor.from_mapping(json.loads(selected[0]))
            if descriptor.identity != pack_id:
                raise ValueError("provenance pack directory physical identity changed")
            verified = VerifiedProvenancePack.read(
                descriptor, self.original_object(read_object, descriptor.relative_path)
            )
            self.require_open()
            pending = target.with_suffix(".pending")
            output = os.fdopen(os.open(pending, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb")
            self._files.add(output)
            try:
                for item in descriptor.objects:
                    content = verified.object_bytes(item.relative_path)
                    if output.write(content) != len(content):
                        raise OSError("provenance pack snapshot write is incomplete")
                output.flush()
            finally:
                self._close_file(output)
            self.require_open()
            pending.replace(target)
        source = target.open("rb")
        self._files.add(source)
        try:
            source.seek(offset)
            content = cast(bytes, source.read(size))
            if len(content) != size or hashlib.sha256(content).hexdigest() != sha256:
                raise ValueError("provenance pack snapshot differs from its logical identity")
        finally:
            self._close_file(source)
        self.require_open()
        return content

    def remember(self, document: Document) -> None:
        self.require_open()
        if self._ready:
            raise RuntimeError("provenance metadata index is sealed")
        if isinstance(document, ProvenanceTerminalDocument):
            kind, journal_id = "terminal", None
        else:
            kind, journal_id = document.payload.kind, document.journal_id
        self._run(
            "INSERT INTO volumes VALUES (?, ?, ?, ?)",
            (
                format_archive_sequence(document.sequence),
                kind,
                journal_id,
                document.to_json_bytes(),
            ),
        )

    def seal(self) -> None:
        self.require_open()
        with capacity_errors():
            self._db.commit()
            self.require_open()
            self._run("PRAGMA query_only = ON")
            self._ready = True

    def descriptors(
        self, *, journal_id: str | None = None, kind: str | None = None
    ) -> Iterator[Document]:
        self.require_open()
        if not self._ready:
            raise RuntimeError("provenance metadata index is not ready")
        filters = []
        values = []
        if journal_id is not None:
            filters.append("journal = ?")
            values.append(journal_id)
        if kind is not None:
            filters.append("kind = ?")
            values.append(kind)
        where = " WHERE " + " AND ".join(filters) if filters else ""
        with capacity_errors():
            cursor = self._db.execute(
                "SELECT kind, body FROM volumes" + where + " ORDER BY sequence", values
            )
            self._cursors.add(cursor)
            try:
                while True:
                    self.require_open()
                    row = cursor.fetchone()
                    self.require_open()
                    if row is None:
                        break
                    selected_kind, raw = row
                    document = (
                        ProvenanceTerminalDocument.from_json_bytes(raw)
                        if selected_kind == "terminal"
                        else ProvenanceVolumeDocument.from_json_bytes(raw)
                    )
                    self.require_open()
                    yield document
            finally:
                if not self._closing:
                    self._close_cursor(cursor)
