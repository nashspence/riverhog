"""Disposable seek index for an exact verified archive metadata sequence."""

from __future__ import annotations

import shutil
import sqlite3
from collections.abc import Callable, Iterable, Iterator
from typing import Self

from riverhog_archive_contracts import (
    BindingTreeCommitment,
    MemberHistoryBinding,
    ProvenanceTerminalDocument,
    ProvenanceVolumeDocument,
    binding_tree_commitment,
    format_archive_sequence,
    indexed_binding_inclusion,
)
from riverhog_canonical_json import canonical_json_bytes, require_canonical_json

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
        self._volumes_ready = False
        self._binding_tree: BindingTreeCommitment | None = None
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
                "CREATE INDEX volume_kinds ON volumes(kind, sequence);",
                script=True,
            )
            self._run(
                "CREATE TABLE bindings(artifact TEXT PRIMARY KEY, ordinal TEXT, body BLOB);"
                "CREATE TABLE binding_subtrees(start TEXT, count TEXT, digest TEXT, "
                "PRIMARY KEY(start, count)) WITHOUT ROWID;",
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

    def finish_volumes(self) -> None:
        """Allow indexed descriptor reads after the complete root scan succeeds."""
        self.require_open()
        if self._ready:
            raise RuntimeError("provenance metadata index is sealed")
        self._volumes_ready = True

    def prepare_bindings(
        self,
        bindings: Iterable[MemberHistoryBinding],
        *,
        expected_count: int,
        expected_root_sha256: str,
    ) -> None:
        """Build the exact leaf and subtree seek index once before sealing."""
        self.require_open()
        if self._ready or self._binding_tree is not None or not self._volumes_ready:
            raise RuntimeError("member binding index cannot be prepared in this state")

        def leaves() -> Iterator[MemberHistoryBinding]:
            for ordinal, binding in enumerate(bindings):
                self._run(
                    "INSERT INTO bindings VALUES (?, ?, ?)",
                    (binding.artifact_id, str(ordinal), canonical_json_bytes(binding.to_mapping())),
                )
                yield binding

        def remember(start: int, count: int, digest: str) -> None:
            self._run(
                "INSERT INTO binding_subtrees VALUES (?, ?, ?)",
                (str(start), str(count), digest),
            )

        tree = binding_tree_commitment(leaves(), remember_subtree=remember)
        if (tree.count, tree.root_sha256) != (expected_count, expected_root_sha256):
            raise ValueError("member binding tree differs from the root")
        self._binding_tree = tree

    def _point(self, statement: str, parameters: tuple[object, ...]) -> tuple[object, ...] | None:
        self.require_open()
        with capacity_errors():
            cursor = self._db.execute(statement, parameters)
            self._cursors.add(cursor)
            try:
                row = cursor.fetchone()
                return None if row is None else tuple(row)
            finally:
                if not self._closing:
                    self._close_cursor(cursor)

    def binding(self, artifact_id: str) -> MemberHistoryBinding:
        if not self._ready or self._binding_tree is None:
            raise RuntimeError("member binding index is not ready")
        row = self._point("SELECT body FROM bindings WHERE artifact=?", (artifact_id,))
        if row is None:
            raise ValueError("member binding target is absent")
        raw = row[0]
        if not isinstance(raw, bytes):
            raise ValueError("member binding index lost its exact bounded record")
        return MemberHistoryBinding.from_mapping(require_canonical_json(raw))

    def binding_inclusion(self, artifact_id: str) -> BindingTreeCommitment:
        binding = self.binding(artifact_id)
        tree = self._binding_tree
        assert tree is not None
        selected = self._point("SELECT ordinal FROM bindings WHERE artifact=?", (artifact_id,))
        assert selected is not None
        ordinal = selected[0]
        if not isinstance(ordinal, str):
            raise ValueError("member binding index lost its canonical ordinal")

        def subtree(start: int, count: int) -> str:
            row = self._point(
                "SELECT digest FROM binding_subtrees WHERE start=? AND count=?",
                (str(start), str(count)),
            )
            if row is None:
                raise ValueError("member binding tree lost a verified subtree")
            return str(row[0])

        return indexed_binding_inclusion(
            binding,
            count=tree.count,
            index=int(ordinal),
            expected_root_sha256=tree.root_sha256,
            read_subtree=subtree,
        )

    def descriptors(
        self, *, journal_id: str | None = None, kind: str | None = None
    ) -> Iterator[Document]:
        self.require_open()
        if not self._ready and not self._volumes_ready:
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
