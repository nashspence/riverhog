"""Owned immutable source bytes and fresh providers for shared history facts.

The application supplies current source admission on every use. This owner
retains accepted bytes and Native facts, never a Session, principal, permission
receipt, destination acknowledgement or transitive membership union.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from tempfile import mkdtemp
from typing import Any, Self, cast

from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryDocument
from riverhog_canonical_json import canonical_json_bytes, require_canonical_json

from .constants import PROVENANCE_JOURNAL_ENTRY_BYTES_MAX
from .corpus import CanonicalCorpusValidator
from .corpus_source import CorpusSnapshotView
from .journal import validate_journal_chunks
from .journal_store import JournalStore


class PreparedHistorySource:
    """One caller-owned source lifetime with bounded reads and original receiving.

    Every journal is read and indexed once. Its exact accepted prefix and raw
    facts survive later additions; fresh views always use the current complete
    endpoint. In particular no stale corpus-wide view is retained across ingest.
    """

    def __init__(
        self,
        *,
        read_structure: Callable[[str], Iterator[bytes]],
        read_journal: Callable[[str], Iterator[bytes]],
        require_current: Callable[[], None],
        member_role: str,
        connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_corpus_storage_open: Callable[[CanonicalCorpusValidator], None] | None = None,
        journal_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_journal_storage_open: Callable[[JournalStore], None] | None = None,
        on_storage_open: Callable[[Self], None] | None = None,
    ) -> None:
        self._read_structure = read_structure
        self._read_journal = read_journal
        self._current = require_current
        self.member_role = member_role
        self._journal_connection_factory = journal_connection_factory
        self._on_journal_storage_open = on_journal_storage_open
        self._closing = False
        self._received = False
        self._corpus: CanonicalCorpusValidator | None = None
        self._stores: list[JournalStore] = []
        self._streams: list[Iterator[bytes]] = []
        self._failed_connection_directories: list[Path] = []
        self._directory: Path | None = None
        try:
            if on_storage_open is not None:
                on_storage_open(self)
            self._directory = Path(mkdtemp(prefix="riverhog-prepared-history-"))

            def retain(corpus: CanonicalCorpusValidator) -> None:
                self._corpus = corpus
                if on_corpus_storage_open is not None:
                    on_corpus_storage_open(corpus)

            def connect(database: Path, **options: Any) -> sqlite3.Connection:
                # Serialized HTTP iterations may move between worker threads;
                # this original owner retains the connection across the handoff.
                # Native ordering also supplies its own SQLite transaction mode.
                options["check_same_thread"] = False
                try:
                    if connection_factory is not None:
                        return connection_factory(database, **options)
                    return cast(sqlite3.Connection, sqlite3.connect(database, **options))
                except BaseException:
                    self._closing = True
                    if connection_factory is None:
                        # Native delegates an unreturned connection's private
                        # namespace to its factory. Retain that exact directory
                        # until the original corpus has received; never remove
                        # storage from an auxiliary connection's failure path.
                        self._failed_connection_directories.append(Path(database).parent)
                    raise

            CanonicalCorpusValidator(connection_factory=connect, on_storage_open=retain)
            self.require_current()
        except BaseException:
            if self._corpus is not None and self._corpus.requires_receiving:
                self._closing = True
            else:
                self.close()
            raise

    @property
    def corpus(self) -> CanonicalCorpusValidator:
        self.require_current()
        if self._corpus is None:
            raise RuntimeError("prepared history has no received corpus constructor")
        return self._corpus

    @property
    def cleanup_complete(self) -> bool:
        return self._received

    def require_current(self) -> None:
        if self._closing:
            raise RuntimeError("prepared history source requires original receiving")
        self._current()

    def _path(self, journal_id: str, suffix: str) -> Path:
        if self._directory is None:
            raise RuntimeError("prepared history source has no original directory")
        return self._directory / (hashlib.sha256(journal_id.encode()).hexdigest() + suffix)

    def _receive(self, stream: Iterator[bytes]) -> None:
        close = getattr(stream, "close", None)
        if close is not None:
            try:
                close()
            except BaseException:
                self._closing = True
                raise
        self._streams.remove(stream)

    def _guarded(self, chunks: Iterator[bytes]) -> Iterator[bytes]:
        self._streams.append(chunks)
        try:
            for chunk in chunks:
                self.require_current()
                yield chunk
            self.require_current()
        finally:
            self._receive(chunks)

    def read_structure(self, path: str) -> Iterator[bytes]:
        self.require_current()
        yield from self._guarded(iter(self._read_structure(path)))

    def _source(self, journal_id: str) -> HistoryJournalAnchor:
        self.require_current()
        anchor_path = self._path(journal_id, ".anchor")
        if anchor_path.exists():
            anchor = HistoryJournalAnchor.from_mapping(
                require_canonical_json(anchor_path.read_bytes())
            )
            if anchor.journal_id != journal_id:
                raise ValueError("prepared source endpoint names another journal")
            self.corpus.require_source_endpoint(anchor)
            return anchor
        pending = self._path(journal_id, ".pending")
        target = self._path(journal_id, ".journal")

        def captured() -> Iterator[bytes]:
            with os.fdopen(
                os.open(pending, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
            ) as out:
                for chunk in self._guarded(iter(self._read_journal(journal_id))):
                    out.write(chunk)
                    yield chunk
                out.flush()

        def retain(store: JournalStore) -> None:
            self._stores.append(store)
            if self._on_journal_storage_open is not None:
                self._on_journal_storage_open(store)

        try:
            with validate_journal_chunks(
                captured(),
                require_profiles=False,
                connection_factory=self._journal_connection_factory,
                on_storage_open=retain,
            ) as summary:
                if summary.journal_id != journal_id:
                    raise ValueError("prepared source returned another journal")
                while not self.corpus.advance_source(summary, frame_budget=64).complete:
                    self.require_current()
                anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
                self.require_current()
            self._stores = [store for store in self._stores if not store.cleanup_complete]
            pending.replace(target)
            target.chmod(0o400)
            anchor_path.write_bytes(canonical_json_bytes(anchor.to_mapping()))
            anchor_path.chmod(0o400)
            return anchor
        except BaseException:
            # A failed admission is never replaced by a newly constructed source.
            # The owner retains all original constructors/streams until close.
            self._closing = True
            raise

    def snapshot(self, anchor: HistoryJournalAnchor) -> CorpusSnapshotView:
        complete = self._source(anchor.journal_id)
        view = self.corpus.completed_source(complete).snapshot(anchor)
        self.require_current()
        return view

    def reference_anchor(self, reference: Mapping[str, Any]) -> HistoryJournalAnchor:
        journal_id = reference.get("journal_id")
        if not isinstance(journal_id, str):
            raise ValueError("history reference has no exact external journal")
        complete = self._source(journal_id)
        with self.corpus.completed_source(complete) as source:
            result = source.reference_anchor(reference)
        self.require_current()
        return result

    def primary_state(self, descriptor: MemberHistoryDocument) -> Mapping[str, Any]:
        self.snapshot(descriptor.primary.journal).require_current()
        result = self.corpus.selected_delivery_support(
            binding={"artifact_id": descriptor.artifact_id, **descriptor.primary.to_mapping()},
            artifact_id=descriptor.artifact_id,
            byte_count=descriptor.bytes,
            sha256=descriptor.sha256,
            member_role=self.member_role,
            metadata_byte_budget=PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
        ).state_reference
        self.require_current()
        return result

    def journal_prefix(self, anchor: HistoryJournalAnchor) -> Iterator[bytes]:
        self.snapshot(anchor).require_current()
        remaining = anchor.prefix_bytes
        with self._path(anchor.journal_id, ".journal").open("rb") as source:
            while remaining:
                self.require_current()
                chunk = source.read(min(128 * 1024, remaining))
                if not chunk:
                    raise ValueError("prepared source lost selected journal bytes")
                remaining -= len(chunk)
                yield chunk
        self.require_current()

    def close(self) -> None:
        self._closing = True
        while self._streams:
            self._receive(self._streams[-1])
        while self._stores:
            self._stores[-1].close()
            self._stores.pop()
        if self._corpus is not None:
            self._corpus.close()
            self._corpus = None
        while self._failed_connection_directories:
            directory = self._failed_connection_directories[-1]
            try:
                shutil.rmtree(directory)
            except FileNotFoundError:
                if directory.exists():
                    raise
            self._failed_connection_directories.pop()
        if not self._received:
            if self._directory is not None:
                shutil.rmtree(self._directory)
            self._received = True


__all__ = ["PreparedHistorySource"]
