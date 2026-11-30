"""Reader-owned exact source preparation across one processing claim lifetime."""

from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
from collections.abc import Callable, Iterator
from pathlib import Path
from tempfile import mkdtemp
from typing import Any, Self
from uuid import uuid4

from riverhog_archive_contracts import (
    CollectionArchiveManifest,
    HistoryJournalAnchor,
    MemberHistoryDocument,
    MemberHistoryImport,
    SourceMemberHistoryBindingProof,
    member_history_object_path,
    provenance_structure_identity,
    source_binding_proof_object_path,
)
from riverhog_canonical_json import canonical_json_bytes, parse_scalar, require_canonical_json
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_protocol.collection_workflows import CollectionRootIdentity
from riverhog_protocol.history_preparation import (
    HISTORY_PREPARATION_CHUNK_BYTES,
    HISTORY_PREPARATION_FORMAT,
    HISTORY_PREPARATION_RECORD_BYTES,
    read_history_preparation_bytes,
)
from riverhog_provenance import (
    CanonicalCorpusValidator,
    HistoryFactProgram,
    JournalStore,
    iter_journal_frames,
)
from riverhog_provenance.history_source import PreparedHistorySource

from riverhog_client.processing.models import ClaimedArtifact


class ClaimedHistoryPreparation:
    """Immutable bytes/facts retained by the reader, with fresh borrowed authority.

    The response and every partially constructed Native owner are retained
    before admission work. Failure requires receiving those same originals;
    it never installs a complete preparation or substitutes another response.
    """

    def __init__(
        self,
        *,
        api: Callable[[], Any],
        root: CollectionRootIdentity,
        verify_root: Callable[[], None],
        heartbeat: Callable[[], None],
        connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_corpus_storage_open: Callable[[CanonicalCorpusValidator], None] | None = None,
        journal_connection_factory: Callable[..., sqlite3.Connection] | None = None,
        on_journal_storage_open: Callable[[JournalStore], None] | None = None,
        on_storage_open: Callable[[Self], None] | None = None,
    ) -> None:
        self._api, self.root = api, root
        self.identity = uuid4().hex
        self._verify_root, self._heartbeat = verify_root, heartbeat
        self._connection_factory = connection_factory
        self._on_corpus_storage_open = on_corpus_storage_open
        self._journal_connection_factory = journal_connection_factory
        self._on_journal_storage_open = on_journal_storage_open
        self._member: str | None = None
        self._scope: str | None = None
        self._ready = False
        self._failed = False
        self._closing = False
        self._received = False
        self._stream: Any = None
        self._file: Any = None
        self.source: PreparedHistorySource | None = None
        self._directory = Path(mkdtemp(prefix="riverhog-claimed-preparation-"))
        if on_storage_open is not None:
            on_storage_open(self)

    @property
    def cleanup_complete(self) -> bool:
        return self._received

    def require_current(self) -> None:
        if self._closing or self._failed:
            raise RuntimeError("claimed history preparation requires original receiving")
        if self._member is None:
            raise RuntimeError("claimed history preparation has no current member selection")
        self._heartbeat()
        self._verify_root()
        scope = self._api().require_collection_history_preparation(
            self.root.collection_id,
            archive_root_sha256=self.root.archive_root_sha256,
            artifact_id=self._member,
        )
        if (
            not isinstance(scope, str)
            or len(scope) != 64
            or any(c not in "0123456789abcdef" for c in scope)
        ):
            raise ValueError("source admission returned no exact current scope identity")
        if self._scope is None:
            self._scope = scope
        elif self._scope != scope:
            raise PermissionError("claimed history preparation source scope or principal changed")

    def _path(self, kind: str, key: str) -> Path:
        return self._directory / (kind + "-" + hashlib.sha256(key.encode()).hexdigest())

    def _install(self, path: Path, content: bytes) -> None:
        with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as out:
            out.write(content)
        path.chmod(0o400)

    def _object(self, path: str, content: bytes) -> None:
        if provenance_structure_identity(content).relative_path != path:
            raise ValueError("preparation structure changed its exact content identity")
        target = self._path("object", path)
        if not target.exists():
            self._install(target, content)

    def _read_object(self, path: str) -> Iterator[bytes]:
        with self._path("object", path).open("rb") as source:
            while chunk := source.read(128 * 1024):
                yield chunk

    def _read_journal(self, journal_id: str) -> Iterator[bytes]:
        with self._path("journal", journal_id).open("rb") as source:
            while chunk := source.read(128 * 1024):
                yield chunk

    def authorize(self, artifact: ClaimedArtifact) -> None:
        if artifact.root != self.root:
            raise ValueError("claimed preparation belongs to another exact source root")
        self._member = artifact.artifact_id
        self.require_current()
        if self._ready:
            return
        try:
            self._stream = self._api().stream_collection_history_preparation(
                self.root.collection_id, archive_root_sha256=self.root.archive_root_sha256
            )
            chunks = self._stream.__enter__()
            self._consume(chunks)
            self._stream.close()
            self._stream = None
            self.require_current()
            self._ready = True
        except BaseException:
            self._failed = True
            raise

    def _native_source(self) -> PreparedHistorySource:
        self.require_current()
        if self.source is None:

            def retain(source: PreparedHistorySource) -> None:
                self.source = source

            try:
                PreparedHistorySource(
                    read_structure=self._read_object,
                    read_journal=self._read_journal,
                    require_current=self.require_current,
                    member_role=COLLECTION_MEMBER_ROLE,
                    connection_factory=self._connection_factory,
                    on_corpus_storage_open=self._on_corpus_storage_open,
                    journal_connection_factory=self._journal_connection_factory,
                    on_journal_storage_open=self._on_journal_storage_open,
                    on_storage_open=retain,
                )
            except BaseException:
                self._failed = True
                raise
        assert self.source is not None
        return self.source

    def read_structure(self, path: str) -> Iterator[bytes]:
        self.require_current()
        yield from self._read_object(path)
        self.require_current()

    def _consume(self, chunks: Iterator[bytes]) -> None:
        digest, count = hashlib.sha256(), 0
        terminal = False
        header: dict[str, Any] | None = None
        previous_member: str | None = None
        previous_journal: str | None = None
        anchor: HistoryJournalAnchor | None = None
        journal_digest, journal_bytes = hashlib.sha256(), 0
        for frame in iter_journal_frames(chunks, max_entry_bytes=HISTORY_PREPARATION_RECORD_BYTES):
            self.require_current()
            value = frame.document
            kind = value.get("kind")
            if terminal:
                raise ValueError("history preparation has records after its terminal")
            if kind == "terminal":
                if (
                    set(value) != {"kind", "records", "sha256"}
                    or header is None
                    or anchor is not None
                    or parse_scalar("nonnegative", value["records"]) != count
                    or value["sha256"] != digest.hexdigest()
                ):
                    raise ValueError("history preparation terminal differs from received records")
                terminal = True
                continue
            digest.update(frame.encoded)
            count += 1
            if header is None:
                if (
                    set(value)
                    != {
                        "kind",
                        "format",
                        "source_identity",
                        "collection_id",
                        "archive_root_sha256",
                        "artifact_set_identity",
                        "scope_identity",
                    }
                    or kind != "root"
                    or value["format"] != HISTORY_PREPARATION_FORMAT
                    or value["collection_id"] != str(self.root.collection_id)
                    or value["archive_root_sha256"] != self.root.archive_root_sha256
                    or value["artifact_set_identity"] != self.root.artifact_set_identity
                    or value["scope_identity"] != self._scope
                ):
                    raise ValueError("history preparation differs from the claimed root")
                header = value
                continue
            if kind == "member" and anchor is None and set(value) == {"kind", "proof"}:
                raw = read_history_preparation_bytes(value["proof"])
                proof = SourceMemberHistoryBindingProof.from_json_bytes(raw)
                member = proof.binding.artifact_id
                archive = CollectionArchiveManifest.from_json_bytes(proof.archive_root)
                if (
                    proof.collection_id != self.root.collection_id
                    or hashlib.sha256(proof.archive_root).hexdigest()
                    != self.root.archive_root_sha256
                    or archive.artifact_set_sha256 != self.root.artifact_set_identity
                    or proof.source_identity != header["source_identity"]
                    or (previous_member is not None and member <= previous_member)
                ):
                    raise ValueError("prepared member proof differs from the exact root selection")
                self._install(self._path("member", member), raw)
                self._object(source_binding_proof_object_path(proof.identity), raw)
                previous_member = member
            elif (
                kind == "structure" and anchor is None and set(value) == {"kind", "path", "content"}
            ):
                self._object(value["path"], read_history_preparation_bytes(value["content"]))
            elif kind == "journal" and anchor is None and set(value) == {"kind", "anchor"}:
                anchor = HistoryJournalAnchor.from_mapping(value["anchor"])
                if previous_journal is not None and anchor.journal_id <= previous_journal:
                    raise ValueError("prepared journals are not unique and ordered")
                self._file = os.fdopen(
                    os.open(
                        self._path("journal", anchor.journal_id),
                        os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                        0o600,
                    ),
                    "wb",
                )
                journal_digest, journal_bytes = hashlib.sha256(), 0
            elif kind == "chunk" and anchor is not None and set(value) == {"kind", "content"}:
                raw = read_history_preparation_bytes(
                    value["content"], maximum=HISTORY_PREPARATION_CHUNK_BYTES
                )
                journal_bytes += len(raw)
                if not raw or journal_bytes > anchor.prefix_bytes:
                    raise ValueError("prepared journal exceeds its exact selected prefix")
                self._file.write(raw)
                journal_digest.update(raw)
            elif kind == "journal-end" and anchor is not None and set(value) == {"kind"}:
                if (
                    journal_bytes != anchor.prefix_bytes
                    or journal_digest.hexdigest() != anchor.prefix_sha256
                ):
                    raise ValueError("prepared journal differs from its exact selected prefix")
                self._file.close()
                self._file = None
                self._path("journal", anchor.journal_id).chmod(0o400)
                self._install(
                    self._path("anchor", anchor.journal_id),
                    canonical_json_bytes(anchor.to_mapping()),
                )
                previous_journal, anchor = anchor.journal_id, None
            else:
                raise ValueError("history preparation record is out of order or has invalid fields")
        if not terminal:
            raise ValueError("history preparation has no exact terminal")

    def member(
        self, artifact: ClaimedArtifact
    ) -> tuple[SourceMemberHistoryBindingProof, MemberHistoryDocument]:
        self.authorize(artifact)
        proof = SourceMemberHistoryBindingProof.from_json_bytes(
            self._path("member", artifact.artifact_id).read_bytes()
        )
        binding = proof.binding
        if (binding.artifact_id, binding.bytes, binding.sha256) != (
            artifact.artifact_id,
            artifact.bytes,
            artifact.sha256,
        ):
            raise ValueError("prepared history differs from the selected exact artifact")
        descriptor = binding.verify_descriptor(
            b"".join(self._read_object(member_history_object_path(binding.history_sha256)))
        )
        self.require_current()
        return proof, descriptor

    def admit(
        self, artifact: ClaimedArtifact, extent: str
    ) -> tuple[MemberHistoryImport, SourceMemberHistoryBindingProof, HistoryFactProgram]:
        proof, descriptor = self.member(artifact)
        source = self._native_source()
        imported = MemberHistoryImport.from_mapping(
            {
                "source": {
                    "identity": proof.source_identity,
                    "collection_id": str(proof.collection_id),
                    "archive_root_sha256": self.root.archive_root_sha256,
                    "artifact_set_identity": self.root.artifact_set_identity,
                    "artifact_id": artifact.artifact_id,
                },
                "history_sha256": proof.binding.history_sha256,
                "source_binding_proof_sha256": proof.identity,
                "extent": extent,
                "input_state": source.primary_state(descriptor),
            }
        )
        program = source.corpus.history_facts()
        program.admit_import(imported, source)
        self.require_current()
        return imported, proof, program

    def journal_prefix(self, journal_id: str, byte_count: int) -> Iterator[bytes]:
        yield from self.journal_range(journal_id, start=0, end=byte_count)

    def journal_range(self, journal_id: str, *, start: int, end: int) -> Iterator[bytes]:
        self.require_current()
        # Native transfer selects an independently admitted exact anchor; this
        # byte reader never supplies bytes beyond the captured source prefix.
        anchor = HistoryJournalAnchor.from_mapping(
            require_canonical_json(self._path("anchor", journal_id).read_bytes())
        )
        if not 0 <= start <= end <= anchor.prefix_bytes:
            raise ValueError("transfer requests an unprepared source prefix")
        remaining = end - start
        with self._path("journal", journal_id).open("rb") as source:
            source.seek(start)
            while remaining:
                self.require_current()
                chunk = source.read(min(128 * 1024, remaining))
                if not chunk:
                    raise ValueError("prepared transfer source is incomplete")
                remaining -= len(chunk)
                yield chunk

    def close(self) -> None:
        self._closing = True
        if self._stream is not None:
            self._stream.close()
            self._stream = None
        if self._file is not None:
            self._file.close()
            self._file = None
        if self.source is not None:
            self.source.close()
            self.source = None
        if not self._received:
            shutil.rmtree(self._directory)
            self._received = True
