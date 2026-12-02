from __future__ import annotations

import hashlib
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import riverhog_core.provenance_archive_read as archive_read
import riverhog_core.scratch_workspace as scratch_workspace
from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT,
    MEMBER_HISTORY_IMPORTS_SCHEMA,
    MEMBER_HISTORY_ROOTS_SCHEMA,
    PROVENANCE_BINDINGS_FORMAT,
    RETAINED_HISTORY_EXTENT,
    HistoryJournalAnchor,
    MemberHistoryBinding,
    MemberHistoryDocument,
    MemberHistoryPrimary,
    MemberHistoryRoot,
    ProvenancePayload,
    ProvenanceRootDocument,
    ProvenanceTerminalDocument,
    ProvenanceVolumeDocument,
    RecordPage,
    RecordSetCommitment,
    binding_tree_commitment,
    format_archive_sequence,
    history_record_page_object_path,
    member_history_object_path,
    ordered_provenance_commitment,
    provenance_structure_identity,
)
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.provenance_archive_read import (
    CanonicalProvenanceArchiveReader,
    ProvenanceArchiveReadError,
)

from tests.support.provenance_archive import archive_reader_fixture


def test_root_bound_reader_streams_exact_journal_and_member_bindings() -> None:
    reader, _, journal_id, journal_text = archive_reader_fixture()
    assert reader.scan().volume_count == 3
    assert list(reader.iter_journal_ids()) == [journal_id]
    assert list(reader.iter_journal_headers()) == [
        (journal_id, len(journal_text.encode()), hashlib.sha256(journal_text.encode()).hexdigest())
    ]
    assert reader.journal_metadata(journal_id) == (
        len(journal_text.encode()),
        hashlib.sha256(journal_text.encode()).hexdigest(),
    )
    assert b"".join(reader.iter_journal_range(journal_id)) == journal_text.encode()
    assert (
        b"".join(reader.iter_journal_range(journal_id, offset=5, size=12))
        == (journal_text.encode()[5:17])
    )
    assert [row["artifact_id"] for row in reader.iter_bindings()] == ["c" * 64]


def test_root_bound_reader_rejects_changed_sequence_and_payload() -> None:
    reader, objects, journal_id, _ = archive_reader_fixture()
    payload_path = next(path for path in objects if path.startswith("provenance/payloads/"))
    objects[payload_path] = b"changed"
    with pytest.raises(ProvenanceArchiveReadError):
        list(reader.iter_bindings())
    reader, objects, journal_id, _ = archive_reader_fixture()
    objects["provenance/metadata/volume-" + "0" * 63 + "1.json.age"] = b"{}"
    with pytest.raises((ProvenanceArchiveReadError, ValueError)):
        list(reader.iter_journal_range(journal_id))


def test_content_addressed_history_read_authenticates_root_without_walking_journals() -> None:
    source, objects, _, _ = archive_reader_fixture()
    binding = MemberHistoryBinding.from_mapping(next(source.iter_bindings()))
    raw = objects[member_history_object_path(binding.history_sha256)]
    identity = provenance_structure_identity(raw)
    reads: list[str] = []

    def read_object(path: str):
        reads.append(path)
        yield objects[path]

    root = source.scan().root
    reader = CanonicalProvenanceArchiveReader(
        read_object,
        expected_root_sha256=root.identity,
        archive_generation=root.archive_generation,
        artifact_set_sha256=root.artifact_set_sha256,
    )
    assert reader.structure_object(identity.object_id) == raw
    assert reads == ["provenance/root.json.age", identity.relative_path]

    objects[identity.relative_path] = replace(
        MemberHistoryDocument.from_json_bytes(raw), bytes=8
    ).to_json_bytes()
    with pytest.raises(ProvenanceArchiveReadError, match="differs from its identity"):
        reader.structure_object(identity.object_id)
    objects[identity.relative_path] = raw
    objects["provenance/root.json.age"] = b"{}"
    with pytest.raises(ProvenanceArchiveReadError, match="root identity changed"):
        reader.structure_object(identity.object_id)


def test_prepared_reader_closes_partly_consumed_cursors_before_directory_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reader, _, _, _ = archive_reader_fixture()
    pending: list[TrackedCursor] = []

    class TrackedCursor(sqlite3.Cursor):
        explicitly_closed = False

        def close(self) -> None:
            super().close()
            self.explicitly_closed = True

    class TrackedConnection(sqlite3.Connection):
        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
            cursor = self.cursor(factory=TrackedCursor)
            assert isinstance(cursor, TrackedCursor)
            if sql.startswith("SELECT kind, body FROM volumes"):
                pending.append(cursor)
            return cursor.execute(sql, parameters)

    remove_directory = archive_read.ProvenanceMetadataIndex._remove_directory

    def checked_remove(owner: archive_read.ProvenanceMetadataIndex) -> None:
        assert pending and all(cursor.explicitly_closed for cursor in pending)
        remove_directory(owner)

    original_connect = sqlite3.connect

    def connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        return original_connect(*args, **kwargs, factory=TrackedConnection)

    monkeypatch.setattr(archive_read.sqlite3, "connect", connect)
    monkeypatch.setattr(archive_read.ProvenanceMetadataIndex, "_remove_directory", checked_remove)
    with reader.prepared():
        headers = reader.iter_journal_headers()
        next(headers)
        assert pending and not pending[0].explicitly_closed
    headers.close()


@pytest.mark.parametrize("interrupted", [False, True])
def test_prepared_journal_stream_hands_off_workers_and_cleans_scratch(
    interrupted: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader, _, journal_id, journal_text = archive_reader_fixture()
    scratch_paths: list[Path] = []
    original_directory = scratch_workspace.tempfile.mkdtemp

    def directory(*args: Any, **kwargs: Any) -> str:
        scratch = original_directory(*args, **kwargs)
        scratch_paths.append(Path(scratch))
        return scratch

    monkeypatch.setattr(scratch_workspace.tempfile, "mkdtemp", directory)

    def body():
        with reader.prepared():
            yield from reader.iter_journal_range(journal_id)

    stream = body()
    # A synchronous HTTP body advances serially, but successive calls may run
    # on different workers. Keep both workers alive to force that handoff.
    with ThreadPoolExecutor(max_workers=1) as first_worker:
        with ThreadPoolExecutor(max_workers=1) as second_worker:
            first = first_worker.submit(next, stream).result()
            assert first == journal_text.encode()[:12]
            assert scratch_paths and all(path.is_dir() for path in scratch_paths)
            if interrupted:
                second_worker.submit(stream.close).result()
            else:
                second = second_worker.submit(next, stream).result()
                assert first + second == journal_text.encode()
                done = object()
                assert second_worker.submit(next, stream, done).result() is done
    assert all(not path.exists() for path in scratch_paths)


def test_member_binding_tree_must_match_the_archived_binding_pages() -> None:
    reader, objects, _, _ = archive_reader_fixture()
    root = reader.scan().root
    for selected, valid in ((root.binding_tree_sha256, True), ("0" * 64, False)):
        amended = replace(root, binding_tree_sha256=selected)
        objects["provenance/root.json.age"] = amended.to_json_bytes()

        def read_object(path: str):
            yield objects[path]

        selected_reader = CanonicalProvenanceArchiveReader(
            read_object,
            expected_root_sha256=amended.identity,
            archive_generation=root.archive_generation,
            artifact_set_sha256=root.artifact_set_sha256,
        )
        if valid:
            assert selected_reader.binding_inclusion("c" * 64).target_index == 0
        else:
            with pytest.raises(ProvenanceArchiveReadError, match="differs from the root"):
                selected_reader.binding_inclusion("c" * 64)


def test_binding_pages_progress_across_the_bounded_archive_extent() -> None:
    generation = "a" * 64
    artifact_set = "b" * 64
    journal_id = "urn:uuid:11111111-1111-4111-8111-111111111111"
    bindings = [
        {
            "artifact_id": f"{index:064x}",
            "bytes": "7",
            "sha256": "a" * 64,
            "history_sha256": "f" * 64,
            "history_bytes": "512",
        }
        for index in range(513)
    ]
    pages = [bindings[:512], bindings[512:]]
    objects: dict[str, bytes] = {}
    descriptors: list[ProvenanceVolumeDocument] = []
    for sequence, page in enumerate(pages):
        payload = canonical_json_bytes({"format": PROVENANCE_BINDINGS_FORMAT, "bindings": page})
        descriptor = ProvenanceVolumeDocument(
            archive_generation=generation,
            artifact_set_sha256=artifact_set,
            sequence=sequence,
            payload=ProvenancePayload(
                "bindings", sequence, len(payload), hashlib.sha256(payload).hexdigest()
            ),
            first_artifact_id=page[0]["artifact_id"],
            last_artifact_id=page[-1]["artifact_id"],
            binding_count=len(page),
        )
        descriptors.append(descriptor)
        objects[descriptor.payload.path] = payload
        objects[descriptor.metadata_path] = descriptor.to_json_bytes()
    raw_journal = b"journal"
    journal = ProvenanceVolumeDocument(
        archive_generation=generation,
        artifact_set_sha256=artifact_set,
        sequence=2,
        payload=ProvenancePayload(
            "journal", 2, len(raw_journal), hashlib.sha256(raw_journal).hexdigest()
        ),
        journal_id=journal_id,
        journal_offset=0,
        journal_bytes=len(raw_journal),
        journal_sha256=hashlib.sha256(raw_journal).hexdigest(),
    )
    descriptors.append(journal)
    objects[journal.payload.path] = raw_journal
    objects[journal.metadata_path] = journal.to_json_bytes()
    terminal = ProvenanceTerminalDocument(generation, artifact_set, 3)
    objects[terminal.metadata_path] = terminal.to_json_bytes()
    root = ProvenanceRootDocument(
        generation,
        artifact_set,
        "urn:uuid:44444444-4444-4444-8444-444444444444",
        binding_count=513,
        binding_tree_sha256=binding_tree_commitment(
            MemberHistoryBinding.from_mapping(row) for row in bindings
        ).root_sha256,
        journal_count=1,
        ordered_volume_sha256=ordered_provenance_commitment((*descriptors, terminal)),
    )
    objects["provenance/root.json.age"] = root.to_json_bytes()

    def read_object(path: str):
        yield objects[path]

    reader = CanonicalProvenanceArchiveReader(
        read_object,
        expected_root_sha256=root.identity,
        archive_generation=generation,
        artifact_set_sha256=artifact_set,
    )
    assert [row["artifact_id"] for row in reader.iter_bindings()] == [
        row["artifact_id"] for row in bindings
    ]


@pytest.mark.parametrize("terminal_records", [False, True])
def test_member_history_requires_exact_root_and_terminal_pages(terminal_records) -> None:
    reader, objects, journal_id, _ = archive_reader_fixture()
    primary = HistoryJournalAnchor(
        journal_id=journal_id,
        through_entry_id="urn:uuid:33333333-3333-4333-8333-333333333333",
        through_sequence=0,
        through_json_sha256="d" * 64,
        prefix_sha256="e" * 64,
        prefix_bytes=9,
    )
    completion = replace(
        primary,
        journal_id="urn:uuid:55555555-5555-4555-8555-555555555555",
        prefix_sha256="f" * 64,
    )
    selected = (MemberHistoryRoot(primary, "bound"), MemberHistoryRoot(completion, "retained"))
    rows = tuple(
        {"key": root.key, "value": root.to_mapping()}
        for root in sorted(selected, key=lambda root: root.key)
    )
    commitment = RecordSetCommitment(MEMBER_HISTORY_ROOTS_SCHEMA)
    for row in rows:
        commitment.update(row["key"], row["value"])
    roots = commitment.ref()
    imports = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
    history = MemberHistoryDocument(
        artifact_id="c" * 64,
        bytes=7,
        sha256="a" * 64,
        primary=MemberHistoryPrimary(primary, "urn:uuid:22222222-2222-4222-8222-222222222222"),
        roots=roots,
        imports=imports,
    )
    raw = history.to_json_bytes()
    binding = MemberHistoryBinding(
        history.artifact_id,
        history.bytes,
        history.sha256,
        history.identity,
        len(raw),
    )
    objects[member_history_object_path(history.identity)] = raw
    root_data = history_record_page_object_path(roots.records_sha256, 0)
    objects[root_data] = RecordPage(roots, 0, rows, terminal_records).to_json_bytes()
    root_terminal = root_data
    if not terminal_records:
        root_terminal = history_record_page_object_path(roots.records_sha256, 1)
        objects[root_terminal] = RecordPage(roots, 1, (), True).to_json_bytes()
    objects[history_record_page_object_path(imports.records_sha256, 0)] = RecordPage(
        imports, 0, (), True
    ).to_json_bytes()

    assert reader.member_history(binding) == history
    assert list(reader.iter_selected_history_roots(binding, extent=BOUND_HISTORY_EXTENT)) == [
        selected[0]
    ]
    assert list(
        reader.iter_selected_history_roots(binding, extent=RETAINED_HISTORY_EXTENT)
    ) == sorted(selected, key=lambda root: root.key)
    del objects[root_terminal]
    with pytest.raises(KeyError):
        reader.member_history(binding)


def test_candidate_descriptor_closes_failed_source_iterator_before_returning():
    _, objects, _, _ = archive_reader_fixture()
    root = ProvenanceRootDocument.from_json_bytes(objects["provenance/root.json.age"])
    closed = []
    retained = []

    def read(path):
        try:
            if path.startswith("provenance/metadata/"):
                yield b"x" * (archive_read.PROVENANCE_METADATA_BYTES_MAX + 1)
            else:
                yield objects[path]
        finally:
            closed.append(path)

    def retained_read(path):
        iterator = read(path)
        retained.append(iterator)
        return iterator

    reader = CanonicalProvenanceArchiveReader(
        retained_read,
        expected_root_sha256=root.identity,
        archive_generation=root.archive_generation,
        artifact_set_sha256=root.artifact_set_sha256,
    )
    with pytest.raises(ProvenanceArchiveReadError, match="bounded contract"):
        reader.descriptor_at(0)
    assert closed == [
        "provenance/root.json.age",
        f"provenance/metadata/volume-{format_archive_sequence(0)}.json.age",
    ]
