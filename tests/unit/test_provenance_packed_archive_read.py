from __future__ import annotations

import hashlib
from collections import Counter
from contextlib import contextmanager
from dataclasses import replace

import pytest
from riverhog_archive_contracts import MemberHistoryBinding, provenance_structure_object_id
from riverhog_archive_contracts.provenance_packing import pack_provenance_objects

from tests.support.provenance_archive import archive_reader_fixture
from tests.unit.test_provenance_packed_metadata_index import _directory


@pytest.mark.parametrize("kind", ["server", "independent"])
@pytest.mark.parametrize("packing", ["structures", "all"])
def test_maintained_prepared_readers_resolve_exact_logical_bytes_from_root_bound_packs(
    tmp_path, monkeypatch, kind, packing
):
    source, logical, journal_id, text = archive_reader_fixture()
    root = source.scan().root
    binding = MemberHistoryBinding.from_mapping(next(source.iter_bindings()))
    structural = {}
    for path, body in logical.items():
        try:
            structural[provenance_structure_object_id(path)] = body
        except ValueError:
            pass
    selected = [
        (path, body)
        for path, body in logical.items()
        if path != "provenance/root.json.age"
        and (
            packing == "all" or path.startswith(("provenance/history/", "provenance/record-pages/"))
        )
    ]
    assert selected
    packs = list(pack_provenance_objects(selected, object_limit=2))
    identity, physical = _directory(packs)
    physical.update({path: body for path, body in logical.items() if path not in dict(selected)})
    root = replace(root, packing=identity)
    physical["provenance/root.json.age"] = root.to_json_bytes()
    calls = Counter()

    def read(path):
        calls[path] += 1
        yield physical[path]

    kwargs = dict(
        expected_root_sha256=hashlib.sha256(root.to_json_bytes()).hexdigest(),
        archive_generation=root.archive_generation,
        artifact_set_sha256=root.artifact_set_sha256,
    )
    if kind == "server":
        from riverhog_core import provenance_archive_read as reader_module
        from riverhog_core.provenance_archive_read import CanonicalProvenanceArchiveReader

        opened = []
        original_open = reader_module.os.open

        def record_open(path, *args, **kwargs):
            opened.append(str(path).rsplit("/", 1)[-1])
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(reader_module.os, "open", record_open)
        reader = CanonicalProvenanceArchiveReader(read, **kwargs)

        @contextmanager
        def prepare():
            with reader.cached() as cached:
                with cached.prepared() as prepared:
                    yield prepared

        context = prepare()
    else:
        from a_riverhog_recovery_tool._provenance_reader import CanonicalProvenanceArchiveReader

        context = CanonicalProvenanceArchiveReader(read, **kwargs).prepare(workspace=tmp_path)
    with context as reader:
        assert reader.scan().root == root
        assert list(reader.iter_journal_ids()) == [journal_id]
        assert b"".join(reader.iter_journal_range(journal_id)) == text.encode()
        assert MemberHistoryBinding.from_mapping(next(reader.iter_bindings())) == binding
        for object_id, content in structural.items():
            if kind == "server":
                assert reader.structure_object(object_id) == content
            else:
                from riverhog_archive_contracts import provenance_structure_object_path

                assert (
                    b"".join(reader.read_structure(provenance_structure_object_path(object_id)))
                    == content
                )
        # Repeated selections use keyed offsets and their own selected-byte
        # fixity. They do not fetch/decrypt the physical pack again.
        assert b"".join(reader.iter_journal_range(journal_id)) == text.encode()
    assert all(calls[descriptor.relative_path] == 1 for descriptor, _ in packs)
    assert all(calls[path] == 0 for path, _ in selected)
    if kind == "server":
        for descriptor, _ in packs:
            assert "pack-" + descriptor.identity + ".pending" in opened
            assert (
                hashlib.sha256(descriptor.relative_path.encode()).hexdigest() + ".pending"
                not in opened
            )


@pytest.mark.parametrize("kind", ["server", "independent"])
def test_reader_rejects_uncommitted_directory_before_any_packed_logical_read(tmp_path, kind):
    source, logical, _, _ = archive_reader_fixture()
    root = source.scan().root
    packs = list(
        pack_provenance_objects(
            (path, body) for path, body in logical.items() if path != "provenance/root.json.age"
        )
    )
    identity, physical = _directory(packs)
    root = replace(root, packing=replace(identity, sha256="0" * 64))
    physical["provenance/root.json.age"] = root.to_json_bytes()
    calls = Counter()

    def read(path):
        calls[path] += 1
        yield physical[path]

    kwargs = dict(
        expected_root_sha256=hashlib.sha256(root.to_json_bytes()).hexdigest(),
        archive_generation=root.archive_generation,
        artifact_set_sha256=root.artifact_set_sha256,
    )
    if kind == "server":
        from riverhog_core.provenance_archive_read import CanonicalProvenanceArchiveReader

        reader = CanonicalProvenanceArchiveReader(read, **kwargs)
        context = reader.prepared()
    else:
        from a_riverhog_recovery_tool._provenance_reader import CanonicalProvenanceArchiveReader

        context = CanonicalProvenanceArchiveReader(read, **kwargs).prepare(workspace=tmp_path)
    with pytest.raises(ValueError, match="root commitment"):
        with context as reader:
            list(reader.iter_journal_ids())
    assert all(calls[descriptor.relative_path] == 0 for descriptor, _ in packs)
