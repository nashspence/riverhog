from __future__ import annotations

import hashlib
import sqlite3
from collections import Counter

import pytest
from riverhog_archive_contracts.provenance_packing import (
    PROVENANCE_PACK_INDEX_DOMAIN,
    ProvenancePackIndexIdentity,
    ProvenancePackIndexPage,
    iter_provenance_pack_index_pages,
    pack_provenance_objects,
    provenance_pack_index_object_path,
    update_provenance_pack_index_commitment,
)


@pytest.fixture(params=["server", "independent"])
def index_module(request):
    if request.param == "server":
        from riverhog_core import provenance_metadata_index as module
    else:
        from a_riverhog_recovery_tool import _provenance_index as module
    return module


def _index(module, tmp_path):
    if module.__name__.startswith("riverhog_core"):
        return module.ProvenanceMetadataIndex()
    return module.ProvenanceMetadataIndex(tmp_path)


def _objects(count=8):
    objects = []
    for ordinal in range(count):
        body = (f"original-logical-object-{ordinal}:" * 3).encode()
        digest = hashlib.sha256(body).hexdigest()
        objects.append((f"provenance/payloads/{digest[:2]}/{digest}.bin.age", body))
    return objects


def _directory(packs):
    objects = {descriptor.relative_path: body for descriptor, body in packs}
    digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
    pages = list(iter_provenance_pack_index_pages(descriptor for descriptor, _ in packs))
    for page in pages:
        objects[provenance_pack_index_object_path(page.sequence)] = page.to_json_bytes()
        update_provenance_pack_index_commitment(digest, page)
    return ProvenancePackIndexIdentity(len(pages), digest.hexdigest()), objects


@pytest.mark.parametrize("count", [1, 8, 32])
def test_actual_pack_snapshots_read_one_physical_source_and_hash_only_selected_slices_afterward(
    tmp_path, monkeypatch, index_module, count
):
    logical = _objects(count)
    packs = list(pack_provenance_objects(logical))
    identity, physical = _directory(packs)
    calls = Counter()

    def read(path):
        calls[path] += 1
        yield physical[path]

    index = _index(index_module, tmp_path)
    try:
        with pytest.raises(RuntimeError, match="directory is not ready"):
            index.packed_object(logical[0][0], read)
        index.prepare_packs(identity, read)
        # Metadata and locator snapshots share their existing owner. Sealing
        # SQLite read-only still permits protected, bounded physical snapshots.
        index.seal()
        assert index.packed_object(logical[0][0], read) == logical[0][1]
        sha256 = hashlib.sha256
        hashed = []

        def counted(value=b""):
            hashed.append(len(value))
            return sha256(value)

        with monkeypatch.context() as patch:
            patch.setattr(index_module.hashlib, "sha256", counted)
            for path, content in logical:
                assert index.packed_object(path, read) == content
        assert sum(hashed) == sum(len(content) for _, content in logical)
        assert calls[packs[0][0].relative_path] == 1
        assert calls[provenance_pack_index_object_path(0)] == 1
        assert index.packed_object("unmapped", read) is None
    finally:
        index.close()
    assert not index._root.exists()


def test_directory_prefix_cannot_grant_reads_before_exact_root_commitment(tmp_path, index_module):
    logical = _objects()
    identity, physical = _directory(list(pack_provenance_objects(logical)))
    index = _index(index_module, tmp_path)
    try:
        wrong = ProvenancePackIndexIdentity(identity.pages, "0" * 64)
        with pytest.raises(ValueError, match="root commitment"):
            index.prepare_packs(wrong, lambda path: iter([physical[path]]))
        with pytest.raises(RuntimeError, match="directory is not ready"):
            index.packed_object(logical[0][0], lambda path: iter([physical[path]]))
    finally:
        index.close()


def test_cross_page_duplicate_logical_paths_fail_in_keyed_projection(tmp_path, index_module):
    logical = _objects(3)
    first = list(pack_provenance_objects(logical[:2]))[0][0]
    second = list(pack_provenance_objects(logical[1:]))[0][0]
    pages = [ProvenancePackIndexPage(0, (first,)), ProvenancePackIndexPage(1, (second,))]
    digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
    physical = {}
    for page in pages:
        physical[provenance_pack_index_object_path(page.sequence)] = page.to_json_bytes()
        update_provenance_pack_index_commitment(digest, page)
    index = _index(index_module, tmp_path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            index.prepare_packs(
                ProvenancePackIndexIdentity(2, digest.hexdigest()),
                lambda path: iter([physical[path]]),
            )
        with pytest.raises(RuntimeError, match="directory is not ready"):
            index.packed_object(logical[0][0], lambda path: iter([physical[path]]))
    finally:
        index.close()


def test_attempt_snapshot_is_explicit_and_new_attempt_rechecks_original_source(
    tmp_path, index_module
):
    logical = _objects(2)
    packs = list(pack_provenance_objects(logical))
    identity, physical = _directory(packs)

    def read(path):
        return iter([physical[path]])

    index = _index(index_module, tmp_path)
    try:
        index.prepare_packs(identity, read)
        assert index.packed_object(logical[0][0], read) == logical[0][1]
        physical[packs[0][0].relative_path] = b"corrupt physical replacement"
        assert index.packed_object(logical[1][0], read) == logical[1][1]
        target = index._root / ("pack-" + packs[0][0].identity)
        target.write_bytes(b"x" * packs[0][0].bytes)
        with pytest.raises(ValueError, match="snapshot differs"):
            index.packed_object(logical[1][0], read)
    finally:
        index.close()
    fresh = _index(index_module, tmp_path)
    try:
        fresh.prepare_packs(identity, read)
        with pytest.raises(ValueError):
            fresh.packed_object(logical[0][0], read)
    finally:
        fresh.close()


@pytest.mark.parametrize("phase", ["directory", "container"])
def test_uncertain_source_close_retains_actual_iterator_and_refuses_snapshot_installation(
    tmp_path, index_module, phase
):
    logical = _objects(2)
    packs = list(pack_provenance_objects(logical))
    identity, physical = _directory(packs)
    originals = []

    class Source:
        def __init__(self, content):
            self.parts = iter([content])
            self.closes = 0

        def __iter__(self):
            return self

        def __next__(self):
            return next(self.parts)

        def close(self):
            self.closes += 1
            if self.closes == 1:
                raise OSError("original input close unconfirmed")

    def read(path):
        selected = ("pack-index" in path) == (phase == "directory")
        if selected:
            original = Source(physical[path])
            originals.append(original)
            return original
        return iter([physical[path]])

    index = _index(index_module, tmp_path)
    try:
        with pytest.raises(OSError, match="input close unconfirmed"):
            index.prepare_packs(identity, read)
            index.packed_object(logical[0][0], read)
        assert len(originals) == 1 and index._streams == originals
        assert not (index._root / ("pack-" + packs[0][0].identity)).exists()
        with pytest.raises(RuntimeError, match="closed"):
            index.packed_object(logical[0][0], read)
    finally:
        index.close()
    assert originals[0].closes == 2 and not index._root.exists()


def test_uncertain_snapshot_file_close_retains_original_handle_and_protected_workspace(
    tmp_path, monkeypatch, index_module
):
    logical = _objects(2)
    packs = list(pack_provenance_objects(logical))
    identity, physical = _directory(packs)

    def read(path):
        return iter([physical[path]])

    index = _index(index_module, tmp_path)
    originals = []
    fdopen = index_module.os.fdopen

    class File:
        def __init__(self, original):
            self.original = original
            self.closes = 0

        def write(self, content):
            return self.original.write(content)

        def flush(self):
            self.original.flush()

        def close(self):
            self.closes += 1
            if self.closes == 1:
                raise OSError("original output close unconfirmed")
            self.original.close()

    def open_file(*args, **kwargs):
        original = File(fdopen(*args, **kwargs))
        originals.append(original)
        return original

    try:
        index.prepare_packs(identity, read)
        with monkeypatch.context() as patch:
            patch.setattr(index_module.os, "fdopen", open_file)
            with pytest.raises(OSError, match="output close unconfirmed"):
                index.packed_object(logical[0][0], read)
        assert set(index._files) == set(originals) and not originals[0].original.closed
        assert not (index._root / ("pack-" + packs[0][0].identity)).exists()
        assert index._root.exists()
    finally:
        index.close()
    assert originals[0].original.closed and originals[0].closes == 2
    assert not index._root.exists()


def test_concurrent_server_selections_share_one_received_physical_snapshot(tmp_path):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from riverhog_core import provenance_metadata_index as module

    logical = _objects(8)
    packs = list(pack_provenance_objects(logical))
    identity, physical = _directory(packs)
    calls = Counter()
    entered, release = threading.Event(), threading.Event()

    def read(path):
        calls[path] += 1
        if path == packs[0][0].relative_path:
            entered.set()
            assert release.wait(10)
        yield physical[path]

    index = _index(module, tmp_path)
    try:
        index.prepare_packs(identity, read)
        index.seal()
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(index.packed_object, logical[0][0], read)
            assert entered.wait(10)
            second = pool.submit(index.packed_object, logical[1][0], read)
            release.set()
            assert first.result(timeout=10) == logical[0][1]
            assert second.result(timeout=10) == logical[1][1]
        assert calls[packs[0][0].relative_path] == 1
    finally:
        release.set()
        index.close()
