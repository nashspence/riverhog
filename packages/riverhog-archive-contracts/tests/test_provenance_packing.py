from __future__ import annotations

import hashlib
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_archive_contracts import format_archive_sequence, provenance_payload_object_path
from riverhog_archive_contracts import provenance_packing as packing
from riverhog_archive_contracts.provenance_packing import (
    PROVENANCE_PACK_BYTES_MAX,
    PROVENANCE_PACK_INDEX_BYTES_MAX,
    PROVENANCE_PACK_INDEX_DOMAIN,
    PROVENANCE_PACK_OBJECTS_MAX,
    ProvenancePackDescriptor,
    ProvenancePackIndexPage,
    VerifiedProvenancePack,
    iter_provenance_pack_index_pages,
    pack_provenance_objects,
    provenance_pack_index_object_path,
    provenance_pack_object_path,
    update_provenance_pack_index_commitment,
)
from riverhog_canonical_json import canonical_json_bytes


def _item(ordinal, raw):
    return f"provenance/metadata/volume-{format_archive_sequence(ordinal)}.json.age", raw


def _pack(*items, **kwargs):
    [(descriptor, raw)] = pack_provenance_objects(items, **kwargs)
    return descriptor, raw


def test_pack_preserves_distinct_original_binary_preimages_and_logical_paths():
    journal = b'original journal\x00\xff{"untouched":true}\r\n'
    objects = [
        (provenance_payload_object_path(hashlib.sha256(journal).hexdigest()), journal),
        _item(0, b'{"original-metadata":"unchanged"}'),
        ("provenance/history/ab/" + "ab" * 32 + ".json.age", b"original history descriptor"),
    ]
    descriptor, raw = _pack(*objects)
    assert raw == b"".join(content for _, content in objects)
    assert descriptor.relative_path == provenance_pack_object_path(descriptor.identity)
    verified = VerifiedProvenancePack.read(
        descriptor, iter(raw[i : i + 3] for i in range(0, len(raw), 3))
    )
    for path, original in objects:
        assert verified.object_bytes(path) == original
    assert [item.offset for item in descriptor.objects] == [
        0,
        len(journal),
        len(journal) + len(objects[1][1]),
    ]


def test_exact_maximum_journal_fits_without_new_framing_rejection():
    journal = b"j" * PROVENANCE_PACK_BYTES_MAX
    path = provenance_payload_object_path(hashlib.sha256(journal).hexdigest())
    packs = list(pack_provenance_objects([(path, journal), _item(0, b"m")]))
    assert [descriptor.bytes for descriptor, _ in packs] == [PROVENANCE_PACK_BYTES_MAX, 1]
    assert packs[0][1] == journal
    verified = VerifiedProvenancePack.read(packs[0][0], iter([journal]))
    assert verified.object_bytes(path) == journal


@pytest.mark.parametrize("grant", [1, 3, 8])
def test_byte_and_object_grants_split_and_continue_without_total_cap(grant):
    objects = [_item(i, b"abc") for i in range(31)]
    packs = list(pack_provenance_objects(objects, byte_limit=9, object_limit=grant))
    actual = []
    for descriptor, raw in packs:
        assert len(raw) <= 9 and len(descriptor.objects) <= grant
        verified = VerifiedProvenancePack.read(descriptor, iter([raw]))
        actual.extend(
            (item.relative_path, verified.object_bytes(item.relative_path))
            for item in descriptor.objects
        )
    assert actual == objects


def test_builder_does_not_read_the_whole_collection_before_first_container():
    state = SimpleNamespace(consumed=0)

    def source():
        for ordinal in range(50_000):
            state.consumed += 1
            yield _item(ordinal, b"x")

    packs = pack_provenance_objects(source(), byte_limit=4, object_limit=4)
    first, content = next(packs)
    assert first.bytes == len(content) == 4
    assert state.consumed == 5
    packs.close()


def test_index_pages_have_bounded_fanout_without_collection_count_limit():
    objects = [_item(i, b"x") for i in range(2 * PROVENANCE_PACK_OBJECTS_MAX + 3)]
    packs = list(pack_provenance_objects(objects, object_limit=7))
    pages = list(iter_provenance_pack_index_pages(descriptor for descriptor, _ in packs))
    assert len(pages) == 3
    assert sum(len(pack.objects) for page in pages for pack in page.packs) == len(objects)
    for ordinal, page in enumerate(pages):
        assert page.sequence == ordinal
        assert sum(len(pack.objects) for pack in page.packs) <= PROVENANCE_PACK_OBJECTS_MAX
        assert len(page.to_json_bytes()) <= PROVENANCE_PACK_INDEX_BYTES_MAX
        assert ProvenancePackIndexPage.from_json_bytes(page.to_json_bytes()) == page


def test_pack_checks_all_logical_hashes_before_exposing_any_item():
    descriptor, raw = _pack(_item(0, b"first"), _item(1, b"second"))
    wrong = replace(descriptor.objects[1], sha256="00" * 32)
    descriptor = replace(descriptor, objects=(descriptor.objects[0], wrong))
    with pytest.raises(ValueError, match="logical bytes"):
        VerifiedProvenancePack.read(descriptor, iter([raw]))


@pytest.mark.parametrize("damage", ["short", "long", "changed", "wrong-type"])
def test_invalid_original_container_never_becomes_a_verified_reader(damage):
    descriptor, raw = _pack(_item(0, b"first"), _item(1, b"second"))
    chunks = {
        "short": [raw[:-1]],
        "long": [raw, b"extra"],
        "changed": [raw[:-1] + b"!"],
        "wrong-type": [bytearray(raw)],
    }[damage]
    with pytest.raises(ValueError):
        VerifiedProvenancePack.read(descriptor, iter(chunks))


def test_original_stream_is_received_before_returning_a_verified_pack():
    descriptor, raw = _pack(_item(0, b"first"))

    class Original:
        def __iter__(self):
            return iter([raw])

        def close(self):
            raise OSError("original container close is unconfirmed")

    with pytest.raises(OSError, match="close is unconfirmed"):
        VerifiedProvenancePack.read(descriptor, Original())


@pytest.mark.parametrize("change", ["overlap", "gap", "duplicate", "uncovered", "reversed"])
def test_descriptor_rejects_ambiguous_or_incomplete_logical_coverage(change):
    descriptor, _ = _pack(_item(0, b"abc"), _item(1, b"def"))
    a, b = descriptor.objects
    objects = {
        "overlap": (a, replace(b, offset=2)),
        "gap": (a, replace(b, offset=4)),
        "duplicate": (a, replace(b, relative_path=a.relative_path)),
        "uncovered": (a,),
        "reversed": (b, a),
    }[change]
    with pytest.raises(ValueError):
        replace(descriptor, objects=objects)


@pytest.mark.parametrize(
    "path",
    [
        "provenance/root.json.age",
        provenance_pack_index_object_path(0),
        provenance_pack_object_path("ab" * 32),
        "../provenance/metadata/volume-" + "0" * 64 + ".json.age",
        "provenance/payloads/00/" + "ab" * 32 + ".bin.age",
        "provenance/metadata/volume-0.json.age",
    ],
)
def test_logical_locator_cannot_escape_or_recurse_into_bootstrap_or_physical_layout(path):
    with pytest.raises(ValueError):
        _pack((path, b"bytes"))


def test_directory_commitment_binds_content_boundaries_order_and_sequence():
    packs = [_pack(_item(i, b"same-size"))[0] for i in range(2)]
    original = [ProvenancePackIndexPage(i, (pack,)) for i, pack in enumerate(packs)]

    def commitment(pages):
        digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
        for page in pages:
            update_provenance_pack_index_commitment(digest, page)
        return digest.hexdigest()

    expected = commitment(original)
    assert commitment(list(reversed(original))) != expected
    assert commitment(original[:1]) != expected
    assert commitment([replace(original[0], sequence=1), original[1]]) != expected
    assert commitment([ProvenancePackIndexPage(0, tuple(packs))]) != expected


def test_directory_rejects_duplicate_logical_locations():
    pack, _ = _pack(_item(0, b"bytes"))
    with pytest.raises(ValueError, match="duplicate logical"):
        ProvenancePackIndexPage(0, (pack, pack))


@pytest.mark.parametrize(
    "field,value",
    [
        ("bytes", 5),
        ("bytes", True),
        ("bytes", "05"),
        ("bytes", "0"),
        ("bytes", str(PROVENANCE_PACK_BYTES_MAX + 1)),
        ("sha256", "AB" * 32),
    ],
)
def test_directory_rejects_inexact_numeric_or_identity_fields(field, value):
    descriptor, _ = _pack(_item(0, b"bytes"))
    mapping = descriptor.to_mapping()
    mapping[field] = value
    with pytest.raises((ValueError, TypeError)):
        ProvenancePackDescriptor.from_mapping(mapping)


def test_directory_rejects_unbounded_or_noncanonical_input_before_use():
    pack, _ = _pack(_item(0, b"bytes"))
    page = ProvenancePackIndexPage(0, (pack,))
    raw = page.to_json_bytes()
    with pytest.raises(ValueError):
        ProvenancePackIndexPage.from_json_bytes(b" " + raw)
    with pytest.raises(ValueError, match="byte bound"):
        ProvenancePackIndexPage.from_json_bytes(b" " * (PROVENANCE_PACK_INDEX_BYTES_MAX + 1))
    value = {
        "format": packing.PROVENANCE_PACK_INDEX_FORMAT,
        "sequence": format_archive_sequence(0),
        "packs": [pack.to_mapping()] * (PROVENANCE_PACK_OBJECTS_MAX + 1),
    }
    with pytest.raises(ValueError, match="bounded container count"):
        ProvenancePackIndexPage.from_json_bytes(canonical_json_bytes(value))


def test_verified_item_lookups_do_not_rehash_or_walk_other_items(monkeypatch):
    objects = [_item(i, b"original" + str(i).encode()) for i in range(100)]
    descriptor, raw = _pack(*objects)
    verified = VerifiedProvenancePack.read(descriptor, iter([raw]))

    def forbidden(*args, **kwargs):
        raise AssertionError("keyed lookup rehashed a verified container")

    monkeypatch.setattr(packing.hashlib, "sha256", forbidden)
    for path, expected in reversed(objects):
        assert verified.object_bytes(path) == expected


@pytest.mark.parametrize("count", [17, 517, 1031])
def test_complete_construction_and_verification_hash_work_is_linear(monkeypatch, count):
    original_sha256 = hashlib.sha256
    state = SimpleNamespace(hash_bytes=0, calls=0)

    def counted(value=b""):
        state.hash_bytes += len(value)
        state.calls += 1
        return original_sha256(value)

    monkeypatch.setattr(packing.hashlib, "sha256", counted)
    objects = [_item(i, b"x" * 19) for i in range(count)]
    packs = list(pack_provenance_objects(objects, byte_limit=97, object_limit=7))
    for descriptor, raw in packs:
        verified = VerifiedProvenancePack.read(descriptor, iter([raw]))
        for item in descriptor.objects:
            assert verified.object_bytes(item.relative_path) == b"x" * 19
    # One logical and one container hash at construction, the same at reading.
    # No prefix hashing during append or per-object rehashing of the container.
    layout_octets = sum(
        len(canonical_json_bytes(descriptor.to_mapping())) for descriptor, _ in packs
    )
    assert state.hash_bytes == 4 * count * 19 + layout_octets
    assert state.calls == 2 * count + 3 * len(packs)


def _directory(pages):
    digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
    objects = {}
    for page in pages:
        update_provenance_pack_index_commitment(digest, page)
        objects[provenance_pack_index_object_path(page.sequence)] = page.to_json_bytes()
    return packing.ProvenancePackIndexIdentity(len(pages), digest.hexdigest()), objects


def test_complete_directory_is_root_bound_before_an_owner_can_seal_its_projection():
    pages = [ProvenancePackIndexPage(i, (_pack(_item(i, b"exact original"))[0],)) for i in range(3)]
    identity, objects = _directory(pages)
    remembered = []
    reads = []

    def read(path):
        reads.append(path)
        yield objects[path]

    packing.read_provenance_pack_directory(identity, read, remembered.append)
    assert remembered == [page.packs[0] for page in pages]
    assert reads == list(objects)
    assert packing.ProvenancePackIndexIdentity.from_mapping(identity.to_mapping()) == identity
    wrong = replace(identity, sha256="00" * 32)
    with pytest.raises(ValueError, match="root commitment"):
        packing.read_provenance_pack_directory(wrong, read, lambda pack: None)


@pytest.mark.parametrize(
    "damage", ["short-directory", "wrong-order", "changed-page", "wrong-count"]
)
def test_partial_or_replaced_directory_cannot_become_ready(damage):
    pages = [ProvenancePackIndexPage(i, (_pack(_item(i, b"exact original"))[0],)) for i in range(2)]
    identity, objects = _directory(pages)
    if damage == "short-directory":
        del objects[provenance_pack_index_object_path(1)]
    elif damage == "wrong-order":
        objects[provenance_pack_index_object_path(1)] = pages[0].to_json_bytes()
    elif damage == "changed-page":
        other = ProvenancePackIndexPage(1, (_pack(_item(1, b"different"))[0],))
        objects[provenance_pack_index_object_path(1)] = other.to_json_bytes()
    else:
        identity = replace(identity, pages=1)
    state = SimpleNamespace(ready=False)
    with pytest.raises((ValueError, KeyError)):
        packing.read_provenance_pack_directory(
            identity, lambda path: iter([objects[path]]), lambda pack: None
        )
        state.ready = True
    assert not state.ready


def test_directory_close_failure_is_not_a_complete_verified_directory():
    page = ProvenancePackIndexPage(0, (_pack(_item(0, b"original"))[0],))
    identity, _ = _directory([page])

    class Original:
        def __iter__(self):
            return iter([page.to_json_bytes()])

        def close(self):
            raise OSError("original directory close is unconfirmed")

    remembered = []
    with pytest.raises(OSError, match="close is unconfirmed"):
        packing.read_provenance_pack_directory(identity, lambda path: Original(), remembered.append)
    assert not remembered


def test_abandoned_container_builder_closes_its_original_input():
    state = SimpleNamespace(closed=False)

    def source():
        try:
            for ordinal in range(100):
                yield _item(ordinal, b"x")
        finally:
            state.closed = True

    packs = pack_provenance_objects(source(), object_limit=4)
    next(packs)
    packs.close()
    assert state.closed


def test_unconfirmed_input_close_does_not_report_complete_construction():
    def source():
        try:
            yield _item(0, b"x")
        finally:
            raise OSError("original logical source close is unconfirmed")

    with pytest.raises(OSError, match="close is unconfirmed"):
        list(pack_provenance_objects(source()))


def test_physical_identity_distinguishes_different_partitions_of_identical_bytes():
    first, first_raw = _pack(_item(0, b"a"), _item(1, b"bc"))
    second, second_raw = _pack(_item(0, b"ab"), _item(1, b"c"))
    assert first_raw == second_raw
    assert first.sha256 == second.sha256
    assert first.identity != second.identity
    assert first.relative_path != second.relative_path


def test_archive_root_identity_binds_the_directory_before_logical_lookup():
    from riverhog_archive_contracts import ProvenanceRootDocument

    plain = ProvenanceRootDocument(
        "11" * 32,
        "22" * 32,
        "urn:uuid:11111111-1111-4111-8111-111111111111",
        1,
        "33" * 32,
        1,
        "44" * 32,
    )
    page = ProvenancePackIndexPage(0, (_pack(_item(0, b"original"))[0],))
    identity, _ = _directory([page])
    packed = replace(plain, packing=identity)
    assert packed.identity != plain.identity
    assert ProvenanceRootDocument.from_json_bytes(packed.to_json_bytes()) == packed
    assert ProvenanceRootDocument.from_json_bytes(plain.to_json_bytes()) == plain
    assert replace(packed, packing=replace(identity, pages=2)).identity != packed.identity
    value = packed.to_mapping()
    value["packing"] = None
    with pytest.raises(ValueError):
        ProvenanceRootDocument.from_json_bytes(canonical_json_bytes(value))
