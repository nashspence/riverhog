"""Bounded physical containers for distinct, unchanged logical provenance objects.

The ordered directory is committed by the archive root. A directory is a locator,
not authority to accept a journal, publish a logical receipt or admit a write.
Containers carry concatenated original bytes; they do not merge journal identities.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol

from riverhog_canonical_json import (
    canonical_json_bytes,
    format_scalar,
    parse_scalar,
    require_canonical_json,
)

from .archive_manifest import format_archive_sequence, parse_archive_sequence
from .provenance_archive import PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX
from .provenance_structure import provenance_structure_object_id

PROVENANCE_PACK_FORMAT = "riverhog-provenance-pack/v1"
PROVENANCE_PACK_INDEX_FORMAT = "riverhog-provenance-pack-index/v1"
PROVENANCE_PACK_BYTES_MAX = PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX
PROVENANCE_PACK_OBJECTS_MAX = 512
PROVENANCE_PACK_INDEX_BYTES_MAX = 4 * 1024 * 1024
PROVENANCE_PACK_INDEX_DOMAIN = b"riverhog-provenance-pack-directory/v1\x00"

_HEX = re.compile(r"[0-9a-f]{64}\Z")
_PAYLOAD_PATH = re.compile(r"provenance/payloads/([0-9a-f]{2})/([0-9a-f]{64})\.bin\.age\Z")
_METADATA_PATH = re.compile(r"provenance/metadata/volume-[0-9a-f]{64}\.json\.age\Z")


def _sha256(value: object) -> str:
    if not isinstance(value, str) or _HEX.fullmatch(value) is None:
        raise ValueError("provenance pack identity must be lowercase SHA-256 hex")
    return value


def _positive(value: object) -> int:
    number = parse_scalar("nonnegative", value)
    if number < 1:
        raise ValueError("provenance pack extent must be positive")
    return number


def _path(value: object) -> str:
    if not isinstance(value, str) or len(value.encode()) > 512:
        raise ValueError("provenance pack logical path is invalid")
    if match := _PAYLOAD_PATH.fullmatch(value):
        if match[1] != match[2][:2]:
            raise ValueError("provenance pack logical payload prefix changed")
    elif _METADATA_PATH.fullmatch(value) is None:
        # Root and directory objects deliberately cannot point back into packs.
        provenance_structure_object_id(value)
    return value


def provenance_pack_object_path(sha256: str) -> str:
    digest = _sha256(sha256)
    return f"provenance/packs/{digest[:2]}/{digest}.bin.age"


def provenance_pack_index_object_path(sequence: int) -> str:
    return f"provenance/pack-index/page-{format_archive_sequence(sequence)}.json.age"


@dataclass(frozen=True, slots=True)
class PackedProvenanceObject:
    relative_path: str
    offset: int
    bytes: int
    sha256: str

    def __post_init__(self) -> None:
        _path(self.relative_path)
        _sha256(self.sha256)
        if (
            type(self.offset) is not int
            or self.offset < 0
            or type(self.bytes) is not int
            or not 1 <= self.bytes <= PROVENANCE_PACK_BYTES_MAX
            or self.offset + self.bytes > PROVENANCE_PACK_BYTES_MAX
        ):
            raise ValueError("provenance pack logical extent is invalid")

    def to_mapping(self) -> dict[str, str]:
        return {
            "path": self.relative_path,
            "offset": format_scalar("nonnegative", self.offset),
            "bytes": format_scalar("nonnegative", self.bytes),
            "sha256": self.sha256,
        }

    @classmethod
    def from_mapping(cls, value: object) -> PackedProvenanceObject:
        if not isinstance(value, dict) or set(value) != {"path", "offset", "bytes", "sha256"}:
            raise ValueError("provenance pack logical locator has invalid fields")
        return cls(
            value["path"],
            parse_scalar("nonnegative", value["offset"]),
            _positive(value["bytes"]),
            value["sha256"],
        )


@dataclass(frozen=True, slots=True)
class ProvenancePackDescriptor:
    bytes: int
    sha256: str
    objects: tuple[PackedProvenanceObject, ...]
    identity: str = field(init=False)

    def __post_init__(self) -> None:
        _sha256(self.sha256)
        if type(self.bytes) is not int or not 1 <= self.bytes <= PROVENANCE_PACK_BYTES_MAX:
            raise ValueError("provenance pack exceeds its container byte bound")
        if (
            type(self.objects) is not tuple
            or not 1 <= len(self.objects) <= PROVENANCE_PACK_OBJECTS_MAX
        ):
            raise ValueError("provenance pack exceeds its object count bound")
        offset = 0
        paths: set[str] = set()
        for item in self.objects:
            if not isinstance(item, PackedProvenanceObject):
                raise ValueError("provenance pack has an invalid logical locator")
            if item.relative_path in paths or item.offset != offset:
                raise ValueError("provenance pack has duplicate, overlapping or missing extents")
            paths.add(item.relative_path)
            offset += item.bytes
        if offset != self.bytes:
            raise ValueError("provenance pack logical coverage is incomplete")
        # Physical identity binds layout as well as bytes. Different logical
        # partitions of identical concatenated bytes must not share a plan.
        object.__setattr__(
            self, "identity", hashlib.sha256(canonical_json_bytes(self.to_mapping())).hexdigest()
        )

    @property
    def relative_path(self) -> str:
        return provenance_pack_object_path(self.identity)

    def to_mapping(self) -> dict[str, object]:
        return {
            "bytes": format_scalar("nonnegative", self.bytes),
            "sha256": self.sha256,
            "objects": [item.to_mapping() for item in self.objects],
        }

    @classmethod
    def from_mapping(cls, value: object) -> ProvenancePackDescriptor:
        if not isinstance(value, dict) or set(value) != {"bytes", "sha256", "objects"}:
            raise ValueError("provenance pack descriptor has invalid fields")
        items = value["objects"]
        if not isinstance(items, list) or not 1 <= len(items) <= PROVENANCE_PACK_OBJECTS_MAX:
            raise ValueError("provenance pack exceeds its object count bound")
        return cls(
            _positive(value["bytes"]),
            value["sha256"],
            tuple(PackedProvenanceObject.from_mapping(item) for item in items),
        )


@dataclass(frozen=True, slots=True)
class VerifiedProvenancePack:
    """One verified container; all item hashes are checked in one forward walk.

    Retention is bounded by one container. Repeated reads use keyed locators and
    copy only the selected bytes; they never rescan or rehash the container.
    """

    descriptor: ProvenancePackDescriptor
    _content: bytes = field(repr=False)
    _objects: Mapping[str, PackedProvenanceObject] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if (
            type(self._content) is not bytes
            or len(self._content) != self.descriptor.bytes
            or hashlib.sha256(self._content).hexdigest() != self.descriptor.sha256
        ):
            raise ValueError("provenance pack differs from its root-bound identity")
        view = memoryview(self._content)
        for item in self.descriptor.objects:
            if (
                hashlib.sha256(view[item.offset : item.offset + item.bytes]).hexdigest()
                != item.sha256
            ):
                raise ValueError("provenance pack logical bytes differ from their identity")
        object.__setattr__(
            self,
            "_objects",
            MappingProxyType({item.relative_path: item for item in self.descriptor.objects}),
        )

    @classmethod
    def read(
        cls, descriptor: ProvenancePackDescriptor, chunks: Iterator[bytes]
    ) -> VerifiedProvenancePack:
        content = bytearray()
        try:
            for chunk in chunks:
                if type(chunk) is not bytes or len(content) + len(chunk) > descriptor.bytes:
                    raise ValueError("provenance pack exceeds its exact byte extent")
                content.extend(chunk)
        finally:
            close = getattr(chunks, "close", None)
            if close is not None:
                close()
        return cls(descriptor, bytes(content))

    def object_bytes(self, relative_path: str) -> bytes:
        item = self._objects[relative_path]
        return self._content[item.offset : item.offset + item.bytes]


def pack_provenance_objects(
    objects: Iterable[tuple[str, bytes]],
    *,
    byte_limit: int = PROVENANCE_PACK_BYTES_MAX,
    object_limit: int = PROVENANCE_PACK_OBJECTS_MAX,
) -> Iterator[tuple[ProvenancePackDescriptor, bytes]]:
    """Consume each logical item once; split bounded containers, never total extent.

    A caller owns current-source authorization, deduplication across containers,
    physical receiving and when a ready cohort is complete. No input beyond one
    bounded item is read ahead. No prefix is repeatedly serialized or hashed.
    """
    if type(byte_limit) is not int or not 1 <= byte_limit <= PROVENANCE_PACK_BYTES_MAX:
        raise ValueError("provenance pack byte grant is invalid")
    if type(object_limit) is not int or not 1 <= object_limit <= PROVENANCE_PACK_OBJECTS_MAX:
        raise ValueError("provenance pack object grant is invalid")
    content = bytearray()
    items: list[PackedProvenanceObject] = []
    paths: set[str] = set()
    source = iter(objects)
    try:
        for path, raw in source:
            _path(path)
            if type(raw) is not bytes or not 1 <= len(raw) <= byte_limit:
                raise ValueError("provenance object exceeds its physical container grant")
            if items and (len(items) == object_limit or len(content) + len(raw) > byte_limit):
                yield (
                    ProvenancePackDescriptor(
                        len(content), hashlib.sha256(content).hexdigest(), tuple(items)
                    ),
                    bytes(content),
                )
                content, items, paths = bytearray(), [], set()
            if path in paths:
                raise ValueError("provenance pack logical path occurs more than once")
            paths.add(path)
            items.append(
                PackedProvenanceObject(
                    path, len(content), len(raw), hashlib.sha256(raw).hexdigest()
                )
            )
            content.extend(raw)
        if items:
            yield (
                ProvenancePackDescriptor(
                    len(content), hashlib.sha256(content).hexdigest(), tuple(items)
                ),
                bytes(content),
            )
    finally:
        close = getattr(source, "close", None)
        if close is not None:
            close()


@dataclass(frozen=True, slots=True)
class ProvenancePackIndexPage:
    sequence: int
    packs: tuple[ProvenancePackDescriptor, ...]

    def __post_init__(self) -> None:
        format_archive_sequence(self.sequence)
        if type(self.packs) is not tuple or not self.packs:
            raise ValueError("provenance pack directory page must contain containers")
        count = 0
        paths: set[str] = set()
        for pack in self.packs:
            if not isinstance(pack, ProvenancePackDescriptor):
                raise ValueError("provenance pack directory has an invalid container")
            count += len(pack.objects)
            if count > PROVENANCE_PACK_OBJECTS_MAX:
                raise ValueError("provenance pack directory exceeds its bounded object count")
            for item in pack.objects:
                if item.relative_path in paths:
                    raise ValueError("provenance pack directory has duplicate logical paths")
                paths.add(item.relative_path)

    def to_json_bytes(self) -> bytes:
        raw = canonical_json_bytes(
            {
                "format": PROVENANCE_PACK_INDEX_FORMAT,
                "sequence": format_archive_sequence(self.sequence),
                "packs": [pack.to_mapping() for pack in self.packs],
            }
        )
        if len(raw) > PROVENANCE_PACK_INDEX_BYTES_MAX:
            raise ValueError("provenance pack directory exceeds its byte bound")
        return raw

    @classmethod
    def from_json_bytes(cls, raw: bytes) -> ProvenancePackIndexPage:
        if type(raw) is not bytes or len(raw) > PROVENANCE_PACK_INDEX_BYTES_MAX:
            raise ValueError("provenance pack directory exceeds its byte bound")
        value = require_canonical_json(raw)
        if not isinstance(value, dict) or set(value) != {"format", "sequence", "packs"}:
            raise ValueError("provenance pack directory has invalid fields")
        packs = value["packs"]
        if value["format"] != PROVENANCE_PACK_INDEX_FORMAT or not isinstance(packs, list):
            raise ValueError("provenance pack directory format is invalid")
        if not 1 <= len(packs) <= PROVENANCE_PACK_OBJECTS_MAX:
            raise ValueError("provenance pack directory exceeds its bounded container count")
        return cls(
            parse_archive_sequence(value["sequence"]),
            tuple(ProvenancePackDescriptor.from_mapping(pack) for pack in packs),
        )


class _Hash(Protocol):
    def update(self, value: bytes) -> None: ...


def update_provenance_pack_index_commitment(digest: _Hash, page: ProvenancePackIndexPage) -> None:
    """Commit exact bounded pages once, in the owner-verified contiguous sequence."""
    raw = page.to_json_bytes()
    digest.update(len(raw).to_bytes(8, "big"))
    digest.update(raw)


def iter_provenance_pack_index_pages(
    packs: Iterable[ProvenancePackDescriptor],
) -> Iterator[ProvenancePackIndexPage]:
    page: list[ProvenancePackDescriptor] = []
    count, sequence = 0, 0
    for pack in packs:
        if page and count + len(pack.objects) > PROVENANCE_PACK_OBJECTS_MAX:
            yield ProvenancePackIndexPage(sequence, tuple(page))
            sequence += 1
            page, count = [], 0
        page.append(pack)
        count += len(pack.objects)
    if page:
        yield ProvenancePackIndexPage(sequence, tuple(page))


@dataclass(frozen=True, slots=True)
class ProvenancePackIndexIdentity:
    """Constant-size root commitment to the complete ordered locator directory."""

    pages: int
    sha256: str

    def __post_init__(self) -> None:
        format_archive_sequence(self.pages)
        _sha256(self.sha256)

    def to_mapping(self) -> dict[str, str]:
        return {"pages": format_scalar("nonnegative", self.pages), "sha256": self.sha256}

    @classmethod
    def from_mapping(cls, value: object) -> ProvenancePackIndexIdentity:
        if not isinstance(value, dict) or set(value) != {"pages", "sha256"}:
            raise ValueError("provenance pack directory identity has invalid fields")
        return cls(parse_scalar("nonnegative", value["pages"]), value["sha256"])


def read_provenance_pack_directory(
    identity: ProvenancePackIndexIdentity,
    read_object: Callable[[str], Iterator[bytes]],
    remember: Callable[[ProvenancePackDescriptor], None],
) -> None:
    """Check every root-selected page before the owner seals its locator projection.

    The owner must retain its unsealed projection on failure and reject reads
    until this function returns successfully. In particular, an inserted prefix
    cannot stand in for the complete root commitment. Cross-page path uniqueness
    belongs to that keyed projection; the format never constructs a whole-map set.
    """
    digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
    for sequence in range(identity.pages):
        chunks = read_object(provenance_pack_index_object_path(sequence))
        content = bytearray()
        try:
            for chunk in chunks:
                if (
                    type(chunk) is not bytes
                    or len(content) + len(chunk) > PROVENANCE_PACK_INDEX_BYTES_MAX
                ):
                    raise ValueError("provenance pack directory exceeds its byte bound")
                content.extend(chunk)
        finally:
            close = getattr(chunks, "close", None)
            if close is not None:
                close()
        raw = bytes(content)
        page = ProvenancePackIndexPage.from_json_bytes(raw)
        if page.sequence != sequence:
            raise ValueError("provenance pack directory sequence changed")
        # This is the exact already canonical original preimage. Do not serialize
        # the same received page again just to feed its commitment.
        digest.update(len(raw).to_bytes(8, "big"))
        digest.update(raw)
        for pack in page.packs:
            remember(pack)
    if digest.hexdigest() != identity.sha256:
        raise ValueError("provenance pack directory differs from its root commitment")
