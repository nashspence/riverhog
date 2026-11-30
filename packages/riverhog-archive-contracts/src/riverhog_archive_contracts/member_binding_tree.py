"""Bounded-memory inclusion proofs for root-bound member-history bindings."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

from riverhog_canonical_json import (
    canonical_json_bytes,
    format_scalar,
    parse_scalar,
    require_canonical_json,
)

from .member_history import MemberHistoryBinding

_LEAF = b"riverhog-member-history-binding-leaf/v1\x00"
_NODE = b"riverhog-member-history-binding-node/v1\x00"


def _hex(value: str) -> bytes:
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise ValueError("member binding tree digest is invalid")
    return bytes.fromhex(value)


def _leaf(binding: MemberHistoryBinding) -> bytes:
    return hashlib.sha256(_LEAF + canonical_json_bytes(binding.to_mapping())).digest()


def _node(left: bytes, right: bytes) -> bytes:
    return hashlib.sha256(_NODE + left + right).digest()


@dataclass(frozen=True, slots=True)
class MemberBindingTreeCheckpoint:
    """Resume root verification without replaying completed member bindings.

    This is work state, not source authentication. The owner must retain its
    exact source binding and compare count/root to independent archive authority.
    The frontier is bounded by the existing 256-bit artifact identity space.
    """

    count: int = 0
    previous_artifact_id: str | None = None
    frontier: tuple[str | None, ...] = ()

    def __post_init__(self) -> None:
        if type(self.count) is not int or not 0 <= self.count <= 2**256:
            raise ValueError("member binding checkpoint count is invalid")
        if type(self.frontier) is not tuple or len(self.frontier) != self.count.bit_length():
            raise ValueError("member binding checkpoint frontier extent is invalid")
        if self.count == 0:
            if self.previous_artifact_id is not None:
                raise ValueError("empty member binding checkpoint has a previous member")
        else:
            if self.previous_artifact_id is None:
                raise ValueError("member binding checkpoint lacks its previous member")
            _hex(self.previous_artifact_id)
            if self.count > int(self.previous_artifact_id, 16) + 1:
                raise ValueError("member binding checkpoint count exceeds its ordered ID range")
        for level, digest in enumerate(self.frontier):
            if bool(self.count & (1 << level)) != (digest is not None):
                raise ValueError("member binding checkpoint frontier coverage is invalid")
            if digest is not None:
                _hex(digest)

    def append(self, binding: MemberHistoryBinding) -> MemberBindingTreeCheckpoint:
        """Hash one exact binding and at most 256 existing frontier branches."""
        if (
            self.previous_artifact_id is not None
            and binding.artifact_id <= self.previous_artifact_id
        ):
            raise ValueError("member history bindings are not strictly ID ordered")
        frontier = list(self.frontier)
        carry = _leaf(binding)
        level = 0
        while level < len(frontier) and frontier[level] is not None:
            left = frontier[level]
            assert left is not None
            carry = _node(bytes.fromhex(left), carry)
            frontier[level] = None
            level += 1
        if level == len(frontier):
            frontier.append(carry.hex())
        else:
            frontier[level] = carry.hex()
        return MemberBindingTreeCheckpoint(self.count + 1, binding.artifact_id, tuple(frontier))

    @property
    def root_sha256(self) -> str:
        """Fold at most 256 occupied levels using the archive's existing split rule."""
        folded: bytes | None = None
        for digest in self.frontier:
            if digest is not None:
                node = bytes.fromhex(digest)
                folded = node if folded is None else _node(node, folded)
        if folded is None:
            raise ValueError("member binding tree cannot be empty")
        return folded.hex()

    def to_json_bytes(self) -> bytes:
        return canonical_json_bytes(
            {
                "format": "riverhog-member-binding-tree-checkpoint/v1",
                "count": format_scalar("nonnegative", self.count),
                "previous_artifact_id": self.previous_artifact_id,
                "frontier": list(self.frontier),
            }
        )

    @classmethod
    def from_json_bytes(cls, raw: bytes) -> MemberBindingTreeCheckpoint:
        # At most 257 positions, 256 SHA-256 values, a 78-digit count and one ID.
        if type(raw) is not bytes or len(raw) > 32 * 1024:
            raise ValueError("member binding checkpoint exceeds its identity-derived byte bound")
        value = require_canonical_json(raw)
        if (
            not isinstance(value, dict)
            or set(value) != {"format", "count", "previous_artifact_id", "frontier"}
            or value["format"] != "riverhog-member-binding-tree-checkpoint/v1"
            or not isinstance(value["frontier"], list)
        ):
            raise ValueError("member binding checkpoint fields are invalid")
        previous = value["previous_artifact_id"]
        if previous is not None and not isinstance(previous, str):
            raise ValueError("member binding checkpoint previous ID is invalid")
        frontier: list[str | None] = []
        for digest in value["frontier"]:
            if digest is not None and not isinstance(digest, str):
                raise ValueError("member binding checkpoint frontier digest is invalid")
            frontier.append(digest)
        return cls(parse_scalar("nonnegative", value["count"]), previous, tuple(frontier))


@dataclass(frozen=True, slots=True)
class BindingTreeCommitment:
    count: int
    root_sha256: str
    target_index: int | None
    target_siblings: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _Subtree:
    digest: bytes
    includes_target: bool
    start: int
    count: int


def binding_tree_commitment(
    bindings: Iterable[MemberHistoryBinding],
    *,
    target_artifact_id: str | None = None,
    remember_subtree: Callable[[int, int, str], None] | None = None,
) -> BindingTreeCommitment:
    """Commit ordered bindings and optionally prove one leaf in one streamed pass.

    The split rule is the largest power of two below the subtree size. The
    frontier holds only logarithmically many hashes, independent of collection
    size; proof siblings reveal no other member binding.
    """

    frontier: list[_Subtree | None] = []
    siblings: list[str] = []
    count = 0
    target_index: int | None = None
    previous_id: str | None = None

    def combine(left: _Subtree, right: _Subtree) -> _Subtree:
        if left.includes_target and right.includes_target:
            raise ValueError("member binding target occurs twice")
        if left.includes_target:
            siblings.append(right.digest.hex())
        elif right.includes_target:
            siblings.append(left.digest.hex())
        combined = _Subtree(
            _node(left.digest, right.digest),
            left.includes_target or right.includes_target,
            left.start,
            left.count + right.count,
        )
        if remember_subtree is not None:
            remember_subtree(combined.start, combined.count, combined.digest.hex())
        return combined

    for binding in bindings:
        if previous_id is not None and binding.artifact_id <= previous_id:
            raise ValueError("member history bindings are not strictly ID ordered")
        previous_id = binding.artifact_id
        selected = binding.artifact_id == target_artifact_id
        if selected:
            target_index = count
        carry = _Subtree(_leaf(binding), selected, count, 1)
        if remember_subtree is not None:
            remember_subtree(count, 1, carry.digest.hex())
        level = 0
        while level < len(frontier) and frontier[level] is not None:
            left = frontier[level]
            assert left is not None
            carry = combine(left, carry)
            frontier[level] = None
            level += 1
        if level == len(frontier):
            frontier.append(carry)
        else:
            frontier[level] = carry
        count += 1
    if count == 0:
        raise ValueError("member binding tree cannot be empty")
    if target_artifact_id is not None and target_index is None:
        raise ValueError("member binding target is absent")
    folded: _Subtree | None = None
    for subtree in frontier:
        if subtree is None:
            continue
        folded = subtree if folded is None else combine(subtree, folded)
    assert folded is not None
    return BindingTreeCommitment(count, folded.digest.hex(), target_index, tuple(siblings))


def indexed_binding_inclusion(
    binding: MemberHistoryBinding,
    *,
    count: int,
    index: int,
    expected_root_sha256: str,
    read_subtree: Callable[[int, int], str],
) -> BindingTreeCommitment:
    """Prove one leaf from a once-verified tree using at most 256 indexed reads.

    The owner retains the original ordered tree recorded by
    ``binding_tree_commitment(remember_subtree=...)``. This function verifies the
    reconstructed exact leaf against independent root authority before return.
    """
    if (
        type(count) is not int
        or type(index) is not int
        or not 1 <= count <= 2**256
        or not 0 <= index < count
    ):
        raise ValueError("member binding inclusion position is invalid")
    siblings: list[str] = []

    def collect(start: int, size: int) -> None:
        if size == 1:
            return
        split = 1 << ((size - 1).bit_length() - 1)
        if index < start + split:
            collect(start, split)
            siblings.append(read_subtree(start + split, size - split))
        else:
            collect(start + split, size - split)
            siblings.append(read_subtree(start, split))

    collect(0, count)
    verify_binding_inclusion(
        binding,
        count=count,
        index=index,
        siblings=siblings,
        expected_root_sha256=expected_root_sha256,
    )
    return BindingTreeCommitment(count, expected_root_sha256, index, tuple(siblings))


def verify_binding_inclusion(
    binding: MemberHistoryBinding,
    *,
    count: int,
    index: int,
    siblings: Iterable[str],
    expected_root_sha256: str,
) -> None:
    """Verify one exact leaf against a source provenance root commitment."""

    # Unique 256-bit artifact IDs cannot describe more than this many leaves.
    # This is the identity representation bound, not an admission ceiling.
    if (
        type(count) is not int
        or type(index) is not int
        or not 1 <= count <= 2**256
        or not 0 <= index < count
    ):
        raise ValueError("member binding inclusion position is invalid")
    expected = _hex(expected_root_sha256)
    ordered: Iterator[str] = iter(siblings)

    def reconstruct(position: int, size: int) -> bytes:
        if size == 1:
            return _leaf(binding)
        split = 1 << ((size - 1).bit_length() - 1)
        if position < split:
            left = reconstruct(position, split)
            try:
                right = _hex(next(ordered))
            except StopIteration as exc:
                raise ValueError("member binding inclusion proof is incomplete") from exc
        else:
            right = reconstruct(position - split, size - split)
            try:
                left = _hex(next(ordered))
            except StopIteration as exc:
                raise ValueError("member binding inclusion proof is incomplete") from exc
        return _node(left, right)

    actual = reconstruct(index, count)
    if next(ordered, None) is not None or actual != expected:
        raise ValueError("member binding inclusion proof differs from the source root")


__all__ = [
    "MemberBindingTreeCheckpoint",
    "BindingTreeCommitment",
    "binding_tree_commitment",
    "indexed_binding_inclusion",
    "verify_binding_inclusion",
]
