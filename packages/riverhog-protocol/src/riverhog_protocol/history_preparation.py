"""Bounded records for one authorized canonical-history preparation response.

This is a read transport. Source binding proofs and unchanged Native/archive
objects remain the authority; a transport terminal grants no custody or access.
"""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

from riverhog_archive_contracts import PAGE_BYTES_MAX
from riverhog_canonical_json import canonical_json_bytes, format_scalar

HISTORY_PREPARATION_FORMAT = "riverhog-history-preparation/v1"
HISTORY_PREPARATION_CHUNK_BYTES = 128 * 1024
HISTORY_PREPARATION_RECORD_BYTES = 4 * ((PAGE_BYTES_MAX + 2) // 3) + 8192


def history_preparation_bytes(content: bytes) -> str:
    if type(content) is not bytes or len(content) > PAGE_BYTES_MAX:
        raise ValueError("history preparation content exceeds its original bounded object")
    return base64.b64encode(content).decode("ascii")


def read_history_preparation_bytes(value: object, *, maximum: int = PAGE_BYTES_MAX) -> bytes:
    if not isinstance(value, str) or len(value) > 4 * ((maximum + 2) // 3):
        raise ValueError("history preparation record exceeds its byte bound")
    try:
        content = base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as exc:
        raise ValueError("history preparation content is not canonical base64") from exc
    if len(content) > maximum or history_preparation_bytes(content) != value:
        raise ValueError("history preparation content is not canonical base64")
    return content


def encode_history_preparation(records: Iterable[Mapping[str, Any]]) -> Iterator[bytes]:
    """Use the existing RFC 7464 framing, with one exact terminal commitment."""
    digest = hashlib.sha256()
    count = 0
    for record in records:
        if record.get("kind") == "terminal":
            raise ValueError("history preparation input cannot supply a terminal")
        raw = canonical_json_bytes(record)
        if len(raw) > HISTORY_PREPARATION_RECORD_BYTES:
            raise ValueError("history preparation record exceeds its byte bound")
        framed = b"\x1e" + raw + b"\n"
        digest.update(framed)
        count += 1
        yield framed
    yield (
        b"\x1e"
        + canonical_json_bytes(
            {
                "kind": "terminal",
                "records": format_scalar("nonnegative", count),
                "sha256": digest.hexdigest(),
            }
        )
        + b"\n"
    )
