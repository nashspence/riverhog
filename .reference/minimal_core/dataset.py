"""Disposable bounded index over explicitly selected inputs or recovered output.

The index is not archive authority and is never needed for independent recovery.
Only per-object headers and parser atoms are materialized; the object population
stays in a bounded-cache SQLite index. Paths are opened beneath the supplied
operator-owned root without following symlinks.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

from riverhog_archive_contracts import MemberHistoryBinding
from riverhog_canonical_json import canonical_json_bytes

CHUNK = 65536
ATOM_MAX = 4 * 1024 * 1024
HEADER_MAX = 16384
_SHA = re.compile(r"[0-9a-f]{64}\Z")
KINDS = frozenset({"collection", "payload", "binding", "journal", "structure"})


class DatasetCloseUncertain(OSError):
    """Keep the actual owner reachable if a private index cannot be received."""

    def __init__(self, owner):
        super().__init__("private validation index close is unconfirmed; owner retained")
        self.owner = owner


def safe_name(value):
    if not isinstance(value, str) or not value or len(value.encode()) > 2048:
        raise ValueError("object name exceeds admitted path width")
    parts = value.split("/")
    if any(part in ("", ".", "..") for part in parts) or "\\" in value or "\x00" in value:
        raise ValueError("object path is not a relative canonical path")
    if str(PurePosixPath(value)) != value:
        raise ValueError("noncanonical object path")
    return parts


def checked_header(value):
    if not isinstance(value, dict):
        raise ValueError("object header must be a mapping")
    allowed = {"name", "kind", "bytes", "sha256", "artifact_id", "journal_id", "structure_path"}
    if set(value) - allowed or not {"name", "kind", "bytes", "sha256"} <= set(value):
        raise ValueError("invalid object header fields")
    safe_name(value["name"])
    if value["kind"] not in KINDS:
        raise ValueError("unsupported object kind")
    if type(value["bytes"]) is not int or value["bytes"] < 0:
        raise ValueError("object size must be a nonnegative integer")
    if not isinstance(value["sha256"], str) or not _SHA.fullmatch(value["sha256"]):
        raise ValueError("invalid object digest")
    required = {
        "payload": "artifact_id",
        "binding": "artifact_id",
        "journal": "journal_id",
        "structure": "structure_path",
    }.get(value["kind"])
    semantic = set(value) & {"artifact_id", "journal_id", "structure_path"}
    if semantic != ({required} if required else set()):
        raise ValueError("object semantic identity fields disagree with its kind")
    if required == "artifact_id" and not _SHA.fullmatch(value[required]):
        raise ValueError("invalid artifact identity")
    if required == "journal_id":
        from riverhog_provenance_contracts import require_canonical_uuid_urn

        require_canonical_uuid_urn(value[required])
    if required == "structure_path":
        safe_name(value[required])
    if value["kind"] in {"collection", "binding", "structure"} and value["bytes"] > ATOM_MAX:
        raise ValueError("metadata object exceeds admitted per-atom resource size")
    if len(canonical_json_bytes(value)) > HEADER_MAX:
        raise ValueError("object header exceeds admitted size")
    return value


class Dataset:
    """All paths are explicitly indexed; no recursive discovery or hidden reads."""

    def __init__(self, root, *, scratch_parent=None):
        self.root = Path(root)
        self._root_fd = None
        self._scratch = None
        self.db = None
        self._db_closed = True
        self._closed = False
        self.counts = {"opened_objects": 0, "read_bytes": 0, "indexed_objects": 0}
        self.inventory_sha256 = None
        try:
            self._root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            self._scratch = tempfile.TemporaryDirectory(prefix="core-index-", dir=scratch_parent)
            self.db = sqlite3.connect(Path(self._scratch.name) / "index.sqlite3")
            self._db_closed = False
            self.db.execute("PRAGMA cache_size=-512")
            self.db.execute("PRAGMA temp_store=FILE")
            self.db.executescript(
                "CREATE TABLE objects (ordinal INTEGER PRIMARY KEY, name TEXT UNIQUE, kind TEXT, "
                "source TEXT, header BLOB, artifact TEXT, journal TEXT UNIQUE, "
                "structure TEXT UNIQUE);"
                "CREATE UNIQUE INDEX artifacts ON objects(kind,artifact) "
                "WHERE artifact IS NOT NULL;"
                "CREATE INDEX object_kind ON objects(kind,name);"
            )
        except BaseException:
            self.close()
            raise

    def close(self):
        if self._closed:
            return
        try:
            if not self._db_closed:
                try:
                    self.db.close()
                    self._db_closed = True
                except BaseException as exc:
                    # Do not let TemporaryDirectory's GC callback erase state
                    # underneath an unconfirmed reader. The exception retains
                    # this owner for explicit receiving; upload restart is not
                    # promised by retaining disposable resource ownership.
                    self._scratch._finalizer.detach()
                    raise DatasetCloseUncertain(self) from exc
        finally:
            if self._root_fd is not None:
                os.close(self._root_fd)
                self._root_fd = None
        if self._scratch is not None:
            self._scratch.cleanup()
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def add(self, header, source=None):
        header = checked_header(header)
        source = header["name"] if source is None else source
        safe_name(source)
        if (
            header["kind"] == "collection"
            and self.db.execute("SELECT 1 FROM objects WHERE kind='collection' LIMIT 1").fetchone()
        ):
            raise ValueError("duplicate collection authority")
        try:
            self.db.execute(
                "INSERT INTO objects(name,kind,source,header,artifact,journal,structure) "
                "VALUES (?,?,?,?,?,?,?)",
                (
                    header["name"],
                    header["kind"],
                    source,
                    canonical_json_bytes(header),
                    header.get("artifact_id"),
                    header.get("journal_id"),
                    header.get("structure_path"),
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError("duplicate object path or semantic identity") from exc
        self.counts["indexed_objects"] += 1

    def load_inventory(self, path, *, expected_sha256):
        if not _SHA.fullmatch(expected_sha256):
            raise ValueError("expected inventory identity is required")
        digest = hashlib.sha256()
        with open(path, "rb") as stream:
            while line := stream.readline(HEADER_MAX + 1):
                if len(line) > HEADER_MAX or not line.endswith(b"\n"):
                    raise ValueError("inventory row exceeds admitted size or lacks terminator")
                digest.update(line)
                row = json.loads(line)
                if canonical_json_bytes(row) + b"\n" != line:
                    raise ValueError("inventory must use canonical JSON records")
                source = row.pop("source")
                if self.counts["indexed_objects"] == 0 and (
                    row.get("kind") != "collection" or row.get("name") != "collection.json"
                ):
                    raise ValueError("first input record must be collection.json authority")
                self.add(row, source)
        if digest.hexdigest() != expected_sha256:
            raise ValueError("input inventory differs from explicitly selected identity")
        self.inventory_sha256 = digest.hexdigest()
        self.db.commit()

    def iter_headers(self):
        cursor = self.db.execute("SELECT header FROM objects ORDER BY ordinal")
        try:
            for (raw,) in cursor:
                yield json.loads(raw)
        finally:
            cursor.close()

    def _row(self, name):
        row = self.db.execute("SELECT source,header FROM objects WHERE name=?", (name,)).fetchone()
        if row is None:
            raise ValueError("required archive object is absent: " + name)
        return row[0], json.loads(row[1])

    @contextmanager
    def open_object(self, name):
        source, header = self._row(name)
        parts = safe_name(source)
        directory = os.dup(self._root_fd)
        fd = None
        try:
            for component in parts[:-1]:
                nxt = os.open(
                    component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory
                )
                os.close(directory)
                directory = nxt
            fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=directory)
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_size != header["bytes"]:
                raise ValueError("selected object type or size changed")
            self.counts["opened_objects"] += 1
            stream = os.fdopen(fd, "rb")
            fd = None
            with stream:
                yield stream, header
                after = os.fstat(stream.fileno())
                if (
                    before.st_dev,
                    before.st_ino,
                    before.st_size,
                    before.st_mtime_ns,
                    before.st_ctime_ns,
                ) != (
                    after.st_dev,
                    after.st_ino,
                    after.st_size,
                    after.st_mtime_ns,
                    after.st_ctime_ns,
                ):
                    raise ValueError("selected source changed while being read")
        finally:
            if fd is not None:
                os.close(fd)
            os.close(directory)

    def read_chunks(self, name, end=None):
        with self.open_object(name) as (stream, header):
            limit = header["bytes"] if end is None else end
            if type(limit) is not int or not 0 <= limit <= header["bytes"]:
                raise ValueError("journal prefix lies outside the selected object")
            remaining = limit
            digest = hashlib.sha256()
            while remaining:
                chunk = stream.read(min(CHUNK, remaining))
                if not chunk:
                    raise ValueError("selected source ended early")
                remaining -= len(chunk)
                self.counts["read_bytes"] += len(chunk)
                digest.update(chunk)
                yield chunk
            if limit == header["bytes"]:
                if stream.read(1) or digest.hexdigest() != header["sha256"]:
                    raise ValueError("selected source fixity changed")

    def read_bytes(self, name):
        _, header = self._row(name)
        if header["bytes"] > ATOM_MAX:
            raise ValueError("requested materialized atom exceeds admitted size")
        return b"".join(self.read_chunks(name))

    @property
    def collection(self):
        rows = self.db.execute("SELECT name FROM objects WHERE kind='collection'").fetchmany(2)
        if len(rows) != 1:
            raise ValueError("exactly one collection authority is required")
        raw = self.read_bytes(rows[0][0])
        value = json.loads(raw)
        if canonical_json_bytes(value) != raw:
            raise ValueError("collection document is not canonical JSON")
        return value

    def members(self):
        cursor = self.db.execute(
            "SELECT header FROM objects WHERE kind='payload' ORDER BY artifact"
        )
        try:
            for (raw,) in cursor:
                row = json.loads(raw)
                yield {
                    "artifact_id": row["artifact_id"],
                    "bytes": row["bytes"],
                    "sha256": row["sha256"],
                }
        finally:
            cursor.close()

    def bindings(self):
        cursor = self.db.execute(
            "SELECT name,artifact FROM objects WHERE kind='binding' ORDER BY artifact"
        )
        try:
            for name, artifact in cursor:
                raw = self.read_bytes(name)
                value = json.loads(raw)
                if canonical_json_bytes(value) != raw:
                    raise ValueError("member binding is not canonical JSON")
                binding = MemberHistoryBinding.from_mapping(value)
                if binding.artifact_id != artifact:
                    raise ValueError("member binding path identity differs")
                yield binding
        finally:
            cursor.close()

    def journal_ids(self):
        cursor = self.db.execute(
            "SELECT journal FROM objects WHERE kind='journal' ORDER BY journal"
        )
        try:
            for (identity,) in cursor:
                yield identity
        finally:
            cursor.close()

    def read_journal(self, identity, end=None):
        row = self.db.execute("SELECT name FROM objects WHERE journal=?", (identity,)).fetchone()
        if row is None:
            raise ValueError("required canonical journal is absent")
        yield from self.read_chunks(row[0], end)

    def read_structure(self, path):
        row = self.db.execute("SELECT name FROM objects WHERE structure=?", (path,)).fetchone()
        if row is None:
            raise ValueError("required history structure is absent")
        yield from self.read_chunks(row[0])

    def structure_paths(self):
        cursor = self.db.execute(
            "SELECT structure FROM objects WHERE kind='structure' ORDER BY structure"
        )
        try:
            for (path,) in cursor:
                yield path
        finally:
            cursor.close()
