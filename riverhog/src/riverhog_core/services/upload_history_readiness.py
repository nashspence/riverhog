"""Direct encrypted history readiness in the registered primary facts workspace."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from contextlib import closing
from typing import Any, cast

from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_canonical_json import canonical_json_bytes
from riverhog_provenance import HistoryFactProgram

from riverhog_core.checkpoint_sha256 import CheckpointSHA256


def _one(db: sqlite3.Connection, query: str, values: tuple[Any, ...] = ()) -> Any:
    with closing(db.execute(query, values)) as rows:
        return rows.fetchone()


def _write(db: sqlite3.Connection, query: str, values: tuple[Any, ...] = ()) -> None:
    with closing(db.execute(query, values)):
        pass


def install(db: sqlite3.Connection) -> None:
    for statement in (
        "CREATE TABLE history_readiness_cursor(singleton INTEGER PRIMARY KEY,ordinal INTEGER "
        "NOT NULL)",
        "INSERT INTO history_readiness_cursor VALUES(1,0)",
        "CREATE TABLE history_readiness_nodes(identity TEXT PRIMARY KEY,component TEXT,kind "
        "TEXT,payload BLOB)",
        "CREATE INDEX history_readiness_members ON history_readiness_nodes(component,identity)",
        "CREATE TABLE history_readiness_edges(source TEXT,target TEXT,PRIMARY "
        "KEY(source,target)) WITHOUT ROWID",
        "CREATE TABLE history_readiness_components(identity TEXT PRIMARY KEY,pending INTEGER "
        "NOT NULL,ready INTEGER NOT NULL)",
        "CREATE TABLE history_readiness_dependencies(source TEXT,target TEXT,PRIMARY "
        "KEY(source,target)) WITHOUT ROWID",
        "CREATE INDEX history_readiness_dependents ON "
        "history_readiness_dependencies(target,source)",
        "CREATE TABLE history_readiness_physical(identity TEXT PRIMARY KEY,kind TEXT,payload "
        "BLOB,ready INTEGER NOT NULL)",
        "CREATE INDEX history_readiness_pending ON history_readiness_physical(ready,kind) "
        "WHERE ready=0",
        "CREATE TABLE history_readiness_queue(identity TEXT PRIMARY KEY) WITHOUT ROWID",
        "CREATE TABLE history_custody_journals(journal TEXT PRIMARY KEY,covered INTEGER NOT NULL,"
        "hash_state TEXT NOT NULL,verified INTEGER NOT NULL,pending_offset INTEGER,"
        "pending_bytes INTEGER,pending_sha256 TEXT,pending_hash_state TEXT) WITHOUT ROWID",
        "CREATE TABLE history_custody_ranges(journal TEXT,byte_offset INTEGER,byte_end INTEGER,"
        "hash_state TEXT NOT NULL,PRIMARY KEY(journal,byte_offset)) WITHOUT ROWID",
    ):
        _write(db, statement)


class UploadHistoryReadiness:
    """Detached verified edges plus original acknowledged physical leaves.

    Each completed dependency decrements its direct parents once.  A member
    checks its own root in constant indexed work; there is no per-member
    ancestry walk, receipt-list union or global all-members completion flag.
    """

    def __init__(self, db: sqlite3.Connection, *, metrics: dict[str, int] | None = None) -> None:
        self._db = db
        self.metrics = {} if metrics is None else metrics

    def _count(self, name: str, count: int = 1) -> None:
        self.metrics[name] = self.metrics.get(name, 0) + count

    def sync(self, program: HistoryFactProgram) -> None:
        db = self._db
        after = _one(db, "SELECT ordinal FROM history_readiness_cursor WHERE singleton=1")[0]
        while page := program.fact_page(after=after):
            for fact in page:
                self._count("history_facts")
                value = fact.payload
                if fact.kind == "edge":
                    self._count("history_direct_edges")
                    _write(
                        db,
                        "INSERT OR IGNORE INTO history_readiness_edges VALUES(?,?)",
                        (value["source"], value["target"]),
                    )
                elif fact.kind == "component":
                    _write(
                        db,
                        "INSERT INTO history_readiness_nodes(identity,component) VALUES(?,?) "
                        "ON CONFLICT(identity) DO UPDATE SET component=excluded.component",
                        (value["node"], value["component"]),
                    )
                elif fact.kind == "component-complete":
                    self._component(value["component"])
                elif fact.kind in {
                    "prefix",
                    "structure",
                    "entry",
                    "set",
                    "selection",
                    "history",
                    "import",
                }:
                    _write(
                        db,
                        "INSERT INTO history_readiness_nodes(identity,kind,payload) VALUES(?,?,?) "
                        "ON CONFLICT(identity) DO UPDATE SET "
                        "kind=excluded.kind,payload=excluded.payload",
                        (fact.key, fact.kind, canonical_json_bytes(value)),
                    )
                    if fact.kind in {"prefix", "structure"}:
                        _write(
                            db,
                            "INSERT OR IGNORE INTO history_readiness_physical VALUES(?,?,?,0)",
                            (fact.key, fact.kind, canonical_json_bytes(value)),
                        )
                after = fact.ordinal
            _write(db, "UPDATE history_readiness_cursor SET ordinal=? WHERE singleton=1", (after,))
        self._propagate()

    def _component(self, identity: str) -> None:
        db = self._db
        if _one(db, "SELECT 1 FROM history_readiness_components WHERE identity=?", (identity,)):
            return
        self._count("history_components")
        pending = _one(
            db,
            "SELECT count(*) FROM history_readiness_nodes n "
            "JOIN history_readiness_physical p ON p.identity=n.identity "
            "WHERE n.component=? AND p.ready=0",
            (identity,),
        )[0]
        with closing(
            db.execute(
                "SELECT t.component FROM history_readiness_nodes n "
                "JOIN history_readiness_edges e ON e.source=n.identity "
                "JOIN history_readiness_nodes t ON t.identity=e.target "
                "WHERE n.component=? AND t.component<>?",
                (identity, identity),
            )
        ) as dependencies:
            for (target_id,) in dependencies:
                self._count("history_component_edges")
                if _one(
                    db,
                    "SELECT 1 FROM history_readiness_dependencies WHERE source=? AND target=?",
                    (identity, target_id),
                ):
                    continue
                target = _one(
                    db,
                    "SELECT ready FROM history_readiness_components WHERE identity=?",
                    (target_id,),
                )
                if target is None:
                    raise RuntimeError("history readiness dependency lacks its completed component")
                _write(
                    db,
                    "INSERT INTO history_readiness_dependencies VALUES(?,?)",
                    (identity, target_id),
                )
                pending += int(not target[0])
        _write(db, "INSERT INTO history_readiness_components VALUES(?,?,0)", (identity, pending))
        if not pending:
            _write(db, "INSERT OR IGNORE INTO history_readiness_queue VALUES(?)", (identity,))
        self._propagate()

    def _propagate(self) -> None:
        db = self._db
        while (
            row := _one(
                db, "SELECT identity FROM history_readiness_queue ORDER BY identity LIMIT 1"
            )
        ) is not None:
            identity = row[0]
            _write(db, "DELETE FROM history_readiness_queue WHERE identity=?", (identity,))
            if _one(
                db, "SELECT ready FROM history_readiness_components WHERE identity=?", (identity,)
            ) == (1,):
                continue
            self._count("history_ready_components")
            _write(
                db,
                "UPDATE history_readiness_components SET ready=1 WHERE identity=? AND pending=0",
                (identity,),
            )
            after = ""
            while (
                parent := _one(
                    db,
                    "SELECT source FROM history_readiness_dependencies WHERE target=? AND source>? "
                    "ORDER BY source LIMIT 1",
                    (identity, after),
                )
            ) is not None:
                self._count("history_ready_edges")
                after = parent[0]
                _write(
                    db,
                    "UPDATE history_readiness_components SET pending=pending-1 WHERE "
                    "identity=? AND ready=0",
                    (after,),
                )
                if _one(
                    db,
                    "SELECT pending,ready FROM history_readiness_components WHERE identity=?",
                    (after,),
                ) == (0, 0):
                    _write(db, "INSERT OR IGNORE INTO history_readiness_queue VALUES(?)", (after,))

    def ready(self, node: str) -> bool:
        self._count("history_ready_probes")
        return bool(
            _one(
                self._db,
                "SELECT c.ready FROM history_readiness_nodes n JOIN history_readiness_components c "
                "ON c.identity=n.component WHERE n.identity=?",
                (node,),
            )
            == (1,)
        )

    def pending(self) -> tuple[str, str, dict[str, Any]] | None:
        for kind in ("structure", "prefix"):
            row = _one(
                self._db,
                "SELECT identity,kind,payload FROM history_readiness_physical WHERE ready=0 "
                "AND kind=? ORDER BY rowid LIMIT 1",
                (kind,),
            )
            if row is not None:
                return row[0], row[1], json.loads(row[2])
        return None

    def acknowledge(self, node: str) -> None:
        """Caller has freshly observed the exact original encrypted custody row."""
        db = self._db
        if _one(db, "SELECT ready FROM history_readiness_physical WHERE identity=?", (node,)) != (
            0,
        ):
            raise RuntimeError("history physical acknowledgment has no pending original")
        self._count("history_physical_acknowledgements")
        _write(db, "UPDATE history_readiness_physical SET ready=1 WHERE identity=?", (node,))
        component = _one(
            db, "SELECT component FROM history_readiness_nodes WHERE identity=?", (node,)
        )[0]
        _write(
            db,
            "UPDATE history_readiness_components SET pending=pending-1 WHERE identity=? AND "
            "ready=0",
            (component,),
        )
        if _one(
            db,
            "SELECT pending,ready FROM history_readiness_components WHERE identity=?",
            (component,),
        ) == (0, 0):
            _write(db, "INSERT OR IGNORE INTO history_readiness_queue VALUES(?)", (component,))
        self._propagate()

    def journal_coverage(self, journal_id: str) -> tuple[int, int | None, int | None, str | None]:
        _write(
            self._db,
            "INSERT OR IGNORE INTO history_custody_journals VALUES(?,0,?,0,NULL,NULL,NULL,NULL)",
            (journal_id, CheckpointSHA256().export_state()),
        )
        return cast(
            tuple[int, int | None, int | None, str | None],
            _one(
                self._db,
                "SELECT covered,pending_offset,pending_bytes,pending_sha256 "
                "FROM history_custody_journals WHERE journal=?",
                (journal_id,),
            ),
        )

    def select_range(self, journal_id: str, offset: int, content: bytes) -> str:
        """Hash only the next physical range against its accepted predecessor."""
        import hashlib

        row = _one(
            self._db,
            "SELECT covered,hash_state,pending_offset FROM history_custody_journals "
            "WHERE journal=?",
            (journal_id,),
        )
        if row is None or row[0] != offset or row[2] is not None or not content:
            raise RuntimeError("history range does not extend its received physical prefix")
        continuation = CheckpointSHA256.from_state(row[1])
        if continuation.total_bytes != offset:
            raise RuntimeError("history range hash checkpoint differs from its received prefix")
        continuation.update(content)
        self._count("history_prefix_hashed_octets", len(content))
        digest = hashlib.sha256(content).hexdigest()
        _write(
            self._db,
            "UPDATE history_custody_journals SET pending_offset=?,pending_bytes=?,pending_sha256=? "
            ",pending_hash_state=? WHERE journal=?",
            (offset, len(content), digest, continuation.export_state(), journal_id),
        )
        return digest

    def acknowledge_range(self, journal_id: str, end: int) -> None:
        row = _one(
            self._db,
            "SELECT covered,hash_state,pending_offset,pending_bytes,pending_hash_state "
            "FROM history_custody_journals WHERE journal=?",
            (journal_id,),
        )
        if row is None or row[0] != row[2] or row[2] + row[3] != end:
            raise RuntimeError("history range acknowledgment differs from its pending original")
        _write(
            self._db,
            "INSERT INTO history_custody_ranges VALUES(?,?,?,?)",
            (journal_id, row[0], end, row[1]),
        )
        _write(
            self._db,
            "UPDATE history_custody_journals SET covered=?,hash_state=?,pending_offset=NULL,"
            "pending_bytes=NULL,pending_sha256=NULL,pending_hash_state=NULL WHERE journal=?",
            (end, row[4], journal_id),
        )

    def verify_prefix(
        self, anchor: HistoryJournalAnchor, read: Callable[[int, int], bytes]
    ) -> None:
        """Bind acknowledged ciphertext to the exact admitted logical prefix.

        Ordinary append ends at its selected prefix and uses the retained digest.
        Reconstructing readiness from a larger old ciphertext range reads only
        that one bounded range's partial tail; earlier ranges are never replayed.
        """
        row = _one(
            self._db,
            "SELECT covered,hash_state,verified FROM history_custody_journals WHERE journal=?",
            (anchor.journal_id,),
        )
        if row is None or row[0] < anchor.prefix_bytes:
            raise RuntimeError("logical history prefix lacks acknowledged physical coverage")
        if row[2] >= anchor.prefix_bytes:
            return
        if row[0] == anchor.prefix_bytes:
            digest = CheckpointSHA256.from_state(row[1])
        else:
            checkpoint = _one(
                self._db,
                "SELECT byte_offset,byte_end,hash_state FROM history_custody_ranges "
                "WHERE journal=? AND byte_offset<? ORDER BY byte_offset DESC LIMIT 1",
                (anchor.journal_id, anchor.prefix_bytes),
            )
            if checkpoint is None or checkpoint[1] < anchor.prefix_bytes:
                raise RuntimeError("history prefix lost its physical hash predecessor")
            digest = CheckpointSHA256.from_state(checkpoint[2])
            if digest.total_bytes != checkpoint[0]:
                raise RuntimeError("history range checkpoint has a different physical offset")
            content = read(checkpoint[0], anchor.prefix_bytes - checkpoint[0])
            if len(content) != anchor.prefix_bytes - checkpoint[0]:
                raise RuntimeError("history prefix read did not supply its exact physical extent")
            self._count("history_prefix_tail_reads")
            self._count("history_prefix_hashed_octets", len(content))
            digest.update(content)
        if digest.total_bytes != anchor.prefix_bytes or digest.hexdigest() != anchor.prefix_sha256:
            raise ValueError("encrypted history prefix differs from its admitted Native identity")
        _write(
            self._db,
            "UPDATE history_custody_journals SET verified=? WHERE journal=?",
            (anchor.prefix_bytes, anchor.journal_id),
        )


__all__ = ["UploadHistoryReadiness", "install"]
