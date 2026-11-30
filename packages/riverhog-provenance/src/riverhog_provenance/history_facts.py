"""Incremental exact history facts in the original Native corpus workspace.

Selections point to shared typed sets and entry coverage chains.  A selection
never stores its transitive membership.  Fresh providers admit new immutable
inputs; retaining a fact does not retain a provider, permission or source job.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, cast

from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT,
    MEMBER_HISTORY_IMPORTS_SCHEMA,
    MEMBER_HISTORY_ROOTS_SCHEMA,
    PAGE_BYTES_MAX,
    RETAINED_HISTORY_EXTENT,
    SOURCE_BINDING_PROOF_BYTES_MAX,
    HistoryJournalAnchor,
    MemberHistoryBinding,
    MemberHistoryDocument,
    MemberHistoryImport,
    MemberHistoryRoot,
    RecordPage,
    RecordSetCommitment,
    RecordSetRef,
    SourceMemberHistoryBindingProof,
    history_record_page_object_path,
    member_history_object_path,
    read_bounded_history_object,
    source_binding_proof_object_path,
)
from riverhog_canonical_json import canonical_json_bytes

from .errors import JournalValidationCapacity, ProvenanceValidationError

if TYPE_CHECKING:
    from .corpus import CanonicalCorpusValidator
    from .corpus_source import CorpusSnapshotView


def history_fact_key(kind: str, value: Mapping[str, Any]) -> str:
    """Canonical typed node identity, independent of a consumer's catalog build."""
    return hashlib.sha256(canonical_json_bytes({"kind": kind, "value": value})).hexdigest()


def history_prefix_key(anchor: HistoryJournalAnchor) -> str:
    return history_fact_key("prefix", anchor.to_mapping())


def history_entry_key(journal_id: str, sequence: int) -> str:
    return history_fact_key("entry", {"journal_id": journal_id, "sequence": str(sequence)})


class HistoryFactProvider(Protocol):
    """One current borrowing turn; the program never retains this object."""

    def require_current(self) -> None: ...

    def read_structure(self, path: str) -> Iterable[bytes]: ...

    def snapshot(self, anchor: HistoryJournalAnchor) -> CorpusSnapshotView: ...

    def reference_anchor(self, reference: Mapping[str, Any]) -> HistoryJournalAnchor: ...

    def primary_state(self, descriptor: MemberHistoryDocument) -> Mapping[str, Any]: ...


@dataclass(frozen=True, slots=True)
class HistoryFact:
    ordinal: int
    kind: str
    key: str
    payload: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class HistoryObject:
    ordinal: int
    path: str


@dataclass(frozen=True, slots=True)
class HistoryJournal:
    ordinal: int
    anchor: HistoryJournalAnchor


_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS history_nodes (id TEXT PRIMARY KEY,kind TEXT NOT NULL,"
    "payload BLOB NOT NULL,expanded INTEGER NOT NULL DEFAULT 0,"
    "number INTEGER,low INTEGER,on_stack INTEGER NOT NULL DEFAULT 0,component TEXT)",
    "CREATE INDEX IF NOT EXISTS history_unexpanded ON history_nodes(expanded) WHERE expanded=0",
    "CREATE INDEX IF NOT EXISTS history_unassigned ON history_nodes(component) WHERE "
    "component IS NULL",
    "CREATE INDEX IF NOT EXISTS history_numbers ON history_nodes(number)",
    "CREATE TABLE IF NOT EXISTS history_edges (source TEXT,target TEXT,role TEXT,"
    "PRIMARY KEY(source,target,role)) WITHOUT ROWID",
    "CREATE INDEX IF NOT EXISTS history_incoming ON history_edges(target,source)",
    "CREATE TABLE IF NOT EXISTS history_facts (ordinal INTEGER PRIMARY KEY,kind TEXT NOT NULL,"
    "identity TEXT NOT NULL,payload BLOB NOT NULL)",
    "CREATE TABLE IF NOT EXISTS history_fact_latest (kind TEXT,identity TEXT,payload "
    "BLOB,ordinal INTEGER,"
    "PRIMARY KEY(kind,identity)) WITHOUT ROWID",
    "CREATE UNIQUE INDEX IF NOT EXISTS history_latest_ordinal ON history_fact_latest(ordinal)",
    "CREATE TABLE IF NOT EXISTS history_objects (ordinal INTEGER PRIMARY KEY,path TEXT UNIQUE,"
    "content BLOB NOT NULL)",
    "CREATE TABLE IF NOT EXISTS history_journals (journal TEXT PRIMARY KEY,sequence TEXT NOT NULL,"
    "anchor BLOB NOT NULL,exported INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS history_journal_events (ordinal INTEGER PRIMARY KEY,anchor "
    "BLOB NOT NULL)",
    "CREATE TABLE IF NOT EXISTS history_prefix_work (identity TEXT PRIMARY KEY,previous INTEGER "
    "NOT NULL,next_entry INTEGER NOT NULL,documentary BLOB,phase TEXT NOT NULL) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS history_records (authority TEXT,identity TEXT,value BLOB NOT NULL,"
    "PRIMARY KEY(authority,identity)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS history_heads (authority TEXT,journal TEXT,identity TEXT NOT NULL,"
    "PRIMARY KEY(authority,journal)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS history_descriptors (identity TEXT PRIMARY KEY,binding BLOB "
    "NOT NULL,"
    "descriptor BLOB NOT NULL,state BLOB) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS history_walk (depth INTEGER PRIMARY KEY,node TEXT NOT NULL,"
    "after_target TEXT NOT NULL DEFAULT '',after_role TEXT NOT NULL DEFAULT '')",
    "CREATE TABLE IF NOT EXISTS history_stack (position INTEGER PRIMARY KEY,node TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS history_components (identity TEXT PRIMARY KEY) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS history_semantic_roots (identity TEXT PRIMARY KEY,anchor BLOB) "
    "WITHOUT ROWID",
)


class HistoryFactProgram:
    """A direct dependency program borrowing its original corpus's receiving rail.

    Admission expands each immutable node once.  An old complete node cannot
    gain dependencies, so cycle processing touches only the newly admitted
    subgraph and its immediate old targets.  Documentary cycles are condensed;
    cycles containing history imports are invalid.  Physical acknowledgement
    and root readiness belong to the application consuming these facts.
    """

    def __init__(self, corpus: CanonicalCorpusValidator) -> None:
        self._corpus = corpus
        self._invalid_cycle = False
        for statement in _SCHEMA:
            self._write(statement)

    def _one(self, query: str, values: tuple[Any, ...] = ()) -> Any:
        return self._corpus._source_read(query, values)

    def _write(self, query: str, values: tuple[Any, ...] = ()) -> None:
        self._corpus._source_write(query, values)

    def _fact(self, kind: str, key: str, payload: Mapping[str, Any]) -> None:
        encoded = canonical_json_bytes(payload)
        old = self._one(
            "SELECT payload FROM history_fact_latest WHERE kind=? AND identity=?", (kind, key)
        )
        if old == (encoded,):
            return
        self._write(
            "INSERT INTO history_facts(kind,identity,payload) VALUES(?,?,?)", (kind, key, encoded)
        )
        ordinal = self._one("SELECT last_insert_rowid()", ())[0]
        self._write(
            "INSERT INTO history_fact_latest VALUES(?,?,?,?) ON CONFLICT(kind,identity) "
            "DO UPDATE SET payload=excluded.payload,ordinal=excluded.ordinal",
            (kind, key, encoded, ordinal),
        )

    def _node(self, kind: str, value: Mapping[str, Any], *, key: str | None = None) -> str:
        identity = history_fact_key(kind, value) if key is None else key
        encoded = canonical_json_bytes(value)
        old = self._one("SELECT kind,payload FROM history_nodes WHERE id=?", (identity,))
        if old is not None and old != (kind, encoded):
            raise ProvenanceValidationError("history node changed its immutable input")
        self._write(
            "INSERT OR IGNORE INTO history_nodes(id,kind,payload) VALUES(?,?,?)",
            (identity, kind, encoded),
        )
        return identity

    def _edge(self, source: str, target: str, role: str) -> None:
        old = self._one(
            "SELECT 1 FROM history_edges WHERE source=? AND target=? AND role=?",
            (source, target, role),
        )
        if old is not None:
            return
        if self._one("SELECT component FROM history_nodes WHERE id=?", (source,))[0] is not None:
            raise ProvenanceValidationError("admitted history acquired another dependency")
        self._write("INSERT INTO history_edges VALUES(?,?,?)", (source, target, role))
        value = {"source": source, "target": target, "role": role}
        self._fact("edge", history_fact_key("edge", value), value)

    def _read(self, path: str, maximum: int, provider: HistoryFactProvider) -> bytes:
        previous = self._one("SELECT content FROM history_objects WHERE path=?", (path,))
        if previous is not None:
            if len(previous[0]) > maximum:
                raise ProvenanceValidationError("history structure exceeds its declared binding")
            return cast(bytes, previous[0])
        provider.require_current()
        chunks = iter(provider.read_structure(path))
        try:
            content = read_bounded_history_object(chunks, maximum)
        finally:
            close = getattr(chunks, "close", None)
            if close is not None:
                close()
        provider.require_current()
        self._write("INSERT INTO history_objects(path,content) VALUES(?,?)", (path, content))
        payload = {
            "path": path,
            "sha256": hashlib.sha256(content).hexdigest(),
            "bytes": len(content),
        }
        identity = self._node("structure", payload)
        self._fact("structure", identity, payload)
        self._write("UPDATE history_nodes SET expanded=1 WHERE id=?", (identity,))
        return content

    def _object_edge(self, source: str, path: str) -> None:
        raw = self._one("SELECT content FROM history_objects WHERE path=?", (path,))
        if raw is None:
            raise ProvenanceValidationError("history object was not admitted")
        payload = {"path": path, "sha256": hashlib.sha256(raw[0]).hexdigest(), "bytes": len(raw[0])}
        self._edge(source, history_fact_key("structure", payload), "object")

    def _set(self, authority: RecordSetRef, provider: HistoryFactProvider) -> str:
        identity = self._node("set", {"authority": authority.to_mapping()})
        if self._one("SELECT expanded FROM history_nodes WHERE id=?", (identity,)) == (1,):
            return identity
        if authority.schema_id not in (MEMBER_HISTORY_ROOTS_SCHEMA, MEMBER_HISTORY_IMPORTS_SCHEMA):
            raise ProvenanceValidationError("history set has another typed authority")
        commitment = RecordSetCommitment(authority.schema_id)
        terminal = False
        for ordinal in range(authority.record_count + 1):
            path = history_record_page_object_path(authority.records_sha256, ordinal)
            page = RecordPage.from_json_bytes(self._read(path, PAGE_BYTES_MAX, provider))
            if page.authority != authority or page.ordinal != ordinal:
                raise ProvenanceValidationError("history page changed its exact authority")
            self._object_edge(identity, path)
            for row in page.records:
                if set(row) != {"key", "value"} or not isinstance(row["value"], dict):
                    raise ProvenanceValidationError("history set record fields are invalid")
                if authority.schema_id == MEMBER_HISTORY_ROOTS_SCHEMA:
                    root = MemberHistoryRoot.from_mapping(row["value"])
                    if root.key != row["key"]:
                        raise ProvenanceValidationError("history root key differs")
                    if root.inclusion == "bound":
                        prior = self._one(
                            "SELECT identity FROM history_heads WHERE authority=? AND journal=?",
                            (identity, root.journal.journal_id),
                        )
                        if prior is not None and prior != (root.key,):
                            raise ProvenanceValidationError("history has conflicting bound heads")
                        self._write(
                            "INSERT OR IGNORE INTO history_heads VALUES(?,?,?)",
                            (identity, root.journal.journal_id, root.key),
                        )
                else:
                    imported = MemberHistoryImport.from_mapping(row["value"])
                    if imported.key != row["key"]:
                        raise ProvenanceValidationError("history import key differs")
                    target = self._node("import", {"imported": imported.to_mapping()})
                    self._edge(identity, target, "set-import")
                commitment.update(row["key"], row["value"])
                self._write(
                    "INSERT OR IGNORE INTO history_records VALUES(?,?,?)",
                    (identity, row["key"], canonical_json_bytes(row["value"])),
                )
                payload = {"authority": authority.to_mapping(), **row}
                self._fact(
                    "record",
                    history_fact_key("record", {"authority": identity, "key": row["key"]}),
                    payload,
                )
            if page.terminal:
                terminal = True
                break
        if not terminal or commitment.ref() != authority:
            raise ProvenanceValidationError("history set is incomplete or changed")
        self._fact("set", identity, {"authority": authority.to_mapping()})
        self._write("UPDATE history_nodes SET expanded=1 WHERE id=?", (identity,))
        return identity

    def _descriptor(
        self, binding: MemberHistoryBinding, provider: HistoryFactProvider
    ) -> tuple[MemberHistoryDocument, Mapping[str, Any]]:
        encoded_binding = canonical_json_bytes(binding.to_mapping())
        previous = self._one(
            "SELECT binding,descriptor,state FROM history_descriptors WHERE identity=?",
            (binding.history_sha256,),
        )
        if previous is not None:
            if previous[0] != encoded_binding:
                raise ProvenanceValidationError("history descriptor binding changed")
            return MemberHistoryDocument.from_json_bytes(previous[1]), json.loads(previous[2])
        raw = self._read(
            member_history_object_path(binding.history_sha256), binding.history_bytes, provider
        )
        descriptor = binding.verify_descriptor(raw)
        roots = self._set(descriptor.roots, provider)
        self._set(descriptor.imports, provider)
        primary_key = MemberHistoryRoot(descriptor.primary.journal, "bound").key
        primary = self._one(
            "SELECT value FROM history_records WHERE authority=? AND identity=?",
            (roots, primary_key),
        )
        if primary is None or MemberHistoryRoot.from_mapping(
            json.loads(primary[0])
        ) != MemberHistoryRoot(descriptor.primary.journal, "bound"):
            raise ProvenanceValidationError("history omits its exact bound primary")
        state = provider.primary_state(descriptor)
        provider.require_current()
        self._write(
            "INSERT INTO history_descriptors VALUES(?,?,?,?)",
            (binding.history_sha256, encoded_binding, raw, canonical_json_bytes(state)),
        )
        return descriptor, state

    def _prefix(self, anchor: HistoryJournalAnchor) -> str:
        return self._node("prefix", {"anchor": anchor.to_mapping()}, key=history_prefix_key(anchor))

    def _history(self, binding: MemberHistoryBinding, extent: str) -> str:
        if extent not in (BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT):
            raise ValueError("unsupported history extent")
        return self._node("history", {"binding": binding.to_mapping(), "extent": extent})

    def _expand_history(
        self, identity: str, value: Mapping[str, Any], provider: HistoryFactProvider
    ) -> None:
        binding = MemberHistoryBinding.from_mapping(value["binding"])
        descriptor, state = self._descriptor(binding, provider)
        selection = self._node(
            "selection", {"authority": descriptor.roots.to_mapping(), "extent": value["extent"]}
        )
        self._edge(identity, selection, "history-set")
        self._edge(identity, self._set(descriptor.imports, provider), "history-set")
        self._object_edge(identity, member_history_object_path(binding.history_sha256))
        self._fact(
            "history",
            identity,
            {**value, "descriptor": descriptor.to_mapping(), "selected_state": state},
        )

    def _expand_selection(
        self, identity: str, value: Mapping[str, Any], provider: HistoryFactProvider
    ) -> None:
        authority = RecordSetRef.from_mapping(value["authority"])
        selected_set = self._set(authority, provider)
        self._edge(identity, selected_set, "selection-set")
        after = ""
        while (
            row := self._one(
                "SELECT identity,value FROM history_records WHERE authority=? AND identity>? "
                "ORDER BY identity LIMIT 1",
                (selected_set, after),
            )
        ) is not None:
            after, encoded = row
            root = MemberHistoryRoot.from_mapping(json.loads(encoded))
            if value["extent"] == RETAINED_HISTORY_EXTENT or root.inclusion == "bound":
                self._edge(identity, self._prefix(root.journal), "history-root")
                if root.inclusion == "bound":
                    self._semantic_root(root.journal)
        self._fact("selection", identity, value)

    def _expand_import(
        self, identity: str, value: Mapping[str, Any], provider: HistoryFactProvider
    ) -> None:
        imported = MemberHistoryImport.from_mapping(value["imported"])
        path = source_binding_proof_object_path(imported.source_binding_proof_sha256)
        proof = SourceMemberHistoryBindingProof.from_json_bytes(
            self._read(path, SOURCE_BINDING_PROOF_BYTES_MAX, provider)
        )
        proof.verify_import(imported)
        _descriptor, state = self._descriptor(proof.binding, provider)
        if state != imported.input_state:
            raise ProvenanceValidationError("imported State differs from the source primary")
        self._object_edge(identity, path)
        self._edge(identity, self._history(proof.binding, imported.extent), "import-history")
        self._fact(
            "import",
            identity,
            {**value, "binding": proof.binding.to_mapping(), "selected_state": state},
        )

    def _entry_anchor(self, journal_id: str, sequence: int) -> HistoryJournalAnchor:
        row = self._one(
            "SELECT reference,prefix,bytes FROM entries WHERE journal=? AND sequence=?",
            (journal_id, str(sequence)),
        )
        if row is None:
            raise ProvenanceValidationError("history entry lacks its admitted Native header")
        return HistoryJournalAnchor.from_mapping(
            {
                "journal_id": journal_id,
                "through": json.loads(row[0]),
                "prefix_sha256": row[1],
                "prefix_bytes": row[2],
            }
        )

    def _expand_prefix(
        self, identity: str, value: Mapping[str, Any], provider: HistoryFactProvider
    ) -> None:
        anchor = HistoryJournalAnchor.from_mapping(value["anchor"])
        old = self._one(
            "SELECT sequence FROM history_journals WHERE journal=?", (anchor.journal_id,)
        )
        previous = -1 if old is None else int(old[0])
        # Reborrow a fresh exact view after any provider call which may add a source.
        with provider.snapshot(anchor) as snapshot:
            source_anchor = snapshot.source.source_anchor
            assertion_count = snapshot.assertion_count
        if previous < anchor.through_sequence:
            work = self._one(
                "SELECT previous,next_entry,documentary,phase FROM history_prefix_work "
                "WHERE identity=?",
                (identity,),
            )
            if work is None:
                self._fact(
                    "journal",
                    anchor.journal_id,
                    {
                        "anchor": anchor.to_mapping(),
                        "source_anchor": source_anchor.to_mapping(),
                        "entry_count": anchor.through_sequence + 1,
                        "assertion_count": assertion_count,
                    },
                )
                work = previous, previous + 1, None, "entries"
                self._write("INSERT INTO history_prefix_work VALUES(?,?,?,?,?)", (identity, *work))
            previous, start, encoded_after, phase = work
            if phase == "entries":
                while start <= anchor.through_sequence:
                    with provider.snapshot(anchor) as snapshot:
                        entries = snapshot.entries(start=start, limit=128)
                    for entry in entries:
                        sequence = int(entry.entry["sequence"])
                        entry_anchor = self._entry_anchor(anchor.journal_id, sequence)
                        key = history_entry_key(anchor.journal_id, sequence)
                        self._node(
                            "entry",
                            {"journal_id": anchor.journal_id, "sequence": str(sequence)},
                            key=key,
                        )
                        self._fact(
                            "entry",
                            key,
                            {
                                "journal_id": anchor.journal_id,
                                "anchor": entry_anchor.to_mapping(),
                                "kind": entry.entry_kind,
                            },
                        )
                        if sequence:
                            self._edge(
                                key, history_entry_key(anchor.journal_id, sequence - 1), "previous"
                            )
                        self._write("UPDATE history_nodes SET expanded=1 WHERE id=?", (key,))
                    start += len(entries)
                    self._write(
                        "UPDATE history_prefix_work SET next_entry=? WHERE identity=?",
                        (start, identity),
                    )
                self._write(
                    "UPDATE history_prefix_work SET phase='documentary' WHERE identity=?",
                    (identity,),
                )
                phase = "documentary"
            if phase == "documentary":
                after = None if encoded_after is None else tuple(json.loads(encoded_after))
                while True:
                    with provider.snapshot(anchor) as snapshot:
                        page = snapshot.documentary_page(after=after, after_sequence=previous)
                    for incidence in page.rows:
                        dependency = provider.reference_anchor(incidence.reference)
                        original = incidence.reference
                        if (
                            dependency.journal_id,
                            dependency.through_entry_id,
                            dependency.through_sequence,
                            dependency.through_json_sha256,
                        ) != (
                            original["journal_id"],
                            original["entry"]["entry_id"],
                            int(original["entry"]["sequence"]),
                            original["entry"]["json_sha256"],
                        ):
                            raise ProvenanceValidationError(
                                "history reference changed its original address"
                            )
                        self._edge(
                            history_entry_key(anchor.journal_id, int(incidence.entry["sequence"])),
                            self._prefix(dependency),
                            "documentary",
                        )
                        after = incidence.entry["sequence"], incidence.position
                        self._write(
                            "UPDATE history_prefix_work SET documentary=? WHERE identity=?",
                            (canonical_json_bytes(list(after)), identity),
                        )
                    if page.complete:
                        break
                self._write(
                    "UPDATE history_prefix_work SET phase='fork' WHERE identity=?", (identity,)
                )
            if previous < 0:
                with provider.snapshot(anchor) as snapshot:
                    parent = snapshot.fork_anchor()
                if parent is not None:
                    self._edge(
                        history_entry_key(anchor.journal_id, 0), self._prefix(parent), "fork"
                    )
            encoded = canonical_json_bytes(anchor.to_mapping())
            self._write(
                "INSERT INTO history_journals VALUES(?,?,?,0) ON CONFLICT(journal) DO UPDATE "
                "SET sequence=excluded.sequence,anchor=excluded.anchor,exported=0",
                (anchor.journal_id, str(anchor.through_sequence), encoded),
            )
            self._write("INSERT INTO history_journal_events(anchor) VALUES(?)", (encoded,))
            self._write("DELETE FROM history_prefix_work WHERE identity=?", (identity,))
        self._edge(
            identity, history_entry_key(anchor.journal_id, anchor.through_sequence), "prefix-entry"
        )
        self._fact("prefix", identity, value)

    def _drain(self, provider: HistoryFactProvider) -> None:
        if self._invalid_cycle:
            raise ProvenanceValidationError("history program retains a rejected import cycle")
        provider.require_current()
        while (
            row := self._one(
                "SELECT id,kind,payload FROM history_nodes WHERE expanded=0 ORDER BY rowid LIMIT 1"
            )
        ) is not None:
            identity, kind, encoded = row
            value = json.loads(encoded)
            if kind == "prefix":
                self._expand_prefix(identity, value, provider)
            elif kind == "history":
                self._expand_history(identity, value, provider)
            elif kind == "selection":
                self._expand_selection(identity, value, provider)
            elif kind == "import":
                self._expand_import(identity, value, provider)
            elif kind == "set":
                self._set(RecordSetRef.from_mapping(value["authority"]), provider)
            else:
                raise ProvenanceValidationError("history program has an unexpanded unknown node")
            provider.require_current()
            self._write("UPDATE history_nodes SET expanded=1 WHERE id=?", (identity,))
        self._components()
        provider.require_current()

    def _push(self, node: str) -> None:
        number = self._one("SELECT coalesce(max(number),0)+1 FROM history_nodes")[0]
        self._write(
            "UPDATE history_nodes SET number=?,low=?,on_stack=1 WHERE id=?", (number, number, node)
        )
        self._write(
            "INSERT INTO history_walk(depth,node) SELECT coalesce(max(depth),0)+1,? FROM "
            "history_walk",
            (node,),
        )
        self._write(
            "INSERT INTO history_stack(position,node) SELECT coalesce(max(position),0)+1,? "
            "FROM history_stack",
            (node,),
        )

    def _components(self) -> None:
        """Iterative Tarjan traversal with both unbounded stacks in owned SQLite."""
        while True:
            frame = self._one(
                "SELECT depth,node,after_target,after_role FROM history_walk ORDER BY depth "
                "DESC LIMIT 1"
            )
            if frame is None:
                next_node = self._one(
                    "SELECT id FROM history_nodes WHERE component IS NULL AND number IS NULL "
                    "ORDER BY rowid LIMIT 1"
                )
                if next_node is None:
                    return
                self._push(next_node[0])
                continue
            depth, node, after_target, after_role = frame
            edge = self._one(
                "SELECT target,role FROM history_edges WHERE source=? AND (target,role)>(?,?) "
                "ORDER BY target,role LIMIT 1",
                (node, after_target, after_role),
            )
            if edge is not None:
                target, role = edge
                self._write(
                    "UPDATE history_walk SET after_target=?,after_role=? WHERE depth=?",
                    (target, role, depth),
                )
                number, low, on_stack, component = self._one(
                    "SELECT number,low,on_stack,component FROM history_nodes WHERE id=?", (target,)
                )
                if component is not None:
                    continue
                if number is None:
                    self._push(target)
                    continue
                if on_stack:
                    self._write(
                        "UPDATE history_nodes SET low=min(low,?) WHERE id=?", (number, node)
                    )
                continue
            number, low = self._one("SELECT number,low FROM history_nodes WHERE id=?", (node,))
            if number == low:
                self._write("INSERT INTO history_components VALUES(?)", (node,))
                count = 0
                history_cycle = False
                while True:
                    position, member = self._one(
                        "SELECT position,node FROM history_stack ORDER BY position DESC LIMIT 1"
                    )
                    kind = self._one("SELECT kind FROM history_nodes WHERE id=?", (member,))[0]
                    history_cycle = history_cycle or kind in ("history", "import")
                    self._write("DELETE FROM history_stack WHERE position=?", (position,))
                    self._write(
                        "UPDATE history_nodes SET component=?,on_stack=0 WHERE id=?", (node, member)
                    )
                    self._fact("component", member, {"node": member, "component": node})
                    count += 1
                    if member == node:
                        break
                self_loop = self._one(
                    "SELECT 1 FROM history_edges WHERE source=? AND target=? LIMIT 1", (node, node)
                )
                if history_cycle and (count > 1 or self_loop is not None):
                    self._invalid_cycle = True
                    raise ProvenanceValidationError("cyclic member-history imports")
                self._fact("component-complete", node, {"component": node})
            self._write("DELETE FROM history_walk WHERE depth=?", (depth,))
            parent = self._one("SELECT node FROM history_walk ORDER BY depth DESC LIMIT 1")
            if parent is not None:
                self._write("UPDATE history_nodes SET low=min(low,?) WHERE id=?", (low, parent[0]))

    def admit_snapshot(self, anchor: HistoryJournalAnchor, provider: HistoryFactProvider) -> str:
        identity = self._prefix(anchor)
        self._semantic_root(anchor)
        self._drain(provider)
        return identity

    def admit_import(self, imported: MemberHistoryImport, provider: HistoryFactProvider) -> str:
        identity = self._node("import", {"imported": imported.to_mapping()})
        self._drain(provider)
        return identity

    def admit_history(
        self, binding: MemberHistoryBinding, extent: str, provider: HistoryFactProvider
    ) -> str:
        identity = self._history(binding, extent)
        self._drain(provider)
        return identity

    def admit_import_set(self, authority: RecordSetRef, provider: HistoryFactProvider) -> str:
        if authority.schema_id != MEMBER_HISTORY_IMPORTS_SCHEMA:
            raise ValueError("early imports require the typed member history import set")
        identity = self._set(authority, provider)
        self._drain(provider)
        return identity

    def history_selection(self, node: str) -> HistoryFact:
        """Read one exact already admitted history without enumerating its ancestry."""
        row = self._one(
            "SELECT f.ordinal,f.payload FROM history_fact_latest f JOIN history_nodes n "
            "ON n.id=f.identity WHERE f.kind='history' AND f.identity=? "
            "AND n.expanded=1 AND n.component IS NOT NULL",
            (node,),
        )
        if row is None or self._invalid_cycle:
            raise ProvenanceValidationError("history selection is not completely admitted")
        return HistoryFact(row[0], "history", node, json.loads(row[1]))

    def selected_history(self, binding: MemberHistoryBinding, extent: str) -> HistoryFact:
        return self.history_selection(
            history_fact_key("history", {"binding": binding.to_mapping(), "extent": extent})
        )

    def contains_journal(self, journal_id: str) -> bool:
        return bool(
            self._one("SELECT 1 FROM history_journals WHERE journal=?", (journal_id,)) == (1,)
        )

    def validate_complete_selections(self, provider: HistoryFactProvider) -> None:
        """Run Native's separate whole-corpus gate after a caller seals its selections.

        The caller owns this completion boundary. Native freezes source
        ingestion while validating the selected corpus; live append admission
        must not call this as a substitute for its application publication gate.
        """
        provider.require_current()
        after = None
        while page := self.semantic_root_page(after=after):
            for anchor in page:
                self._corpus.select_source(anchor)
            after = history_prefix_key(page[-1])
        self._corpus.validate()
        provider.require_current()

    def _semantic_root(self, anchor: HistoryJournalAnchor) -> None:
        self._write(
            "INSERT OR IGNORE INTO history_semantic_roots VALUES(?,?)",
            (history_prefix_key(anchor), canonical_json_bytes(anchor.to_mapping())),
        )

    def semantic_root_page(
        self, after: str | None = None, limit: int = 64
    ) -> tuple[HistoryJournalAnchor, ...]:
        """Exact declared bound roots; documentary and retained support do not select semantics.

        The continuation key is ``history_prefix_key`` of the last returned anchor.
        """
        self._page_bounds(0, limit)
        output = []
        cursor = "" if after is None else after
        for _ in range(limit):
            row = self._one(
                "SELECT identity,anchor FROM history_semantic_roots WHERE identity>? "
                "ORDER BY identity LIMIT 1",
                (cursor,),
            )
            if row is None:
                break
            cursor = row[0]
            output.append(HistoryJournalAnchor.from_mapping(json.loads(row[1])))
        return tuple(output)

    def record(self, authority: RecordSetRef, key: str) -> Mapping[str, Any] | None:
        """Point-select one record from an already verified exact typed set."""
        selected = history_fact_key("set", {"authority": authority.to_mapping()})
        row = self._one(
            "SELECT r.value FROM history_records r JOIN history_nodes n ON n.id=r.authority "
            "WHERE r.authority=? AND r.identity=? AND n.expanded=1",
            (selected, key),
        )
        return None if row is None else json.loads(row[0])

    def export_source_facts(self, provider: HistoryFactProvider) -> None:
        """Emit original output rows once per admitted source extent, at catalog build."""
        while (
            row := self._one(
                "SELECT journal,anchor FROM history_journals WHERE exported=0 ORDER BY "
                "journal LIMIT 1"
            )
        ) is not None:
            journal, encoded = row
            anchor = HistoryJournalAnchor.from_mapping(json.loads(encoded))
            with provider.snapshot(anchor) as snapshot:
                for assertion in snapshot.assertions():
                    payload = {
                        "journal_id": journal,
                        "entry": assertion.entry,
                        "born": int(assertion.entry["sequence"]),
                        "retired": None
                        if assertion.retired_sequence is None
                        or int(assertion.retired_sequence) > anchor.through_sequence
                        else int(assertion.retired_sequence),
                        "row": assertion.row,
                    }
                    key = history_fact_key(
                        "assertion",
                        {"journal_id": journal, "assertion_id": assertion.row["assertion_id"]},
                    )
                    self._fact("assertion", key, payload)
            provider.require_current()
            self._write(
                "UPDATE history_journals SET exported=1 WHERE journal=? AND anchor=?",
                (journal, encoded),
            )

    @staticmethod
    def _page_bounds(after: int, limit: int) -> None:
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 128:
            raise ValueError("history fact page bounds are invalid")

    def _fact_page(
        self, after: int, limit: int, byte_budget: int, *, completed: bool
    ) -> tuple[HistoryFact, ...]:
        self._page_bounds(after, limit)
        if type(byte_budget) is not int or byte_budget < 1:
            raise ValueError("history fact byte admission must be positive")
        table = "history_fact_latest" if completed else "history_facts"
        predicate = " AND kind NOT IN ('component','component-complete')" if completed else ""
        output: list[HistoryFact] = []
        admitted = 0
        for _ in range(limit):
            row = self._one(
                "SELECT ordinal,kind,identity,length(payload) FROM "
                + table
                + " WHERE ordinal>?"
                + predicate
                + " ORDER BY ordinal LIMIT 1",
                (after,),
            )
            if row is None:
                break
            size = row[3] + len(row[1]) + len(row[2])
            if size > byte_budget - admitted:
                if not output:
                    raise JournalValidationCapacity(
                        "next history fact exceeds admitted output bytes"
                    )
                break
            encoded = self._one("SELECT payload FROM " + table + " WHERE ordinal=?", (row[0],))
            if encoded is None or len(encoded[0]) != row[3]:
                raise ProvenanceValidationError("history fact changed during bounded export")
            payload = json.loads(encoded[0])
            if completed and row[1] == "journal":
                payload.pop("source_anchor", None)
            output.append(HistoryFact(row[0], row[1], row[2], payload))
            after = row[0]
            admitted += size
        return tuple(output)

    def fact_page(
        self, after: int = 0, limit: int = 64, *, byte_budget: int = 16 * 1024 * 1024
    ) -> tuple[HistoryFact, ...]:
        return self._fact_page(after, limit, byte_budget, completed=False)

    def object_page(self, after: int = 0, limit: int = 64) -> tuple[HistoryObject, ...]:
        self._page_bounds(after, limit)
        output = []
        for _ in range(limit):
            row = self._one(
                "SELECT ordinal,path FROM history_objects WHERE ordinal>? ORDER BY ordinal LIMIT 1",
                (after,),
            )
            if row is None:
                break
            after = row[0]
            output.append(HistoryObject(*row))
        return tuple(output)

    def completed_fact_page(
        self, after: int = 0, limit: int = 64, *, byte_budget: int = 16 * 1024 * 1024
    ) -> tuple[HistoryFact, ...]:
        """Latest archive facts, excluding transient source and readiness coordinates."""
        return self._fact_page(after, limit, byte_budget, completed=True)

    def journal_page(self, after: int = 0, limit: int = 64) -> tuple[HistoryJournal, ...]:
        self._page_bounds(after, limit)
        output = []
        for _ in range(limit):
            row = self._one(
                "SELECT ordinal,anchor FROM history_journal_events WHERE ordinal>? ORDER BY "
                "ordinal LIMIT 1",
                (after,),
            )
            if row is None:
                break
            after = row[0]
            output.append(
                HistoryJournal(row[0], HistoryJournalAnchor.from_mapping(json.loads(row[1])))
            )
        return tuple(output)

    def required_journal_page(
        self, after: str | None = None, limit: int = 64
    ) -> tuple[HistoryJournalAnchor, ...]:
        """Current physical maxima, for one completed source preparation export."""
        self._page_bounds(0, limit)
        output = []
        cursor = "" if after is None else after
        for _ in range(limit):
            row = self._one(
                "SELECT journal,anchor FROM history_journals WHERE journal>? ORDER BY journal "
                "LIMIT 1",
                (cursor,),
            )
            if row is None:
                break
            cursor = row[0]
            output.append(HistoryJournalAnchor.from_mapping(json.loads(row[1])))
        return tuple(output)


__all__ = [
    "HistoryFact",
    "HistoryFactProgram",
    "HistoryFactProvider",
    "HistoryJournal",
    "HistoryObject",
    "history_entry_key",
    "history_fact_key",
    "history_prefix_key",
]
