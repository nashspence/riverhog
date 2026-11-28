"""Direct disposable validation experiment over the pinned canonical semantics.

No upload/session/row replay checkpoint is constructed. Exact documentary frames,
identity indexes and prefix *commitments* are validation data, not resumable state.
This version rechecks the effective graph after EVERY documentary frame. Its
work is sum-of-prefix graph sizes; it is deliberately not a general linear-growth
solution. Disk-backed indexes bound memory, not total work. See SOURCE-AUDIT.md.

Private source dependencies are explicit review inputs, not a proposed public API:
graph._Validator and journal_store's read-only views/reader lease implementation.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import tempfile
import weakref
from collections import Counter
from collections.abc import Iterable
from contextlib import closing
from pathlib import Path
from typing import Any

from riverhog_archive_contracts import (
    RETAINED_HISTORY_EXTENT,
    HistoryJournalAnchor,
    MemberHistoryBinding,
    MemberHistoryStore,
    binding_tree_commitment,
    provenance_structure_identity,
)
from riverhog_canonical_json import canonical_json_bytes
from riverhog_protocol.artifact_identity import ArtifactMemberIdentityDocument
from riverhog_protocol.collection_description import (
    MAX_COLLECTION_DESCRIPTION_REVISION,
    validate_collection_description,
)
from riverhog_protocol.collection_production_provenance import (
    COLLECTION_MEMBER_ROLE,
    collection_production_contract,
)
from riverhog_protocol.collection_tags import MAX_COLLECTION_TAG_REVISION, validate_collection_tag
from riverhog_protocol.manifest import ArtifactSetIdentityBuilder
from riverhog_provenance import CanonicalCorpusValidator, MemberHistoryClosure
from riverhog_provenance.common import fingerprint
from riverhog_provenance.delivery import selected_delivery_occurrence
from riverhog_provenance.errors import ProvenanceValidationError
from riverhog_provenance.graph import _Validator, iter_assertions, time_ns
from riverhog_provenance.journal import (
    JournalSummary,
    _body_assertions,
    _identity_signature,
    iter_journal_frames,
)
from riverhog_provenance.journal_store import (
    JournalStore,
    _Findings,
    _Map,
    _Set,
    _SnapshotLease,
    _SnapshotStorage,
)
from riverhog_provenance_contracts import (
    ENTRY_SCHEMA,
    ContractCatalog,
    canonical_document,
    require_canonical_uuid_urn,
)


class DirectStore(JournalStore):
    """Source-compatible snapshot views over a smaller, non-resumable schema."""

    def __init__(self) -> None:
        directory = Path(tempfile.mkdtemp(prefix="minimal-core-validation-"))
        try:
            connection = sqlite3.connect(directory / "snapshot.sqlite3", cached_statements=128)
        except BaseException:
            directory.rmdir()
            raise
        self._storage = _SnapshotStorage(connection, directory, remove_on_release=True)
        self._storage.retain()
        self._lease = _SnapshotLease(self._storage)
        self._closing = False
        self._cleanup = weakref.finalize(self, self._lease.close)
        self._frozen = False
        self.frame_count = 0
        try:
            # Disposable semantic workspace has no restart or durability promise.
            self.db.executescript(
                "PRAGMA synchronous=OFF; PRAGMA cache_size=-512; PRAGMA temp_store=FILE;"
                "CREATE TABLE identities(id TEXT PRIMARY KEY,domain TEXT,value BLOB);"
                "CREATE TABLE assertions(assertion_id TEXT PRIMARY KEY,object_id TEXT,"
                "category TEXT,type TEXT,state_id TEXT,observation_id TEXT,sequence TEXT,"
                "value BLOB,active INTEGER);"
                "CREATE UNIQUE INDEX objects ON assertions(object_id) WHERE active=1;"
                "CREATE INDEX categories ON assertions(category,assertion_id) WHERE active=1;"
                "CREATE INDEX active_type ON assertions(type,object_id) WHERE active=1;"
                "CREATE INDEX observation_links ON assertions(observation_id) WHERE active=1;"
                "CREATE TABLE frames(sequence TEXT PRIMARY KEY,value BLOB,reference BLOB,"
                "prefix_sha256 TEXT,prefix_bytes TEXT);"
                "CREATE TABLE maps(name TEXT,key BLOB,value BLOB,PRIMARY KEY(name,key));"
                "CREATE TABLE findings(key TEXT PRIMARY KEY,value TEXT);"
                "CREATE TABLE edges(kind TEXT,source TEXT,target TEXT,"
                "PRIMARY KEY(kind,source,target));"
                "CREATE INDEX incoming ON edges(kind,target);"
                "CREATE TABLE descriptions(state TEXT,size TEXT,sha256 TEXT,"
                "PRIMARY KEY(state,size,sha256));"
                "CREATE TABLE dag_nodes(node TEXT PRIMARY KEY,degree INTEGER,done INTEGER);"
                "CREATE INDEX ready_nodes ON dag_nodes(degree,done,node);"
            )
        except BaseException:
            self.close()
            raise


class DirectSummary(JournalSummary):
    def anchor_at(self, sequence: int) -> dict[str, Any]:
        if type(sequence) is not int or not 0 <= sequence < len(self.frames):
            raise IndexError(sequence)
        if self._store is None:
            raise RuntimeError("exact prefix lookup requires owned storage")
        row = self._store.db.execute(
            "SELECT reference,prefix_sha256,prefix_bytes FROM frames WHERE sequence=?",
            (str(sequence),),
        ).fetchone()
        if row is None:
            raise RuntimeError("validated frame prefix missing")
        return {
            "journal_id": self.journal_id,
            "through": json.loads(row[0]),
            "prefix_sha256": row[1],
            "prefix_bytes": row[2],
        }


class _Edges:
    def __init__(self, store: DirectStore, kind: str) -> None:
        self.store, self.kind = store, kind

    def append(self, pair: tuple[str, str]) -> None:
        self.store.db.execute("INSERT OR IGNORE INTO edges VALUES(?,?,?)", (self.kind, *pair))

    def __iter__(self):
        with closing(
            self.store.db.execute("SELECT source,target FROM edges WHERE kind=?", (self.kind,))
        ) as rows:
            yield from rows


class DirectGraphValidator(_Validator):
    """Run the maintained pure semantic program with bounded disk-backed views."""

    def __init__(self, store, catalog, journal_id, require_profiles, counts):
        self.store, self.catalog, self.journal_id = store, catalog, journal_id
        self.require_profiles, self.counts = require_profiles, counts
        self.objects = store.objects
        self.externals, self.profiles = _Map(store, "externals"), _Map(store, "profiles")
        self.findings = _Findings(store)

    def _observation_observer(self, identity: str, agent_id: str) -> bool:
        # One source row is bounded by the existing journal-entry atom bound.
        return any(
            item["agent_id"] == agent_id for item in self.node(identity, "activity")["associations"]
        )

    def aggregates(self):
        return (
            _Map(self.store, "generation"),
            _Map(self.store, "invalidation"),
            _Edges(self.store, "derivation"),
            _Edges(self.store, "specialization"),
            _Map(self.store, "captures"),
            _Set(self.store, "ends"),
            _Set(self.store, "slots"),
        )

    def validation_rows(self):
        self.counts["effective_graph_passes"] += 1
        for row in self.objects.values():
            self.counts["effective_rows_checked"] += 1
            if row["type"] in ("observation", "reported_description") and "content" in row:
                size, digest = fingerprint(row["content"])
                self.store.db.execute(
                    "INSERT OR IGNORE INTO descriptions VALUES(?,?,?)",
                    (row["state"]["object_id"], str(size), digest),
                )
            yield row

    def _disk_acyclic(self, kind):
        db = self.store.db
        db.execute("DELETE FROM dag_nodes")
        db.execute(
            "INSERT OR IGNORE INTO dag_nodes SELECT source,0,0 FROM edges WHERE kind=?", (kind,)
        )
        db.execute(
            "INSERT OR IGNORE INTO dag_nodes SELECT target,0,0 FROM edges WHERE kind=?", (kind,)
        )
        db.execute(
            "UPDATE dag_nodes SET degree=(SELECT count(*) FROM edges WHERE kind=? AND target=node)",
            (kind,),
        )
        while row := db.execute(
            "SELECT node FROM dag_nodes WHERE degree=0 AND done=0 LIMIT 1"
        ).fetchone():
            db.execute("UPDATE dag_nodes SET done=1 WHERE node=?", row)
            db.execute(
                "UPDATE dag_nodes SET degree=degree-1 WHERE node IN "
                "(SELECT target FROM edges WHERE kind=? AND source=?)",
                (kind, row[0]),
            )
            self.counts["dag_nodes_consumed"] += 1
        if db.execute("SELECT 1 FROM dag_nodes WHERE done=0 LIMIT 1").fetchone():
            raise ProvenanceValidationError(f"{kind} graph contains a cycle")

    def finish(self, generation, invalidation, derivations, specializations):
        self._disk_acyclic("derivation")
        self._disk_acyclic("specialization")
        self._lifecycle_times(generation, invalidation)
        # Same pure semantic checks, evaluated by indexed queries instead of
        # allocating collection-sized sets and dictionaries in graph._Validator.
        if self.store.db.execute(
            "SELECT 1 FROM assertions a WHERE a.active=1 AND a.type='observation' "
            "AND json_extract(a.value,'$.address_status')='known' AND NOT EXISTS "
            "(SELECT 1 FROM assertions b WHERE b.active=1 AND b.type='locator_binding' "
            "AND b.observation_id=a.object_id) LIMIT 1"
        ).fetchone():
            raise ProvenanceValidationError("known address requires an observed locator binding")
        with closing(
            self.store.db.execute("SELECT state FROM descriptions GROUP BY state HAVING count(*)>1")
        ) as rows:
            for (state,) in rows:
                self.findings.append(
                    f"{state}: conflicting primary-content descriptions; no value selected"
                )


def _admit_frame(store, frame, document, counts):
    db = store.db
    journal = document["journal_id"]
    old = db.execute("SELECT domain,value FROM identities WHERE id=?", (journal,)).fetchone()
    if old not in (None, ("journal", b"")):
        raise ProvenanceValidationError("journal identity overlaps another identity domain")
    db.execute("INSERT OR IGNORE INTO identities VALUES(?,'journal',?)", (journal, b""))
    if db.execute("SELECT 1 FROM identities WHERE id=?", (document["id"],)).fetchone():
        raise ProvenanceValidationError("entry identity reused or identity domains overlap")
    db.execute("INSERT INTO identities VALUES(?,'entry',?)", (document["id"], frame.json_bytes))
    # The input entry itself bounds this temporary set; historical identities are
    # indexed on disk. Retired assertion IDs never become reusable.
    targets = set()
    for target in document["body"].get("retracts", ()):
        identity = target["assertion_id"]
        if identity in targets:
            raise ProvenanceValidationError("duplicate correction target")
        targets.add(identity)
        row = db.execute(
            "SELECT a.active,f.reference FROM assertions a JOIN frames f USING(sequence) "
            "WHERE a.assertion_id=?",
            (identity,),
        ).fetchone()
        if row is None or json.loads(row[1]) != target["entry"]:
            raise ProvenanceValidationError("correction target has no exact earlier assertion")
        if row[0] != 1:
            raise ProvenanceValidationError(
                "correction cannot reactivate or retract an already retired assertion"
            )
        db.execute("UPDATE assertions SET active=0 WHERE assertion_id=?", (identity,))
    for category, row in iter_assertions(_body_assertions(document)):
        if db.execute("SELECT 1 FROM identities WHERE id=?", (row["assertion_id"],)).fetchone():
            raise ProvenanceValidationError(
                "assertion identities cannot be reused or overlap another domain"
            )
        db.execute("INSERT INTO identities VALUES(?,'assertion',?)", (row["assertion_id"], b""))
        signature = _identity_signature(row)
        prior = db.execute(
            "SELECT domain,value FROM identities WHERE id=?", (row["id"],)
        ).fetchone()
        if prior not in (None, ("referent", signature)):
            raise ProvenanceValidationError(
                "an immutable referent or identity domain was redefined"
            )
        db.execute(
            "INSERT OR IGNORE INTO identities VALUES(?,'referent',?)", (row["id"], signature)
        )
        try:
            db.execute(
                "INSERT INTO assertions VALUES(?,?,?,?,?,?,?,?,1)",
                (
                    row["assertion_id"],
                    row["id"],
                    category,
                    row["type"],
                    row.get("state", {}).get("object_id"),
                    row.get("observation_id"),
                    document["sequence"],
                    canonical_document(row),
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise ProvenanceValidationError("duplicate effective entity/record identity") from exc
        counts["assertion_rows_added"] += 1


def validate_journal_chunks_once(
    chunks: Iterable[bytes],
    *,
    catalog=None,
    require_profiles=True,
    expected_anchor=None,
    require_exact_tail=False,
    counts=None,
    **unsupported,
):
    """Synchronous exact journal validation, with no continuation state."""
    for name in ("connection_factory", "on_storage_open"):
        if unsupported.get(name) is None:
            unsupported.pop(name, None)
    if unsupported:
        raise TypeError(f"unsupported direct-validator options: {sorted(unsupported)}")
    counts = Counter() if counts is None else counts
    catalog = ContractCatalog() if catalog is None else catalog
    expected = (
        None
        if expected_anchor is None
        else HistoryJournalAnchor.from_mapping(expected_anchor).to_mapping()
    )
    store = DirectStore()
    counts["journal_validations"] += 1
    digest, length, journal, previous, matched = hashlib.sha256(), 0, None, None, False
    try:
        for sequence, frame in enumerate(iter_journal_frames(chunks)):
            document = frame.document
            try:
                catalog.validate(ENTRY_SCHEMA, document)
                time_ns(document["recorded_at"])
            except (ValueError, TypeError) as exc:
                raise ProvenanceValidationError(f"entry {sequence}: {exc}") from exc
            if int(document["sequence"]) != sequence:
                raise ProvenanceValidationError("noncontiguous journal sequence")
            if journal is None:
                journal = document["journal_id"]
                if (
                    document["entry_kind"] != "journal_init"
                    or document["body"]["journal"]["id"] != journal
                ):
                    raise ProvenanceValidationError("first entry must initialize this journal")
                parent = document["body"]["journal"].get("forked_from")
                if parent and parent["journal_id"] == journal:
                    raise ProvenanceValidationError(
                        "independent fork needs a distinct journal identity"
                    )
            elif (
                document["journal_id"] != journal
                or document["entry_kind"] == "journal_init"
                or document["previous_entry"] != previous
            ):
                raise ProvenanceValidationError(
                    "journal identity, initialization or exact predecessor changed"
                )
            if document["entry_kind"] == "checkpoint":
                body = document["body"]
                if (
                    previous is None
                    or body["covered_through"] != previous
                    or body["prefix_sha256"] != digest.hexdigest()
                    or int(body["prefix_bytes"]) != length
                ):
                    raise ProvenanceValidationError("documentary checkpoint prefix differs")
            _admit_frame(store, frame, document, counts)
            for table in ("maps", "findings", "edges", "descriptions"):
                store.db.execute("DELETE FROM " + table)
            DirectGraphValidator(store, catalog, journal, require_profiles, counts).run()
            recorder = store.objects.get(document["recorded_by_agent_id"])
            if recorder is None or recorder["type"] != "agent":
                raise ProvenanceValidationError("entry recorder must resolve to an effective agent")
            if "recording_context_id" in document:
                context = store.objects.get(document["recording_context_id"])
                if context is None or context["type"] != "context":
                    raise ProvenanceValidationError("recording context does not resolve")
            encoded = frame.encoded
            digest.update(encoded)
            length += len(encoded)
            previous = frame.reference
            store.db.execute(
                "INSERT INTO frames VALUES(?,?,?,?,?)",
                (
                    str(sequence),
                    frame.json_bytes,
                    canonical_document(previous),
                    digest.hexdigest(),
                    str(length),
                ),
            )
            store.frame_count += 1
            counts["journal_frames"] += 1
            counts["journal_bytes"] += len(encoded)
            anchor = {
                "journal_id": journal,
                "through": previous,
                "prefix_sha256": digest.hexdigest(),
                "prefix_bytes": str(length),
            }
            if expected and previous["sequence"] == expected["through"]["sequence"]:
                if anchor != expected:
                    raise ProvenanceValidationError("expected exact journal prefix differs")
                matched = True
        if expected and not matched:
            raise ProvenanceValidationError("expected anchored prefix absent")
        if require_exact_tail and (expected is None or previous != expected["through"]):
            raise ProvenanceValidationError("exact tail anchor required")
        store.freeze()
        summary = DirectSummary(
            journal,
            store.frames,
            store.graph_validation,
            store.retired,
            digest.hexdigest(),
            length,
            store.origins,
        )
        object.__setattr__(summary, "_store", store)
        return summary
    except BaseException:
        store.close()
        raise


class DirectClosure(MemberHistoryClosure):
    """Current exact closure checks using the direct validator, not global patches."""

    def __init__(self, *args, counts, **kwargs):
        self.counts = counts
        super().__init__(*args, **kwargs)

    def remember(self, summary):
        key = canonical_json_bytes(summary.anchor)
        if summary.journal_bytes > 4 * 1024 * 1024:
            return False
        while self._summaries and (
            len(self._summaries) >= 32
            or self._summary_bytes + summary.journal_bytes > 4 * 1024 * 1024
        ):
            old_key, old = next(iter(self._summaries.items()))
            old.close()
            del self._summaries[old_key]
            self._summary_bytes -= old.journal_bytes
        self._summaries[key] = summary
        self._summary_bytes += summary.journal_bytes
        return True

    def summary_at(self, anchor):
        self._require_open()
        key = canonical_json_bytes(anchor.to_mapping())
        cached = self._summaries.get(key)
        chunks = self.read_journal(anchor.journal_id, anchor.prefix_bytes)
        if cached is not None:
            digest, length = hashlib.sha256(), 0
            for chunk in chunks:
                length += len(chunk)
                digest.update(chunk)
            if (length, digest.hexdigest()) != (anchor.prefix_bytes, anchor.prefix_sha256):
                raise ProvenanceValidationError("selected immutable prefix changed")
            self.counts["snapshot_cache_hits"] += 1
            self._summaries.move_to_end(key)
            return cached.borrow()
        summary = validate_journal_chunks_once(
            chunks,
            catalog=self.catalog,
            require_profiles=False,
            expected_anchor=anchor.to_mapping(),
            require_exact_tail=True,
            counts=self.counts,
        )
        if self.remember(summary):
            return summary.borrow()
        return summary


def validate_collection(value):
    """Strict prototype collection authority, with current description/tag atoms."""
    fields = {
        "format",
        "artifact_set_sha256",
        "binding_tree_sha256",
        "delivery_context_id",
        "member_count",
        "description",
        "tags",
        "description_revision",
        "tags_revision",
    }
    if (
        type(value) is not dict
        or set(value) != fields
        or value["format"] != "riverhog-minimal-core-collection/v1"
    ):
        raise ProvenanceValidationError("invalid minimal-core collection authority fields")
    for field in ("artifact_set_sha256", "binding_tree_sha256"):
        if type(value[field]) is not str or re.fullmatch(r"[0-9a-f]{64}", value[field]) is None:
            raise ProvenanceValidationError("invalid collection commitment")
    require_canonical_uuid_urn(value["delivery_context_id"], "delivery context")
    if type(value["member_count"]) is not int or value["member_count"] < 1:
        raise ProvenanceValidationError("invalid exact member count")
    if value["description"] is not None:
        validate_collection_description(value["description"])
    for field, maximum in (
        ("description_revision", MAX_COLLECTION_DESCRIPTION_REVISION),
        ("tags_revision", MAX_COLLECTION_TAG_REVISION),
    ):
        if type(value[field]) is not int or not 1 <= value[field] <= maximum:
            raise ProvenanceValidationError("invalid metadata revision")
    if type(value["tags"]) is not list:
        raise ProvenanceValidationError("tags must be an exact ordered array")
    previous = None
    for tag in value["tags"]:
        validate_collection_tag(tag)
        if previous is not None and tag <= previous:
            raise ProvenanceValidationError("tags must be strictly ordered without duplicates")
        previous = tag
    return value


def validate_dataset(dataset):
    """Validate canonical source semantics and exact complete member selections.

    The dataset owner authenticates payload/object bytes, preserves its input
    custody, and exposes bounded read iterators. This does not grant application
    permissions or verify a storage provider's durable acknowledgement.
    """
    counts = Counter()
    catalog = ContractCatalog((collection_production_contract(),))
    collection = validate_collection(dataset.collection)
    artifact_set = ArtifactSetIdentityBuilder()
    tree = binding_tree_commitment(
        value
        if isinstance(value, MemberHistoryBinding)
        else MemberHistoryBinding.from_mapping(value)
        for value in dataset.bindings()
    )
    if (
        tree.root_sha256 != collection["binding_tree_sha256"]
        or tree.count != collection["member_count"]
    ):
        raise ProvenanceValidationError("selected binding tree differs from collection authority")

    def read_journal(identity, end=None):
        counts["history_journal_read_calls"] += 1
        for chunk in dataset.read_journal(identity, end):
            counts["history_journal_read_bytes"] += len(chunk)
            yield chunk

    def read_structure(path):
        counts["structure_read_calls"] += 1
        for chunk in dataset.read_structure(path):
            counts["structure_read_bytes"] += len(chunk)
            yield chunk

    # Even unselected supplemental structural records must be a well-formed
    # canonical object under their exact named identity. Closure below checks
    # semantic completeness of every root-selected member/history dependency.
    for path in dataset.structure_paths():
        raw = b"".join(read_structure(path))
        if provenance_structure_identity(raw).relative_path != path:
            raise ProvenanceValidationError("structural object differs from its named identity")

    with DirectClosure(
        MemberHistoryStore(read_structure),
        read_journal,
        member_role=COLLECTION_MEMBER_ROLE,
        catalog=catalog,
        counts=counts,
    ) as closure:
        with CanonicalCorpusValidator() as corpus:
            for identity in dataset.journal_ids():
                summary = validate_journal_chunks_once(
                    read_journal(identity), catalog=catalog, require_profiles=False, counts=counts
                )
                remembered = False
                try:
                    if summary.journal_id != identity:
                        raise ProvenanceValidationError(
                            "journal object is bound under another identity"
                        )
                    corpus.add(summary)
                    counts["corpus_journals"] += 1
                    remembered = closure.remember(summary)
                finally:
                    if not remembered:
                        summary.close()
            corpus.validate()
        last = None
        for member, raw_binding in zip(dataset.members(), dataset.bindings(), strict=True):
            binding = (
                raw_binding
                if isinstance(raw_binding, MemberHistoryBinding)
                else MemberHistoryBinding.from_mapping(raw_binding)
            )
            identity, length, digest = member["artifact_id"], int(member["bytes"]), member["sha256"]
            if last is not None and identity <= last:
                raise ProvenanceValidationError("member selection is not unique canonical order")
            last = identity
            artifact_set.add(
                ArtifactMemberIdentityDocument.model_validate(
                    {"artifact_id": identity, "bytes": str(length), "sha256": digest}
                )
            )
            if (binding.artifact_id, binding.bytes, binding.sha256) != (identity, length, digest):
                raise ProvenanceValidationError("history binding differs from exact member fixity")
            closure.resolve(binding, extent=RETAINED_HISTORY_EXTENT)
            history = closure.store.descriptor(binding)
            with closure.summary_at(history.primary.journal) as summary:
                selected_delivery_occurrence(
                    summary,
                    binding={"artifact_id": identity, **history.primary.to_mapping()},
                    artifact_id=identity,
                    byte_count=length,
                    sha256=digest,
                    member_role=COLLECTION_MEMBER_ROLE,
                )
                association = summary.graph_validation.objects[
                    history.primary.delivery_association_id
                ]
                if association["delivery_context_id"] != collection["delivery_context_id"]:
                    raise ProvenanceValidationError(
                        "member delivery names another collection context"
                    )
            counts["member_selections"] += 1
        if counts["member_selections"] == 0:
            raise ProvenanceValidationError("archive has no members")
        if (artifact_set.finish(), artifact_set.count) != (
            collection["artifact_set_sha256"],
            collection["member_count"],
        ):
            raise ProvenanceValidationError("complete member set differs from collection authority")
    return dict(counts)
