"""Finite research comparator: source factors, not a deployable catalog implementation.

Construction and sealing never call member_relevance or enumerate member support.
The diagnostic evaluator deliberately expands answers only after sealing, for an
independent comparison with the maintained policy. Its per-member query traversal
is measured and is NOT the proposed production query algorithm.
"""
from __future__ import annotations

import dataclasses
import hashlib
import heapq
import json
from collections import Counter, defaultdict, deque
from collections.abc import Mapping
from contextlib import ExitStack
from pathlib import Path
from typing import Any

from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT, HistoryJournalAnchor,
    MemberHistoryBinding, MemberHistoryRoot, MemberHistoryImport,
    MemberHistoryStore, history_record_page_object_path, member_history_object_path,
    source_binding_proof_object_path, MemberHistoryHeads, SourceMemberHistoryBindingProof,
    read_bounded_history_object,
)
from riverhog_archive_contracts.member_history import (
    _verify_selected_pages, MEMBER_HISTORY_ROOTS_SCHEMA,
)
from riverhog_archive_contracts.source_binding_proof import SOURCE_BINDING_PROOF_BYTES_MAX
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.canonical_discovery_extraction import (
    assertion_clause_matches, assertion_postings, declared_profile_sections,
)
from riverhog_core.canonical_discovery_rows import core_edges
from riverhog_core.provenance_binding import verify_selected_member_binding
from riverhog_protocol import ArtifactMemberIdentityDocument
from riverhog_protocol.collection_production_provenance import (
    COLLECTION_MEMBER_ROLE, COLLECTION_MEMBER_HISTORY_ROLE, collection_production_contract,
)
from riverhog_protocol.provenance_transport import CollectionArtifactProvenanceBindingDocument
from riverhog_provenance import CanonicalCorpusValidator, validate_journal
from riverhog_provenance.history import inspect_documentary_node
from riverhog_provenance_contracts import ContractCatalog
from riverhog_provenance.constants import PROVENANCE_JOURNAL_ENTRY_BYTES_MAX

SCOPES = ("member", "input-history", "collection", "recorded-history")
POLICY = {
    "format": "research-compact-discovery-factors/v1",
    "policy_source": "3df618a29aa85fdee07a7825dca88e7ca126429e",
    "scope_rules": "current-member-relevance/all-four-scopes",
    "status": "finite-reference-not-production-generation",
    "selection": "exact-prefix-original-and-effective-distinct",
}


def cj(value):
    return canonical_json_bytes(value)


def ident(value):
    return hashlib.sha256(cj(value)).hexdigest()


def json_value(value):
    """Keep every dataclass field, including bytes, in the accounting/digest."""
    if dataclasses.is_dataclass(value):
        return json_value(dataclasses.asdict(value))
    if hasattr(value, "model_dump"):
        return json_value(value.model_dump(mode="json"))
    if isinstance(value, bytes):
        return {"hex": value.hex()}
    if isinstance(value, dict):
        return {str(k): json_value(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [json_value(v) for v in value]
    return value


def documentary(value):
    pending = [value]
    while pending:
        value = pending.pop()
        node = inspect_documentary_node(value)
        if node.reference is not None:
            yield node.reference
        elif node.descend:
            pending.extend(value.values() if isinstance(value, dict) else value)


class PointObjects(Mapping):
    def __init__(self, owner, anchor):
        self.owner, self.anchor = owner, anchor

    def __getitem__(self, key):
        value = self.owner.point(self.anchor, key)
        if value is None:
            raise KeyError(key)
        return value.value

    def __iter__(self):
        raise TypeError("point view has no whole-graph enumeration")

    def __len__(self):
        raise TypeError("point view has no whole-graph count")


class VerifiedBankStore:
    """Research adapter around unchanged owner verification, exact immutable bytes.

    Main exposes combined set verification only. Calling its existing internal
    set checker here is a research seam; production needs a Native/public owner
    port. No private import is proposed for application code.
    """

    def __init__(self, owner):
        self.owner = owner
        self.raw = MemberHistoryStore(owner._read_structure, on_storage_open=owner.retain)
        self.descriptors, self.sets, self.proofs, self.bound_primary = {}, {}, {}, {}
        self.proof_coordinates = {}
        self.proof_sizes = {}

    @staticmethod
    def set_key(authority):
        return ident(authority.to_mapping())

    def selected_set(self, authority):
        key = self.set_key(authority)
        if key in self.sets:
            original, values = self.sets[key]
            if original != authority:
                raise ValueError("record-set exact authority changed")
            return values
        pages = []
        def stream():
            for page in self.raw.pages(authority):
                pages.append(page)
                yield page
        if authority.schema_id == MEMBER_HISTORY_ROOTS_SCHEMA:
            with MemberHistoryHeads(on_storage_open=self.owner.retain) as heads:
                _verify_selected_pages(authority, stream(), bound_heads=heads)
                heads._commit()
            values = tuple(MemberHistoryRoot.from_mapping(row["value"])
                           for page in pages for row in page.records)
            self.bound_primary[key] = {root.journal for root in values if root.inclusion == "bound"}
        else:
            _verify_selected_pages(authority, stream())
            values = tuple(MemberHistoryImport.from_mapping(row["value"])
                           for page in pages for row in page.records)
        self.sets[key] = authority, values
        self.owner.metrics["record_sets_verified_once"] += 1
        self.owner.metrics["direct_structural_records_verified"] += len(values)
        self.owner.add_record("record_sets", {"key": key, "authority": authority.to_mapping()})
        for ordinal, value in enumerate(values):
            self.owner.add_record("direct_structural_records", {
                "set": key, "ordinal": ordinal, "value": value.to_mapping()})
        return values

    def descriptor(self, binding):
        if binding.history_sha256 in self.descriptors:
            original, descriptor = self.descriptors[binding.history_sha256]
            if original != binding:
                raise ValueError("cached descriptor's exact member binding changed")
            self.owner.metrics["descriptor_exact_binding_reuses"] += 1
            return descriptor
        descriptor = binding.verify_descriptor(read_bounded_history_object(
            self.owner._read_structure(member_history_object_path(binding.history_sha256)), binding.history_bytes))
        self.selected_set(descriptor.roots)
        self.selected_set(descriptor.imports)
        if descriptor.primary.journal not in self.bound_primary[self.set_key(descriptor.roots)]:
            raise ValueError("history omits its exact bound primary")
        self.descriptors[binding.history_sha256] = binding, descriptor
        self.owner.metrics["descriptors_verified_once"] += 1
        return descriptor

    def source_proof(self, imported):
        key = imported.source_binding_proof_sha256
        proof = self.proofs.get(key)
        if proof is None:
            raw = read_bounded_history_object(self.owner._read_structure(
                source_binding_proof_object_path(key)), SOURCE_BINDING_PROOF_BYTES_MAX)
            proof = SourceMemberHistoryBindingProof.from_json_bytes(raw)
            if proof.identity != key:
                raise ValueError("source proof content identity changed")
            self.proofs[key] = proof
            self.proof_sizes[key] = len(raw)
            self.owner.metrics["source_proof_constructor_inclusion_checks"] += 1
        coordinates = (
            imported.source_binding_proof_sha256, imported.source_identity,
            imported.source_collection_id, imported.source_archive_root_sha256,
            imported.source_artifact_set_sha256, imported.source_artifact_id,
            imported.source_history_sha256,
        )
        if key not in self.proof_coordinates:
            proof.verify_import(imported)
            self.proof_coordinates[key] = coordinates
            self.owner.metrics["source_proof_full_verify_import_calls"] += 1
            self.owner.metrics["source_proof_full_verify_import_octets"] += len(proof.archive_root) + self.proof_sizes[key]
        elif self.proof_coordinates[key] != coordinates:
            raise ValueError("inherited history source binding proof differs")
        else:
            self.owner.metrics["source_proof_exact_coordinate_reuses"] += 1
        self.owner.metrics["exact_import_proof_coordinate_checks"] += 1
        self.descriptor(proof.binding)
        return proof


class CompactReference:
    """One immutable, explicitly received source owner for the finite bank."""

    def __init__(self, bank: Path):
        self.bank = bank
        self.spec = json.loads((bank / "bank.json").read_bytes())
        self.owners = []
        self.owner_ids = set()
        self.metrics = Counter()
        self.query_metrics = Counter()
        self.records = []
        self.fact = {}
        self.by_journal = defaultdict(list)
        self.by_object = defaultdict(list)
        self.by_kind = defaultdict(list)
        self.related = defaultdict(list)
        self.journal_subjects = defaultdict(list)
        self.entry_anchors = {}
        self.prefixes = {}
        self.adjacency = defaultdict(set)
        self.histories = {}
        self.root_sets = set()
        self.import_sets = {}
        self.import_adjacency = defaultdict(set)
        self.delivery_support = {}
        self.members = {}
        self.summaries = {}
        self.raw = {}
        self.structures = {}
        self.forks = {}
        self.phase = "constructing"
        self.catalog = ContractCatalog((collection_production_contract(),))
        self.source_manifest = {}
        try:
            self.native = CanonicalCorpusValidator(on_storage_open=self.retain)
            self._compile()
            self._seal()
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.phase == "received":
            return
        self.phase = "receiving"
        while self.owners:
            owner = self.owners[-1]
            owner.close()
            self.owners.pop()
            self.owner_ids.remove(id(owner))
        self.phase = "received"

    def retain(self, owner):
        if id(owner) not in self.owner_ids:
            self.owners.append(owner)
            self.owner_ids.add(id(owner))

    def add_record(self, table, value):
        encoded = cj({"table": table, "value": json_value(value)})
        self.records.append((table, encoded))
        self.metrics[table + "_rows"] += 1
        self.metrics[table + "_field_octets"] += len(encoded)

    def read_input(self, relative):
        raw = (self.bank / relative).read_bytes()
        self.source_manifest[relative] = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        return raw

    def _edge(self, source, target):
        if target not in self.adjacency[source]:
            self.adjacency[source].add(target)
            self.add_record("dependency_edges", {"source": source, "target": target})

    def prefix(self, anchor):
        if not isinstance(anchor, HistoryJournalAnchor):
            anchor = HistoryJournalAnchor.from_mapping(anchor)
        actual = self.entry_anchors.get((anchor.journal_id, anchor.through_sequence))
        if actual != anchor:
            raise ValueError("prefix differs from complete admitted source")
        key = "p:" + ident(anchor.to_mapping())
        if key not in self.prefixes:
            self.prefixes[key] = anchor
            self.add_record("prefixes", {"key": key, "anchor": anchor.to_mapping()})
            self._edge(key, self.coverage_key(anchor.journal_id, anchor.through_sequence))
        return key

    @staticmethod
    def coverage_key(journal, sequence):
        return "c:" + journal + ":" + str(sequence)

    @staticmethod
    def history_key(history, extent):
        return "h:" + history + ":" + extent

    def point(self, anchor, identity):
        self.metrics["native_point_calls_during_" + self.phase] += 1
        return self.native.historical_assertion(
            anchor, identity, byte_budget=PROVENANCE_JOURNAL_ENTRY_BYTES_MAX
        )

    def selected_delivery(self, descriptor):
        key = ident({"artifact_id": descriptor.artifact_id, "bytes": str(descriptor.bytes),
                     "sha256": descriptor.sha256, "primary": descriptor.primary.to_mapping()})
        if key not in self.delivery_support:
            self.delivery_support[key] = self.native.selected_delivery_support(
                binding={"artifact_id": descriptor.artifact_id, **descriptor.primary.to_mapping()},
                artifact_id=descriptor.artifact_id, byte_count=descriptor.bytes,
                sha256=descriptor.sha256, member_role=COLLECTION_MEMBER_ROLE,
                metadata_byte_budget=PROVENANCE_JOURNAL_ENTRY_BYTES_MAX)
            self.metrics["distinct_delivery_selections_checked"] += 1
        return self.delivery_support[key]

    def _compile(self):
        for item in self.spec["journals"]:
            raw = self.read_input(item["file"])
            summary = validate_journal(raw, catalog=self.catalog, require_profiles=False,
                                       on_storage_open=self.retain)
            self.retain(summary)
            if summary.journal_id != item["journal_id"]:
                raise ValueError("journal bank identity differs")
            self.summaries[summary.journal_id] = summary
            self.raw[summary.journal_id] = raw
            self.native.add(summary)
            self.native.require_source_endpoint(HistoryJournalAnchor.from_mapping(summary.anchor))
            self.add_record("sources", summary.anchor)
            self.metrics["native_complete_source_octets"] += len(raw)
            retired = {}
            for sequence, frame in enumerate(summary.frames):
                self.metrics["original_frames_read"] += 1
                self.metrics["original_frame_octets_read"] += len(frame.encoded)
                anchor = HistoryJournalAnchor.from_mapping(summary.anchor_at(sequence))
                self.entry_anchors[(summary.journal_id, sequence)] = anchor
                entry = frame.reference
                self.add_record("entries", {
                    "journal": summary.journal_id, "anchor": anchor.to_mapping(),
                    "kind": frame.document["entry_kind"],
                })
                if sequence == 0:
                    self.forks[summary.journal_id] = frame.document["body"]["journal"].get("forked_from")
                ckey = self.coverage_key(summary.journal_id, sequence)
                self.add_record("entry_support", {"key": ckey})
                if sequence:
                    self._edge(ckey, self.coverage_key(summary.journal_id, sequence - 1))
                for target in frame.document["body"].get("retracts", ()):
                    retired[target["assertion_id"]] = sequence
                for rows in frame.document["body"].get("assertions", {}).values():
                    for row in rows:
                        key = (summary.journal_id, row["assertion_id"])
                        fact = {"journal": summary.journal_id, "entry": entry,
                                "born": sequence, "retired": None, "row": row}
                        self.fact[key] = fact
                        self.by_journal[summary.journal_id].append(key)
                        self.by_object[(summary.journal_id, row["id"])].append(key)
                        self.by_kind[(summary.journal_id, row["type"])].append(key)
                        if row["type"] == "journal_subject" and row["artifact"]["scope"] == "local":
                            self.journal_subjects[(summary.journal_id, row["artifact"]["object_id"])].append(key)
                        if row["type"] in ("generation", "invalidation", "derivation"):
                            ref = row.get("generated_state" if row["type"] == "derivation" else "state")
                            if ref and ref["scope"] == "local":
                                self.related[(summary.journal_id, ref["object_id"])].append(key)
            for key in self.by_journal[summary.journal_id]:
                self.fact[key]["retired"] = retired.get(key[1])
        # Raw documentary coordinates are exact source-owned Native lookups.
        # Entry support links share all lower-prefix incidence without selecting
        # those internal predecessor nodes as historical snapshots.
        for key, fact in self.fact.items():
            row = fact["row"]
            self.add_record("assertions", fact)
            self.add_record("lexical", {
                "journal": key[0], "assertion": key[1],
                "postings": tuple(assertion_postings(row)),
                "profiles": tuple(declared_profile_sections(row)),
                "core_edges": core_edges(row),
            })
            for reference in documentary(row):
                target = self.native.reference_anchor(reference)
                self.add_record("documentary_incidence", {
                    "origin_journal": key[0], "origin_sequence": fact["born"],
                    "origin_assertion": key[1], "reference": reference,
                })
                self._edge(self.coverage_key(key[0], fact["born"]), self.prefix(target))
        for name, mapping in (("journal", self.by_journal), ("object", self.by_object),
                              ("kind", self.by_kind), ("local_state_relation", self.related),
                              ("journal_subject", self.journal_subjects)):
            for selector, facts in mapping.items():
                for fact_key in facts:
                    self.add_record("source_selectors", {
                        "selector": name, "key": json_value(selector), "fact": json_value(fact_key)})
        for journal, parent in self.forks.items():
            if parent is not None:
                self.add_record("forks", {"journal": journal, "fork": parent})
                self._edge(self.coverage_key(journal, 0), self.prefix(parent))
        self.native.validate()  # full tails only; documentary prefixes are not semantic roots
        self.add_record("acceptance", {"selected_roots": "all-complete-source-tails", "accepted": True})
        for item in self.spec["structures"]:
            self.structures[item["path"]] = self.read_input(item["file"])
        self.store = VerifiedBankStore(self)
        pending = deque(MemberHistoryBinding.from_mapping(m["history"]) for m in self.spec["members"])
        while pending:
            binding = pending.popleft()
            if binding.history_sha256 in self.histories:
                if self.histories[binding.history_sha256]["binding"] != binding:
                    raise ValueError("history identity has inconsistent exact binding")
                continue
            descriptor = self.store.descriptor(binding)
            roots = self.store.selected_set(descriptor.roots)
            imports = self.store.selected_set(descriptor.imports)
            selected = self.selected_delivery(descriptor)
            self.prefix(descriptor.primary.journal)
            self.histories[binding.history_sha256] = {
                "binding": binding, "descriptor": descriptor, "roots": roots,
                "imports": (), "state": selected.state_reference,
            }
            self.add_record("histories", {
                "binding": binding.to_mapping(), "descriptor": descriptor.to_mapping(),
                "selected_state": selected.state_reference,
            })
            root_set = self.store.set_key(descriptor.roots)
            import_set = self.store.set_key(descriptor.imports)
            if root_set not in self.root_sets:
                for extent in (BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT):
                    rkey = "r:" + root_set + ":" + extent
                    self.add_record("root_set_selections", {"key": rkey})
                    for root in roots:
                        if extent == RETAINED_HISTORY_EXTENT or root.inclusion == "bound":
                            self._edge(rkey, self.prefix(root.journal))
                self.root_sets.add(root_set)
            if import_set not in self.import_sets:
                targets = []
                ikey = "i:" + import_set
                self.add_record("import_set_selections", {"key": ikey})
                for imported in imports:
                    proof = self.store.source_proof(imported)
                    source = self.store.descriptor(proof.binding)
                    support = self.selected_delivery(source)
                    if support.state_reference != imported.input_state:
                        raise ValueError("import differs from exact source primary State")
                    targets.append((proof.binding, imported.extent))
                    self.add_record("imports", {"origin_set": import_set,
                        "import": imported.to_mapping(), "source_binding": proof.binding.to_mapping()})
                    self._edge(ikey, self.history_key(proof.binding.history_sha256, imported.extent))
                    self.import_adjacency[ikey].add("H:" + proof.binding.history_sha256)
                    pending.append(proof.binding)
                self.import_sets[import_set] = tuple(targets)
            self.histories[binding.history_sha256]["imports"] = self.import_sets[import_set]
            self.import_adjacency["H:" + binding.history_sha256].add("i:" + import_set)
            for extent in (BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT):
                hkey = self.history_key(binding.history_sha256, extent)
                self.add_record("history_selections", {"key": hkey})
                self._edge(hkey, "r:" + root_set + ":" + extent)
                self._edge(hkey, "i:" + import_set)
        self._check_import_cycles()
        for item in self.spec["members"]:
            member = ArtifactMemberIdentityDocument.model_validate(item["member"])
            binding = CollectionArtifactProvenanceBindingDocument.model_validate(item["binding"])
            history_binding = MemberHistoryBinding.from_mapping(item["history"])
            anchor = HistoryJournalAnchor.from_mapping(binding.journal.model_dump(mode="json"))
            history = self.histories[history_binding.history_sha256]
            descriptor = history["descriptor"]
            if (descriptor.artifact_id, descriptor.bytes, descriptor.sha256) != (
                member.artifact_id, int(member.bytes), member.sha256
            ) or descriptor.primary.to_mapping() != {
                "journal": anchor.to_mapping(), "delivery_association_id": binding.delivery_association_id
            }:
                raise ValueError("member/history primary differs")
            def has_history(artifact_id):
                expected = {"scope": "local", "object_id": artifact_id, "object_type": "artifact"}
                return any(self.effective(self.fact[key], anchor) and
                           self.fact[key]["row"]["artifact"] == expected and
                           self.fact[key]["row"]["journal_id"] == anchor.journal_id and
                           self.fact[key]["row"]["role"] == COLLECTION_MEMBER_HISTORY_ROLE
                           for key in self.journal_subjects[(anchor.journal_id, artifact_id)])
            verify_selected_member_binding(
                member=member, binding=binding, journal_id=anchor.journal_id,
                anchor=anchor.to_mapping(), objects=PointObjects(self, anchor),
                has_member_history=has_history, delivery_context_id=item["delivery_context_id"],
            )
            self.members[str(member.artifact_id)] = {**item, "anchor": anchor, "state": history["state"]}
            self.add_record("members", item)
            self.add_record("member_roots", {"artifact": str(member.artifact_id),
                "history": self.history_key(history_binding.history_sha256, RETAINED_HISTORY_EXTENT),
                "primary": self.prefix(anchor), "state": history["state"],
                "delivery_context": item["delivery_context_id"],
                "delivery_association": binding.delivery_association_id})
        for path, raw in sorted(self.structures.items()):
            self.add_record("structure_coverage", {"path": path, "bytes": len(raw),
                                                   "sha256": hashlib.sha256(raw).hexdigest()})
        # Publication requires exactly the original member-selected journal set.
        # One union walk over direct factors, without enumerating a member×node
        # relation, establishes this coverage before the negative-query gate.
        pending = [self.history_key(row["history"]["history_sha256"], RETAINED_HISTORY_EXTENT)
                   for row in self.members.values()]
        seen, covered = set(), set()
        while pending:
            node = pending.pop()
            if node in seen:
                continue
            seen.add(node)
            self.metrics["coverage_union_nodes"] += 1
            if node in self.prefixes:
                covered.add(self.prefixes[node].journal_id)
            pending.extend(self.adjacency[node])
            self.metrics["coverage_union_edges"] += len(self.adjacency[node])
        if covered != set(self.summaries):
            raise ValueError("complete bank has journals outside member-selected coverage")
        self.add_record("coverage", {
            "source_manifest": self.source_manifest,
            "journals": len(self.summaries), "original_assertions": len(self.fact),
            "entries": len(self.entry_anchors), "histories": len(self.histories),
            "member_roots": len(self.members), "sources_complete": True,
            "direct_history_proofs_complete": True, "import_cycles_absent": True,
            "exact_member_selected_journals": sorted(covered),
        })

    def _read_structure(self, path):
        raw = self.structures[path]
        self.metrics["structure_provider_calls"] += 1
        self.metrics["structure_provider_octets"] += len(raw)
        return (raw,)

    def _check_import_cycles(self):
        color = {}
        for start in tuple(self.import_adjacency):
            pending = [(start, False)]
            while pending:
                identity, returning = pending.pop()
                if returning:
                    color[identity] = 2
                    continue
                if color.get(identity) == 1:
                    raise ValueError("cyclic member-history imports")
                if color.get(identity) == 2:
                    continue
                color[identity] = 1
                pending.append((identity, True))
                for target in self.import_adjacency[identity]:
                    self.metrics["import_cycle_direct_edges"] += 1
                    self.add_record("import_cycle_edges", {"source": identity, "target": target})
                    pending.append((target, False))

    def _seal(self):
        self.add_record("policy", POLICY)
        digest = hashlib.sha256(b"research-compact-discovery-complete-generation/v1\n")
        for _, row in sorted(self.records):
            digest.update(len(row).to_bytes(8, "big"))
            digest.update(row)
            self.metrics["seal_rows_hashed"] += 1
            self.metrics["seal_octets_hashed"] += len(row) + 8
        self.generation = digest.hexdigest()
        self.phase = "sealed"
        self.build_metrics = dict(self.metrics)

    @staticmethod
    def effective(fact, anchor):
        return fact["born"] <= anchor.through_sequence and (
            fact["retired"] is None or fact["retired"] > anchor.through_sequence)

    def state_at(self, anchor, reference):
        if reference["object_type"] != "state":
            raise ValueError("causal source is not State")
        if reference["scope"] == "external":
            anchor = self.native.reference_anchor(reference)
        selected = self.point(anchor, reference["object_id"])
        if selected is None or selected.value["type"] != "state":
            raise ValueError("causal source State absent")
        if reference["scope"] == "external" and selected.reference != reference:
            raise ValueError("causal source State is not original exact point")
        return anchor, selected.value

    def _state_parts(self, anchor, state):
        objects = PointObjects(self, anchor)
        occurrence = objects[state["occurrence_id"]]
        artifact = objects[occurrence["artifact_id"]]
        own = {state["id"], occurrence["id"], artifact["id"]}
        activities, context_ids, marked, inputs = set(), set(), set(), []
        if "source_context_id" in occurrence:
            context_ids.add(occurrence["source_context_id"])
        for key in self.related[(anchor.journal_id, state["id"])]:
            self.query_metrics["state_relation_candidates"] += 1
            fact = self.fact[key]
            if not self.effective(fact, anchor):
                continue
            row = fact["row"]
            marked.add(key)
            if "activity_id" in row:
                activities.add(row["activity_id"])
            if row["type"] == "derivation":
                inputs.append(self.state_at(anchor, row["used_state"]))
                for field in ("usage_id", "generation_id"):
                    if field in row and (item := self.point(anchor, row[field])) is not None:
                        marked.add((anchor.journal_id, item.value["assertion_id"]))
        for activity_id in activities:
            if (item := self.point(anchor, activity_id)) is not None:
                marked.add((anchor.journal_id, item.value["assertion_id"]))
                context_ids.update(c["context_id"] for c in item.value.get("contexts", ()))
        own.update(activities)
        # This small evaluator scans originals; the proposed production compiler
        # instead keeps original local attachment incidence indexed once.
        for key in self.by_journal[anchor.journal_id]:
            self.query_metrics["state_original_candidate_visits"] += 1
            fact = self.fact[key]
            if fact["born"] > anchor.through_sequence:
                continue
            row = fact["row"]
            subject = row.get("subject", row.get("target", {}))
            attached = subject.get("scope") == "local" and subject.get("object_id") in own
            if row["type"] == "journal_subject":
                attached |= row["artifact"] == {"scope": "local", "object_id": artifact["id"], "object_type": "artifact"}
            observed = row["type"] in ("observation", "reported_description") and row.get("state") == {
                "scope": "local", "object_id": state["id"], "object_type": "state"}
            if row["id"] in own or attached or observed:
                marked.add(key)
                if row["type"] in ("observation", "reported_description") and "source_context_id" in row:
                    context_ids.add(row["source_context_id"])
        for identity in context_ids:
            if (item := self.point(anchor, identity)) is not None:
                marked.add((anchor.journal_id, item.value["assertion_id"]))
        return marked, inputs

    def _bound_claims(self, history_id):
        history = self.histories[history_id]
        anchor = history["descriptor"].primary.journal
        state = self.point(anchor, history["state"]["object_id"])
        assert state is not None
        occurrence = self.point(anchor, state.value["occurrence_id"])
        assert occurrence is not None
        artifact = self.point(anchor, occurrence.value["artifact_id"])
        assert artifact is not None
        endpoints = {cj(state.reference), cj(occurrence.reference), cj(artifact.reference)}
        for key in self.related[(anchor.journal_id, state.value["id"])]:
            fact = self.fact[key]
            if self.effective(fact, anchor) and fact["row"]["type"] == "generation":
                activity = self.point(anchor, fact["row"]["activity_id"])
                assert activity is not None
                endpoints.add(cj(activity.reference))
        result = set()
        for root in history["roots"]:
            if root.inclusion != "bound":
                continue
            for key in self.by_kind[(root.journal.journal_id, "extension")]:
                self.query_metrics["bound_extension_candidates"] += 1
                fact = self.fact[key]
                if not self.effective(fact, root.journal):
                    continue
                subject = fact["row"]["subject"]
                if subject["scope"] == "local":
                    selected = self.point(root.journal, subject["object_id"])
                    if selected is None:
                        raise ValueError("local bound subject unresolved")
                    subject = selected.reference
                self.query_metrics["bound_endpoint_intersections"] += 1
                if cj(subject) in endpoints:
                    result.add((root.journal.journal_id, root.journal.prefix_sha256, key[1]))
        return result

    def _selected_prefixes(self, member):
        pending = [self.history_key(member["history"]["history_sha256"], RETAINED_HISTORY_EXTENT)]
        seen, result = set(), set()
        while pending:
            node = pending.pop()
            if node in seen:
                continue
            seen.add(node)
            self.query_metrics["factor_node_visits"] += 1
            if node in self.prefixes:
                result.add(node)
            for target in self.adjacency[node]:
                self.query_metrics["factor_edge_visits"] += 1
                pending.append(target)
        return result

    def expanded_cells(self):
        """Diagnostic output ONLY, after complete compact generation sealing."""
        if self.phase != "sealed":
            raise RuntimeError("only complete current owner may answer")
        self.query_metrics.clear()
        cells = set()
        state_parts, bound_claims = {}, {}
        for artifact_id, member in self.members.items():
            anchor = member["anchor"]
            selected = self.point(anchor, member["state"]["object_id"])
            assert selected is not None
            root_state = selected.value
            root_occurrence = self.point(anchor, root_state["occurrence_id"])
            assert root_occurrence is not None
            continuity = root_occurrence.value["artifact_id"]
            association = self.point(anchor, member["binding"]["delivery_association_id"])
            assert association is not None
            def mark(point_anchor, assertion_id, scope):
                cells.add((artifact_id, point_anchor.journal_id, point_anchor.prefix_sha256, assertion_id, scope))
            mark(anchor, association.value["assertion_id"], "member")
            context = self.point(anchor, member["delivery_context_id"])
            if context:
                mark(anchor, context.value["assertion_id"], "collection")
            for key in self.by_kind[(anchor.journal_id, "extension")]:
                fact = self.fact[key]
                if fact["born"] <= anchor.through_sequence and fact["row"]["subject"] == {
                    "scope": "local", "object_id": member["delivery_context_id"], "object_type": "context"}:
                    mark(anchor, key[1], "collection")
            pending = deque([(anchor, root_state, "member")])
            for key in self.by_kind[(anchor.journal_id, "state")]:
                fact = self.fact[key]
                if not self.effective(fact, anchor) or fact["row"]["id"] == root_state["id"]:
                    continue
                occurrence = self.point(anchor, fact["row"]["occurrence_id"])
                if occurrence and occurrence.value["artifact_id"] == continuity:
                    pending.append((anchor, fact["row"], "recorded-history"))
            seen, causal = set(), set()
            while pending:
                target, state, scope = pending.popleft()
                key = (target.journal_id, target.prefix_sha256, state["id"])
                if (key, scope) in seen:
                    continue
                seen.add((key, scope))
                self.query_metrics["member_state_factor_visits"] += 1
                if scope in ("member", "input-history"):
                    original = self.point(target, state["id"])
                    assert original is not None
                    causal.add(cj(original.reference))
                if key not in state_parts:
                    state_parts[key] = self._state_parts(target, state)
                marked, inputs = state_parts[key]
                for source_key in marked:
                    mark(target, source_key[1], scope)
                for source, state_value in inputs:
                    pending.append((source, state_value, "input-history"))
            history_pending = deque([(member["history"]["history_sha256"], RETAINED_HISTORY_EXTENT, True)])
            history_seen = set()
            while history_pending:
                history_id, extent, own = history_pending.popleft()
                if (history_id, extent) in history_seen:
                    continue
                history_seen.add((history_id, extent))
                self.query_metrics["member_history_applicability_visits"] += 1
                history = self.histories[history_id]
                if own or cj(history["state"]) in causal:
                    if history_id not in bound_claims:
                        bound_claims[history_id] = self._bound_claims(history_id)
                    for journal, prefix, assertion_id in bound_claims[history_id]:
                        cells.add((artifact_id, journal, prefix, assertion_id, "member" if own else "input-history"))
                history_pending.extend((b.history_sha256, e, False) for b, e in history["imports"])
            for pkey in self._selected_prefixes(member):
                selected_prefix = self.prefixes[pkey]
                for key in self.by_journal[selected_prefix.journal_id]:
                    self.query_metrics["recorded_original_candidates"] += 1
                    if self.fact[key]["born"] <= selected_prefix.through_sequence:
                        mark(selected_prefix, key[1], "recorded-history")
        self.query_metrics["diagnostic_cells_emitted"] = len(cells)
        return cells

    def support_candidates(self, cells, artifact_id, clause):
        """Exact public evidence from diagnostic answers; not a query-cost witness."""
        by_prefix = {(p.journal_id, p.prefix_sha256): p for p in self.prefixes.values()}
        result = []
        for member, journal, prefix, assertion_id, scope in cells:
            if member != artifact_id or scope not in clause.scopes:
                continue
            anchor = by_prefix[(journal, prefix)]
            fact = self.fact[(journal, assertion_id)]
            state = "effective" if self.effective(fact, anchor) else "retracted"
            postings = assertion_clause_matches(fact["row"], clause, assertion_state=state)
            if not postings:
                continue
            support = [{
                "journal_anchor": anchor.to_mapping(), "entry": fact["entry"],
                "assertion_id": assertion_id, "referent_id": fact["row"]["id"],
                "assertion_kind": fact["row"]["type"], "assertion_state": state,
                "relationship": scope, "pointer": p.pointer,
                "representation": p.representation, "value_sha256": p.source_value_sha256,
            } for p in postings]
            # Mirrors current declared SQL sort keys. Prefix ties stay separate.
            order = (journal, fact["born"], assertion_id, scope)
            result.append((order, support))
        return sorted(result, key=lambda item: item[0])

    def recorded_query(self, clause):
        """Candidate-first shared evaluation of one recorded-history clause.

        This executable part never calls expanded_cells. It evaluates source
        assertions once, uses an interval sweep for selected prefixes, then
        settles each reverse dependency node at most once. Scope-conjunction
        planning and HTTP multi-page continuation are separate design gates.
        """
        if self.phase != "sealed" or tuple(clause.scopes) != ("recorded-history",):
            raise ValueError("shared query requires a sealed recorded-history clause")
        counters = Counter()
        lexical_clause = clause.model_copy(update={"assertion_state": "any"})
        matched = defaultdict(list)
        postings_by_fact = {}
        for key, fact in self.fact.items():
            counters["source_assertions_examined"] += 1
            counters["source_assertion_octets_examined"] += len(cj(fact["row"]))
            postings = assertion_clause_matches(fact["row"], lexical_clause, assertion_state="effective")
            if not postings:
                continue
            counters["matching_original_assertions"] += 1
            postings_by_fact[key] = postings
            if clause.assertion_state == "retracted":
                if fact["retired"] is None:
                    continue
                start, end = fact["retired"], None
            elif clause.assertion_state == "effective":
                start, end = fact["born"], fact["retired"]
            else:
                start, end = fact["born"], None
            matched[key[0]].append((start, end, fact["born"], key[1]))
        if not matched:
            return {}, dict(counters)
        selected_by_journal = defaultdict(list)
        for pkey, anchor in self.prefixes.items():
            if anchor.journal_id in matched:
                selected_by_journal[anchor.journal_id].append((anchor.through_sequence, pkey))
        witnesses = {}
        queue = []
        for journal, prefixes in selected_by_journal.items():
            events = sorted(matched[journal], key=lambda row: (row[0], row[2], row[3]))
            pending, offset = [], 0
            for sequence, pkey in sorted(prefixes):
                counters["prefix_interval_selectors"] += 1
                while offset < len(events) and events[offset][0] <= sequence:
                    start, end, born, assertion_id = events[offset]
                    heapq.heappush(pending, (born, assertion_id, end))
                    counters["interval_heap_pushes"] += 1
                    offset += 1
                while pending and pending[0][2] is not None and pending[0][2] <= sequence:
                    heapq.heappop(pending)
                    counters["interval_heap_pops"] += 1
                if pending:
                    born, assertion_id, _ = pending[0]
                    # Prefix is only an internal tie-breaker; current API's
                    # missing prefix ordering is checked as a support-set tie.
                    rank = (journal, born, assertion_id, pkey)
                    witnesses[pkey] = (rank, pkey, (journal, assertion_id))
                    heapq.heappush(queue, (rank, pkey, pkey, (journal, assertion_id)))
                    counters["prefix_seeds"] += 1
        reverse = defaultdict(list)
        for source, targets in self.adjacency.items():
            for target in targets:
                reverse[target].append(source)
                counters["direct_edges_prepared_for_reverse_lookup"] += 1
        members_by_root = defaultdict(list)
        for artifact, member in self.members.items():
            members_by_root[self.history_key(member["history"]["history_sha256"], RETAINED_HISTORY_EXTENT)].append(artifact)
        settled, results = set(), {}
        while queue:
            rank, node, pkey, fact_key = heapq.heappop(queue)
            counters["propagation_heap_pops"] += 1
            if node in settled:
                continue
            settled.add(node)
            counters["distinct_factor_nodes_settled"] += 1
            if node in members_by_root:
                anchor, fact = self.prefixes[pkey], self.fact[fact_key]
                state = "effective" if self.effective(fact, anchor) else "retracted"
                support = [{
                    "journal_anchor": anchor.to_mapping(), "entry": fact["entry"],
                    "assertion_id": fact_key[1], "referent_id": fact["row"]["id"],
                    "assertion_kind": fact["row"]["type"], "assertion_state": state,
                    "relationship": "recorded-history", "pointer": p.pointer,
                    "representation": p.representation, "value_sha256": p.source_value_sha256,
                } for p in postings_by_fact[fact_key]]
                for artifact in members_by_root[node]:
                    results[artifact] = support
                    counters["result_members"] += 1
            for target in reverse[node]:
                counters["direct_reverse_edges_examined"] += 1
                if target not in settled:
                    heapq.heappush(queue, (rank, target, pkey, fact_key))
                    counters["propagation_heap_pushes"] += 1
        return results, dict(counters)

    def shared_scope_query(self, clause):
        """Finite set-at-a-time evaluator for each single public scope.

        All input facts come from the sealed compact representation. Candidate
        matching precedes State/history work. The ordinary batch has disjoint
        bounded-size primary journals and causal groups; generic multi-prefix
        selector/overlap costs remain reported, not declared linear.
        """
        if len(clause.scopes) != 1 or self.phase != "sealed":
            raise ValueError("one complete scope required")
        scope = clause.scopes[0]
        if scope == "recorded-history":
            return self.recorded_query(clause)
        counts = Counter()
        candidates = {}
        candidate_journals = defaultdict(list)
        any_state = clause.model_copy(update={"assertion_state": "any"})
        for key, fact in self.fact.items():
            counts["source_assertions_examined"] += 1
            counts["source_assertion_octets_examined"] += len(cj(fact["row"]))
            postings = assertion_clause_matches(fact["row"], any_state, assertion_state="effective")
            if postings:
                candidates[key] = postings
                candidate_journals[key[0]].append(key)
        counts["matching_original_assertions"] = len(candidates)
        if not candidates:
            return {}, dict(counts)
        results, ranks = {}, {}
        def witness(anchor, key):
            if key not in candidates or self.fact[key]["born"] > anchor.through_sequence:
                return None
            fact = self.fact[key]
            state = "effective" if self.effective(fact, anchor) else "retracted"
            if clause.assertion_state not in ("any", state):
                return None
            rank = (key[0], fact["born"], key[1], scope, anchor.prefix_sha256)
            support = [{"journal_anchor": anchor.to_mapping(), "entry": fact["entry"],
                "assertion_id": key[1], "referent_id": fact["row"]["id"],
                "assertion_kind": fact["row"]["type"], "assertion_state": state,
                "relationship": scope, "pointer": p.pointer, "representation": p.representation,
                "value_sha256": p.source_value_sha256} for p in candidates[key]]
            return rank, support
        def emit(member, value):
            if value is not None and (member not in ranks or value[0] < ranks[member]):
                ranks[member], results[member] = value
                counts["member_witness_updates"] += 1
        if scope == "collection":
            groups = defaultdict(list)
            for member, row in self.members.items():
                groups[(row["anchor"], row["delivery_context_id"])].append(member)
                counts["member_seed_links_read"] += 1
            for (anchor, context), members in groups.items():
                counts["distinct_collection_selectors"] += 1
                possible = []
                selected = self.point(anchor, context)
                if selected:
                    value = witness(anchor, (anchor.journal_id, selected.value["assertion_id"]))
                    if value:
                        possible.append(value)
                for key in candidate_journals[anchor.journal_id]:
                    counts["collection_candidate_checks"] += 1
                    row = self.fact[key]["row"]
                    if row["type"] == "extension" and row["subject"] == {
                        "scope": "local", "object_id": context, "object_type": "context"}:
                        value = witness(anchor, key)
                        if value:
                            possible.append(value)
                if possible:
                    value = min(possible, key=lambda v: v[0])
                    for member in members:
                        emit(member, value)
            counts["result_members"] = len(results)
            return results, dict(counts)

        # One distinct State program for this candidate set, shared by all
        # members. It is not a per-member transitive closure.
        def state_key(anchor, state):
            return (anchor.journal_id, anchor.prefix_sha256, state["id"])
        points, pending, own_seeds, all_seeds = {}, deque(), defaultdict(set), defaultdict(set)
        for member, row in self.members.items():
            anchor = row["anchor"]
            selected = self.point(anchor, row["state"]["object_id"])
            assert selected
            key = state_key(anchor, selected.value)
            own_seeds[key].add(member)
            all_seeds[key].add(member)
            pending.append((anchor, selected.value))
            counts["member_seed_links_read"] += 1
            if scope == "member":
                association = self.point(anchor, row["binding"]["delivery_association_id"])
                assert association
                emit(member, witness(anchor, (anchor.journal_id, association.value["assertion_id"])))
            else:
                occurrence = self.point(anchor, selected.value["occurrence_id"])
                assert occurrence
                for source_key in self.by_kind[(anchor.journal_id, "state")]:
                    counts["continuity_state_candidates"] += 1
                    fact = self.fact[source_key]
                    if not self.effective(fact, anchor) or fact["row"]["id"] == selected.value["id"]:
                        continue
                    other_occurrence = self.point(anchor, fact["row"]["occurrence_id"])
                    if other_occurrence and other_occurrence.value["artifact_id"] == occurrence.value["artifact_id"]:
                        other = state_key(anchor, fact["row"])
                        all_seeds[other].add(member)
                        pending.append((anchor, fact["row"]))
        reverse_states, state_matches, by_reference = defaultdict(set), {}, defaultdict(set)
        parts_before = self.query_metrics.copy()
        while pending:
            anchor, state = pending.popleft()
            key = state_key(anchor, state)
            if key in points:
                continue
            points[key] = (anchor, state)
            counts["distinct_state_factors"] += 1
            original = self.point(anchor, state["id"])
            assert original
            by_reference[cj(original.reference)].add(key)
            marked, inputs = self._state_parts(anchor, state)
            possible = [value for fact_key in marked if (value := witness(anchor, fact_key)) is not None]
            if possible:
                state_matches[key] = min(possible, key=lambda v: v[0])
            if scope == "input-history":
                for source, source_state in inputs:
                    child = state_key(source, source_state)
                    reverse_states[child].add(key)
                    pending.append((source, source_state))
                    counts["direct_causal_edges"] += 1
        for name, value in (self.query_metrics - parts_before).items():
            counts[name] += value
        if scope == "member":
            for key, members in own_seeds.items():
                if key in state_matches:
                    for member in members:
                        emit(member, state_matches[key])
        else:
            queue, settled = [], set()
            for key, value in state_matches.items():
                # An input requires at least one derivation edge. The member's
                # own State is causal for bound gating, but not its own input.
                for parent in reverse_states[key]:
                    heapq.heappush(queue, (value[0], parent, key))
                    counts["causal_initial_edge_visits"] += 1
            while queue:
                rank, node, origin = heapq.heappop(queue)
                counts["causal_heap_pops"] += 1
                if node in settled:
                    continue
                settled.add(node)
                counts["causal_nodes_settled"] += 1
                for member in all_seeds[node]:
                    emit(member, state_matches[origin])
                for parent in reverse_states[node]:
                    counts["causal_reverse_edges_examined"] += 1
                    if parent not in settled:
                        heapq.heappush(queue, (rank, parent, origin))

        # Build factored direct-root/endpoint incidence, not history×extension
        # pairs. The endpoint cache is keyed by exact primary selection.
        candidate_extensions = [key for key in candidates if self.fact[key]["row"]["type"] == "extension"]
        if candidate_extensions:
            root_histories, endpoint_histories = defaultdict(set), defaultdict(set)
            endpoint_cache, root_anchors, root_by_journal = {}, {}, defaultdict(set)
            own_histories = defaultdict(set)
            for member, row in self.members.items():
                own_histories[row["history"]["history_sha256"]].add(member)
            for history_id, history in self.histories.items():
                anchor = history["descriptor"].primary.journal
                pkey = (anchor, history["state"]["object_id"])
                if pkey not in endpoint_cache:
                    state = self.point(anchor, history["state"]["object_id"])
                    assert state
                    occurrence = self.point(anchor, state.value["occurrence_id"])
                    assert occurrence
                    artifact = self.point(anchor, occurrence.value["artifact_id"])
                    assert artifact
                    endpoints = {cj(state.reference), cj(occurrence.reference), cj(artifact.reference)}
                    for source_key in self.related[(anchor.journal_id, state.value["id"])]:
                        counts["bound_endpoint_relation_candidates"] += 1
                        fact = self.fact[source_key]
                        if fact["row"]["type"] == "generation" and self.effective(fact, anchor):
                            activity = self.point(anchor, fact["row"]["activity_id"])
                            assert activity
                            endpoints.add(cj(activity.reference))
                    endpoint_cache[pkey] = endpoints
                for endpoint in endpoint_cache[pkey]:
                    endpoint_histories[endpoint].add(history_id)
                    counts["history_endpoint_links"] += 1
                for root in history["roots"]:
                    if root.inclusion == "bound":
                        key = (root.journal.journal_id, root.journal.prefix_sha256)
                        root_histories[key].add(history_id)
                        root_anchors[key] = root.journal
                        root_by_journal[key[0]].add(key)
                        counts["direct_bound_root_links"] += 1
            history_matches = {}
            for fact_key in candidate_extensions:
                for root_key in root_by_journal[fact_key[0]]:
                    counts["bound_candidate_prefix_checks"] += 1
                    anchor = root_anchors[root_key]
                    fact = self.fact[fact_key]
                    if not self.effective(fact, anchor):
                        continue
                    value = witness(anchor, fact_key)
                    if value is None:
                        continue
                    subject = fact["row"]["subject"]
                    if subject["scope"] == "local":
                        selected = self.point(anchor, subject["object_id"])
                        if selected is None:
                            raise ValueError("local bound endpoint is absent")
                        subject = selected.reference
                    left, right = root_histories[root_key], endpoint_histories[cj(subject)]
                    if len(left) > len(right):
                        left, right = right, left
                    for history_id in left:
                        counts["bound_incidence_intersection_checks"] += 1
                        if history_id not in right:
                            counts["bound_incidence_rejections"] += 1
                            continue
                        if history_id not in history_matches or value[0] < history_matches[history_id][0]:
                            history_matches[history_id] = value
            if scope == "member":
                for history_id, value in history_matches.items():
                    for member in own_histories[history_id]:
                        emit(member, value)
            else:
                reverse_histories = defaultdict(set)
                for history_id, history in self.histories.items():
                    for binding, extent in history["imports"]:
                        reverse_histories[binding.history_sha256].add(history_id)
                        counts["direct_import_edges_prepared"] += 1
                causal_member_cache = {}
                def causal_members(reference):
                    encoded = cj(reference)
                    if encoded in causal_member_cache:
                        return causal_member_cache[encoded]
                    seen, found, queue = set(), set(), deque()
                    for key in by_reference[encoded]:
                        found.update(own_seeds[key])
                        queue.extend(reverse_states[key])
                    while queue:
                        key = queue.popleft()
                        if key in seen:
                            continue
                        seen.add(key)
                        counts["applicability_causal_nodes"] += 1
                        found.update(all_seeds[key])
                        queue.extend(reverse_states[key])
                        counts["applicability_causal_edges"] += len(reverse_states[key])
                    causal_member_cache[encoded] = found
                    return found
                for history_id, value in history_matches.items():
                    seen, visible, queue = set(), set(), [history_id]
                    while queue:
                        node = queue.pop()
                        if node in seen:
                            continue
                        seen.add(node)
                        counts["applicability_history_nodes"] += 1
                        visible.update(own_histories[node])
                        queue.extend(reverse_histories[node])
                        counts["applicability_history_edges"] += len(reverse_histories[node])
                    causal = causal_members(self.histories[history_id]["state"])
                    left, right = (visible, causal) if len(visible) <= len(causal) else (causal, visible)
                    for member in left:
                        counts["applicability_member_intersections"] += 1
                        if member in right and member not in own_histories[history_id]:
                            emit(member, value)
        counts["result_members"] = len(results)
        return results, dict(counts)

