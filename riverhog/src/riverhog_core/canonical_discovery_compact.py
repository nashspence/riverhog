"""Candidate-first evaluation of the accepted direct discovery program.

All growing sets, queues and minima are catalog rows qualified by the query and
exact build. There is no member-by-assertion or transitive history relation.
Generic candidate/prefix and history/causal applicability products are measured
as such; the direct representation is not a universal linear-time claim.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from typing import Any, cast

from riverhog_canonical_json import canonical_json_bytes
from riverhog_protocol import AssertionClause
from riverhog_protocol.errors import ServiceUnavailable
from sqlalchemy import and_, exists, or_, select
from sqlalchemy.orm import Session, aliased

from riverhog_core.canonical_discovery_extraction import assertion_clause_matches
from riverhog_core.canonical_discovery_index import authority_key, source_assertion_key
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexAssertionRecord as Assertion,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexEdgeRecord as Edge,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexEntryRecord as Entry,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexFactRecord as Fact,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexLinkRecord as Link,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexMemberRecord as Member,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexSnapshotRecord as Snapshot,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryLinkRecord as WorkLink,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryNodeRecord as Work,
)


def _key(value: object) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def clause_lane(clause: AssertionClause) -> str:
    return "clause:" + _key(clause.model_dump(mode="json"))


def _anchor(snapshot: Snapshot) -> dict[str, Any]:
    return {
        "journal_id": snapshot.journal_id,
        "through": {
            "entry_id": snapshot.through_entry_id,
            "sequence": str(snapshot.through_sequence),
            "json_sha256": snapshot.through_json_sha256,
        },
        "prefix_sha256": snapshot.prefix_sha256,
        "prefix_bytes": str(snapshot.prefix_bytes),
    }


def _rank(value: Mapping[str, Any]) -> tuple[str, int, str, str]:
    a, b, c, d = value["rank"]
    return a, int(b), c, d


class CompactQuery:
    """One original query transaction's borrower over one root-qualified build."""

    def __init__(
        self,
        session: Session,
        *,
        query_id: str,
        build_id: str,
        lexical_predicate: Callable[[Any, AssertionClause], Any],
    ) -> None:
        self.session, self.query_id, self.build_id = session, query_id, build_id
        self.lexical_predicate = lexical_predicate
        self.counts: Counter[str] = Counter()

    def filters(self, model: Any, lane: str | None = None) -> tuple[Any, ...]:
        values = (model.query_id == self.query_id, model.build_id == self.build_id)
        return values if lane is None else (*values, model.lane == lane)

    def get(self, lane: str, key: str) -> Work | None:
        return self.session.get(Work, (self.query_id, self.build_id, lane, key))

    def put(
        self,
        lane: str,
        key: str,
        value: Mapping[str, Any],
        *,
        done: bool = False,
        minimum: bool = False,
    ) -> Work:
        existing = self.get(lane, key)
        if existing is not None:
            if minimum:
                old = (
                    existing.rank_journal,
                    existing.rank_sequence,
                    existing.rank_assertion,
                    existing.rank_scope,
                )
                rank = _rank(value)
                # Equal public ranks remain a permitted support tie. Prefix
                # bytes are never silently promoted into the public ordering.
                if rank < old:
                    if existing.done:
                        raise RuntimeError("settled minimum received a smaller witness")
                    existing.payload = canonical_json_bytes(dict(value))
                    (
                        existing.rank_journal,
                        existing.rank_sequence,
                        existing.rank_assertion,
                        existing.rank_scope,
                    ) = rank
            return existing
        rank = _rank(value) if minimum else ("", 0, "", "")
        row = Work(
            query_id=self.query_id,
            build_id=self.build_id,
            lane=lane,
            node_key=key,
            payload=canonical_json_bytes(dict(value)),
            done=done,
            rank_journal=rank[0],
            rank_sequence=rank[1],
            rank_assertion=rank[2],
            rank_scope=rank[3],
        )
        self.session.add(row)
        self.session.flush()
        self.counts["private_work_rows"] += 1
        return row

    def nodes(self, lane: str) -> Iterator[Work]:
        yield from self.session.scalars(
            select(Work)
            .where(*self.filters(Work, lane))
            .order_by(Work.node_key)
            .execution_options(yield_per=32)
        )

    def pending(self, lane: str) -> Work | None:
        return self.session.scalar(
            select(Work)
            .where(*self.filters(Work, lane), Work.done.is_(False))
            .order_by(
                Work.rank_journal,
                Work.rank_sequence,
                Work.rank_assertion,
                Work.rank_scope,
                Work.node_key,
            )
            .limit(1)
        )

    def link(self, lane: str, source: str, target: str) -> None:
        key = (self.query_id, self.build_id, lane, source, target)
        if self.session.get(WorkLink, key) is None:
            self.session.add(
                WorkLink(
                    query_id=self.query_id,
                    build_id=self.build_id,
                    lane=lane,
                    source=source,
                    target=target,
                )
            )
            self.session.flush()
            self.counts["private_direct_links"] += 1

    def linked(self, lane: str, key: str, *, reverse: bool = False) -> Iterator[str]:
        column, match = (
            (WorkLink.source, WorkLink.target) if reverse else (WorkLink.target, WorkLink.source)
        )
        yield from self.session.scalars(
            select(column)
            .where(*self.filters(WorkLink, lane), match == key)
            .order_by(column)
            .execution_options(yield_per=32)
        )

    def fact(self, kind: str, key: str) -> dict[str, Any]:
        row = self.session.get(Fact, (self.build_id, kind, key))
        if row is None:
            raise ServiceUnavailable("complete discovery program lacks an accepted fact")
        return cast(dict[str, Any], json.loads(row.payload))

    def snapshot(self, member: Member) -> dict[str, Any]:
        row = self.session.get(Snapshot, (self.build_id, member.journal_id, member.prefix_sha256))
        if row is None:
            raise ServiceUnavailable("complete discovery member lacks its exact primary prefix")
        return _anchor(row)

    def members(self) -> Iterator[Member]:
        yield from self.session.scalars(
            select(Member)
            .where(Member.build_id == self.build_id)
            .order_by(Member.artifact_id)
            .execution_options(yield_per=32)
        )

    @staticmethod
    def effective(row: Assertion, anchor: Mapping[str, Any]) -> bool:
        sequence = int(anchor["through"]["sequence"])
        return row.sequence <= sequence and (
            row.retired_sequence is None or row.retired_sequence > sequence
        )

    def point(self, anchor: Mapping[str, Any], object_id: str) -> tuple[Assertion, dict[str, Any]]:
        sequence = int(anchor["through"]["sequence"])
        row = self.session.scalar(
            select(Assertion)
            .where(
                Assertion.build_id == self.build_id,
                Assertion.journal_id == anchor["journal_id"],
                Assertion.referent_id == object_id,
                Assertion.sequence <= sequence,
                or_(Assertion.retired_sequence.is_(None), Assertion.retired_sequence > sequence),
            )
            .limit(1)
        )
        if row is None:
            raise ServiceUnavailable(
                "accepted discovery selection has no effective original assertion"
            )
        return row, json.loads(row.canonical_json)

    def reference(self, row: Assertion) -> dict[str, Any]:
        entry = self.session.get(Entry, (self.build_id, row.journal_id, row.sequence))
        if entry is None:
            raise ServiceUnavailable("accepted assertion lacks original entry")
        return {
            "scope": "external",
            "journal_id": row.journal_id,
            "entry": {
                "entry_id": entry.entry_id,
                "sequence": str(row.sequence),
                "json_sha256": entry.json_sha256,
            },
            "assertion_id": row.assertion_id,
            "object_id": row.referent_id,
            "object_type": row.kind,
        }

    def reference_anchor(self, reference: Mapping[str, Any]) -> dict[str, Any]:
        entry = self.session.get(
            Entry, (self.build_id, reference["journal_id"], int(reference["entry"]["sequence"]))
        )
        row = self.session.get(
            Assertion,
            (
                self.build_id,
                source_assertion_key(reference["journal_id"], reference["assertion_id"]),
            ),
        )
        if entry is None or row is None or self.reference(row) != reference:
            raise ServiceUnavailable("documentary selection differs from original exact authority")
        return {
            "journal_id": entry.journal_id,
            "through": dict(reference["entry"]),
            "prefix_sha256": entry.prefix_sha256,
            "prefix_bytes": str(entry.prefix_bytes),
        }

    def candidates(self, clause: AssertionClause) -> str:
        normalized = clause.model_copy(update={"scopes": ("member",), "assertion_state": "any"})
        lane = "lex:" + _key(normalized.model_dump(mode="json"))
        if self.get("prepared", lane) is not None:
            self.counts["lexical_cache_hits"] += 1
            return lane
        for row in self.session.scalars(
            select(Assertion)
            .where(
                Assertion.build_id == self.build_id,
                self.lexical_predicate(Assertion, normalized),
            )
            .order_by(Assertion.row_key)
            .execution_options(yield_per=16)
        ):
            self.counts["source_candidate_assertions_checked"] += 1
            self.counts["source_candidate_octets_checked"] += len(row.canonical_json)
            found = assertion_clause_matches(
                json.loads(row.canonical_json), normalized, assertion_state="effective"
            )
            if found is None:
                continue
            self.put(
                lane,
                row.row_key,
                {
                    "postings": [
                        {
                            "pointer": item.pointer,
                            "representation": item.representation,
                            "value_sha256": item.source_value_sha256,
                        }
                        for item in found
                    ]
                },
                done=True,
            )
            self.counts["matching_original_assertions"] += 1
        self.put("prepared", lane, {}, done=True)
        return lane

    def witness(
        self,
        lane: str,
        clause: AssertionClause,
        scope: str,
        anchor: Mapping[str, Any],
        row_key: str,
    ) -> dict[str, Any] | None:
        candidate = self.get(lane, row_key)
        if candidate is None:
            return None
        row = self.session.get(Assertion, (self.build_id, row_key))
        if (
            row is None
            or row.journal_id != anchor["journal_id"]
            or row.sequence > int(anchor["through"]["sequence"])
        ):
            return None
        state = "effective" if self.effective(row, anchor) else "retracted"
        if clause.assertion_state not in ("any", state):
            return None
        entry = self.reference(row)["entry"]
        return {
            "rank": [row.journal_id, row.sequence, row.assertion_id, scope],
            "support": [
                {
                    "journal_anchor": dict(anchor),
                    "entry": entry,
                    "assertion_id": row.assertion_id,
                    "referent_id": row.referent_id,
                    "assertion_kind": row.kind,
                    "assertion_state": state,
                    "relationship": scope,
                    **posting,
                }
                for posting in json.loads(candidate.payload)["postings"]
            ],
        }

    def emit(self, result_lane: str, member: str, value: dict[str, Any] | None) -> None:
        if value is not None:
            self.put(result_lane, member, value, minimum=True)
            self.counts["member_witness_offers"] += 1

    def recorded(self, clause: AssertionClause, lexical: str, result_lane: str) -> None:
        queue = "rec:" + result_lane[7:]
        candidate = aliased(Work)
        for snapshot in self.session.scalars(
            select(Snapshot)
            .where(
                Snapshot.build_id == self.build_id,
                exists(
                    select(1)
                    .select_from(candidate)
                    .join(
                        Assertion,
                        and_(
                            Assertion.build_id == candidate.build_id,
                            Assertion.row_key == candidate.node_key,
                        ),
                    )
                    .where(
                        *self.filters(candidate, lexical),
                        Assertion.journal_id == Snapshot.journal_id,
                    )
                ),
            )
            .order_by(Snapshot.journal_id, Snapshot.through_sequence)
            .execution_options(yield_per=32)
        ):
            self.counts["recorded_prefix_selectors"] += 1
            conditions = [Assertion.sequence <= snapshot.through_sequence]
            if clause.assertion_state == "effective":
                conditions.append(
                    or_(
                        Assertion.retired_sequence.is_(None),
                        Assertion.retired_sequence > snapshot.through_sequence,
                    )
                )
            elif clause.assertion_state == "retracted":
                conditions.append(Assertion.retired_sequence <= snapshot.through_sequence)
            row_key = self.session.scalar(
                select(Assertion.row_key)
                .join(
                    candidate,
                    and_(
                        candidate.build_id == Assertion.build_id,
                        candidate.node_key == Assertion.row_key,
                    ),
                )
                .where(
                    *self.filters(candidate, lexical),
                    Assertion.journal_id == snapshot.journal_id,
                    *conditions,
                )
                .order_by(Assertion.sequence, Assertion.assertion_id)
                .limit(1)
            )
            if row_key is not None:
                value = self.witness(
                    lexical, clause, "recorded-history", _anchor(snapshot), row_key
                )
                if value is not None:
                    self.put(queue, snapshot.node_key, value, minimum=True)
        while (current := self.pending(queue)) is not None:
            current.done = True
            value = json.loads(current.payload)
            self.counts["recorded_factor_nodes_settled"] += 1
            for artifact in self.session.scalars(
                select(Member.artifact_id)
                .where(
                    Member.build_id == self.build_id,
                    Member.history_node == current.node_key,
                )
                .execution_options(yield_per=32)
            ):
                self.emit(result_lane, artifact, value)
            for source in self.session.scalars(
                select(Link.source)
                .where(
                    Link.build_id == self.build_id,
                    Link.target == current.node_key,
                )
                .execution_options(yield_per=32)
            ):
                self.counts["recorded_direct_reverse_edges"] += 1
                self.put(queue, source, value, minimum=True)
            self.session.flush()

    def assertion_edges(
        self,
        anchor: Mapping[str, Any],
        target: str,
        roles: tuple[str, ...],
        *,
        effective: bool = False,
        kinds: tuple[str, ...] = (),
    ) -> Iterator[Assertion]:
        sequence = int(anchor["through"]["sequence"])
        filters = [
            Assertion.build_id == self.build_id,
            Assertion.journal_id == anchor["journal_id"],
            Assertion.sequence <= sequence,
            Edge.target_id == target,
            Edge.target_scope == "local",
            Edge.role.in_(roles),
        ]
        if effective:
            filters.append(
                or_(Assertion.retired_sequence.is_(None), Assertion.retired_sequence > sequence)
            )
        if kinds:
            filters.append(Assertion.kind.in_(kinds))
        yield from self.session.scalars(
            select(Assertion)
            .join(
                Edge,
                and_(
                    Edge.build_id == Assertion.build_id,
                    Edge.row_key == Assertion.row_key,
                ),
            )
            .where(*filters)
            .distinct()
            .order_by(Assertion.row_key)
            .execution_options(yield_per=32)
        )

    def select_state(self, anchor: Mapping[str, Any], state: Mapping[str, Any]) -> str:
        key = _key({"anchor": dict(anchor), "state": state["id"]})
        self.put("state", key, {"anchor": dict(anchor), "state": dict(state)})
        return key

    def select_object(self, anchor: Mapping[str, Any], identity: str) -> str:
        key = _key({"anchor": dict(anchor), "object": identity})
        self.put("object", key, {"anchor": dict(anchor), "object": identity})
        return key

    def add_point_evidence(
        self, lane: str, node: str, anchor: Mapping[str, Any], identity: str
    ) -> None:
        row, _value = self.point(anchor, identity)
        self.link(lane, node, row.row_key)

    def build_states(self) -> None:
        if self.get("prepared", "states") is not None:
            return
        for member in self.members():
            anchor = self.snapshot(member)
            chosen = json.loads(member.selected_state_json)
            original, state = self.point(anchor, chosen["object_id"])
            if self.reference(original) != chosen:
                raise ServiceUnavailable("member State selection differs from accepted original")
            key = self.select_state(anchor, state)
            self.link("own", key, member.artifact_id)
            self.link("seed", key, member.artifact_id)
            _, occurrence = self.point(anchor, state["occurrence_id"])
            # Indexed direct incidence finds byte-continuity States; it does
            # not rescan every journal State once for every member.
            for occurrence_row in self.assertion_edges(
                anchor,
                occurrence["artifact_id"],
                ("artifact_id",),
                effective=True,
                kinds=("occurrence",),
            ):
                for other_row in self.assertion_edges(
                    anchor,
                    occurrence_row.referent_id,
                    ("occurrence_id",),
                    effective=True,
                    kinds=("state",),
                ):
                    self.counts["continuity_direct_candidates"] += 1
                    other = json.loads(other_row.canonical_json)
                    if other["id"] != state["id"]:
                        self.link("seed", self.select_state(anchor, other), member.artifact_id)
            self.counts["member_state_seed_links"] += 1
        while (node := self.pending("state")) is not None:
            node.done = True
            value = json.loads(node.payload)
            anchor, state = value["anchor"], value["state"]
            _, occurrence = self.point(anchor, state["occurrence_id"])
            _, artifact = self.point(anchor, occurrence["artifact_id"])
            for identity in (state["id"], occurrence["id"], artifact["id"]):
                self.link("state-object", node.node_key, self.select_object(anchor, identity))
            if "source_context_id" in occurrence:
                self.add_point_evidence(
                    "state-evidence", node.node_key, anchor, occurrence["source_context_id"]
                )
            for row in self.assertion_edges(
                anchor,
                state["id"],
                ("state", "generated_state"),
                effective=True,
                kinds=("generation", "invalidation", "derivation"),
            ):
                relation = json.loads(row.canonical_json)
                self.link("state-evidence", node.node_key, row.row_key)
                self.counts["state_direct_relations"] += 1
                if "activity_id" in relation:
                    self.link(
                        "state-object",
                        node.node_key,
                        self.select_object(anchor, relation["activity_id"]),
                    )
                if relation["type"] == "derivation":
                    for field in ("usage_id", "generation_id"):
                        if field in relation:
                            self.add_point_evidence(
                                "state-evidence", node.node_key, anchor, relation[field]
                            )
                    used = relation["used_state"]
                    source = self.reference_anchor(used) if used["scope"] == "external" else anchor
                    original, child = self.point(source, used["object_id"])
                    if child["type"] != "state" or (
                        used["scope"] == "external" and self.reference(original) != used
                    ):
                        raise ServiceUnavailable(
                            "accepted causal State differs from its exact reference"
                        )
                    self.link("causal", node.node_key, self.select_state(source, child))
            self.link(
                "state-reference",
                _key(self.reference(self.point(anchor, state["id"])[0])),
                node.node_key,
            )
            self.counts["distinct_state_factors"] += 1
        while (node := self.pending("object")) is not None:
            node.done = True
            value = json.loads(node.payload)
            anchor, identity = value["anchor"], value["object"]
            sequence = int(anchor["through"]["sequence"])
            for row in self.session.scalars(
                select(Assertion)
                .where(
                    Assertion.build_id == self.build_id,
                    Assertion.journal_id == anchor["journal_id"],
                    Assertion.referent_id == identity,
                    Assertion.sequence <= sequence,
                )
                .execution_options(yield_per=32)
            ):
                self.link("object-evidence", node.node_key, row.row_key)
            for row in self.assertion_edges(
                anchor, identity, ("subject", "target", "artifact", "state")
            ):
                raw = json.loads(row.canonical_json)
                if (
                    (row.kind == "journal_subject" and raw["artifact"]["object_id"] == identity)
                    or (
                        row.kind in ("observation", "reported_description")
                        and raw["state"]["object_id"] == identity
                    )
                    or raw.get("subject", raw.get("target", {})).get("object_id") == identity
                ):
                    self.link("object-evidence", node.node_key, row.row_key)
                    if (
                        row.kind in ("observation", "reported_description")
                        and "source_context_id" in raw
                    ):
                        self.add_point_evidence(
                            "object-evidence", node.node_key, anchor, raw["source_context_id"]
                        )
            original, raw = self.point(anchor, identity)
            if original.kind == "activity":
                for context in raw.get("contexts", ()):
                    self.add_point_evidence(
                        "object-evidence", node.node_key, anchor, context["context_id"]
                    )
            self.counts["distinct_object_factors"] += 1
        self.put("prepared", "states", {}, done=True)

    def evidence_minimum(
        self, node: Work, evidence: str, lexical: str, clause: AssertionClause, scope: str
    ) -> dict[str, Any] | None:
        anchor = json.loads(node.payload)["anchor"]
        best = None
        candidates = aliased(Work)
        for row_key in self.session.scalars(
            select(WorkLink.target)
            .join(
                candidates,
                and_(
                    candidates.query_id == WorkLink.query_id,
                    candidates.build_id == WorkLink.build_id,
                    candidates.node_key == WorkLink.target,
                ),
            )
            .where(
                *self.filters(WorkLink, evidence),
                WorkLink.source == node.node_key,
                candidates.lane == lexical,
            )
            .execution_options(yield_per=32)
        ):
            self.counts["candidate_direct_evidence_checks"] += 1
            value = self.witness(lexical, clause, scope, anchor, row_key)
            if value is not None and (best is None or _rank(value) < _rank(best)):
                best = value
        return best

    def states(self, clause: AssertionClause, scope: str, lexical: str, result_lane: str) -> None:
        self.build_states()
        matches = "sm:" + _key({"clause": result_lane, "scope": scope})
        for node in self.nodes("state"):
            value = self.evidence_minimum(node, "state-evidence", lexical, clause, scope)
            if value is not None:
                self.put(matches, node.node_key, value, minimum=True)
        for node in self.nodes("object"):
            value = self.evidence_minimum(node, "object-evidence", lexical, clause, scope)
            if value is not None:
                for parent in self.linked("state-object", node.node_key, reverse=True):
                    self.put(matches, parent, value, minimum=True)
        if scope == "member":
            for match in self.nodes(matches):
                for artifact in self.linked("own", match.node_key):
                    self.emit(result_lane, artifact, json.loads(match.payload))
            for member in self.members():
                anchor = self.snapshot(member)
                row, _ = self.point(anchor, member.delivery_association_id)
                self.emit(
                    result_lane,
                    member.artifact_id,
                    self.witness(lexical, clause, scope, anchor, row.row_key),
                )
        else:
            queue = "ca:" + result_lane[7:]
            for match in self.nodes(matches):
                for parent in self.linked("causal", match.node_key, reverse=True):
                    self.put(queue, parent, json.loads(match.payload), minimum=True)
                    self.counts["causal_initial_edges"] += 1
            while (current := self.pending(queue)) is not None:
                current.done = True
                value = json.loads(current.payload)
                for artifact in self.linked("seed", current.node_key):
                    self.emit(result_lane, artifact, value)
                for parent in self.linked("causal", current.node_key, reverse=True):
                    self.put(queue, parent, value, minimum=True)
                    self.counts["causal_direct_reverse_edges"] += 1
                self.counts["causal_factor_nodes_settled"] += 1
        self.bound(clause, scope, lexical, result_lane)

    def collection(self, clause: AssertionClause, lexical: str, result_lane: str) -> None:
        selectors = "cs:" + result_lane[7:]
        for member in self.members():
            anchor = self.snapshot(member)
            key = _key({"anchor": anchor, "context": member.delivery_context_id})
            if self.get(selectors, key) is None:
                row, _ = self.point(anchor, member.delivery_context_id)
                best = self.witness(lexical, clause, "collection", anchor, row.row_key)
                for candidate in self.assertion_edges(
                    anchor, member.delivery_context_id, ("subject",), kinds=("extension",)
                ):
                    self.counts["collection_direct_candidates"] += 1
                    value = self.witness(lexical, clause, "collection", anchor, candidate.row_key)
                    if value is not None and (best is None or _rank(value) < _rank(best)):
                        best = value
                self.put(selectors, key, {"value": best}, done=True)
            selected = self.get(selectors, key)
            assert selected is not None
            self.emit(result_lane, member.artifact_id, json.loads(selected.payload)["value"])

    def records(self, authority: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
        for payload in self.session.scalars(
            select(Fact.payload)
            .where(
                Fact.build_id == self.build_id,
                Fact.kind == "record",
                Fact.owner_key == authority_key(authority),
            )
            .order_by(Fact.fact_key)
            .execution_options(yield_per=32)
        ):
            yield json.loads(payload)

    def build_histories(self) -> None:
        if self.get("prepared", "histories") is not None:
            return
        for payload in self.session.scalars(
            select(Fact.payload)
            .where(
                Fact.build_id == self.build_id,
                Fact.kind == "history",
            )
            .order_by(Fact.fact_key)
            .execution_options(yield_per=32)
        ):
            history = json.loads(payload)
            key = authority_key(history["binding"])
            if self.get("history", key) is not None:
                continue
            self.put("history", key, history, done=True)
            descriptor, selected = history["descriptor"], history["selected_state"]
            anchor = descriptor["primary"]["journal"]
            endpoint = _key({"anchor": anchor, "state": selected})
            if self.get("endpoint", endpoint) is None:
                self.put("endpoint", endpoint, {}, done=True)
                state_row, state = self.point(anchor, selected["object_id"])
                occurrence_row, occurrence = self.point(anchor, state["occurrence_id"])
                artifact_row, _ = self.point(anchor, occurrence["artifact_id"])
                for row in (state_row, occurrence_row, artifact_row):
                    self.link("endpoint-reference", endpoint, _key(self.reference(row)))
                for row in self.assertion_edges(
                    anchor, state["id"], ("state",), effective=True, kinds=("generation",)
                ):
                    activity, _ = self.point(anchor, json.loads(row.canonical_json)["activity_id"])
                    self.link("endpoint-reference", endpoint, _key(self.reference(activity)))
            self.link("history-endpoint", key, endpoint)
            roots = descriptor["roots"]
            root_set = authority_key(roots)
            if self.get("root-set", root_set) is None:
                self.put("root-set", root_set, {}, done=True)
                for record in self.records(roots):
                    root = record["value"]
                    if root["inclusion"] == "bound":
                        prefix = _key(root["journal"])
                        self.put("bound-prefix", prefix, {"anchor": root["journal"]}, done=True)
                        self.link("rootset-prefix", root_set, prefix)
            self.link("history-rootset", key, root_set)
            imports = descriptor["imports"]
            import_set = authority_key(imports)
            if self.get("import-set", import_set) is None:
                self.put("import-set", import_set, {}, done=True)
                for record in self.records(imports):
                    imported = self.session.scalar(
                        select(Fact.payload)
                        .where(
                            Fact.build_id == self.build_id,
                            Fact.kind == "import",
                            Fact.owner_key == authority_key(record["value"]),
                        )
                        .limit(1)
                    )
                    if imported is None:
                        raise ServiceUnavailable("accepted history lacks exact import proof")
                    self.link(
                        "importset-history",
                        import_set,
                        authority_key(json.loads(imported)["binding"]),
                    )
            self.link("history-importset", key, import_set)
        for member in self.members():
            history = self.fact("history", member.history_node)
            self.link("history-member", authority_key(history["binding"]), member.artifact_id)
        self.put("prepared", "histories", {}, done=True)

    def reverse_histories(self, history: str) -> Iterator[str]:
        for import_set in self.linked("importset-history", history, reverse=True):
            yield from self.linked("history-importset", import_set, reverse=True)

    def bound(self, clause: AssertionClause, scope: str, lexical: str, result_lane: str) -> None:
        candidates = aliased(Work)
        extensions = (
            select(Assertion)
            .join(
                candidates,
                and_(
                    candidates.build_id == Assertion.build_id,
                    candidates.node_key == Assertion.row_key,
                ),
            )
            .where(*self.filters(candidates, lexical), Assertion.kind == "extension")
        )
        if self.session.scalar(extensions.limit(1)) is None:
            return
        self.build_histories()
        matches = "hm:" + _key({"clause": result_lane, "scope": scope})
        # This is an explicit matching-extension x selected-bound-prefix product.
        # It is charged and may exceed the direct input size for generic graphs.
        for prefix in self.nodes("bound-prefix"):
            anchor = json.loads(prefix.payload)["anchor"]
            for row in self.session.scalars(
                extensions.where(Assertion.journal_id == anchor["journal_id"]).execution_options(
                    yield_per=32
                )
            ):
                self.counts["bound_candidate_prefix_checks"] += 1
                if not self.effective(row, anchor):
                    continue
                value = self.witness(lexical, clause, scope, anchor, row.row_key)
                if value is None:
                    continue
                subject = json.loads(row.canonical_json)["subject"]
                if subject["scope"] == "local":
                    subject = self.reference(self.point(anchor, subject["object_id"])[0])
                # Direct root-set and endpoint incidence intersect in SQL. The
                # join's actual rows are charged; no expanded match table lasts.
                roots, heads, ends, refs = (aliased(WorkLink) for _ in range(4))
                statement = (
                    select(heads.source)
                    .select_from(roots)
                    .join(
                        heads,
                        and_(
                            heads.target == roots.source,
                            *self.filters(heads, "history-rootset"),
                        ),
                    )
                    .join(
                        ends,
                        and_(ends.source == heads.source, *self.filters(ends, "history-endpoint")),
                    )
                    .join(
                        refs,
                        and_(refs.source == ends.target, *self.filters(refs, "endpoint-reference")),
                    )
                    .where(
                        *self.filters(roots, "rootset-prefix"),
                        roots.target == prefix.node_key,
                        refs.target == _key(subject),
                    )
                    .distinct()
                )
                for history in self.session.scalars(statement.execution_options(yield_per=32)):
                    self.counts["bound_incidence_intersections"] += 1
                    self.put(matches, history, value, minimum=True)
        for match in self.nodes(matches):
            value = json.loads(match.payload)
            if scope == "member":
                for artifact in self.linked("history-member", match.node_key):
                    self.emit(result_lane, artifact, value)
                continue
            self.applicable(match.node_key, result_lane, value)

    def applicable(self, history: str, result_lane: str, value: dict[str, Any]) -> None:
        # Generic applicability is a real join between history visibility and
        # causal reach, evaluated only for histories with lexical matches.
        visit_lane = "hv:" + history
        visible = "vm:" + history
        if self.get("prepared", visit_lane) is None:
            self.put(visit_lane, history, {})
            while (node := self.pending(visit_lane)) is not None:
                node.done = True
                for artifact in self.linked("history-member", node.node_key):
                    self.put(visible, artifact, {}, done=True)
                for parent in self.reverse_histories(node.node_key):
                    self.put(visit_lane, parent, {})
                    self.counts["applicability_history_edges"] += 1
                self.counts["applicability_history_nodes"] += 1
            self.put("prepared", visit_lane, {}, done=True)
        history_node = self.get("history", history)
        assert history_node is not None
        selected = json.loads(history_node.payload)["selected_state"]
        causal_lane = "cv:" + _key(selected)
        causal_members = "cm:" + _key(selected)
        if self.get("prepared", causal_lane) is None:
            for state in self.linked("state-reference", _key(selected)):
                for artifact in self.linked("own", state):
                    self.put(causal_members, artifact, {}, done=True)
                for parent in self.linked("causal", state, reverse=True):
                    self.put(causal_lane, parent, {})
            while (node := self.pending(causal_lane)) is not None:
                node.done = True
                for artifact in self.linked("seed", node.node_key):
                    self.put(causal_members, artifact, {}, done=True)
                for parent in self.linked("causal", node.node_key, reverse=True):
                    self.put(causal_lane, parent, {})
                    self.counts["applicability_causal_edges"] += 1
                self.counts["applicability_causal_nodes"] += 1
            self.put("prepared", causal_lane, {}, done=True)
        left, right = aliased(Work), aliased(Work)
        for artifact in self.session.scalars(
            select(left.node_key)
            .join(
                right,
                and_(
                    right.node_key == left.node_key,
                    *self.filters(right, causal_members),
                ),
            )
            .where(*self.filters(left, visible))
            .execution_options(yield_per=32)
        ):
            self.counts["applicability_member_intersections"] += 1
            own = self.session.get(
                WorkLink, (self.query_id, self.build_id, "history-member", history, artifact)
            )
            if own is None:
                self.emit(result_lane, artifact, value)

    def evaluate(self, clause: AssertionClause) -> str:
        result_lane = clause_lane(clause)
        if self.get("prepared", result_lane) is not None:
            self.counts["clause_cache_hits"] += 1
            return result_lane
        lexical = self.candidates(clause)
        if (
            self.session.scalar(select(Work.node_key).where(*self.filters(Work, lexical)).limit(1))
            is not None
        ):
            for scope in clause.scopes:
                if scope == "recorded-history":
                    self.recorded(clause, lexical, result_lane)
                elif scope == "collection":
                    self.collection(clause, lexical, result_lane)
                else:
                    self.states(clause, scope, lexical, result_lane)
        self.put("prepared", result_lane, {}, done=True)
        return result_lane


__all__ = ["CompactQuery", "clause_lane"]
