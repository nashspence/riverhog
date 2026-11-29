"""Finite query-owner reference; proposed catalog tables, no product changes.

The existing fixture catalog engine owns these tables. A completed query stores
one minimal exact witness per requested clause and final artifact, rather than
member-by-assertion rows. The ordinary shared factor evaluator runs once for an
admitted whole query. Pages use indexed seeks and fresh maintained read fences.
"""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
import hashlib
import json

from sqlalchemy import BigInteger, Boolean, Column, MetaData, String, Table, Text, and_, case, delete, insert, or_, select, update
from sqlalchemy.orm import Session

from compact_reference import cj
from http_api_contracts.browse import BrowseTokenCodec, BrowseTokenError
from riverhog_core.artifact_access import require_current_artifact_capability
from riverhog_core.canonical_discovery_search import (
    _selected_collections, _read_identity, _discovery_candidate_statement,
)
from riverhog_core.catalog_models import CatalogSyncStateRecord
from riverhog_protocol.errors import BadRequest, Conflict, ServiceUnavailable
from riverhog_canonical_json import format_scalar

SUPPORT_POLICY = "legacy-four-columns-then-prefix-sequence-sha256-bytes/v1-proposal"
TOKEN_LIFETIME_SECONDS = 24 * 60 * 60  # unchanged maintained RuntimeConfig default
FIXTURE_SIGNING_KEY = "public-generic-query-reference-fixture-key-0001"

metadata = MetaData()
queries = Table("research_compact_query", metadata,
    Column("query_key", String(64), primary_key=True),
    Column("query_identity", String(64), nullable=False),
    Column("read_identity", String(64), nullable=False),
    Column("generation", String(64), nullable=False),
    Column("support_policy", Text, nullable=False),
    Column("complete", Boolean, nullable=False),
    Column("result_count", BigInteger, nullable=False),
    Column("result_octets", BigInteger, nullable=False),
    Column("result_sha256", String(64), nullable=False),
    Column("max_token_expiry", BigInteger, nullable=False),
)
hits = Table("research_compact_query_hit", metadata,
    Column("query_key", String(64), primary_key=True),
    Column("collection_id", BigInteger, primary_key=True),
    Column("artifact_id", String(64), primary_key=True),
    Column("payload", Text, nullable=False),
    Column("payload_sha256", String(64), nullable=False),
)


def sha(value):
    return hashlib.sha256(cj(value)).hexdigest()


def support_order(support):
    row = support[0]
    anchor = row["journal_anchor"]
    return (anchor["journal_id"], int(row["entry"]["sequence"]), row["assertion_id"],
            row["relationship"], int(anchor["through"]["sequence"]),
            anchor["prefix_sha256"], int(anchor["prefix_bytes"]))


class CountRoots:
    """Observe the actual maintained read-identity stream, not a second scan."""
    def __init__(self, session, counters, authority):
        self.session, self.counters, self.authority = session, counters, authority

    def execute(self, *args, **kwargs):
        actual = self.session.execute(*args, **kwargs)
        counters, authority = self.counters, self.authority
        class Observed:
            def yield_per(self, size):
                for row in actual.yield_per(size):
                    counters["selected_root_rows_fenced"] += 1
                    admitted = authority.get(str(row.collection_id))
                    if admitted is None or any(getattr(row, k) != v for k,v in admitted.items()):
                        raise ServiceUnavailable("compact facts differ from exact admitted catalog root")
                    yield row
        return Observed()


class QueryOwner:
    """Proposed lifetime owned by the existing SqlAlchemySearchService.

    Python factor maps remain finite reference data, not bounded-residency
    production storage. Durable result rows are in the same catalog engine.
    """
    def __init__(self, engine, factors, *, generation=None, authority=None, clock=None):
        self.engine, self.factors = engine, factors
        self.generation = generation or factors.generation
        self.authority = authority or factors.query_authority
        self.clock = clock or (lambda: 1796000000)
        self.phase = "open"
        self.pending = None
        self.owned_sessions = []
        self.expected_postimage = None
        self.expected_lease = None
        self.pending_kind = None
        self.pending_commit_returned = False
        self.pending_closed = False
        self.counters = Counter()
        self.scope_observations = []
        self.inject_close_once = False
        self.inject_commit_ack_once = False
        self.inject_precommit_once = False
        self.inject_lease_ack_once = False
        self.inject_lease_precommit_once = False
        self.before_retirement_mutation = None
        self.storage_budget = None
        self.after_evaluation = None

    @contextmanager
    def session(self):
        original = Session(self.engine)
        self.owned_sessions.append(original)
        try:
            yield original
        finally:
            # A write turn transfers this same original Session to receiving;
            # it is never replaced by a new Session on an exception.
            if original is not self.pending:
                try:
                    original.close()
                except BaseException:
                    self.phase = "receiving"
                    raise
                else:
                    self.owned_sessions.remove(original)
                    self.counters["original_read_or_lease_sessions_received"] += 1

    def _require_open(self):
        if self.phase != "open":
            raise ServiceUnavailable("original query owner is not received")

    def _codec(self, now):
        return BrowseTokenCodec(FIXTURE_SIGNING_KEY,
            lifetime_seconds=TOKEN_LIFETIME_SECONDS, clock=lambda: now)

    @staticmethod
    def principal_coordinates(principal):
        return {"principal_id": principal.id, "key_id": principal.key_id}

    def _view(self, session, request, principal):
        require_current_artifact_capability(session, principal)
        source = session.get(CatalogSyncStateRecord, 1)
        if source is None or source.source_identity != self.authority["source_identity"]:
            raise ServiceUnavailable("catalog source identity unavailable or changed")
        selected = _selected_collections(session, request, principal)
        current = _read_identity(CountRoots(session, self.counters, self.authority["collections"]), selected,
            request=request, principal=principal, source_identity=source.source_identity)
        self.counters["fresh_view_fences"] += 1
        view = sha({"format": "research-compact-query-read/v1", "maintained_view": current,
                    "compact_generation": self.generation, "support_policy": SUPPORT_POLICY})
        key = sha({"query": request.identity(), "view": view,
                   "principal": self.principal_coordinates(principal)})
        return key, view, selected, source.source_identity

    def _evaluate(self, request):
        if self.factors is None:
            raise ServiceUnavailable("a current token's retained query work is missing")
        self.factors.lexical_query_cache = {}
        before = self.factors.metrics.copy()
        self.counters["factor_evaluations"] += 1
        clause_memo, survivors = {}, None
        for index, clause in enumerate(request.provenance_all):
            canonical = clause.model_copy(update={"scopes": tuple(sorted(clause.scopes))})
            key = cj(canonical.model_dump(mode="json"))
            if key in clause_memo:
                union = clause_memo[key]
                self.counters["identical_clause_reuses"] += 1
            else:
                union = {}
                for scope in canonical.scopes:
                    one = canonical.model_copy(update={"scopes": (scope,)})
                    found, counts = self.factors.shared_scope_query(one)
                    self.counters["scope_programs"] += 1
                    self.counters.update(counts)
                    self.scope_observations.append({"clause": index, "scope": scope, "counts": counts})
                    for member, support in found.items():
                        self.counters["scope_union_candidates"] += 1
                        if member not in union or support_order(support) < support_order(union[member]):
                            union[member] = support
                            self.counters["scope_union_witness_updates"] += 1
                clause_memo[key] = union
                self.counters["clause_minimal_member_witnesses"] += len(union)
            if survivors is None:
                survivors = {member: [support] for member, support in union.items()}
            else:
                joint = {}
                smaller = survivors if len(survivors) <= len(union) else union
                for member in smaller:
                    self.counters["conjunction_member_probes"] += 1
                    if member in survivors and member in union:
                        joint[member] = [*survivors[member], union[member]]
                    else:
                        self.counters["conjunction_rejections"] += 1
                survivors = joint
            if not survivors:
                self.counters["remaining_clauses_skipped_after_empty_intersection"] += len(request.provenance_all) - index - 1
                break
        self.counters.update({"native_"+k: v for k,v in (self.factors.metrics-before).items()})
        return survivors

    def _receive_turn(self):
        for original in list(reversed(self.owned_sessions)):
            if original is not self.pending:
                original.close()
                self.owned_sessions.remove(original)
                self.counters["auxiliary_original_session_retries_received"] += 1
        if self.pending is None:
            if self.phase == "receiving":
                self.phase = "open"
            return
        self.phase = "receiving"
        if not self.pending_closed:
            # This adapter has synchronous commit calls only: their return or
            # exception is already received. Absence observed while that
            # original transaction is unresolved is NOT an abort receipt.
            if not self.pending_commit_returned:
                self.pending.rollback()
                self.counters["original_transaction_rollbacks_received"] += 1
            if self.inject_close_once:
                self.inject_close_once = False
                self.counters["original_close_attempts"] += 1
                raise RuntimeError("injected before original query Session.close")
            self.counters["original_close_attempts"] += 1
            self.pending.close()
            self.pending_closed = True
            self.counters["original_session_closes_received"] += 1
        expected = self.expected_postimage or self.expected_lease
        if expected is not None:
            with self.session() as check:
                self.counters["query_outcome_header_probes"] += 1
                found = check.execute(select(queries).where(queries.c.query_key == expected["query_key"])).mappings().one_or_none()
            if self.pending_kind == "install":
                if found is None and not self.pending_commit_returned:
                    self.counters["original_install_abort_postimages_received"] += 1
                elif found is not None and all(found[k] == v for k,v in expected.items() if k != "max_token_expiry") and found["max_token_expiry"] >= expected["max_token_expiry"]:
                    self.counters["original_commit_postimages_received"] += 1
                else:
                    raise ServiceUnavailable("original query outcome differs after original receiving")
            else:
                identity_keys = ("query_key", "read_identity", "generation", "support_policy", "complete")
                if found is None or any(found[k] != expected[k] for k in identity_keys):
                    raise ServiceUnavailable("original lease identity unavailable after original receiving")
                if found["max_token_expiry"] >= expected["max_token_expiry"]:
                    self.counters["original_lease_postimages_received"] += 1
                elif not self.pending_commit_returned:
                    self.counters["original_lease_abort_postimages_received"] += 1
                else:
                    raise ServiceUnavailable("original token lease was not retained")
        self.owned_sessions.remove(self.pending)
        self.pending = self.expected_postimage = self.expected_lease = None
        self.pending_kind = None
        self.pending_commit_returned = self.pending_closed = False
        self.phase = "open"

    def receive(self):
        self._receive_turn()

    def _install(self, request, principal_supplier, key, view, rows):
        session = Session(self.engine)
        self.owned_sessions.append(session)
        self.pending = session
        self.pending_kind = "install"
        try:
            current_key, current_view, _, _ = self._view(session, request, principal_supplier())
            if (current_key, current_view) != (key, view):
                raise Conflict("discovery read changed before query completion")
            digest = hashlib.sha256(b"research-compact-query-results/v1\0")
            octets = 0
            for row in rows:
                raw = cj(row)
                octets += len(raw)
                if self.storage_budget is not None and octets > self.storage_budget:
                    raise ServiceUnavailable("query storage admission unavailable before first success")
                digest.update(len(raw).to_bytes(8, "big")); digest.update(raw)
                session.execute(insert(hits).values(query_key=key,
                    collection_id=int(row["collection_id"]), artifact_id=row["artifact"]["artifact_id"],
                    payload=raw.decode(), payload_sha256=hashlib.sha256(raw).hexdigest()))
                self.counters["private_spool_rows_written"] += 1
                self.counters["private_spool_octets_written"] += len(raw)
            record = {"query_key":key,"query_identity":request.identity(),"read_identity":view,
                      "generation":self.generation,"support_policy":SUPPORT_POLICY,"complete":True,
                      "result_count":len(rows),"result_octets":octets,"result_sha256":digest.hexdigest(),
                      "max_token_expiry":0}
            session.execute(insert(queries).values(**record))
            self.expected_postimage = record.copy()
            if self.inject_precommit_once:
                self.inject_precommit_once = False
                self.counters["injected_before_commit_failures"] += 1
                raise RuntimeError("injected before original query commit")
            session.commit()
            self.pending_commit_returned = True
            if self.inject_commit_ack_once:
                self.inject_commit_ack_once = False
                self.phase = "receiving"
                self.counters["injected_lost_commit_acknowledgments"] += 1
                raise RuntimeError("injected after original query commit")
        except BaseException:
            if self.expected_postimage is None:
                self.counters["incomplete_query_rollbacks"] += 1
                self._receive_turn()
            else:
                self.phase = "receiving"
            raise
        self._receive_turn()

    def _ensure(self, request, principal_supplier, *, token_position):
        principal = principal_supplier()
        with self.session() as session:
            key, view, selected, source = self._view(session, request, principal)
            if token_position is not None and token_position[0] != view:
                raise Conflict("discovery read changed; restart from first page")
            self.counters["query_header_probes"] += 1
            found = session.execute(select(queries).where(queries.c.query_key == key)).mappings().one_or_none()
            if found is not None:
                if not found["complete"] or found["generation"] != self.generation or found["support_policy"] != SUPPORT_POLICY:
                    raise ServiceUnavailable("retained query is incomplete")
                self.counters["completed_query_reuses"] += 1
                return key, view
            if token_position is not None:
                raise ServiceUnavailable("current continuation work is missing; no silent reevaluation")
            bare = request.model_copy(update={"provenance_all": ()})
            statement = _discovery_candidate_statement(selected, request=bare, principal=principal)
            eligible = list(session.execute(statement))
            self.counters["eligible_member_rows"] += len(eligible)
            self.counters["eligible_member_octets"] += sum(len(cj(dict(row._mapping))) for row in eligible)
        witnesses = self._evaluate(request)
        rows = []
        for row in sorted(eligible, key=lambda r: (r.collection_id, r.artifact_id)):
            self.counters["final_member_filter_probes"] += 1
            if witnesses is not None and row.artifact_id not in witnesses:
                self.counters["final_member_rejections"] += 1
                continue
            matches = [] if witnesses is None else [p for one in witnesses[row.artifact_id] for p in one]
            rows.append({"source_identity":source,"collection_id":str(row.collection_id),
                         "archive_root_sha256":row.archive_root_sha256,"provenance_identity":row.provenance_identity,
                         "artifact":{"artifact_id":row.artifact_id,"bytes":str(row.bytes),"sha256":row.sha256},
                         "index_generation":self.generation,"tag_revision":str(row.tag_revision),
                         "description_revision":str(row.description_revision),"matches":matches})
        self.counters["private_completed_result_rows"] += len(rows)
        self.counters["private_completed_result_octets"] += sum(len(cj(row)) for row in rows)
        if self.after_evaluation:
            self.after_evaluation()
        self._install(request, principal_supplier, key, view, rows)
        return key, view

    def page(self, request, principal_supplier, token=None):
        self._require_open()
        principal = principal_supplier()
        now = int(self.clock())
        codec = self._codec(now)
        position = codec.verify(token, operation="artifact-discovery",
            principal=self.principal_coordinates(principal), selectors={"query_identity":request.identity()})
        if position is not None and (len(position)!=3 or any(type(x) is not str for x in position)):
            raise BadRequest("invalid retained query position")
        key, view = self._ensure(request, principal_supplier, token_position=position)
        if position:
            try:
                previous_collection = int(position[1])
                if format_scalar("sequence63",previous_collection) != position[1]:
                    raise ValueError("noncanonical collection position")
            except ValueError as error:
                raise BadRequest("invalid retained query position") from error
            previous_artifact = position[2]
        else:
            previous_collection, previous_artifact = 0, ""
        with self.session() as session:
            # Use the maintained catalog's SQLite writer option for this short
            # bounded page turn. Production PostgreSQL needs the corresponding
            # header row lock; that backend is not exercised by this adapter.
            session.connection(execution_options={"sqlite_immediate_writer":True})
            self.counters["page_protected_header_probes"] += 1
            header = session.execute(select(queries).where(queries.c.query_key==key)).mappings().one_or_none()
            if header is None or not header["complete"] or header["read_identity"] != view:
                raise ServiceUnavailable("retained query disappeared before protected page")
            fresh_key, fresh_view, _, _ = self._view(session, request, principal_supplier())
            if (fresh_key, fresh_view) != (key, view):
                raise Conflict("discovery read changed before page")
            records = list(session.execute(select(hits).where(hits.c.query_key==key,
                or_(hits.c.collection_id>previous_collection,
                    and_(hits.c.collection_id==previous_collection,hits.c.artifact_id>previous_artifact)))
                .order_by(hits.c.collection_id,hits.c.artifact_id).limit(request.page_size+1)).mappings())
            self.counters["page_keyset_seeks"] += 1
            self.counters["private_page_rows_read"] += len(records)
            self.counters["private_page_octets_read"] += sum(len(r["payload"].encode()) for r in records)
            for r in records:
                if hashlib.sha256(r["payload"].encode()).hexdigest()!=r["payload_sha256"]:
                    raise ServiceUnavailable("query spool payload differs")
            more = len(records)>request.page_size
            rows = [json.loads(r["payload"]) for r in records[:request.page_size]]
            next_token = None
            if more:
                last = rows[-1]
                # Capture the issuing clock here, after factor compilation and
                # while retirement is fenced, rather than at page admission.
                issued_at = int(self.clock())
                next_token = self._codec(issued_at).issue(operation="artifact-discovery",principal=self.principal_coordinates(principal),
                    selectors={"query_identity":request.identity()},
                    position=(view,last["collection_id"],last["artifact"]["artifact_id"]))
                # The reference uses one captured clock for issue and lease.
                # Production needs an original expiry/lease receipt port.
                expiry = issued_at + TOKEN_LIFETIME_SECONDS
                self.pending = session
                self.pending_kind = "lease"
                self.expected_lease = {"query_key":key,"read_identity":view,"generation":self.generation,
                    "support_policy":SUPPORT_POLICY,"complete":True,"max_token_expiry":expiry}
                try:
                    changed = session.execute(update(queries).where(queries.c.query_key==key,
                        queries.c.complete.is_(True), queries.c.read_identity==view,
                        queries.c.generation==self.generation, queries.c.support_policy==SUPPORT_POLICY)
                        .values(max_token_expiry=case((queries.c.max_token_expiry < expiry, expiry),
                            else_=queries.c.max_token_expiry))).rowcount
                    if changed != 1:
                        raise ServiceUnavailable("query lease owner disappeared")
                    if self.inject_lease_precommit_once:
                        self.inject_lease_precommit_once = False
                        self.counters["injected_lease_before_commit_failures"] += 1
                        raise RuntimeError("injected before original lease commit")
                    session.commit()
                    self.pending_commit_returned = True
                    self.counters["issued_token_lease_updates"] += 1
                    if self.inject_lease_ack_once:
                        self.inject_lease_ack_once = False
                        self.counters["injected_lease_lost_acknowledgments"] += 1
                        raise RuntimeError("injected after original lease commit")
                except BaseException:
                    self.phase = "receiving"
                    raise
        if self.pending is not None:
            self._receive_turn()
        self.counters["response_rows_returned"] += len(rows)
        self.counters["response_row_octets_returned"] += sum(len(cj(row)) for row in rows)
        return {"query_identity":request.identity(),"read_identity":view,"artifacts":rows,
                "complete":not more,"next_page_token":next_token}

    def expire(self):
        self._require_open()
        now = int(self.clock())
        if self.before_retirement_mutation:
            self.before_retirement_mutation()
        with self.session() as session:
            session.connection(execution_options={"sqlite_immediate_writer":True})
            # Only the atomic predicate chooses rows. Never delete payloads
            # selected before a concurrent later lease. Unleased admitted
            # spools need producer-owner cleanup; clock GC cannot infer that
            # no first page is in flight, so this finite adapter leaves them.
            keys = list(session.execute(delete(queries).where(queries.c.max_token_expiry>0,
                queries.c.max_token_expiry<now).returning(queries.c.query_key)).scalars())
            for key in keys:
                session.execute(delete(hits).where(hits.c.query_key==key))
            session.commit()
        self.counters["expired_query_spools_reclaimed"] += len(keys)
        return keys

    def close(self):
        self._receive_turn()
        self.phase = "closed"

