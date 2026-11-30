"""Small semantic and owner-boundary checks for direct discovery generations."""

from __future__ import annotations

import json
from contextlib import ExitStack

import pytest
from http_api_contracts import BrowseTokenCodec
from riverhog_archive_contracts import (
    RETAINED_HISTORY_EXTENT,
    HistoryJournalAnchor,
    MemberHistoryRoot,
)
from riverhog_core.app_permissions import (
    CATALOG_READ,
    PROVENANCE_READ,
    ApplicationAccess,
    Principal,
)
from riverhog_core.canonical_discovery_build import stage_compact_program_page
from riverhog_core.canonical_discovery_extraction import assertion_clause_matches
from riverhog_core.canonical_discovery_index import (
    begin_index_build,
    complete_index_build,
    publish_index_build,
    stage_compact_member,
)
from riverhog_core.canonical_discovery_relevance import member_relevance, snapshots_for_relevance
from riverhog_core.canonical_discovery_rows import iter_index_assertions
from riverhog_core.canonical_discovery_search import discover_artifacts
from riverhog_core.catalog_db import Base, create_catalog_engine
from riverhog_core.catalog_models import (
    CatalogSyncStateRecord,
    CollectionArtifactRecord,
    CollectionRecord,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexFactRecord as Fact,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryHitRecord as Hit,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryNodeRecord as Work,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryRecord as Query,
)
from riverhog_core.catalog_workflow_models import (
    CollectionProcessingCapabilityArtifactRecord,
    CollectionProcessingCapabilityRecord,
    CollectionProcessingClaimRecord,
)
from riverhog_protocol import ArtifactDiscoveryRequest, AssertionClause
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_protocol.errors import Conflict, NotFound
from riverhog_provenance import append_correction, assertion_reference, validate_journal
from riverhog_provenance.history_source import PreparedHistorySource
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from tests.support.member_history import member_history_selection_fixture
from tests.unit.test_member_history_discovery import DESCRIBES, _completion, _members


def _collection(collection_id, context):
    return CollectionRecord(
        id=collection_id,
        creation_idempotency_key=f"compact-{collection_id}",
        creation_identity_sha256="1" * 64,
        creation_custody_mode="custody-transfer",
        delivery_context_id=context,
        artifact_set_identity="2" * 64,
        encryption_format="none",
        passphrase_id="test",
        provenance_identity="3" * 64,
        inventory_identity="4" * 64,
        archive_root_sha256=f"{collection_id:064x}",
        created_at="2026-01-01T00:00:00Z",
        artifact_count=2,
    )


def _bank(corrected=False):
    context, catalog, members = _members()
    who, claim, raw = _completion(members[0][3], members[1][3])
    if corrected:
        with validate_journal(raw) as before:
            raw = append_correction(
                raw,
                (assertion_reference(before, claim["assertion_id"]),),
                reason="withdrawn",
                recorded_by_agent_id=who,
            )
    completion = validate_journal(raw)
    corpus = {primary.journal_id: primary for _, _, primary, _ in members}
    corpus[completion.journal_id] = completion
    root = MemberHistoryRoot(HistoryJournalAnchor.from_mapping(completion.anchor), "bound")
    objects, selections, expected = {}, [], {}
    with ExitStack() as stack:
        for member, binding, primary, _ in members:
            selected, closure, authored = member_history_selection_fixture(
                member, binding, corpus, roots=(root,)
            )
            objects.update(authored)
            selections.append(selected)
            stack.enter_context(closure)
            relevance = stack.enter_context(
                member_relevance(
                    member=member,
                    binding=binding,
                    primary=primary,
                    corpus=corpus,
                    delivery_context_id=context,
                    catalog=catalog,
                    history_binding=selected,
                    closure=closure,
                )
            )
            witnesses = []
            for snapshot in snapshots_for_relevance(relevance, corpus=corpus, catalog=catalog):
                for row in iter_index_assertions(snapshot):
                    for scope in relevance.get(
                        (snapshot.journal_id, snapshot.journal_sha256, row.assertion_id), ()
                    ):
                        witnesses.append((row, scope, snapshot.anchor))
            expected[member.artifact_id] = witnesses
    return context, members, corpus, objects, selections, expected


def _stage(session, bank, collection_id, *, rebuild=False):
    context, members, corpus, objects, selections, _ = bank
    if not rebuild:
        session.add(_collection(collection_id, context))
        session.flush()
        for member, _binding, _summary, _state in members:
            session.add(
                CollectionArtifactRecord(
                    collection_id=collection_id,
                    artifact_id=member.artifact_id,
                    bytes=int(member.bytes),
                    sha256=member.sha256,
                )
            )
    build = begin_index_build(session, collection_id=collection_id)
    provider = PreparedHistorySource(
        read_structure=lambda path: iter((objects[path],)),
        read_journal=lambda journal: (f.encoded for f in corpus[journal].frames),
        require_current=lambda: None,
        member_role=COLLECTION_MEMBER_ROLE,
    )
    try:
        program = provider.corpus.history_facts()
        for selected in selections:
            node = program.admit_history(selected, RETAINED_HISTORY_EXTENT, provider)
            value = program.history_selection(node).payload
            primary = value["descriptor"]["primary"]
            stage_compact_member(
                session,
                build_id=build,
                artifact_id=selected.artifact_id,
                bytes=selected.bytes,
                sha256=selected.sha256,
                journal_id=primary["journal"]["journal_id"],
                prefix_sha256=primary["journal"]["prefix_sha256"],
                delivery_association_id=primary["delivery_association_id"],
                history_node=node,
                selected_state=value["selected_state"],
                delivery_context_id=context,
            )
        program.validate_complete_selections(provider)
        program.export_source_facts(provider)
        after, count = 0, 0
        while True:
            after, written = stage_compact_program_page(
                session, build_id=build, program=program, after=after
            )
            count += written
            if not written:
                break
        identity = complete_index_build(
            session, build_id=build, expected_facts=count, expected_members=len(members)
        )
        assert publish_index_build(session, build_id=build) == identity
        session.flush()
        return build, identity
    finally:
        provider.close()


def _clause(scopes, state="effective"):
    return AssertionClause(
        scopes=scopes,
        assertion_state=state,
        kind="extension",
        values=({"pointer": "/property", "operator": "equals", "value": DESCRIBES},),
    )


def _expected(bank, clause):
    found = {}
    for artifact, witnesses in bank[-1].items():
        eligible = []
        for row, scope, _anchor in witnesses:
            if (
                scope in clause.scopes
                and assertion_clause_matches(
                    json.loads(row.canonical_json), clause, assertion_state=row.assertion_state
                )
                is not None
            ):
                eligible.append((row.journal_id, row.entry_sequence, row.assertion_id, scope))
        if eligible:
            found[artifact] = min(eligible)
    return found


@pytest.mark.parametrize("corrected", [False, True])
def test_direct_queries_preserve_bound_attribution_retraction_union_and_conjunction(corrected):
    bank = _bank(corrected)
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as session:
            session.add(CatalogSyncStateRecord(singleton=1, source_identity="6" * 64))
            _stage(session, bank, 1)
            for clause in (
                _clause(("member",)),
                _clause(("input-history",)),
                _clause(("recorded-history",)),
                _clause(("recorded-history",), "retracted"),
                _clause(("member", "recorded-history"), "any"),
            ):
                request = ArtifactDiscoveryRequest(
                    collections=("1",), provenance_all=(clause, clause), page_size=1
                )
                result, position = {}, None
                while True:
                    page = discover_artifacts(
                        session, request=request, principal=None, position=position
                    )
                    for hit in page["artifacts"]:
                        support = hit["matches"][0]
                        assert hit["matches"][0] == hit["matches"][1]
                        result[hit["artifact"]["artifact_id"]] = (
                            support["journal_anchor"]["journal_id"],
                            int(support["entry"]["sequence"]),
                            support["assertion_id"],
                            support["relationship"],
                        )
                    position = page["_next_position"]
                    if position is None:
                        break
                assert result == _expected(bank, clause)
            assert session.scalar(select(func.count()).select_from(Work)) == 0
            assert "collection_provenance_index_memberships" not in Base.metadata.tables
    finally:
        engine.dispose()
        for summary in bank[2].values():
            summary.close()


def test_same_artifact_in_two_roots_pages_independently_and_current_root_fences():
    bank = _bank()
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as session:
            session.add(CatalogSyncStateRecord(singleton=1, source_identity="6" * 64))
            first_build, _ = _stage(session, bank, 1)
            second_build, _ = _stage(session, bank, 2)
            assert first_build != second_build
            clause = _clause(("member",))
            request = ArtifactDiscoveryRequest(provenance_all=(clause,), page_size=1)
            first = discover_artifacts(session, request=request, principal=None, position=None)
            second = discover_artifacts(
                session, request=request, principal=None, position=first["_next_position"]
            )
            assert [
                first["artifacts"][0]["collection_id"],
                second["artifacts"][0]["collection_id"],
            ] == ["1", "2"]
            assert first["artifacts"][0]["artifact"] == second["artifacts"][0]["artifact"]
            assert (
                first["artifacts"][0]["archive_root_sha256"]
                != second["artifacts"][0]["archive_root_sha256"]
            )
            query = session.get(Query, first["_query_id"])
            assert query.complete and query.result_count == 2 and len(query.result_sha256) == 64
            assert query.expires_at == 0 and query.max_token_expiry is None
            removed = session.get(
                Hit,
                (
                    first["_query_id"],
                    2,
                    second["artifacts"][0]["artifact"]["artifact_id"],
                ),
            )
            session.delete(removed)
            session.flush()
            with pytest.raises(Conflict, match="incomplete"):
                discover_artifacts(
                    session,
                    request=request,
                    principal=None,
                    position=first["_next_position"],
                )
            collection = session.get(CollectionRecord, 1)
            collection.description_revision += 1
            session.flush()
            with pytest.raises(Conflict, match="read changed"):
                discover_artifacts(
                    session, request=request, principal=None, position=first["_next_position"]
                )
    finally:
        engine.dispose()
        for summary in bank[2].values():
            summary.close()


def test_query_spool_fences_different_member_scopes_but_accepts_same_scope_refresh():
    bank = _bank()
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as session:
            session.add(CatalogSyncStateRecord(singleton=1, source_identity="6" * 64))
            _stage(session, bank, 1)
            claim_id = "a" * 64
            claim = CollectionProcessingClaimRecord(
                id=claim_id,
                work_id="b" * 64,
                consumer_app="compact-scope-test",
                consumer_key_id=None,
                purpose="compact-scope-test",
                work_document_json="{}",
                work_document_sha256="c" * 64,
                state="active",
                fence=1,
                expires_at="2099-01-01T00:00:00Z",
                created_at="2026-01-01T00:00:00Z",
                updated_at="2026-01-01T00:00:00Z",
            )
            session.add(claim)
            session.flush()
            members = sorted((row[0] for row in bank[1]), key=lambda row: row.artifact_id)
            for capability_id, selected, owner in (
                ("a" * 32, members, None),
                ("b" * 32, members[:1], None),
                ("c" * 32, members, "a" * 32),
            ):
                session.add(
                    CollectionProcessingCapabilityRecord(
                        id=capability_id,
                        claim_id=claim_id,
                        fence=1,
                        audience="compact-scope-test",
                        token_sha256=capability_id * 2,
                        actions_json='["read-root","read-provenance"]',
                        artifact_scope_capability_id=owner,
                        artifact_count=len(selected),
                        artifact_bytes=sum(int(row.bytes) for row in selected),
                        artifact_set_sha256=(owner or capability_id) * 2,
                        artifacts_sealed_at="2026-01-01T00:00:00Z",
                        state="active",
                        expires_at="2099-01-01T00:00:00Z",
                        created_at="2026-01-01T00:00:00Z",
                    )
                )
                session.flush()
                if owner is None:
                    for ordinal, member in enumerate(selected):
                        session.add(
                            CollectionProcessingCapabilityArtifactRecord(
                                capability_id=capability_id,
                                collection_id=1,
                                artifact_id=member.artifact_id,
                                artifact_order=ordinal,
                                bytes=int(member.bytes),
                                sha256=member.sha256,
                            )
                        )
            session.flush()

            def principal(capability_id):
                return Principal(
                    id=f"claim:{claim_id}",
                    key_id=None,
                    access=frozenset(
                        (
                            ApplicationAccess(CATALOG_READ, "collection:1"),
                            ApplicationAccess(PROVENANCE_READ, "collection:1"),
                        )
                    ),
                    artifact_scope_capability_id=capability_id,
                )

            wide, narrow, refreshed = (principal(value * 32) for value in "abc")
            request = ArtifactDiscoveryRequest(
                collections=("1",), provenance_all=(_clause(("recorded-history",)),), page_size=1
            )
            first = discover_artifacts(session, request=request, principal=wide, position=None)
            assert first["_next_position"] is not None
            codec = BrowseTokenCodec(
                b"compact-scope-regression-key-0123456789", lifetime_seconds=60, clock=lambda: 100
            )
            principal_binding = {"principal_id": wide.id, "key_id": wide.key_id}
            assert principal_binding == {"principal_id": narrow.id, "key_id": narrow.key_id}
            token = codec.issue(
                operation="artifact-discovery",
                principal=principal_binding,
                selectors={"query_identity": request.identity()},
                position=first["_next_position"],
            )
            position = codec.verify(
                token,
                operation="artifact-discovery",
                principal={"principal_id": narrow.id, "key_id": narrow.key_id},
                selectors={"query_identity": request.identity()},
            )
            with pytest.raises(Conflict, match="read changed"):
                discover_artifacts(session, request=request, principal=narrow, position=position)
            second = discover_artifacts(
                session, request=request, principal=refreshed, position=position
            )
            assert second["read_identity"] == first["read_identity"]
            assert second["complete"]
            assert second["artifacts"][0]["artifact"]["artifact_id"] == members[1].artifact_id
            claim.state = "released"
            with pytest.raises(NotFound, match="capability is no longer active"):
                discover_artifacts(session, request=request, principal=refreshed, position=position)
    finally:
        engine.dispose()
        for summary in bank[2].values():
            summary.close()


def test_zero_match_never_prepares_semantic_graph_and_complete_identity_covers_direct_facts():
    bank = _bank()
    engine = create_catalog_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as session:
            session.add(CatalogSyncStateRecord(singleton=1, source_identity="6" * 64))
            build, identity = _stage(session, bank, 1)
            assert (
                session.scalar(select(func.count()).select_from(Fact).where(Fact.build_id == build))
                > 0
            )
            clause = AssertionClause(
                scopes=("member", "input-history", "collection", "recorded-history"),
                values=({"operator": "equals", "value": "zero-match-marker-991"},),
            )
            page = discover_artifacts(
                session,
                request=ArtifactDiscoveryRequest(provenance_all=(clause,)),
                principal=None,
                position=None,
            )
            assert page["artifacts"] == [] and page["complete"]
            metrics = json.loads(session.get(Query, page["_query_id"]).work_json)
            assert not any(
                name in metrics
                for name in (
                    "distinct_state_factors",
                    "recorded_factor_nodes_settled",
                    "bound_candidate_prefix_checks",
                )
            )
            assert len(identity) == 64
            # The source owner can admit a longer journal than the history
            # selects. An archive containing only the selected prefix must
            # rebuild the same logical generation, including assertion state.
            primaries = {summary.journal_id for _, _, summary, _ in bank[1]}
            completion = next(
                summary for journal, summary in bank[2].items() if journal not in primaries
            )
            body = completion.frames[0].document["body"]
            claim = body["assertions"]["extensions"][0]
            who = body["assertions"]["agents"][0]["id"]
            extended = validate_journal(
                append_correction(
                    b"".join(frame.encoded for frame in completion.frames),
                    (assertion_reference(completion, claim["assertion_id"]),),
                    reason="later unselected correction",
                    recorded_by_agent_id=who,
                )
            )
            bank[2][completion.journal_id] = extended
            completion.close()
            second_build, second_identity = _stage(session, bank, 1, rebuild=True)
            assert second_build != build and second_identity == identity
    finally:
        engine.dispose()
        for summary in bank[2].values():
            summary.close()
