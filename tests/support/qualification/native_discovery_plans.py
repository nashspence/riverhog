"""Physical plans for native request-body selectors over a large projection."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator

from riverhog_core.canonical_discovery_index import EXTRACTION_CONTRACT_SHA256
from riverhog_core.canonical_discovery_search import (
    _clause_predicate,
    _completed_hit_page_statement,
    _discovery_candidate_statement,
    _selected_collections,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexAssertionRecord as Assertion,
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
    CollectionProvenanceQueryHitRecord as Hit,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceQueryNodeRecord as Work,
)
from riverhog_protocol import ArtifactDiscoveryRequest
from riverhog_provenance_contracts import core_contract
from sqlalchemy import and_, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, aliased

from tests.support.qualification.database_selector_plans import PlanCase

_BUILD = "1".zfill(36)
_BUILD_QUERY = "00000000-0000-4000-8000-000000000001"
_PAGE_QUERY = "00000000-0000-4000-8000-000000000002"
_JOURNAL = "urn:uuid:11111111-1111-4111-8111-111111111111"


def seed_native_discovery_relations(engine: Engine) -> None:
    """Seed physical cardinalities; functional gates separately prove accepted facts.

    Each member has one direct history edge to a shared selection. Original
    assertion intervals, query work and completed hits are distinct relations;
    this fixture contains no expanded member-to-assertion membership projection.
    """
    with engine.begin() as connection:
        connection.execute(
            text("""
            INSERT INTO collection_provenance_index_generations (
                build_id, collection_id, archive_generation, archive_root_sha256,
                provenance_identity, core_contract_sha256, extraction_contract_sha256,
                dataset_sha256, generation_id, complete, expected_epoch, created_at
            )
            SELECT lpad(id::text, 36, '0'), id, archive_generation, archive_root_sha256,
                   provenance_identity, :core, :extraction, archive_root_sha256,
                   archive_root_sha256, true, 1, created_at
            FROM collections
        """),
            {"core": core_contract().contract_sha256, "extraction": EXTRACTION_CONTRACT_SHA256},
        )
        for statement in (
            """
            INSERT INTO collection_provenance_index_state (
                collection_id, epoch, active_build_id, phase
            ) SELECT id, 1, lpad(id::text, 36, '0'), 'ready' FROM collections
            """,
            """
            INSERT INTO collection_provenance_index_snapshots (
                build_id, journal_id, prefix_sha256, prefix_bytes, through_entry_id,
                through_sequence, through_json_sha256, node_key
            ) SELECT build_id, 'urn:uuid:11111111-1111-4111-8111-111111111111',
                     repeat('a', 64), 2, 'urn:uuid:22222222-2222-4222-8222-222222222222',
                     1, repeat('b', 64), repeat('d', 64)
              FROM collection_provenance_index_generations
            """,
            """
            INSERT INTO collection_provenance_index_entries (
                build_id, journal_id, prefix_sha256, prefix_bytes,
                sequence, entry_id, json_sha256, entry_kind
            ) SELECT build_id, journal_id, repeat('c', 64), 1, 0,
                     'urn:uuid:44444444-4444-4444-8444-444444444444',
                     repeat('e', 64), 'assertions' FROM collection_provenance_index_snapshots
            """,
            """
            INSERT INTO collection_provenance_index_entries (
                build_id, journal_id, prefix_sha256, prefix_bytes,
                sequence, entry_id, json_sha256, entry_kind
            ) SELECT build_id, journal_id, prefix_sha256, prefix_bytes, 1, through_entry_id,
                     through_json_sha256, 'correction' FROM collection_provenance_index_snapshots
            """,
            """
            INSERT INTO collection_provenance_index_members (
                build_id, artifact_id, bytes, sha256, journal_id,
                prefix_sha256, delivery_association_id, history_node,
                selected_state_json, delivery_context_id
            ) SELECT lpad(collection_id::text, 36, '0'), artifact_id, bytes, sha256,
                     'urn:uuid:11111111-1111-4111-8111-111111111111', repeat('a', 64),
                     'urn:uuid:33333333-3333-4333-8333-333333333333', artifact_id,
                     convert_to('{}', 'UTF8'),
                     'urn:uuid:55555555-5555-4555-8555-555555555555'
              FROM collection_artifacts
            """,
            """
            INSERT INTO collection_provenance_index_assertions (
                build_id, row_key, journal_id, sequence, retired_sequence, entry_id,
                assertion_id, referent_id, kind, assertion_sha256, canonical_json
            ) SELECT build_id, artifact_id, journal_id, 0, 1,
                     'urn:uuid:44444444-4444-4444-8444-444444444444',
                     'urn:uuid:' || md5(artifact_id)::uuid::text,
                     'urn:uuid:' || md5(artifact_id || ':object')::uuid::text,
                     'reported_description', artifact_id, convert_to('{}', 'UTF8')
              FROM collection_provenance_index_members
            """,
            """
            INSERT INTO collection_provenance_index_facts (
                build_id, kind, fact_key, payload
            ) SELECT build_id, 'history', history_node, convert_to('{}', 'UTF8')
              FROM collection_provenance_index_members
            """,
            """
            INSERT INTO collection_provenance_index_facts (
                build_id, kind, fact_key, payload, owner_key
            ) SELECT build_id, 'record', repeat('c', 64), convert_to('{}', 'UTF8'), repeat('f', 64)
              FROM collection_provenance_index_generations
            """,
            """
            INSERT INTO collection_provenance_index_facts (
                build_id, kind, fact_key, payload
            ) SELECT build_id, kind, fact_key, convert_to('{}', 'UTF8')
              FROM collection_provenance_index_generations
              CROSS JOIN (VALUES ('prefix', repeat('d', 64)),
                                 ('selection', repeat('e', 64)),
                                 ('set', repeat('f', 64))) AS nodes(kind, fact_key)
            """,
            """
            INSERT INTO collection_provenance_index_links (build_id, source, target, role)
            SELECT build_id, history_node, repeat('e', 64), 'history-set'
              FROM collection_provenance_index_members
            """,
            """
            INSERT INTO collection_provenance_index_links (build_id, source, target, role)
            SELECT build_id, repeat('e', 64), repeat('d', 64), 'history-root'
              FROM collection_provenance_index_generations
            """,
            """
            INSERT INTO collection_provenance_index_links (build_id, source, target, role)
            SELECT build_id, repeat('e', 64), repeat('f', 64), 'selection-set'
              FROM collection_provenance_index_generations
            """,
            """
            INSERT INTO collection_provenance_index_profiles (
                build_id, row_key, pointer, contract_id, contract_sha256, schema_id
            ) SELECT build_id, row_key, '/properties', 'qualification:opaque', repeat('c', 64),
                     'qualification:section' FROM collection_provenance_index_assertions
            """,
            """
            INSERT INTO collection_provenance_index_values (
                build_id, row_key, ordinal, pointer, representation, scalar_type,
                source_value_sha256, exact_json, text_value, folded_text
            ) SELECT build_id, row_key, 0, '/properties/data/name', 'json-scalar', 'string',
                     row_key, convert_to('"' || row_key || '"', 'UTF8'), row_key, row_key
              FROM collection_provenance_index_assertions
            """,
            """
            INSERT INTO collection_provenance_index_text_chunks (
                build_id, row_key, value_ordinal, chunk_ordinal, codepoint_offset,
                text_chunk, folded_chunk
            ) SELECT build_id, row_key, 0, 0, 0, text_value, folded_text
              FROM collection_provenance_index_values
            """,
            """
            INSERT INTO collection_provenance_queries (
                query_id, query_identity, read_identity, complete, created_at, expires_at,
                max_token_expiry, result_count, result_sha256, retiring
            ) VALUES ('00000000-0000-4000-8000-000000000001', repeat('1', 64), repeat('2', 64),
                      false, 0, 0, NULL, 0, NULL, false)
            """,
            """
            INSERT INTO collection_provenance_queries (
                query_id, query_identity, read_identity, complete, created_at, expires_at,
                max_token_expiry, result_count, result_sha256, retiring
            ) SELECT '00000000-0000-4000-8000-000000000002', repeat('1', 64), repeat('2', 64),
                     true, 0, 1000, 1000, count(*), repeat('3', 64), false
              FROM collection_artifacts
            """,
            """
            INSERT INTO collection_provenance_query_nodes (
                query_id, build_id, lane, node_key, payload, done,
                rank_journal, rank_sequence, rank_assertion, rank_scope
            ) SELECT '00000000-0000-4000-8000-000000000001', build_id, 'minimum', row_key,
                     convert_to('{}', 'UTF8'), false, journal_id, sequence, assertion_id, 'member'
              FROM collection_provenance_index_assertions
            """,
            """
            INSERT INTO collection_provenance_query_nodes (
                query_id, build_id, lane, node_key, payload, done,
                rank_journal, rank_sequence, rank_assertion, rank_scope
            ) SELECT '00000000-0000-4000-8000-000000000001', build_id, 'lex:qualification',
                     row_key, convert_to('{}', 'UTF8'), true, '', 0, '', ''
              FROM collection_provenance_index_assertions
              WHERE row_key = repeat(md5('extra-42'), 2)
            """,
            """
            INSERT INTO collection_provenance_query_hits (
                query_id, collection_id, artifact_id, ordinal, payload
            ) SELECT '00000000-0000-4000-8000-000000000002', collection_id, artifact_id,
                     row_number() OVER (ORDER BY collection_id, artifact_id) - 1,
                     convert_to('{}', 'UTF8') FROM collection_artifacts
            """,
            "ANALYZE",
        ):
            connection.execute(text(statement))


def native_discovery_plan_cases(engine: Engine) -> Iterator[PlanCase]:
    member = hashlib.md5(b"extra-42", usedforsecurity=False).hexdigest() * 2
    digest = hashlib.md5(b"42", usedforsecurity=False).hexdigest() * 2
    requests = {
        "collections": {"collections": ["1"]},
        "tags_all": {"tags_all": ["tag-000001"]},
        "tags_any": {"tags_any": ["tag-000001"]},
        "tags_none": {"tags_none": ["tag-000001"]},
        "description_contains": {"description_contains": "description 000001"},
        "artifact_id": {"artifact_id": member},
        "payload_sha256": {"payload_sha256": digest},
    }
    for name, changes in requests.items():
        request = ArtifactDiscoveryRequest.model_validate(changes)
        with Session(engine) as session:
            statement = (
                _discovery_candidate_statement(
                    _selected_collections(session, request, None), request=request, principal=None
                )
                .order_by("collection_id", "artifact_id")
                .limit(100)
            )
        yield PlanCase("discovery.body." + name, statement, expected_nodes=frozenset({"Limit"}))
    for name, changes in {
        "contains": {},
        "equals": {"operator": "equals"},
        "ascii_fold": {"text_mode": "ascii-fold"},
        "pointer": {"pointer": "/properties/data/name"},
        "profile": {},
    }.items():
        clause = {
            "scopes": ["member"],
            "kind": "reported_description",
            "values": [{"value": member, **changes}],
        }
        if name == "profile":
            clause["profile"] = {
                "contract_id": "qualification:opaque",
                "contract_sha256": "c" * 64,
                "schema_id": "qualification:section",
            }
        request = ArtifactDiscoveryRequest.model_validate(
            {"collections": ["1"], "provenance_all": [clause]}
        )
        # The current evaluator first selects original lexical candidates;
        # scope and prefix retirement are subsequent direct-factor operations.
        normalized = request.provenance_all[0].model_copy(
            update={"scopes": ("member",), "assertion_state": "any"}
        )
        statement = (
            select(Assertion)
            .where(Assertion.build_id == _BUILD, _clause_predicate(Assertion, normalized))
            .order_by(Assertion.row_key)
            .limit(100)
        )
        yield PlanCase(
            "discovery.body.provenance_all." + name,
            statement,
            expected_indexes=frozenset(
                {
                    "collection_provenance_index_assertions_pkey",
                    "ix_provenance_index_assertion_kind",
                }
            ),
        )
    candidate = aliased(Work)
    yield PlanCase(
        "discovery.body.provenance_all.retracted",
        select(Assertion.row_key)
        .join(
            candidate,
            and_(candidate.build_id == Assertion.build_id, candidate.node_key == Assertion.row_key),
        )
        .where(
            candidate.query_id == _BUILD_QUERY,
            candidate.build_id == _BUILD,
            candidate.lane == "lex:qualification",
            Assertion.journal_id == _JOURNAL,
            Assertion.sequence <= 1,
            Assertion.retired_sequence <= 1,
        )
        .order_by(Assertion.sequence, Assertion.assertion_id)
        .limit(1),
        expected_indexes=frozenset({"collection_provenance_index_assertions_pkey"}),
    )
    for name, statement, indexes in (
        (
            "record_owner",
            select(Fact)
            .where(Fact.build_id == _BUILD, Fact.kind == "record", Fact.owner_key == "f" * 64)
            .order_by(Fact.fact_key),
            {"ix_provenance_index_fact_owner", "collection_provenance_index_facts_pkey"},
        ),
        (
            "direct_reverse_edge",
            select(Link.source).where(Link.build_id == _BUILD, Link.target == "d" * 64),
            {"ix_provenance_index_link_reverse"},
        ),
        (
            "history_member",
            select(Member.artifact_id).where(
                Member.build_id == _BUILD, Member.history_node == member
            ),
            {"ix_provenance_index_member_history"},
        ),
        (
            "pending_minimum",
            select(Work)
            .where(
                Work.query_id == _BUILD_QUERY,
                Work.build_id == _BUILD,
                Work.lane == "minimum",
                Work.done.is_(False),
            )
            .order_by(
                Work.rank_journal,
                Work.rank_sequence,
                Work.rank_assertion,
                Work.rank_scope,
                Work.node_key,
            ),
            {"ix_provenance_query_pending"},
        ),
    ):
        yield PlanCase(
            "discovery.factor." + name,
            statement.limit(100),
            expected_indexes=frozenset(indexes),
        )
    yield PlanCase(
        "discovery.spool.continuation_anchor",
        select(Hit)
        .where(Hit.query_id == _PAGE_QUERY, Hit.collection_id == 1, Hit.artifact_id == member)
        .limit(1),
        expected_indexes=frozenset({"collection_provenance_query_hits_pkey"}),
    )
    yield PlanCase(
        "discovery.spool.deep_page",
        _completed_hit_page_statement(query_id=_PAGE_QUERY, first_ordinal=12000, page_size=99),
        expected_indexes=frozenset({"ix_provenance_query_hit_ordinal"}),
    )
