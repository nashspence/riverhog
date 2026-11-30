from __future__ import annotations

import hashlib
import os
from collections import Counter

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.canonical_history_preparation import prepare_archive_history
from riverhog_growth_contracts import growth_binding, project_bindings, validate_execution_samples
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_provenance import (
    BoundedSourceObserver,
    BytesSource,
    JournalSummary,
    ProvenanceValidationError,
    assertion,
    create_journal,
    journal_store,
    reference,
    validate_journal,
)
from sqlite_admission import SqliteCleanupPending

from scripts.validation_numeric import numeric_policy_from_environment


def source(text_octets=0, *, journal_id=None):
    observed = BoundedSourceObserver().observe(BytesSource(b"native summary"))
    graph = observed.graph_fragment()
    if text_octets:
        graph["extensions"] = [
            assertion(
                "extension",
                observed.observer_agent_id,
                subject=reference(graph["artifacts"][0]["id"], "artifact"),
                property="urn:test:summary-scope",
                value={"type": "text", "value": "x" * text_octets},
            )
        ]
    return create_journal(
        graph, recorded_by_agent_id=observed.observer_agent_id, journal_id=journal_id
    )


def test_native_archive_preparation_retains_exact_facts_and_receives_its_original():
    raw = [source() for _ in range(3)]
    documents, anchors = {}, []
    for content in raw:
        with validate_journal(content) as summary:
            documents[summary.journal_id] = content
            anchors.append(HistoryJournalAnchor.from_mapping(summary.anchor))
    reads = Counter()
    current = [True]

    class Reader:
        def iter_journal_range(self, identity):
            reads[identity] += 1
            yield documents[identity]

    def require_current():
        if not current[0]:
            raise RuntimeError("archive source is no longer current")

    retained = []
    provider = prepare_archive_history(
        Reader(), require_current=require_current, on_storage_open=retained.append
    )
    directory = provider._directory
    try:
        assert retained == [provider]
        program = provider.corpus.history_facts()
        selected = provider.snapshot(anchors[0])
        first = program.admit_snapshot(anchors[0], provider)
        expected = {"anchor": anchors[0].to_mapping()}
        for anchor in anchors[1:]:
            program.admit_snapshot(anchor, provider)
        with pytest.raises(ProvenanceValidationError, match="source revision"):
            selected.require_current()
        selected.close()
        assert (
            next(
                fact.payload
                for fact in program.fact_page(limit=128)
                if fact.kind == "prefix" and fact.key == first
            )
            == expected
        )
        with provider.snapshot(anchors[0]) as fresh:
            fresh.require_current()
        assert b"".join(provider.journal_prefix(anchors[0])) == raw[0]
        assert reads == Counter({anchor.journal_id: 1 for anchor in anchors})
        assert directory.exists()
        current[0] = False
        with pytest.raises(RuntimeError, match="no longer current"):
            provider.snapshot(anchors[0])
    finally:
        provider.close()
    assert provider.cleanup_complete and not directory.exists()


@pytest.mark.growth_witness(
    "riverhog-frozen-summary-borrow-work/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance.journal.JournalSummary.borrow",
)
def test_native_summary_borrow_records_actual_work(monkeypatch, record_property):
    binding = growth_binding(JournalSummary.borrow)
    projection = project_bindings(
        (binding,), numeric_policy=numeric_policy_from_environment(os.environ)
    )
    declaration = projection["declarations"][binding.declaration.id]
    samples = []
    connect = journal_store.sqlite3.connect
    for extra in (0, 4096, 65536):
        raw = source(extra)
        with validate_journal(raw) as summary:
            connection = summary._store.db
            statements = []
            opened = []

            def observed_connect(*args, observations=opened, **kwargs):
                observations.append(True)
                return connect(*args, **kwargs)

            connection.set_trace_callback(statements.append)
            try:
                with monkeypatch.context() as patch:
                    patch.setattr(journal_store.sqlite3, "connect", observed_connect)
                    borrowed = summary.borrow()
                counts = {
                    "returned_handles": int(borrowed is not summary),
                    "sql_statements": len(statements),
                    "opened_databases": len(opened),
                }
            finally:
                connection.set_trace_callback(None)
            with borrowed:
                assert borrowed._store is not summary._store
                assert borrowed._store._storage is summary._store._storage
                assert borrowed.anchor == summary.anchor
                assert borrowed.journal_sha256 == hashlib.sha256(raw).hexdigest()
                sample = {
                    "declaration": binding.declaration.id,
                    "declaration_sha256": hashlib.sha256(
                        canonical_json_bytes(declaration)
                    ).hexdigest(),
                    "dimensions": {"snapshot_octets": len(raw)},
                    "metrics": counts,
                    "delegates": {},
                }
                validate_execution_samples(
                    projection,
                    binding.declaration.id,
                    [sample],
                    numeric_policy=numeric_policy_from_environment(os.environ),
                )
                samples.append(sample)
    record_property("growth_samples", samples)


def test_native_staged_preparation_reborrows_current_sources_and_receives_original_handles(
    tmp_path,
):
    from riverhog_core.catalog_db import session_scope
    from riverhog_core.catalog_models import CollectionUploadRecord
    from riverhog_core.services.collection_uploads import admission_provenance_catalog

    from tests.unit.test_collection_upload_preparation import _case
    from tests.unit.test_collection_uploads import _upload_provenance_journal

    content = [source() for _ in range(3)]
    anchors = []
    for raw in content:
        with validate_journal(raw) as summary:
            anchors.append(HistoryJournalAnchor.from_mapping(summary.anchor))
    with _case(tmp_path, "segment") as case:
        for anchor, raw in zip(anchors, content, strict=True):
            _upload_provenance_journal(
                case.service,
                case.collection_id,
                anchor.journal_id,
                raw,
                hashlib.sha256(raw).hexdigest(),
            )
        owner = case.service._primary_facts
        old_views = []

        def selected(anchor, *, retain_view=False):
            def use(program, provider, _readiness):
                view = provider.snapshot(anchor)
                if retain_view and not old_views:
                    old_views.append(view)
                else:
                    view.close()
                node = program.admit_snapshot(anchor, provider)
                fact = next(
                    fact
                    for fact in program.fact_page(limit=128)
                    if fact.kind == "prefix" and fact.key == node
                )
                return node, dict(fact.payload), provider.workspace_id

            for _ in range(16):
                # Every preparation atom acquires a new catalog transaction;
                # accepted detached facts are the only shared source state.
                with session_scope(case.factory) as session:
                    result = owner.history(
                        session,
                        session.get(CollectionUploadRecord, case.collection_id),
                        result_resources=None,
                        catalog=admission_provenance_catalog(),
                        read_structure=lambda _path: pytest.fail("snapshot has no structure input"),
                        member_role=COLLECTION_MEMBER_ROLE,
                        use=use,
                    )
                if result is not None:
                    return result
            pytest.fail("fixed source fixture did not finish bounded preparation turns")

        first = selected(anchors[0], retain_view=True)
        for anchor in anchors[1:]:
            assert selected(anchor)[2] == first[2]
        with pytest.raises(ProvenanceValidationError, match="source revision"):
            old_views[0].require_current()
        openings = owner.metrics["native_openings"]
        admissions = owner.metrics["source_admissions"]
        assert openings == 3 and owner.metrics["source_frame_reads"] == 3
        assert selected(anchors[0]) == first
        assert owner.metrics["native_openings"] == openings
        assert owner.metrics["source_admissions"] > admissions
        original = owner._owners[case.collection_id]
        assert not original.input_results.pending
        with session_scope(case.factory) as session:
            assert owner.retire(session, case.collection_id)
        assert not owner.pending and original.workspace.received
        assert not original.input_results.pending
        assert original.memo.cleanup_complete
        with pytest.raises(SqliteCleanupPending, match="closing"):
            original.memo.execute("SELECT 1")
        with pytest.raises(RuntimeError, match="corpus is closed"):
            old_views[0].require_current()
        old_views[0].close()
