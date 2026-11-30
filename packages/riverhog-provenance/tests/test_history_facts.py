from __future__ import annotations

from contextlib import closing

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_provenance import (
    CanonicalCorpusValidator,
    CorpusSnapshotView,
    PreparedHistorySource,
    ProvenanceValidationError,
    append_checkpoint,
    assertion,
    create_journal,
    external_reference,
    new_id,
    reference,
    validate_journal,
)


def _child(parent, catalog):
    who = new_id()
    raw = create_journal(
        {"agents": [assertion("agent", who, id=who, kind="software")]},
        recorded_by_agent_id=who,
        forked_from=parent.to_mapping(),
        catalog=catalog,
    )
    with validate_journal(raw, catalog=catalog) as summary:
        return raw, HistoryJournalAnchor.from_mapping(summary.anchor)


@pytest.mark.parametrize(("depth", "siblings"), ((8, 8), (8, 24), (24, 8)))
def test_shared_private_depth_and_siblings_expand_only_direct_inputs(
    journal, catalog, depth, siblings
):
    with validate_journal(journal, catalog=catalog) as summary:
        ancestor = HistoryJournalAnchor.from_mapping(summary.anchor)
    sources = {ancestor.journal_id: journal}
    for _ in range(depth):
        raw, ancestor = _child(ancestor, catalog)
        sources[ancestor.journal_id] = raw
    leaves = []
    for _ in range(siblings):
        raw, anchor = _child(ancestor, catalog)
        sources[anchor.journal_id] = raw
        leaves.append(anchor)
    reads = []

    def read(identity):
        reads.append(identity)
        yield sources[identity]

    with closing(
        PreparedHistorySource(
            read_structure=lambda _: iter(()),
            read_journal=read,
            require_current=lambda: None,
            member_role="member",
        )
    ) as source:
        program = source.corpus.history_facts()
        first = program.admit_snapshot(leaves[0], source)
        first_facts = source.corpus._db.execute("SELECT count(*) FROM history_facts").fetchone()[0]
        for anchor in leaves[1:]:
            program.admit_snapshot(anchor, source)
        assert len(reads) == len(set(reads)) == depth + siblings + 1
        assert (
            source.corpus._db.execute("SELECT count(*) FROM history_edges").fetchone()[0]
            == 2 * (depth + siblings) + 1
        )
        assert source.corpus._db.execute("SELECT count(*) FROM history_nodes").fetchone()[
            0
        ] == 2 * (depth + siblings + 1)
        before = source.corpus._db.execute("SELECT count(*) FROM history_facts").fetchone()[0]
        assert program.admit_snapshot(leaves[0], source) == first
        assert (
            source.corpus._db.execute("SELECT count(*) FROM history_facts").fetchone()[0] == before
        )
        assert before - first_facts == 9 * (siblings - 1)
        assert len(program.semantic_root_page()) == siblings
        assert source.corpus._source_cursors == {}


def test_prefix_growth_uses_entry_chain_and_completed_latest_coverage(journal, who, catalog):
    raw = journal
    anchors = []
    for _ in range(4):
        raw = append_checkpoint(
            raw, purpose="urn:test:prefix", recorded_by_agent_id=who, catalog=catalog
        )
        with validate_journal(raw, catalog=catalog) as summary:
            anchors.append(HistoryJournalAnchor.from_mapping(summary.anchor))
    with closing(
        PreparedHistorySource(
            read_structure=lambda _: iter(()),
            read_journal=lambda _: (raw,),
            require_current=lambda: None,
            member_role="member",
        )
    ) as source:
        program = source.corpus.history_facts()
        for anchor in anchors:
            program.admit_snapshot(anchor, source)
        assert source.corpus._db.execute(
            "SELECT count(*) FROM history_nodes WHERE kind='entry'"
        ).fetchone() == (5,)
        assert source.corpus._db.execute(
            "SELECT count(*) FROM history_edges WHERE role='previous'"
        ).fetchone() == (4,)
        assert program.required_journal_page() == (anchors[-1],)
        program.export_source_facts(source)
        facts, after = [], 0
        while page := program.completed_fact_page(after=after, limit=2):
            facts.extend(page)
            after = page[-1].ordinal
        journals = [fact for fact in facts if fact.kind == "journal"]
        assert len(journals) == 1
        assert journals[0].payload["anchor"] == anchors[-1].to_mapping()
        assert journals[0].payload["entry_count"] == 5
        assert len({(fact.kind, fact.key) for fact in facts}) == len(facts)


def test_admitted_selection_rechecks_fresh_provider_and_original_owner(journal, catalog):
    with validate_journal(journal, catalog=catalog) as summary:
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
    current = True

    def require_current():
        if not current:
            raise PermissionError("source access changed")

    source = PreparedHistorySource(
        read_structure=lambda _: iter(()),
        read_journal=lambda _: (journal,),
        require_current=require_current,
        member_role="member",
    )
    program = source.corpus.history_facts()
    program.admit_snapshot(anchor, source)
    current = False
    with pytest.raises(PermissionError, match="access changed"):
        program.admit_snapshot(anchor, source)
    source.close()
    with pytest.raises(RuntimeError, match="closed"):
        program.fact_page()


def test_direct_component_cycles_preserve_documentary_and_reject_imports():
    with CanonicalCorpusValidator() as corpus:
        program = corpus.history_facts()
        first = program._node("entry", {"test": "one"})
        second = program._node("prefix", {"test": "two"})
        program._edge(first, second, "documentary")
        program._edge(second, first, "prefix-entry")
        program._components()
        components = corpus._db.execute("SELECT DISTINCT component FROM history_nodes").fetchall()
        assert len(components) == 1
    with CanonicalCorpusValidator() as corpus:
        program = corpus.history_facts()
        first = program._node("history", {"test": "one"})
        second = program._node("import", {"test": "two"})
        program._edge(first, second, "history-import")
        program._edge(second, first, "import-history")
        with pytest.raises(ProvenanceValidationError, match="cyclic member-history"):
            program._components()


def test_yielded_foreign_admission_resumes_direct_prefix_cursor(catalog, monkeypatch):
    sources, endpoints = {}, []
    for _ in range(3):
        who = new_id()
        raw = create_journal(
            {"agents": [assertion("agent", who, id=who, kind="software")]},
            recorded_by_agent_id=who,
            catalog=catalog,
        )
        with validate_journal(raw, catalog=catalog) as summary:
            sources[summary.journal_id] = raw
            endpoints.append(external_reference(summary, who))
    recorder = new_id()
    graph = {
        "agents": [assertion("agent", recorder, id=recorder, kind="software")],
        "extensions": [
            assertion(
                "extension",
                recorder,
                subject=reference(recorder, "agent"),
                property="urn:test:yielded-documentary-input",
                value={"type": "text", "value": "accepted original evidence"},
                evidence_items=[
                    {
                        "basis": "imported_record",
                        "asserted_by_agent_id": recorder,
                        "source": endpoint,
                    }
                ],
            )
            for endpoint in endpoints
        ],
    }
    raw = create_journal(graph, recorded_by_agent_id=recorder, catalog=catalog)
    for _ in range(5):
        raw = append_checkpoint(
            raw, purpose="urn:test:yielded-prefix", recorded_by_agent_id=recorder, catalog=catalog
        )
    with validate_journal(raw, catalog=catalog) as summary:
        selected = HistoryJournalAnchor.from_mapping(summary.anchor)
    sources[selected.journal_id] = raw
    entry_rows = []
    entries = CorpusSnapshotView.entries

    def observed_entries(self, **kwargs):
        page = entries(self, **kwargs)
        if self.anchor.journal_id == selected.journal_id:
            entry_rows.extend(row.entry["sequence"] for row in page)
        return page

    class Pending(Exception):
        pass

    with closing(
        PreparedHistorySource(
            read_structure=lambda _: (),
            read_journal=lambda identity: (sources[identity],),
            require_current=lambda: None,
            member_role="member",
        )
    ) as provider:
        seen, calls = set(), []
        resolve = provider.reference_anchor

        def yielding_reference(value):
            calls.append(value["journal_id"])
            anchor = resolve(value)
            if value["journal_id"] not in seen:
                seen.add(value["journal_id"])
                raise Pending()
            return anchor

        monkeypatch.setattr(provider, "reference_anchor", yielding_reference)
        monkeypatch.setattr(CorpusSnapshotView, "entries", observed_entries)
        program = provider.corpus.history_facts()
        for _ in range(len(endpoints)):
            with pytest.raises(Pending):
                program.admit_snapshot(selected, provider)
            # The original application owner commits an admitted source atom
            # before returning a pending turn, retaining the same Native corpus.
            provider.corpus._db.commit()
        program.admit_snapshot(selected, provider)
        assert entry_rows == [str(sequence) for sequence in range(6)]
        assert len(calls) == 2 * len(endpoints)
        assert all(calls.count(endpoint["journal_id"]) == 2 for endpoint in endpoints)
        assert provider.corpus._db.execute(
            "SELECT count(*) FROM history_prefix_work"
        ).fetchone() == (0,)
