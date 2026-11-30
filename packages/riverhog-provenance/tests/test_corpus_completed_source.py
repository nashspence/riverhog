from __future__ import annotations

import sqlite3
from dataclasses import replace

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_growth_contracts import growth_binding
from riverhog_provenance import (
    CanonicalCorpusValidator,
    CorpusSnapshotView,
    JournalValidationCapacity,
    ProvenanceValidationError,
    append_assertions,
    append_checkpoint,
    append_correction,
    assertion,
    assertion_reference,
    create_journal,
    external_reference,
    new_id,
    parse_journal,
    reference,
    validate_journal,
)
from riverhog_provenance_contracts import canonical_document
from test_corpus_historical_source import correction_history
from test_corpus_source_growth import SourceObserver, source_reads
from test_source_anchor_growth import record


def test_completed_snapshot_matches_every_independent_prefix_output(journal, who, catalog):
    raw, _ = correction_history(journal, who, catalog)
    frames = parse_journal(raw)
    with validate_journal(raw, catalog=catalog) as summary, CanonicalCorpusValidator() as corpus:
        corpus.advance_source(summary, frame_budget=len(frames))
        with corpus.completed_source(HistoryJournalAnchor.from_mapping(summary.anchor)) as source:
            for sequence in range(len(frames)):
                prefix = b"".join(frame.encoded for frame in frames[: sequence + 1])
                with validate_journal(prefix, catalog=catalog) as oracle:
                    snapshot = source.snapshot(HistoryJournalAnchor.from_mapping(oracle.anchor))
                    expected = {
                        row["assertion_id"]: row
                        for frame in oracle.frames
                        for rows in frame.document["body"].get("assertions", {}).values()
                        for row in rows
                    }
                    actual = list(snapshot.assertions(row_budget=2))
                    assert snapshot.entry_count == sequence + 1
                    assert snapshot.assertion_count == len(expected)
                    assert {fact.row["assertion_id"] for fact in actual} == expected.keys()
                    for fact in actual:
                        identity = fact.row["assertion_id"]
                        assert fact.row == expected[identity]
                        assert fact.canonical_json == canonical_document(expected[identity])
                        assert fact.entry == oracle.assertion_entries[identity]
                        assert fact.effective == (identity not in oracle.retracted_assertion_ids)
                    entries = [
                        fact
                        for start in range(0, snapshot.entry_count, 2)
                        for fact in snapshot.entries(start=start, limit=2)
                    ]
                    assert [fact.entry for fact in entries] == [
                        frame.reference for frame in oracle.frames
                    ]
                    assert [fact.entry_kind for fact in entries] == [
                        frame.document["entry_kind"] for frame in oracle.frames
                    ]
                    assert [fact.recorded_at for fact in entries] == [
                        frame.document["recorded_at"] for frame in oracle.frames
                    ]
                    actual[0].row["detached"] = True
                    assert "detached" not in next(snapshot.assertions()).row
                    assert corpus._source_cursors == {}
            # Documentary views do not silently widen the semantic root set.
            assert corpus._db.execute("SELECT count(*) FROM selected_prefixes").fetchone() == (0,)
            corpus.select_source(HistoryJournalAnchor.from_mapping(summary.anchor))
            corpus.validate()


@pytest.mark.growth_witness(
    "native-completed-source-documentary-pages/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance.corpus_source.CorpusSnapshotView.documentary_page",
)
def test_original_documentary_incidence_keeps_retired_refs_fork_and_suffix_positions(
    journal, catalog, monkeypatch, record_property
):
    samples = []
    with validate_journal(journal, catalog=catalog) as foreign:
        endpoints = [
            external_reference(foreign, foreign.graph[category][0]["id"])
            for category in ("states", "artifacts")
        ]
        recorder = new_id()

        def claim(endpoint):
            return assertion(
                "extension",
                recorder,
                subject=reference(recorder, "agent"),
                property="urn:test:documentary-source",
                value={"type": "text", "value": "original evidence"},
                evidence_items=[
                    {
                        "basis": "imported_record",
                        "asserted_by_agent_id": recorder,
                        "source": endpoint,
                    }
                ],
            )

        first, later = (claim(endpoint) for endpoint in endpoints)
        raw = create_journal(
            {
                "agents": [assertion("agent", recorder, id=recorder, kind="software")],
                "extensions": [first],
            },
            recorded_by_agent_id=recorder,
            forked_from=foreign.anchor,
            catalog=catalog,
        )
        with validate_journal(raw, catalog=catalog) as original:
            target = assertion_reference(original, first["assertion_id"])
        raw = append_correction(
            raw,
            [target],
            reason="retire the effective claim",
            recorded_by_agent_id=recorder,
            catalog=catalog,
        )
        raw = append_assertions(
            raw, {"extensions": [later]}, recorded_by_agent_id=recorder, catalog=catalog
        )
        with (
            validate_journal(raw, catalog=catalog) as complete,
            CanonicalCorpusValidator() as corpus,
        ):
            corpus.advance_source(foreign)
            corpus.advance_source(complete, frame_budget=3)
            source = corpus.completed_source(HistoryJournalAnchor.from_mapping(complete.anchor))
            early = source.snapshot(HistoryJournalAnchor.from_mapping(complete.anchor_at(1)))
            full = source.snapshot(HistoryJournalAnchor.from_mapping(complete.anchor))
            assert list(early.documentary_incidence()) == [(0, endpoints[0])]
            assert list(early.documentary_incidence(after_sequence=0)) == []
            assert list(full.documentary_incidence(row_budget=1)) == [
                (0, endpoints[0]),
                (2, endpoints[1]),
            ]
            assert list(full.documentary_incidence(after_sequence=0)) == [(2, endpoints[1])]
            assert full.fork_anchor() == HistoryJournalAnchor.from_mapping(foreign.anchor)
            assert early.fork_anchor() == full.fork_anchor()
            retired = next(fact for fact in full.assertions() if fact.row["id"] == first["id"])
            assert not retired.effective and retired.retired_sequence == "1"
            assert list(full.dependency_anchors()) == [
                corpus.reference_anchor(endpoint) for endpoint in endpoints
            ] + [full.fork_anchor()]
            assert corpus._db.execute("SELECT count(*) FROM selected_prefixes").fetchone() == (0,)
            assert corpus._source_cursors == {}
            for after_sequence, row_budget in ((-1, 1), (-1, 3), (0, 1)):
                observer = SourceObserver(corpus._db)
                with monkeypatch.context() as patch, source_reads(monkeypatch) as reads:
                    patch.setattr(corpus, "_db", observer)
                    page = full.documentary_page(
                        after_sequence=after_sequence, row_budget=row_budget, byte_budget=65536
                    )
                metrics = dict(observer.metrics)
                metrics.update(
                    returned_rows=len(page.rows),
                    admitted_output_octets=page.admitted_octets,
                    source_frame_reads=len(reads),
                )
                samples.append(
                    record(
                        growth_binding(CorpusSnapshotView.documentary_page),
                        {"row_budget": row_budget, "byte_budget": 65536},
                        metrics,
                    )
                )
                assert all(cursor.closed for cursor in observer.cursors)
                assert corpus._source_cursors == {}
    record_property("growth_samples", samples)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("journal_id", "urn:uuid:00000000-0000-4000-8000-000000000000"),
        ("through_entry_id", "urn:uuid:00000000-0000-4000-8000-000000000000"),
        ("through_sequence", 9),
        ("through_json_sha256", "0" * 64),
        ("prefix_sha256", "0" * 64),
        ("prefix_bytes", 1),
    ],
)
def test_completed_source_and_snapshot_require_every_exact_coordinate(
    journal, catalog, field, value
):
    with (
        validate_journal(journal, catalog=catalog) as summary,
        CanonicalCorpusValidator() as corpus,
    ):
        corpus.add(summary)
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
        with pytest.raises(ProvenanceValidationError):
            corpus.completed_source(replace(anchor, **{field: value}))
        source = corpus.completed_source(anchor)
        with pytest.raises(ProvenanceValidationError):
            source.snapshot(replace(anchor, **{field: value}))


def test_incomplete_extension_and_original_close_invalidate_completed_views(journal, who, catalog):
    raw = append_checkpoint(
        journal, purpose="urn:test:source-extension", recorded_by_agent_id=who, catalog=catalog
    )
    with validate_journal(raw, catalog=catalog) as complete:
        full_anchor = HistoryJournalAnchor.from_mapping(complete.anchor)
        corpus = CanonicalCorpusValidator()
        try:
            corpus.advance_source(complete, frame_budget=1)
            with pytest.raises(ProvenanceValidationError, match="indexed endpoint"):
                corpus.completed_source(full_anchor)
            previous = corpus.completed_source(
                HistoryJournalAnchor.from_mapping(complete.anchor_at(0))
            )
            old_snapshot = previous.snapshot(previous.source_anchor)
            corpus.advance_source(complete, frame_budget=1)
            with pytest.raises(ProvenanceValidationError, match="source revision"):
                old_snapshot.entries()
            current = corpus.completed_source(full_anchor)
            snapshot = current.snapshot(full_anchor)
            current.close()
            with pytest.raises(RuntimeError, match="closed"):
                snapshot.entries()
            source = corpus.completed_source(full_anchor)
            corpus.close()
            with pytest.raises(RuntimeError, match="closed"):
                source.snapshot(full_anchor)
        finally:
            corpus.close()


def test_source_fact_byte_admission_precedes_payload_and_receives_cursors(
    journal, catalog, monkeypatch
):
    with (
        validate_journal(journal, catalog=catalog) as summary,
        CanonicalCorpusValidator() as corpus,
    ):
        corpus.add(summary)
        snapshot = corpus.completed_source(
            HistoryJournalAnchor.from_mapping(summary.anchor)
        ).snapshot(HistoryJournalAnchor.from_mapping(summary.anchor))
        read, queries = corpus._source_read, []

        def observe(query, parameters):
            queries.append(query)
            return read(query, parameters)

        with monkeypatch.context() as patch:
            patch.setattr(corpus, "_source_read", observe)
            with pytest.raises(JournalValidationCapacity, match="byte budget"):
                snapshot.assertion_page(byte_budget=1)
        assert not any("substr(" in query for query in queries)
        assert corpus._source_cursors == {}
        page = snapshot.assertion_page(row_budget=1)
        assert len(page.rows) == 1 and not page.complete
        exact = snapshot.assertion_page(row_budget=1, byte_budget=page.admitted_octets)
        assert exact == page


def test_failed_fact_cursor_close_stays_with_original_corpus(journal, catalog, monkeypatch):
    with validate_journal(journal, catalog=catalog) as summary:
        corpus = CanonicalCorpusValidator()
        try:
            corpus.add(summary)
            snapshot = corpus.completed_source(
                HistoryJournalAnchor.from_mapping(summary.anchor)
            ).snapshot(HistoryJournalAnchor.from_mapping(summary.anchor))
            assert not corpus.requires_receiving
            original = corpus._db

            class Cursor:
                def __init__(self, actual):
                    self.actual, self.attempts = actual, 0

                def fetchone(self):
                    return self.actual.fetchone()

                def close(self):
                    self.attempts += 1
                    if self.attempts == 1:
                        raise OSError("uncertain original fact cursor receiving")
                    self.actual.close()

            class Database:
                cursors = []

                def execute(self, query, parameters=()):
                    cursor = Cursor(original.execute(query, parameters))
                    self.cursors.append(cursor)
                    return cursor

            observer = Database()
            with monkeypatch.context() as patch:
                patch.setattr(corpus, "_db", observer)
                with pytest.raises(OSError, match="original fact cursor"):
                    snapshot.assertion_page()
                assert corpus.requires_receiving
                with pytest.raises(RuntimeError, match="cursor receiving"):
                    snapshot.assertion_page()
            assert len(observer.cursors) == 1
            retained = observer.cursors[0]
            assert list(corpus._source_cursors.values()) == [retained]
            corpus.close()
            assert retained.attempts == 2
            assert corpus._source_cursors == {}
            assert corpus.requires_receiving
        finally:
            corpus.close()


def test_receiving_status_excludes_normal_source_and_query_rejection(journal, catalog):
    with (
        validate_journal(journal, catalog=catalog) as summary,
        CanonicalCorpusValidator() as corpus,
    ):
        corpus.add(summary)
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
        assert not corpus.requires_receiving
        with pytest.raises(ProvenanceValidationError):
            corpus.completed_source(replace(anchor, prefix_sha256="0" * 64))
        with pytest.raises(sqlite3.OperationalError, match="no such table"):
            corpus._source_read("SELECT * FROM absent_source", ())
        assert not corpus.requires_receiving
        corpus.completed_source(anchor).require_current()

    assert corpus.requires_receiving


def test_completed_output_checks_source_revision_after_detaching_rows(
    journal, catalog, monkeypatch
):
    with (
        validate_journal(journal, catalog=catalog) as summary,
        CanonicalCorpusValidator() as corpus,
    ):
        corpus.add(summary)
        corpus.validate()
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
        snapshot = corpus.completed_source(anchor).snapshot(anchor)
        read = corpus._source_read

        def changed_after_payload(query, parameters):
            result = read(query, parameters)
            if "substr(p.value" in query:
                corpus._source_revision += 1
            return result

        with monkeypatch.context() as patch:
            patch.setattr(corpus, "_source_read", changed_after_payload)
            with pytest.raises(ProvenanceValidationError, match="source revision"):
                snapshot.assertion_page()
        assert corpus._source_cursors == {}


@pytest.mark.growth_witness(
    "native-completed-source-output-pages/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance.corpus_source.CorpusSnapshotView.assertion_page",
)
def test_nonoutput_width_and_selected_prefixes_do_not_replay_source_frames(
    journal, who, catalog, monkeypatch, record_property
):
    samples, observations = [], []
    first = assertion("agent", who, kind="software", name="retired source witness")
    initial = append_assertions(
        journal, {"agents": [first]}, recorded_by_agent_id=who, catalog=catalog
    )
    with validate_journal(initial, catalog=catalog) as summary:
        target = assertion_reference(summary, first["assertion_id"])
    for width in (0, 4096):
        raw = append_correction(
            initial,
            [target],
            reason="r" + "x" * width,
            recorded_by_agent_id=who,
            catalog=catalog,
        )
        for _ in range(2):
            raw = append_checkpoint(
                raw, purpose="urn:test:output-prefix", recorded_by_agent_id=who, catalog=catalog
            )
        with (
            validate_journal(raw, catalog=catalog) as summary,
            CanonicalCorpusValidator() as corpus,
        ):
            with source_reads(monkeypatch) as input_reads:
                corpus.add(summary)
            assert sum(size for _, size in input_reads) == len(raw)
            source = corpus.completed_source(HistoryJournalAnchor.from_mapping(summary.anchor))
            for selected in ((0, 2), (0, 2, 3, 4)):
                payload_octets = output_rows = entry_rows = 0
                with source_reads(monkeypatch) as replayed:
                    for sequence in selected:
                        snapshot = source.snapshot(
                            HistoryJournalAnchor.from_mapping(summary.anchor_at(sequence))
                        )
                        rows = list(snapshot.assertions(row_budget=2))
                        payload_octets += sum(len(fact.canonical_json) for fact in rows)
                        output_rows += len(rows)
                        entry_rows += len(snapshot.entries())
                assert replayed == []
                observations.append(
                    (width, selected, len(raw), output_rows, payload_octets, entry_rows)
                )
            snapshot = source.snapshot(source.source_anchor)
            observer = SourceObserver(corpus._db)
            with monkeypatch.context() as patch, source_reads(monkeypatch) as reads:
                patch.setattr(corpus, "_db", observer)
                page = snapshot.assertion_page(row_budget=2, byte_budget=65536)
            metrics = dict(observer.metrics)
            metrics.update(
                returned_rows=len(page.rows),
                admitted_output_octets=page.admitted_octets,
                source_frame_reads=len(reads),
            )
            samples.append(
                record(
                    growth_binding(CorpusSnapshotView.assertion_page),
                    {"row_budget": 2, "byte_budget": 65536},
                    metrics,
                )
            )
            assert all(cursor.closed for cursor in observer.cursors)
            assert corpus._source_cursors == {}
    assert observations[2][2] - observations[0][2] >= 4096
    assert observations[0][3:] == observations[2][3:]
    assert observations[1][3:] == observations[3][3:]
    assert observations[1][3] > observations[0][3]
    record_property("growth_samples", samples)
    record_property("source_output_observations", observations)
