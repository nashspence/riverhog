from __future__ import annotations

import copy
import sqlite3

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryStore
from riverhog_growth_contracts import growth_binding
from riverhog_provenance import (
    CanonicalCorpusValidator,
    MemberHistoryClosure,
    ProvenanceValidationError,
    create_journal,
    external_reference,
    new_id,
    parse_journal,
    validate_journal,
)
from riverhog_provenance_contracts import canonical_document
from test_corpus_historical_source import SelectionObserver, correction_history
from test_corpus_source_growth import source_reads
from test_journal_result import history
from test_source_anchor_growth import record


def test_reference_anchor_matches_original_provider_for_retired_and_replaced_assertions(
    journal, who, catalog
):
    raw, assertions = correction_history(journal, who, catalog)
    selected_ids = {value["assertion_id"] for value in assertions}
    with (
        validate_journal(raw, catalog=catalog) as complete,
        CanonicalCorpusValidator() as corpus,
        MemberHistoryClosure(
            MemberHistoryStore(lambda _path: ()),
            lambda _identity, _end: (raw,),
            member_role="member",
            catalog=catalog,
        ) as oracle,
    ):
        corpus.add(complete)
        for frame in parse_journal(raw):
            for assertion in frame.document["body"].get("assertions", {}).get("agents", ()):
                if assertion["assertion_id"] not in selected_ids:
                    continue
                selected = {
                    "scope": "external",
                    "journal_id": complete.journal_id,
                    "entry": frame.reference,
                    "assertion_id": assertion["assertion_id"],
                    "object_id": assertion["id"],
                    "object_type": assertion["type"],
                }
                expected = HistoryJournalAnchor.from_mapping(
                    complete.anchor_at(int(frame.reference["sequence"]))
                )
                assert corpus.reference_anchor(selected) == oracle._reference_anchor(selected)
                assert corpus.reference_anchor(selected) == expected
        corpus.validate()


@pytest.mark.parametrize(
    "coordinate",
    (
        "journal_id",
        "entry_id",
        "sequence",
        "json_sha256",
        "assertion_id",
        "object_id",
        "object_type",
    ),
)
def test_reference_anchor_requires_every_original_address_coordinate(journal, catalog, coordinate):
    with (
        validate_journal(journal, catalog=catalog) as current,
        CanonicalCorpusValidator() as corpus,
    ):
        corpus.add(current)
        original = external_reference(current, current.states[0]["id"])
        selected = copy.deepcopy(original)
        if coordinate in {"entry_id", "sequence", "json_sha256"}:
            selected["entry"][coordinate] = (
                "1"
                if coordinate == "sequence"
                else "0" * 64
                if coordinate == "json_sha256"
                else new_id()
            )
        else:
            selected[coordinate] = "agent" if coordinate == "object_type" else new_id()
        with pytest.raises(ProvenanceValidationError):
            corpus.reference_anchor(selected)
        assert corpus.reference_anchor(original) == HistoryJournalAnchor.from_mapping(
            current.anchor
        )


def test_reference_anchor_requires_population_and_an_open_owner(journal, catalog):
    raw = history(journal, 3, catalog)
    with validate_journal(raw, catalog=catalog) as current, CanonicalCorpusValidator() as corpus:
        selected = external_reference(current, current.states[0]["id"])
        endpoint = HistoryJournalAnchor.from_mapping(current.anchor)
        with pytest.raises(ProvenanceValidationError, match="unresolved"):
            corpus.reference_anchor(selected)
        assert not corpus.advance_source(current, frame_budget=1).complete
        # Point knowledge alone is not complete source admission or corpus acceptance.
        assert corpus.reference_anchor(selected).through_sequence == 0
        with pytest.raises(ProvenanceValidationError, match="indexed endpoint"):
            corpus.require_source_endpoint(endpoint)
        while not corpus.advance_source(current, frame_budget=1).complete:
            pass
        corpus.require_source_endpoint(endpoint)
    with pytest.raises(RuntimeError, match="closed"):
        corpus.reference_anchor(selected)


def _measure(corpus, selected, expected, monkeypatch):
    actual = corpus._db
    observer = SelectionObserver(actual)
    dimensions = {
        "assertions": actual.execute("SELECT count(*) FROM assertions").fetchone()[0],
        "frames": actual.execute("SELECT count(*) FROM entries").fetchone()[0],
        "reference_octets": len(canonical_document(selected)),
        "anchor_octets": len(canonical_document(expected.to_mapping())),
    }

    def stepped():
        observer.metrics["sqlite_vm_instructions"] += 1
        return 0

    def authorized(action, table, _column, *_rest):
        if action == sqlite3.SQLITE_READ and table not in {"assertions", "entries"}:
            raise AssertionError("documentary point selection read unrelated source or payload")
        return sqlite3.SQLITE_OK

    actual.set_authorizer(authorized)
    actual.set_progress_handler(stepped, 1)
    try:
        with source_reads(monkeypatch) as reads, monkeypatch.context() as patch:
            patch.setattr(corpus, "_db", observer)
            assert corpus.reference_anchor(selected) == expected
        observer.metrics["source_frame_reads"] = len(reads)
    finally:
        actual.set_authorizer(None)
        actual.set_progress_handler(None, 0)
    assert all(cursor.closed for cursor in observer.cursors)
    observer.metrics["returned_metadata_octets"] = observer.metrics["metadata_octets"]
    return record(
        growth_binding(CanonicalCorpusValidator.reference_anchor), dimensions, observer.metrics
    )


@pytest.mark.growth_witness(
    "native-corpus-reference-anchor-work/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance.corpus.CanonicalCorpusValidator.reference_anchor",
)
def test_reference_anchor_work_uses_index_seeks_without_journal_extent_reads(
    graph, who, catalog, monkeypatch, record_property
):
    samples = []
    for sources, frames in ((1, 1), (4, 1), (1, 17), (4, 17)):
        with CanonicalCorpusValidator() as corpus:
            for _ in range(sources):
                raw = history(
                    create_journal(graph, recorded_by_agent_id=who, catalog=catalog),
                    frames,
                    catalog,
                )
                with validate_journal(raw, catalog=catalog) as current:
                    corpus.add(current)
                    selected = external_reference(current, current.states[0]["id"])
                    expected = HistoryJournalAnchor.from_mapping(current.anchor_at(0))
            samples.append(_measure(corpus, selected, expected, monkeypatch))
    record_property("growth_samples", samples)
