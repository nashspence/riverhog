from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_provenance import validate_journal
from riverhog_provenance.history_source import PreparedHistorySource

from tests.support.sqlite_admission import Population


def test_prepared_source_reuses_original_complete_ingest_with_fresh_authority(journal, catalog):
    with validate_journal(journal, catalog=catalog) as summary:
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
    calls, authority = [], []

    def read(journal_id):
        calls.append(journal_id)
        yield journal

    source = PreparedHistorySource(
        read_structure=lambda _: iter(()),
        read_journal=read,
        require_current=lambda: authority.append(True),
        member_role="urn:test:role",
    )
    try:
        first = source.snapshot(anchor)
        assert first.anchor == anchor
        before = len(authority)
        assert source.snapshot(anchor).anchor == anchor
        assert len(authority) > before
        assert b"".join(source.journal_prefix(anchor)) == journal
        assert calls == [anchor.journal_id]
    finally:
        source.close()
    assert source.cleanup_complete


def test_prepared_source_retains_original_stream_until_close_receives():
    class Original:
        def __init__(self):
            self.closes = 0

        def __iter__(self):
            return self

        def __next__(self):
            raise StopIteration

        def close(self):
            self.closes += 1
            if self.closes == 1:
                raise OSError("original close acknowledgement lost")

    original = Original()
    source = PreparedHistorySource(
        read_structure=lambda _: original,
        read_journal=lambda _: iter(()),
        require_current=lambda: None,
        member_role="urn:test:role",
    )
    with pytest.raises(OSError, match="acknowledgement"):
        list(source.read_structure("exact"))
    with pytest.raises(RuntimeError, match="receiving"):
        source.require_current()
    assert source._streams == [original]
    source.close()
    assert original.closes == 2
    assert source.cleanup_complete


def test_prepared_source_serialized_worker_handoff_keeps_original_corpus(journal, catalog):
    with validate_journal(journal, catalog=catalog) as summary:
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
    source = PreparedHistorySource(
        read_structure=lambda _: iter(()),
        read_journal=lambda _: iter((journal,)),
        require_current=lambda: None,
        member_role="urn:test:role",
    )
    try:
        source.snapshot(anchor).require_current()
        with ThreadPoolExecutor(max_workers=1) as worker:
            assert (
                worker.submit(lambda: b"".join(source.journal_prefix(anchor))).result() == journal
            )
    finally:
        source.close()


def test_prepared_source_complete_gate_forwards_order_options_and_receives_originals(
    journal, catalog
):
    with validate_journal(journal, catalog=catalog) as summary:
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
    population = Population()
    source = PreparedHistorySource(
        read_structure=lambda _: iter(()),
        read_journal=lambda _: iter((journal,)),
        require_current=lambda: None,
        member_role="member",
        connection_factory=population,
    )
    try:
        program = source.corpus.history_facts()
        program.admit_snapshot(anchor, source)
        with ThreadPoolExecutor(max_workers=1) as worker:
            worker.submit(program.validate_complete_selections, source).result()
        assert len(population.attempts) == 3
        assert all(options["check_same_thread"] is False for _, options in population.attempts)
        orders = [options for path, options in population.attempts if path.name == "order.sqlite3"]
        assert len(orders) == 2
        assert all(options["isolation_level"] is None for options in orders)
        assert population.active == 1
        assert all(connection.released for connection in population.connections[1:])
    finally:
        source.close()
    assert population.active == 0 and source.cleanup_complete
    assert all(connection.close_calls == 1 for connection in population.connections)
    assert all(not path.parent.exists() for path, _ in population.attempts)


def test_prepared_source_auxiliary_open_failure_retains_namespaces_until_original_receiving(
    journal, catalog, monkeypatch
):
    with validate_journal(journal, catalog=catalog) as summary:
        anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
    actual_connect = sqlite3.connect
    failed_directories = []
    retained = []

    class OriginalConnection(sqlite3.Connection):
        close_calls = 0

        def close(self):
            self.close_calls += 1
            if self.close_calls == 1:
                raise OSError("original corpus close unconfirmed")
            super().close()

    def connect(database, **options):
        if Path(database).name == "order.sqlite3":
            assert options["isolation_level"] is None
            failed_directories.append(Path(database).parent)
            raise sqlite3.OperationalError("original ordering connection refused")
        if Path(database).name == "corpus.sqlite3":
            options["factory"] = OriginalConnection
        return actual_connect(database, **options)

    monkeypatch.setattr(sqlite3, "connect", connect)
    source = PreparedHistorySource(
        read_structure=lambda _: iter(()),
        read_journal=lambda _: iter((journal,)),
        require_current=lambda: None,
        member_role="member",
        on_corpus_storage_open=retained.append,
    )
    corpus = retained[0]
    program = source.corpus.history_facts()
    program.admit_snapshot(anchor, source)
    try:
        with pytest.raises(sqlite3.OperationalError, match="ordering connection refused"):
            program.validate_complete_selections(source)
        assert len(failed_directories) == 1
        assert corpus._directory.exists() and failed_directories[0].exists()
        with pytest.raises(RuntimeError, match="original receiving"):
            source.require_current()
        with pytest.raises(OSError, match="original corpus close unconfirmed"):
            source.close()
        assert source._corpus is corpus and not source.cleanup_complete
        assert corpus._directory.exists() and failed_directories[0].exists()
        source.close()
        assert corpus._db.close_calls == 2 and source.cleanup_complete
        assert not corpus._directory.exists() and not failed_directories[0].exists()
    finally:
        source.close()
