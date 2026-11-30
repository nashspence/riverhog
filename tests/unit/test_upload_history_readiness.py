from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_core.services.upload_history_readiness import UploadHistoryReadiness, install
from riverhog_provenance import (
    PreparedHistorySource,
    assertion,
    create_journal,
    new_id,
    validate_journal,
)


def _journal(parent=None):
    who = new_id()
    content = create_journal(
        {"agents": [assertion("agent", who, id=who, kind="software")]},
        recorded_by_agent_id=who,
        **({} if parent is None else {"forked_from": parent.to_mapping()}),
    )
    with validate_journal(content) as summary:
        return content, HistoryJournalAnchor.from_mapping(summary.anchor)


@pytest.mark.parametrize(("depth", "siblings"), [(2, 2), (4, 2), (2, 4)])
def test_open_shared_history_propagates_only_direct_ready_edges(depth, siblings, record_property):
    content, parent = _journal()
    sources = {parent.journal_id: content}
    for _ in range(depth):
        content, parent = _journal(parent)
        sources[parent.journal_id] = content
    leaves = []
    for _ in range(siblings):
        content, anchor = _journal(parent)
        sources[anchor.journal_id] = content
        leaves.append(anchor)
    reads = []

    def read(journal_id):
        reads.append(journal_id)
        return (sources[journal_id],)

    with (
        closing(sqlite3.connect(":memory:")) as db,
        closing(
            PreparedHistorySource(
                read_structure=lambda _: (),
                read_journal=read,
                require_current=lambda: None,
                member_role="member",
            )
        ) as provider,
    ):
        install(db)
        ready = UploadHistoryReadiness(db)
        program = provider.corpus.history_facts()
        roots = []
        deltas = []
        for anchor in leaves:
            before = ready.metrics.get("history_facts", 0)
            root = program.admit_snapshot(anchor, provider)
            roots.append(root)
            ready.sync(program)
            deltas.append(ready.metrics["history_facts"] - before)
            assert not ready.ready(root)
            if len(roots) > 1:
                assert ready.ready(roots[0]), "a new sibling cannot revoke prior direct readiness"
            while pending := ready.pending():
                node, kind, payload = pending
                assert kind == "prefix"
                selected = HistoryJournalAnchor.from_mapping(payload["anchor"])
                raw = sources[selected.journal_id]
                ready.journal_coverage(selected.journal_id)
                ready.select_range(selected.journal_id, 0, raw)
                ready.acknowledge_range(selected.journal_id, len(raw))
                ready.verify_prefix(selected, lambda *_: pytest.fail("full range was re-read"))
                ready.acknowledge(node)
            assert ready.ready(root)
        before = dict(ready.metrics)
        assert program.admit_snapshot(leaves[0], provider) == roots[0]
        ready.sync(program)
        assert ready.metrics == before
        journals = depth + siblings + 1
        assert len(reads) == len(set(reads)) == journals
        assert ready.metrics["history_direct_edges"] == 2 * journals - 1
        assert ready.metrics["history_component_edges"] == 2 * journals - 1
        assert ready.metrics["history_components"] == 2 * journals
        assert ready.metrics["history_ready_components"] == 2 * journals
        assert ready.metrics["history_ready_edges"] <= 2 * journals - 1
        assert ready.metrics["history_physical_acknowledgements"] == journals
        assert ready.metrics["history_prefix_hashed_octets"] == sum(map(len, sources.values()))
        assert deltas[1:] == [9] * (siblings - 1)
        record_property(
            "growth_observations",
            {"depth": depth, "siblings": siblings, "deltas": deltas, **ready.metrics},
        )


def _anchor(content, journal_id, *, digest=None):
    return HistoryJournalAnchor(
        journal_id=journal_id,
        through_entry_id=new_id(),
        through_sequence=0,
        through_json_sha256="1" * 64,
        prefix_bytes=len(content),
        prefix_sha256=hashlib.sha256(content).hexdigest() if digest is None else digest,
    )


def test_physical_prefix_requires_original_ack_and_exact_logical_digest():
    with closing(sqlite3.connect(":memory:")) as db:
        install(db)
        ready = UploadHistoryReadiness(db)
        journal_id = new_id()
        anchor = _anchor(b"abc", journal_id)
        ready.journal_coverage(journal_id)
        ready.select_range(journal_id, 0, b"abc")
        with pytest.raises(RuntimeError, match="acknowledged physical coverage"):
            ready.verify_prefix(anchor, lambda *_: pytest.fail("unacknowledged read"))
        with pytest.raises(RuntimeError, match="pending original"):
            ready.acknowledge_range(journal_id, 2)
        ready.acknowledge_range(journal_id, 3)
        with pytest.raises(ValueError, match="Native identity"):
            ready.verify_prefix(_anchor(b"abc", journal_id, digest="2" * 64), lambda *_: b"")
        ready.verify_prefix(anchor, lambda *_: pytest.fail("received tail was re-read"))
        before = dict(ready.metrics)
        ready.verify_prefix(anchor, lambda *_: pytest.fail("verified prefix was re-read"))
        assert ready.metrics == before


def test_increasing_prefixes_hash_only_new_ranges_and_cold_tail_is_one_segment():
    with closing(sqlite3.connect(":memory:")) as db:
        install(db)
        ready = UploadHistoryReadiness(db)
        journal_id = new_id()
        raw = bytes(range(256)) * 32
        ready.journal_coverage(journal_id)
        for offset in (0, 4096):
            ready.select_range(journal_id, offset, raw[offset : offset + 4096])
            ready.acknowledge_range(journal_id, offset + 4096)
        reads = []

        def read(offset, size):
            reads.append((offset, size))
            return raw[offset : offset + size]

        ready.verify_prefix(_anchor(raw[:4500], journal_id), read)
        assert reads == [(4096, 404)]
        ready.verify_prefix(_anchor(raw[:3000], journal_id), read)
        assert reads == [(4096, 404)]
        ready.verify_prefix(_anchor(raw, journal_id), read)
        assert reads == [(4096, 404)]
        assert ready.metrics["history_prefix_hashed_octets"] == len(raw) + 404
        extension = b"new exact selected suffix"
        ready.select_range(journal_id, len(raw), extension)
        ready.acknowledge_range(journal_id, len(raw) + len(extension))
        ready.verify_prefix(_anchor(raw + extension, journal_id), read)
        assert reads == [(4096, 404)]
        assert ready.metrics["history_prefix_hashed_octets"] == len(raw + extension) + 404
