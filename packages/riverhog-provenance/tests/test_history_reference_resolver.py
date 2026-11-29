from __future__ import annotations

from dataclasses import replace

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryStore
from riverhog_provenance import (
    MemberHistoryClosure,
    ProvenanceValidationError,
    external_reference,
    new_id,
    validate_journal,
)


def test_reference_resolver_is_called_for_every_address_and_keeps_snapshot_reads(journal, catalog):
    with validate_journal(journal, catalog=catalog) as current:
        selected = external_reference(current, current.states[0]["id"])
        anchor = HistoryJournalAnchor.from_mapping(current.anchor)
    calls, reads, received = [], [], []

    def resolve(reference):
        calls.append(reference)
        return anchor

    def read(identity, end):
        reads.append((identity, end))
        try:
            yield journal
        finally:
            received.append((identity, end))

    with MemberHistoryClosure(
        MemberHistoryStore(lambda _path: ()),
        read,
        member_role="member",
        catalog=catalog,
        reference_anchor=resolve,
    ) as closure:
        for _ in range(2):
            assert closure._reference_anchor(selected) == anchor
            with closure.summary_at(anchor) as summary:
                assert summary.anchor == anchor.to_mapping()
        assert calls == [selected, selected]
        assert reads == received == [(anchor.journal_id, len(journal))] * 2


@pytest.mark.parametrize("coordinate", ("journal", "entry", "sequence", "hash", "type"))
def test_reference_resolver_cannot_substitute_the_original_address(journal, catalog, coordinate):
    with validate_journal(journal, catalog=catalog) as current:
        selected = external_reference(current, current.states[0]["id"])
        anchor = HistoryJournalAnchor.from_mapping(current.anchor)
    supplied = {
        "journal": replace(anchor, journal_id=new_id()),
        "entry": replace(anchor, through_entry_id=new_id()),
        "sequence": replace(anchor, through_sequence=anchor.through_sequence + 1),
        "hash": replace(anchor, through_json_sha256="0" * 64),
        "type": anchor.to_mapping(),
    }[coordinate]
    with MemberHistoryClosure(
        MemberHistoryStore(lambda _path: ()),
        lambda *_args: pytest.fail("unexpected provider read"),
        member_role="member",
        catalog=catalog,
        reference_anchor=lambda _selected: supplied,
    ) as closure:
        with pytest.raises(TypeError if coordinate == "type" else ProvenanceValidationError):
            closure._reference_anchor(selected)


def test_reference_resolver_failures_and_closed_owner_propagate(journal, catalog):
    with validate_journal(journal, catalog=catalog) as current:
        selected = external_reference(current, current.states[0]["id"])
        anchor = HistoryJournalAnchor.from_mapping(current.anchor)
    changed = True

    def resolve(_selected):
        if changed:
            raise PermissionError("current source revoked")
        closure.close()
        return anchor

    with MemberHistoryClosure(
        MemberHistoryStore(lambda _path: ()),
        lambda *_args: (),
        member_role="member",
        catalog=catalog,
        reference_anchor=resolve,
    ) as closure:
        with pytest.raises(PermissionError, match="revoked"):
            closure._reference_anchor(selected)
        changed = False
        with pytest.raises(RuntimeError, match="closed"):
            closure._reference_anchor(selected)


def test_reference_resolver_mutation_cannot_redefine_the_original_address(journal, catalog):
    with validate_journal(journal, catalog=catalog) as current:
        selected = external_reference(current, current.states[0]["id"])
        anchor = HistoryJournalAnchor.from_mapping(current.anchor)

    def changed(reference):
        reference["entry"]["entry_id"] = new_id()
        return replace(anchor, through_entry_id=reference["entry"]["entry_id"])

    with MemberHistoryClosure(
        MemberHistoryStore(lambda _path: ()),
        lambda *_args: (),
        member_role="member",
        catalog=catalog,
        reference_anchor=changed,
    ) as closure:
        with pytest.raises(ProvenanceValidationError, match="original address"):
            closure._reference_anchor(selected)
