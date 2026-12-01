from __future__ import annotations

from dataclasses import replace

import pytest
from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryStore
from riverhog_provenance import (
    JournalSummary,
    MemberHistoryClosure,
    ProvenanceValidationError,
    append_checkpoint,
    validate_journal,
)
from riverhog_provenance import history as owner


def test_current_bytes_are_reread_for_each_owned_supplied_summary(journal, catalog, monkeypatch):
    supplied, reads, storage = [], [], []
    with validate_journal(journal, catalog=catalog) as original:
        anchor = HistoryJournalAnchor.from_mapping(original.anchor)

        def resolve(selected):
            assert selected == anchor
            summary = original.borrow()
            supplied.append(summary)
            return summary

        def read(identity, end):
            assert identity == anchor.journal_id and end == anchor.prefix_bytes
            try:
                yield journal
            finally:
                reads.append(end)

        def forbidden(*_args, **_options):
            pytest.fail("an admitted exact summary repeated Native validation")

        monkeypatch.setattr(owner, "validate_journal_chunks", forbidden)
        with MemberHistoryClosure(
            MemberHistoryStore(lambda _path: ()),
            read,
            member_role="member",
            catalog=catalog,
            validated_summary=resolve,
            on_journal_storage_open=storage.append,
        ) as closure:
            for _ in range(4):
                with closure.summary_at(anchor) as summary:
                    assert summary is supplied[-1]
                    assert summary.anchor == original.anchor
                assert summary._store.cleanup_complete
        assert len(supplied) == len(storage) == len(reads) == 4
        assert all(
            summary._store is handle for summary, handle in zip(supplied, storage, strict=True)
        )
        assert original.anchor == anchor.to_mapping()


@pytest.mark.parametrize("fault", ["bytes", "short", "read-fence", "anchor", "close"])
def test_supplied_summary_keeps_exact_identity_fences_and_failed_close_owner(
    journal, catalog, monkeypatch, fault
):
    supplied = []
    with validate_journal(journal, catalog=catalog) as original:
        anchor = HistoryJournalAnchor.from_mapping(original.anchor)
        if fault == "anchor":
            anchor = replace(anchor, through_sequence=anchor.through_sequence + 1)

        def resolve(_selected):
            summary = original.borrow()
            supplied.append(summary)
            return summary

        def read(_identity, _end):
            try:
                yield (
                    journal[:-1]
                    if fault == "short"
                    else (b"!" + journal[1:] if fault in {"bytes", "close"} else journal)
                )
            finally:
                if fault == "read-fence":
                    raise PermissionError("current read permission revoked")

        actual_close = JournalSummary.close
        failures = []

        def close(summary):
            if fault == "close" and any(summary is value for value in supplied) and not failures:
                failures.append(summary)
                raise OSError("original summary close unconfirmed")
            return actual_close(summary)

        monkeypatch.setattr(JournalSummary, "close", close)
        closure = MemberHistoryClosure(
            MemberHistoryStore(lambda _path: ()),
            read,
            member_role="member",
            catalog=catalog,
            validated_summary=resolve,
        )
        try:
            error = (
                PermissionError
                if fault == "read-fence"
                else (OSError if fault == "close" else ProvenanceValidationError)
            )
            with pytest.raises(error):
                closure.summary_at(anchor)
            if fault == "close":
                assert closure._pending_summary is supplied[0]
                assert not supplied[0]._store.cleanup_complete
            else:
                assert supplied[0]._store.cleanup_complete
        finally:
            closure.close()
        assert supplied[0]._store.cleanup_complete


def test_an_earlier_prefix_keeps_its_own_native_semantics(journal, catalog, who, monkeypatch):
    with validate_journal(journal, catalog=catalog) as initial:
        prefix = HistoryJournalAnchor.from_mapping(initial.anchor)
    raw = append_checkpoint(
        journal, purpose="urn:test:later", recorded_by_agent_id=who, catalog=catalog
    )
    reads, validations = [], []
    actual = owner.validate_journal_chunks
    with validate_journal(raw, catalog=catalog) as terminal:

        def resolve(anchor):
            return terminal.borrow() if anchor.to_mapping() == terminal.anchor else None

        def read(_identity, end):
            reads.append(end)
            yield raw

        def validate(*args, **options):
            validations.append(options["expected_anchor"])
            return actual(*args, **options)

        monkeypatch.setattr(owner, "validate_journal_chunks", validate)
        with MemberHistoryClosure(
            MemberHistoryStore(lambda _path: ()),
            read,
            member_role="member",
            catalog=catalog,
            validated_summary=resolve,
        ) as closure:
            for _ in range(2):
                with closure.summary_at(prefix) as summary:
                    assert summary.anchor == prefix.to_mapping()
                    assert summary.journal_bytes == len(journal) < terminal.journal_bytes
            with closure.summary_at(HistoryJournalAnchor.from_mapping(terminal.anchor)) as summary:
                assert summary.anchor == terminal.anchor
        assert validations == [prefix.to_mapping()]
        assert reads == [len(journal), len(journal), len(raw)]
