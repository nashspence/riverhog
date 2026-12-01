from __future__ import annotations

from collections import Counter
from dataclasses import replace
from uuid import UUID

import pytest
from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT,
    RETAINED_HISTORY_EXTENT,
    HistoryJournalAnchor,
    MemberHistoryBuilder,
    MemberHistoryPrimary,
    MemberHistoryRoot,
    MemberHistoryStore,
    RecordPage,
    member_history_object_path,
    provenance_structure_identity,
)
from riverhog_provenance import MemberHistoryClosure, ProvenanceValidationError


def selection(count):
    roots = [
        MemberHistoryRoot(
            HistoryJournalAnchor(
                f"urn:uuid:{UUID(int=index + 1)}",
                f"urn:uuid:{UUID(int=index + 10001)}",
                0,
                f"{index:064x}",
                f"{index:064x}",
                123,
            ),
            "bound" if index == 0 or index % 2 else "retained",
        )
        for index in range(count)
    ]
    with MemberHistoryBuilder(
        artifact_id="c" * 64,
        bytes=7,
        sha256="d" * 64,
        primary=MemberHistoryPrimary(roots[0].journal, f"urn:uuid:{UUID(int=20001)}"),
    ) as builder:
        for root in roots[1:]:
            builder.add_root(root)
        binding, descriptor = builder.seal()
        objects = {
            provenance_structure_identity(raw).relative_path: raw for raw in builder.objects()
        }
    return binding, descriptor, roots, objects


@pytest.mark.parametrize("count", [1, 129, 385])
@pytest.mark.parametrize("extent", [BOUND_HISTORY_EXTENT, RETAINED_HISTORY_EXTENT])
def test_history_visit_reads_descriptor_once_and_pages_twice_without_losing_selection(
    count, extent
):
    binding, descriptor, roots, objects = selection(count)
    reads, closed = Counter(), Counter()

    def read(path):
        reads[path] += 1
        try:
            yield objects[path]
        finally:
            closed[path] += 1

    with MemberHistoryClosure(
        MemberHistoryStore(read), lambda *_: (), member_role="member"
    ) as closure:
        closure._history(binding, extent)
        closure._visit_history(binding, extent)
        expected = {
            root.journal.journal_id: root.journal
            for root in roots
            if extent == RETAINED_HISTORY_EXTENT or root.inclusion == "bound"
        }
        assert {anchor.journal_id: anchor for anchor in closure.journal_anchors()} == expected
        assert {row[0] for row in closure._rows("SELECT path FROM objects")} == set(objects)
        assert closure._pending_history() == (
            binding.history_sha256,
            extent,
            closure._execute("SELECT binding FROM histories").fetchone()[0],
        )
        descriptor_path = member_history_object_path(binding.history_sha256)
        assert reads.pop(descriptor_path) == closed.pop(descriptor_path) == 1
        assert reads == closed == Counter({path: 2 for path in objects if path != descriptor_path})
        assert sum(reads.values()) == 2 * ((count + 127) // 128 + 2)
        assert descriptor.roots.record_count == count


@pytest.mark.parametrize("failure", ["descriptor", "commitment", "terminal", "fence"])
def test_history_visit_rejects_changed_reads_and_preserves_pending_retry(failure):
    binding, descriptor, roots, objects = selection(129)
    reads, closed = Counter(), Counter()
    failing = True

    def read(path):
        reads[path] += 1
        try:
            raw = objects[path]
            if (
                failing
                and failure == "descriptor"
                and path == member_history_object_path(binding.history_sha256)
            ):
                raw += b" "
            if failing and path.endswith(".json.age") and path.startswith("provenance/sets/"):
                # Both shape and authority remain plausible; the consumed set
                # must still match its exact committed records and terminal.
                page = RecordPage.from_json_bytes(raw)
                if page.authority == descriptor.roots and reads[path] == 2:
                    if failure == "commitment" and page.records:
                        row = page.records[0]
                        value = {
                            **row["value"],
                            "inclusion": "bound"
                            if row["value"]["inclusion"] == "retained"
                            else "retained",
                        }
                        raw = replace(
                            page, records=({**row, "value": value}, *page.records[1:])
                        ).to_json_bytes()
                    if failure == "terminal" and page.terminal:
                        raise FileNotFoundError("selected terminal disappeared")
                    if failure == "fence":
                        yield raw
                        raise PermissionError("current structure read revoked")
            yield raw
        finally:
            closed[path] += 1

    with MemberHistoryClosure(
        MemberHistoryStore(read), lambda *_: (), member_role="member"
    ) as closure:
        closure._history(binding, RETAINED_HISTORY_EXTENT)
        error = {
            "descriptor": ValueError,
            "commitment": ProvenanceValidationError,
            "terminal": FileNotFoundError,
            "fence": PermissionError,
        }[failure]
        with pytest.raises(error):
            closure._visit_history(binding, RETAINED_HISTORY_EXTENT)
        assert closure._pending_history() is not None
        assert reads == closed
        failing = False
        closure._visit_history(binding, RETAINED_HISTORY_EXTENT)
        assert {anchor.journal_id: anchor for anchor in closure.journal_anchors()} == {
            root.journal.journal_id: root.journal for root in roots
        }
        assert {row[0] for row in closure._rows("SELECT path FROM objects")} == set(objects)
        assert reads == closed
