from __future__ import annotations

from dataclasses import replace

import pytest
from riverhog_archive_contracts import (
    MEMBER_HISTORY_ROOTS_SCHEMA,
    PAGE_BYTES_MAX,
    PAGE_RECORDS_MAX,
    RecordPage,
    RecordSetCommitment,
    verify_record_pages,
)


def records():
    rows = tuple({"key": str(i), "value": {"number": i}} for i in range(3))
    commitment = RecordSetCommitment(MEMBER_HISTORY_ROOTS_SCHEMA)
    for row in rows:
        commitment.update(row["key"], row["value"])
    return commitment.ref(), rows


@pytest.mark.parametrize("terminal_records", [False, True])
def test_complete_record_stream_authenticates_all_terminal_page_records(terminal_records):
    authority, rows = records()
    pages = (RecordPage(authority, 0, rows, terminal_records),)
    if not terminal_records:
        pages += (RecordPage(authority, 1, (), True),)
    decoded = tuple(RecordPage.from_json_bytes(page.to_json_bytes()) for page in pages)
    verify_record_pages(authority, decoded)
    assert tuple(row for page in decoded for row in page.records) == rows


@pytest.mark.parametrize(
    "fault",
    ["missing-terminal", "extra-page", "ordinal", "authority", "truncated", "changed", "duplicate"],
)
def test_terminal_records_cannot_hide_incomplete_or_changed_authority(fault):
    authority, rows = records()
    page = RecordPage(authority, 0, rows, True)
    if fault == "missing-terminal":
        page = replace(page, terminal=False)
    elif fault == "ordinal":
        page = replace(page, ordinal=1)
    elif fault == "authority":
        page = replace(page, authority=replace(authority, records_sha256="f" * 64))
    elif fault == "truncated":
        page = replace(page, records=rows[:-1])
    elif fault == "changed":
        page = replace(page, records=(*rows[:-1], {"key": "2", "value": {"number": 4}}))
    elif fault == "duplicate":
        page = replace(page, records=(*rows, rows[-1]))
    pages = (page,)
    if fault == "extra-page":
        pages += (RecordPage(authority, 1, (), True),)
    with pytest.raises(ValueError):
        verify_record_pages(authority, pages)


def test_empty_set_has_a_terminal_and_terminal_records_keep_page_limits():
    empty = RecordSetCommitment(MEMBER_HISTORY_ROOTS_SCHEMA).ref()
    verify_record_pages(empty, (RecordPage(empty, 0, (), True),))
    with pytest.raises(ValueError, match="shape"):
        RecordPage(empty, 0, (), False)
    with pytest.raises(ValueError, match="shape"):
        RecordPage(empty, 0, ({"key": "0", "value": {}},) * (PAGE_RECORDS_MAX + 1), True)
    with pytest.raises(ValueError, match="byte bound"):
        RecordPage(empty, 0, ({"key": "0", "value": {"large": "x" * PAGE_BYTES_MAX}},), True)
