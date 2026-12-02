from __future__ import annotations

from contextlib import contextmanager

import pytest

from tests.integration.test_collection_upload_custody_concurrency import (
    database_url as database_url,
)
from tests.unit.test_archive_finalizer_work import (
    _actual_feedback,
    _actual_gate_closed_feedback,
    _actual_service_retry,
)

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("kind", ("description", "journal"))
@pytest.mark.parametrize("committed", (False, True))
@pytest.mark.parametrize("mode", ("direct", "http"))
def test_postgres_service_retains_original_finalizer_through_report_ack_loss(
    tmp_path, monkeypatch, database_url, kind, committed, mode
):
    _actual_service_retry(tmp_path, monkeypatch, kind, committed, mode, database_url=database_url)


@pytest.mark.parametrize("kind", ("description", "journal"))
@pytest.mark.parametrize("committed", (False, True))
@pytest.mark.parametrize("mode", ("direct", "http"))
@pytest.mark.parametrize("terminal", (False, True))
def test_postgres_original_finalizer_feedback_survives_commit_reply_loss(
    tmp_path, monkeypatch, database_url, kind, committed, mode, terminal
):
    _actual_feedback(
        tmp_path,
        monkeypatch,
        kind,
        mode,
        committed,
        terminal=terminal,
        database_url=database_url,
    )


@pytest.mark.parametrize("mode", ("direct", "http"))
def test_postgres_terminal_selection_prevents_feedback_requeue(
    tmp_path, monkeypatch, database_url, mode
):
    _actual_gate_closed_feedback(tmp_path, monkeypatch, mode, database_url=database_url)


@pytest.mark.parametrize("mode", ("direct", "http"))
@pytest.mark.parametrize("committed", (False, True))
def test_postgres_original_feedback_cannot_requeue_another_claim(
    database_url, tmp_path, monkeypatch, mode, committed
):
    from tests.unit.test_archive_finalizer_work import _actual_claim_feedback

    _actual_claim_feedback(
        tmp_path, monkeypatch, "description", mode, committed, database_url=database_url
    )


@contextmanager
def _registration_case(tmp_path, monkeypatch, database_url):
    from tests.unit.test_archive_catalog_finalizer import _original

    with _original(tmp_path, monkeypatch, "artifact-tree", database_url=database_url) as original:
        yield original


def test_postgres_contended_parent_defers_finalizer_registration(
    tmp_path, monkeypatch, database_url
):
    from tests.unit.test_archive_finalizer_registration import (
        _assert_registration_blocked_by_parent,
    )

    with _registration_case(tmp_path, monkeypatch, database_url) as (case, claim, owner):
        _assert_registration_blocked_by_parent(case, claim)


def test_postgres_closed_terminal_cannot_install_fresh_finalizer(
    tmp_path, monkeypatch, database_url
):
    from tests.unit.test_archive_finalizer_registration import _assert_closed_registration

    with _registration_case(tmp_path, monkeypatch, database_url) as (case, claim, owner):
        _assert_closed_registration(case, claim)


@pytest.mark.parametrize("receipt", ("complete", "rollback", "commit-reply"))
def test_postgres_semantic_constructor_starts_after_registration_receiving(
    tmp_path, monkeypatch, database_url, receipt
):
    from tests.unit.test_archive_finalizer_work import _registration_constructor_receipt

    _registration_constructor_receipt(tmp_path, monkeypatch, receipt, database_url=database_url)


@pytest.mark.parametrize("receipt", ("complete", "rollback", "commit-reply"))
@pytest.mark.parametrize("closed", (False, True), ids=("open", "closed"))
def test_postgres_original_continuation_starts_after_registration_scope_exit(
    tmp_path, monkeypatch, database_url, receipt, closed
):
    from tests.unit.test_archive_finalizer_work import _registration_continuation_receipt

    _registration_continuation_receipt(
        tmp_path, monkeypatch, receipt, closed, database_url=database_url
    )


@pytest.mark.parametrize("worker_state", ("running", "awaiting-join"))
def test_postgres_active_original_defers_fresh_registration_before_catalog_locks(
    tmp_path, monkeypatch, database_url, worker_state
):
    from tests.unit.test_archive_finalizer_work import _active_original_registration

    _active_original_registration(tmp_path, monkeypatch, worker_state, database_url=database_url)
