"""Real catalog contention and exact original receiving during primary disposal."""

from __future__ import annotations

import os
import sqlite3
import threading
from datetime import timedelta

import pytest
from riverhog_core.primary_facts_reclamation import PrimaryFactsRetirementTurn
from riverhog_core.services import primary_facts_jobs as jobs
from sqlalchemy.exc import OperationalError

from tests.unit.test_archive_upload_execution import _joined
from tests.unit.test_primary_facts_lifecycle import (
    advance,
    current,
    finish_scheduled,
    lifecycle_case,
    pinned,
    populate,
    registered,
    retired,
    scheduled,
)

pytestmark = pytest.mark.skipif(os.name != "posix", reason="POSIX original workspace custody")


def _phase(case, phase):
    if phase in {"allocated", "unopened-corpus"}:
        job = registered(case)
        return retired(case, job) if phase == "unopened-corpus" else job
    job, original = pinned(case)
    populate(original.path, extent=17, sidecars=False)
    original.close()
    if phase == "pinned":
        return job
    job = retired(case, job)
    while job.state != phase:
        advance(case, job)
        job = current(case, job.workspace_id)
    return job


def _submit(cleanup, execution, job):
    assert cleanup.advance(limit=1, octet_budget=64) == 1
    context = cleanup._registry._contexts[job.workspace_id]
    _joined(execution)
    return context


def _collect(cleanup):
    # The actual physical worker result is collected before ordinary retention
    # can retire. This does not synthesize receiving or advance a retry clock.
    return cleanup._registry.collect(limit=16)


@pytest.mark.parametrize(
    "phase", ["allocated", "pinned", "unopened-corpus", "corpus", "memo", "directory"]
)
def test_real_catalog_writer_deferral_receives_original_and_preserves_physical_progress(
    tmp_path, phase
):
    with lifecycle_case(tmp_path) as case:
        job = _phase(case, phase)
        with scheduled(case, slots=1) as (cleanup, execution, retention):
            cleanup._retry_after = timedelta(seconds=30)
            with case.factory() as writer, writer.begin():
                writer.connection(execution_options={"sqlite_immediate_writer": True})
                first = _submit(cleanup, execution, job)
                assert first.actor is not None and first.actor.received
                assert current(case, job.workspace_id) == job
                assert _collect(cleanup) == 2
                assert not cleanup._registry._contexts and not execution._slots
                assert retention._counts == {False: 0, True: 0}
                result = first.progress
                assert result.job == job and not result.catalog_received
                assert result.removed_octets == (17 if phase in {"corpus", "memo"} else 0)
                assert result.advanced is (phase in {"corpus", "memo", "directory"})

                # A new turn is admissible immediately, despite the unchanged
                # 30-second retry setting for genuinely unreceived originals.
                # Already disposed bytes are not counted or removed a second time.
                second = _submit(cleanup, execution, job)
                assert second.actor is not first.actor and second.actor.received
                assert _collect(cleanup) == 2
                assert second.progress.job == job
                assert second.progress.removed_octets == 0
                assert second.progress.advanced is (phase == "directory")
                assert not second.progress.catalog_received
                assert current(case, job.workspace_id) == job
                assert retention._counts == {False: 0, True: 0}
            finish_scheduled(case, cleanup, execution, [job.workspace_id], budget=64)
            assert not cleanup._registry._contexts and not execution._slots
            assert retention._counts == {False: 0, True: 0}


@pytest.mark.parametrize("after_close", [False, True])
def test_catalog_deferral_cannot_release_a_failed_original_close(
    tmp_path, monkeypatch, after_close
):
    with lifecycle_case(tmp_path) as case:
        job = _phase(case, "corpus")
        receive = PrimaryFactsRetirementTurn._receive
        interrupted = []

        def missing_reply(original):
            if not interrupted:
                interrupted.append(original)
                if after_close:
                    receive(original)
                raise OSError("the original close reply is unavailable")
            return receive(original)

        with scheduled(case, slots=1) as (cleanup, execution, retention):
            cleanup._retry_after = timedelta(seconds=30)
            with monkeypatch.context() as patch:
                patch.setattr(PrimaryFactsRetirementTurn, "_receive", missing_reply)
                with case.factory() as writer, writer.begin():
                    writer.connection(execution_options={"sqlite_immediate_writer": True})
                    context = _submit(cleanup, execution, job)
                    assert _collect(cleanup) == 1
                    assert interrupted == [context.actor]
                    assert context.actor.received is after_close
                    assert context.closing and context.unknown is not None
                    assert context.progress is None and not context.closed
                    assert retention._counts[False] == 1 and not execution._slots
                    assert current(case, job.workspace_id) == job
                    assert not (case.root / job.workspace_id / "corpus.sqlite3").exists()
                    assert cleanup._registry.retained(job.workspace_id)
            # Only the existing receiving-only retry becomes due. It closes the
            # same actor, never repeats the failed disposal or creates another.
            context.resume_after = 0
            assert cleanup.advance(limit=1, admit=False) == 1
            _joined(execution)
            assert _collect(cleanup) == 2
            assert context.actor is interrupted[0] and context.actor.received
            assert retention._counts == {False: 0, True: 0}
            assert current(case, job.workspace_id) == job
            finish_scheduled(case, cleanup, execution, [job.workspace_id], budget=64)


@pytest.mark.parametrize("phase", ["corpus", "directory"])
@pytest.mark.parametrize("committed", [False, True])
def test_post_admission_catalog_commit_error_keeps_the_original_receiving_path(
    tmp_path, monkeypatch, phase, committed
):
    with lifecycle_case(tmp_path) as case:
        job = _phase(case, phase)
        operation = "transition" if phase == "corpus" else "finish"
        actual_operation = getattr(jobs, operation)
        actual_commit = case.engine.dialect.do_commit
        pending = threading.local()
        calls = []

        def executed(*args, **kwargs):
            value = actual_operation(*args, **kwargs)
            pending.executed = True
            return value

        def uncertain_commit(connection):
            if not getattr(pending, "executed", False):
                return actual_commit(connection)
            pending.executed = False
            calls.append(operation)
            if committed:
                actual_commit(connection)
            error = sqlite3.OperationalError("database is locked after retirement statements")
            error.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise OperationalError("COMMIT", None, error)

        with scheduled(case, slots=1) as (cleanup, execution, retention):
            cleanup._retry_after = timedelta(seconds=30)
            with monkeypatch.context() as patch:
                patch.setattr(jobs, operation, executed)
                patch.setattr(case.engine.dialect, "do_commit", uncertain_commit)
                context = _submit(cleanup, execution, job)
                assert _collect(cleanup) == 1
            assert calls == [operation]
            assert context.closing and context.unknown is not None
            assert context.progress is None and not context.closed
            assert retention._counts[False] == 1 and not execution._slots
            selected = current(case, job.workspace_id)
            if not committed:
                assert selected == job
            elif phase == "corpus":
                assert selected is not None and selected.state == "memo"
            else:
                assert selected is None

            context.resume_after = 0
            assert cleanup.advance(limit=1, admit=False) == 1
            _joined(execution)
            assert _collect(cleanup) == 2
            assert calls == [operation] and context.actor.received
            assert retention._counts == {False: 0, True: 0}
            assert current(case, job.workspace_id) == selected
            finish_scheduled(case, cleanup, execution, [job.workspace_id], budget=64)
