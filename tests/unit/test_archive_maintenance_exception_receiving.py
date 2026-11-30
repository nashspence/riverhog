from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from riverhog_api import app as api_app
from riverhog_core.archive_execution_tuning import ArchiveExecutionTuning
from riverhog_core.services.physical_execution import PhysicalExecutionKey, PhysicalExecutionOwner
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from tests.unit.test_archive_maintenance_wake import _cancel, _idle_container, _start


@pytest.mark.parametrize("pending_original", (False, True))
def test_failed_sweep_preserves_original_receiving_and_idle_fallback(
    tmp_path, monkeypatch, record_property, pending_original
):
    engine = create_engine(
        f"sqlite+pysqlite:///{tmp_path / 'contention.sqlite3'}",
        connect_args={"timeout": 0},
    )
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE controls(value INTEGER NOT NULL)")
        connection.exec_driver_sql("INSERT INTO controls VALUES(0)")
    holder = engine.connect()
    holder.exec_driver_sql("BEGIN IMMEDIATE")
    pool = PhysicalExecutionOwner(ArchiveExecutionTuning())
    release = threading.Event()
    receiver, identity, original_value = object(), object(), object()
    captured, received, errors = [], [], []
    full_turns, receive_turns, waits = [], [], []

    def work():
        assert release.wait(10), "test did not release its original physical turn"
        return original_value

    def contend():
        try:
            with engine.begin() as connection:
                connection.exec_driver_sql("UPDATE controls SET value=value+1")
        except OperationalError as error:
            errors.append(error)
            raise
        return 0

    def submit(*, limit):
        full_turns.append(limit)
        if not pending_original or captured:
            return 0
        key = PhysicalExecutionKey(1, "a" * 64)
        assert (
            pool.try_submit(
                key,
                target_incarnation="original-target",
                terminal=False,
                work=work,
                owner=receiver,
                identity=identity,
            )
            == "submitted"
        )
        captured.append(pool._slots[key])
        return 1

    def receive(*, limit):
        receive_turns.append(limit)
        if len(receive_turns) == 1:
            # An execution-only failure also keeps the existing full-sweep
            # deadline; it cannot turn short receiving polls into full sweeps.
            contend()
        outcomes = pool.collect(limit=limit, owner=receiver)
        for outcome in outcomes:
            assert outcome._future is captured[0].future
            assert outcome.identity is identity and outcome.owner is receiver
            assert outcome.result() is original_value
            received.append(outcome)
        return len(outcomes)

    async def exercise():
        blocked, idle = asyncio.Event(), asyncio.Event()
        container = _idle_container()
        container.search = SimpleNamespace(reap_expired_queries=Mock(return_value=0))
        uploads = container.collection_uploads
        uploads.process_due_custody_receipts = submit
        uploads.process_due_finalizations = receive
        uploads.has_unreceived_archive_work = pool.has_unreceived_work
        container.catalog_sync.reap_expired_history = contend
        monkeypatch.setattr(
            api_app,
            "CollectionRegistrationOwner",
            lambda service: SimpleNamespace(process_due=lambda *, limit: 0),
        )

        class ObservedWake(api_app._ArchiveMaintenanceWake):
            async def wait(self, delay_seconds):
                waits.append(delay_seconds)
                if pending_original and len(receive_turns) >= 2 and not received:
                    blocked.set()
                if delay_seconds > 1 and (not pending_original or received):
                    idle.set()
                return await super().wait(delay_seconds)

        monkeypatch.setattr(api_app, "_ArchiveMaintenanceWake", ObservedWake)
        task = _start(lambda: container, interval=30, receive=0.1)
        try:
            if pending_original:
                await asyncio.wait_for(blocked.wait(), timeout=5)
                assert len(captured) == len(full_turns) == 1
                original = captured[0]
                assert original.worker.is_alive() and not original.future.done()
                assert pool._slots[original.key] is original and received == []
                assert errors and len(errors) == 2
                assert waits[1:] and all(value == 0.1 for value in waits[1:])
                holder.rollback()
                release.set()
            await asyncio.wait_for(idle.wait(), timeout=5)
            if pending_original:
                assert len(received) == 1 and not pool.has_unreceived_work()
                assert not captured[0].worker.is_alive()
                assert len(full_turns) == 2
                assert 0 in waits[1:]  # Only actual receiving schedules a fresh full sweep.
            else:
                assert len(errors) == 1 and captured == received == receive_turns == []
                assert full_turns == [1] and waits == [0.0, 30.0]
            assert waits[-1] == 30.0
            record_property(
                "growth_observations",
                {
                    "pending_original": pending_original,
                    "actual_sqlite_operational_errors": len(errors),
                    "original_submissions": len(captured),
                    "original_results_received": len(received),
                    "full_sweeps": len(full_turns),
                    "receiving_turns": len(receive_turns),
                    "waits_seconds": waits,
                    "sweep_interval_seconds": 30,
                    "receiving_interval_seconds": 0.1,
                },
            )
        finally:
            release.set()
            await _cancel(task)

    try:
        asyncio.run(exercise())
    finally:
        release.set()
        pool.close()
        holder.rollback()
        holder.close()
        engine.dispose()
