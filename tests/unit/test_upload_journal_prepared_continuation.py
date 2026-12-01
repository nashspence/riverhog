from __future__ import annotations

import copy
from contextlib import contextmanager
from dataclasses import replace

import pytest
from riverhog_core.journal_validation_workspace import LostJournalValidationWorkspace
from riverhog_core.services import collection_uploads as owner
from riverhog_core.services import upload_journal_epochs as epochs
from riverhog_core.services import upload_journal_rank as rank
from riverhog_core.services import upload_journal_replay as replay
from riverhog_core.services import upload_journal_topology as topology
from riverhog_core.services import upload_journal_union as union
from riverhog_provenance import append_assertions, assertion, new_id, reference, validate_journal
from sqlalchemy import event, update

from tests.unit.test_journal_capture import retained, validation_service
from tests.unit.test_journal_replay_binding import progress, ready
from tests.unit.test_journal_summary_consumers import source
from tests.unit.test_journal_validation_handoff import complete_capture, terminal
from tests.unit.test_staged_journal_range import JOURNAL, Journal
from tests.unit.test_upload_journal_validation_owner import selected


@contextmanager
def admitted(root):
    raw = source(journal_id=JOURNAL)
    with validate_journal(raw) as summary:
        old = summary.graph["artifacts"][0]
        who = summary.tail.document["recorded_by_agent_id"]
    artifacts, relations = [], []
    for _ in range(3):
        new = copy.deepcopy(old)
        new["id"], new["assertion_id"] = new_id(), new_id()
        artifacts.append(new)
        relations.append(
            assertion(
                "specialization",
                who,
                specific=reference(new["id"], "artifact"),
                general=reference(old["id"], "artifact"),
            )
        )
        old = new
    raw = append_assertions(
        raw, {"artifacts": artifacts, "relations": relations}, recorded_by_agent_id=who
    )
    with retained(root, raw) as (engine, factory):
        work = ready(factory)
        assert replay.prepare_upload_journal_replay(
            factory, work, catalog=owner.admission_provenance_catalog()
        )
        yield engine, factory, work


def prepared(factory, work):
    return replay.is_upload_journal_replay_prepared(
        factory, work, catalog=owner.admission_provenance_catalog()
    )


def warm(service, factory):
    for _ in range(2):
        service._advance_provenance_journal_validation_unit(1, JOURNAL)
    job = selected(factory)
    assert job.state == "active" and job.worker_epoch == 1
    assert service._journal_validation_owner.active_keys() == ((1, JOURNAL),)
    return job


@pytest.mark.parametrize("state", ["absent", "unbound", "deferred"])
def test_current_source_without_complete_binding_keeps_original_preparation(
    tmp_path, monkeypatch, state
):
    raw = b"\x1e{\n" if state == "deferred" else source(journal_id=JOURNAL)
    with retained(tmp_path, raw) as (engine, factory):
        work = complete_capture(factory) if state == "absent" else ready(factory)
        if state == "deferred":
            assert replay.prepare_upload_journal_replay(
                factory, work, catalog=owner.admission_provenance_catalog()
            )
        assert replay._probe(factory, work) == (True, None)

        def no_restoration(*_args, **_kwargs):
            raise AssertionError("unbound source cannot enter completed restoration")

        with monkeypatch.context() as patch:
            patch.setattr(epochs, "_restore_scan", no_restoration)
            patch.setattr(topology, "_restore", no_restoration)
            patch.setattr(rank, "_restore", no_restoration)
            assert not prepared(factory, work)
        assert engine.pool.checkedout() == 0
        with validation_service(factory, tmp_path / "native") as service:
            service._advance_provenance_journal_validation_unit(1, JOURNAL)
            assert terminal(factory)["anchor"] is None


@pytest.mark.parametrize(
    "field,value",
    [
        ("capture_attempt_id", "replacement-attempt"),
        ("capture_directory_id", "replacement-directory"),
        ("capture_version", 999),
        ("sha256", "f" * 64),
        ("capture_phase", "scanning"),
    ],
)
def test_stale_prepared_source_cannot_start_restoration(tmp_path, monkeypatch, field, value):
    with admitted(tmp_path) as (engine, factory, work):
        with factory() as session, session.begin():
            session.execute(update(Journal).values({field: value}))

        def forbidden(*_args, **_kwargs):
            raise AssertionError("stale source entered checkpoint restoration")

        monkeypatch.setattr(epochs, "_restore_scan", forbidden)
        assert not prepared(factory, work)
        assert engine.pool.checkedout() == 0 and terminal(factory)["anchor"] is None


@pytest.mark.parametrize("fault", ["missing", "changed", "malformed"])
def test_binding_replaced_after_readiness_cannot_publish_native_progress(
    tmp_path, monkeypatch, fault
):
    with admitted(tmp_path) as (engine, factory, work):
        with validation_service(factory, tmp_path / "native") as service:
            before = warm(service, factory)
            original = rank._restore
            replacement = (
                None
                if fault == "missing"
                else "{}"
                if fault == "malformed"
                else replace(
                    replay._binding(work, owner.admission_provenance_catalog()),
                    source_sha256="f" * 64,
                ).to_json()
            )
            changed = []

            def change_binding(*args, **kwargs):
                result = original(*args, **kwargs)
                if not changed:
                    with factory() as session, session.begin():
                        session.execute(update(replay.Scan).values(replay_binding_json=replacement))
                    changed.append(True)
                return result

            with monkeypatch.context() as patch:
                patch.setattr(rank, "_restore", change_binding)
                with pytest.raises(RuntimeError):
                    service._advance_provenance_journal_validation_unit(1, JOURNAL)
            assert changed == [True]
            assert selected(factory).progress_json == before.progress_json
            assert terminal(factory)["anchor"] is None and engine.pool.checkedout() == 0


def test_readiness_retains_one_snapshot_during_preparation_replacement(tmp_path, monkeypatch):
    with admitted(tmp_path) as (engine, factory, work):
        original = topology._restore
        changed = []

        def replaced(*args, **kwargs):
            result = original(*args, **kwargs)
            if not changed:
                with factory() as session, session.begin():
                    row = session.get(replay.Scan, (1, JOURNAL))
                    row.version += 1
                    row.rank_cursor_json = "malformed"
                changed.append(True)
            return result

        with monkeypatch.context() as patch:
            patch.setattr(topology, "_restore", replaced)
            assert prepared(factory, work)
        assert changed == [True]
        with pytest.raises(RuntimeError, match="invalid retained epoch rank checkpoint"):
            prepared(factory, work)
        assert engine.pool.checkedout() == 0


def test_preparation_replaced_after_snapshot_cannot_advance_live_native(tmp_path, monkeypatch):
    with admitted(tmp_path) as (engine, factory, _work):
        with validation_service(factory, tmp_path / "native") as service:
            before = warm(service, factory)
            original = topology._restore
            changed = []

            def replaced(*args, **kwargs):
                result = original(*args, **kwargs)
                if not changed:
                    with factory() as session, session.begin():
                        session.get(replay.Scan, (1, JOURNAL)).version += 1
                    changed.append(True)
                return result

            with monkeypatch.context() as patch:
                patch.setattr(topology, "_restore", replaced)
                with pytest.raises(LostJournalValidationWorkspace):
                    service._advance_provenance_journal_validation_unit(1, JOURNAL)
            after = selected(factory)
            assert changed == [True]
            assert after.state == "lost" and after.progress_json == before.progress_json
            assert terminal(factory)["anchor"] is None and engine.pool.checkedout() == 0
            assert not service._journal_validation_owner.active_keys()


def test_prepared_readiness_has_one_restoration_snapshot_and_a_fresh_binding_fence(tmp_path):
    with admitted(tmp_path) as (engine, factory, work):
        commands, checkouts = [], []

        def statement(_connection, _cursor, sql, _parameters, _context, _many):
            commands.append(sql.lstrip().split(None, 1)[0].upper())

        def checkout(_connection, _record, _proxy):
            checkouts.append(True)

        before = progress(factory)
        event.listen(engine, "before_cursor_execute", statement)
        event.listen(engine, "checkout", checkout)
        try:
            assert prepared(factory, work)
        finally:
            event.remove(engine, "before_cursor_execute", statement)
            event.remove(engine, "checkout", checkout)
        assert checkouts == [True, True]
        assert commands.count("BEGIN") == 2
        assert commands.count("SELECT") <= 11
        assert set(commands) == {"BEGIN", "SELECT"}
        assert progress(factory) == before and engine.pool.checkedout() == 0


@contextmanager
def damaged_preparation(factory, work, fault):
    with factory() as session, session.begin():
        scan = session.get(replay.Scan, (1, JOURNAL))
        field = {
            "epoch-algorithm": "algorithm",
            "topology-algorithm": "topology_algorithm",
            "union-algorithm": "union_algorithm",
            "rank-algorithm": "rank_algorithm",
            "topology-header": "topology_cursor_json",
            "union-header": "union_cursor_json",
            "rank-header": "rank_cursor_json",
        }.get(fault)
        if field is not None:
            row = scan
        elif fault == "epoch-frame":
            row = session.get(epochs.Frame, (1, JOURNAL, work.directory_id, scan.next_frame - 1))
            field = "epoch_ordinal"
        elif fault == "topology-fact":
            last = topology.TopologyCaptureCheckpoint.from_json(scan.topology_cursor_json).last
            assert last is not None
            row = session.get(topology.Fact, (1, JOURNAL, work.attempt_id, *last[:3]))
        elif fault == "union-arc":
            last = union._decode(scan.union_cursor_json).last_arc
            assert last is not None
            row = session.get(union.Arc, (1, JOURNAL, work.attempt_id, *last))
        elif fault == "rank-vertex":
            last = rank._decode(scan.rank_cursor_json).last_vertex
            assert last is not None
            row = session.get(rank.Ranked, (1, JOURNAL, work.attempt_id, *last[:3]))
        else:
            assert fault == "rank-graph"
            last = rank._decode(scan.rank_cursor_json).last_graph
            assert last is not None
            row = session.get(rank.Result, (1, JOURNAL, work.attempt_id, *last[:2]))
        assert row is not None
        model = type(row)
        original = {column.key: getattr(row, column.key) for column in model.__table__.columns}
        if field is not None:
            setattr(row, field, row.epoch_ordinal + 1 if fault == "epoch-frame" else "malformed")
        else:
            session.delete(row)
    try:
        yield
    finally:
        with factory() as session, session.begin():
            session.merge(model(**original))


@pytest.mark.parametrize(
    "fault",
    [
        "epoch-algorithm",
        "topology-algorithm",
        "union-algorithm",
        "rank-algorithm",
        "topology-header",
        "union-header",
        "rank-header",
        "epoch-frame",
        "topology-fact",
        "union-arc",
        "rank-vertex",
        "rank-graph",
    ],
)
def test_actual_prepared_caller_rejects_corruption_and_retries_same_native_owner(tmp_path, fault):
    with admitted(tmp_path) as (engine, factory, work):
        with validation_service(factory, tmp_path / "native") as service:
            before = warm(service, factory)
            key = (1, JOURNAL, work.attempt_id)
            original = service._journal_validation_owner._slots[key].session
            with damaged_preparation(factory, work, fault):
                with pytest.raises(RuntimeError):
                    service._advance_provenance_journal_validation_unit(1, JOURNAL)
                assert selected(factory) == before
                assert service._journal_validation_owner._slots[key].session is original
                assert terminal(factory)["anchor"] is None and engine.pool.checkedout() == 0
            service._advance_provenance_journal_validation_unit(1, JOURNAL)
            after = selected(factory)
            assert after.worker_epoch == before.worker_epoch
            assert after.progress_json != before.progress_json
            assert service._journal_validation_owner._slots[key].session is original
        assert engine.pool.checkedout() == 0 and not service._journal_validation_owner.active_keys()


def test_missing_binding_reenters_original_preparation_and_invalidates_warm_manifest(
    tmp_path, monkeypatch
):
    with admitted(tmp_path) as (engine, factory, _work):
        with validation_service(factory, tmp_path / "native") as service:
            before = warm(service, factory)
            original = replay.prepare_upload_journal_replay
            calls = []

            def observed(*args, **kwargs):
                calls.append(True)
                return original(*args, **kwargs)

            monkeypatch.setattr(replay, "prepare_upload_journal_replay", observed)
            with factory() as session, session.begin():
                session.execute(update(replay.Scan).values(replay_binding_json=None))
            with pytest.raises(LostJournalValidationWorkspace):
                service._advance_provenance_journal_validation_unit(1, JOURNAL)
            assert calls == [True] and progress(factory)[1] is not None
            after = selected(factory)
            assert after.state == "lost" and after.progress_json == before.progress_json
            assert terminal(factory)["anchor"] is None
        assert engine.pool.checkedout() == 0


def test_closed_native_owner_does_not_gain_lifetime_from_prepared_binding(tmp_path):
    with admitted(tmp_path) as (engine, factory, _work):
        with validation_service(factory, tmp_path / "native") as service:
            before = warm(service, factory)
            service._journal_validation_owner.close()
            with pytest.raises(RuntimeError, match="closed"):
                service._advance_provenance_journal_validation_unit(1, JOURNAL)
            assert selected(factory) == before and terminal(factory)["anchor"] is None
        assert engine.pool.checkedout() == 0


@pytest.mark.parametrize("fault", ["epoch-algorithm", "topology-algorithm"])
def test_bound_cold_source_still_restores_preparation_before_constructing_native(tmp_path, fault):
    with admitted(tmp_path) as (engine, factory, work):
        with validation_service(factory, tmp_path / "native") as service:
            with damaged_preparation(factory, work, fault):
                with pytest.raises(RuntimeError, match="binding"):
                    service._advance_provenance_journal_validation_unit(1, JOURNAL)
                assert not service._journal_validation_owner.active_keys()
                assert terminal(factory)["anchor"] is None
            service._advance_provenance_journal_validation_unit(1, JOURNAL)
            assert selected(factory).state == "active"
        assert engine.pool.checkedout() == 0


@pytest.mark.parametrize("lost", [False, True])
def test_prepared_service_restart_preserves_native_workspace_contract(tmp_path, lost):
    root = tmp_path / "native"
    with admitted(tmp_path) as (engine, factory, _work):
        with validation_service(factory, root) as service:
            before = warm(service, factory)
        database = root / before.workspace_id / "snapshot.sqlite3"
        assert database.is_file()
        if lost:
            database.unlink()
        with validation_service(factory, root) as replacement:
            if lost:
                with pytest.raises(LostJournalValidationWorkspace):
                    replacement._advance_provenance_journal_validation_unit(1, JOURNAL)
                assert selected(factory).state == "lost" and not database.exists()
            else:
                replacement._advance_provenance_journal_validation_unit(1, JOURNAL)
                after = selected(factory)
                assert after.worker_epoch == before.worker_epoch + 1
                assert after.state == "active" and after.progress_json != before.progress_json
            assert terminal(factory)["anchor"] is None
        assert engine.pool.checkedout() == 0
