from __future__ import annotations

import asyncio
import hashlib
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from riverhog_api import app as api_app
from riverhog_core.app_permissions import Principal
from riverhog_core.catalog_db import (
    dispose_session_factory,
    initialize_db,
    make_session_factory,
    session_scope,
)
from riverhog_core.catalog_models import CollectionUploadArtifactRecord as Artifact
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_workflow_models import (
    CollectionProcessingClaimArtifactRecord,
    CollectionProcessingClaimInputRecord,
    CollectionProcessingClaimRecord,
    CollectionProcessingDispositionRecord,
)
from riverhog_core.catalog_workflow_models import (
    CollectionProcessingDispositionSetRecord as Dispositions,
)
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services import collection_uploads as uploads_owner
from riverhog_core.services import collection_workflows as workflow_owner
from riverhog_protocol.errors import Conflict, NotFound
from state_schema import read_snapshot

from tests.unit.db_helpers import sqlite_url
from tests.unit.test_archive_maintenance_wake import _cancel, _idle_container, _start
from tests.unit.test_collection_upload_preparation import _case, _unit
from tests.unit.test_collection_uploads import _bind_primary


@contextmanager
def _workflow(tmp_path):
    database_url = sqlite_url(tmp_path / "catalog.sqlite3")
    initialize_db(database_url)
    factory = make_session_factory(database_url)
    principal = Principal(id="fixture-controller", key_id=None, access=frozenset())
    service = workflow_owner.SqlAlchemyCollectionWorkflowService(
        RuntimeConfig.for_testing(database_url=database_url), session_factory=factory
    )
    now = "2026-01-01T00:00:00Z"
    claim_id = "a" * 64
    with session_scope(factory) as session:
        session.add(
            CollectionProcessingClaimRecord(
                id=claim_id,
                work_id="b" * 64,
                consumer_app=principal.id,
                purpose="maintenance fixture",
                work_document_json="{}",
                work_document_sha256=hashlib.sha256(b"{}").hexdigest(),
                state="active",
                fence=1,
                expires_at="2999-01-01T00:00:00Z",
                created_at=now,
                updated_at=now,
                plan_sealed_at=now,
                result_kind="no-output",
                execution_id="c" * 64,
                controller_evidence_json="{}",
                controller_evidence_sha256=hashlib.sha256(b"{}").hexdigest(),
                operation_id="fixture.no-output/v1",
                operation_sha256="d" * 64,
                input_set_sha256="e" * 64,
                artifact_set_sha256="f" * 64,
                artifact_count=1,
                artifact_bytes=1,
                source_collection_retirement_policy="retain",
                output_policy_json="{}",
            )
        )
        session.flush()
        session.add(
            CollectionProcessingClaimInputRecord(
                claim_id=claim_id,
                collection_id=1,
                collection_order=0,
                archive_root_sha256="1" * 64,
                artifact_set_identity="2" * 64,
            )
        )
        session.flush()
        session.add(
            CollectionProcessingClaimArtifactRecord(
                claim_id=claim_id,
                collection_id=1,
                artifact_id="3" * 64,
                artifact_order=0,
                bytes=1,
                sha256=hashlib.sha256(b"x").hexdigest(),
            )
        )
        session.flush()
        session.add(
            CollectionProcessingDispositionRecord(
                claim_id=claim_id,
                collection_id=1,
                artifact_id="3" * 64,
                status="rejected",
                reason_code="fixture.rejected",
                reason_message="Fixture input retained",
                retain_required=True,
            )
        )
        session.add(
            Dispositions(
                claim_id=claim_id,
                state="receiving",
                disposition_count=1,
                created_at=now,
                updated_at=now,
            )
        )
    try:
        yield SimpleNamespace(
            service=service, factory=factory, principal=principal, claim_id=claim_id
        )
    finally:
        dispose_session_factory(factory)


def _seal_dispositions(case):
    return case.service.seal_disposition_set(case.claim_id, fence=1, principal=case.principal)


def _disposition_state(case):
    with read_snapshot(case.factory) as session:
        row = session.get(Dispositions, case.claim_id)
        return row.state, row.validation_phase


def test_disposition_hint_follows_received_commit_and_preserves_exact_due_selection(
    tmp_path, monkeypatch, record_property
):
    with _workflow(tmp_path) as case:
        active = []
        trace = []
        original = workflow_owner.session_scope

        @contextmanager
        def observed(factory):
            with original(factory) as session:
                active.append(session)
                yield session
            assert not session.in_transaction()
            active.remove(session)
            trace.append("received")

        def wake():
            assert active == [] and trace == ["received"]
            assert _disposition_state(case) == ("sealing", "dispositions")
            trace.append("hint")

        with monkeypatch.context() as patch:
            patch.setattr(workflow_owner, "session_scope", observed)
            with case.service.archive_maintenance_wakeup(wake):
                assert _seal_dispositions(case)["state"] == "sealing"
                assert _seal_dispositions(case)["state"] == "sealing"
                selected = []
                while _disposition_state(case)[0] == "sealing":
                    selected.append(case.service.process_due_disposition_sets(limit=1))
                assert _seal_dispositions(case)["state"] == "sealed"
        assert trace.count("hint") == 1 and active == []
        assert selected == [1, 1]
        assert case.service.process_due_disposition_sets(limit=1) == 0
        record_property("disposition_due_turns_after_enqueue", selected)


@pytest.mark.parametrize("failure", ("rollback", "lost-reply"))
def test_unconfirmed_disposition_enqueue_does_not_hint_and_due_state_remains_exact(
    tmp_path, monkeypatch, failure
):
    with _workflow(tmp_path) as case:
        hints = []
        original = workflow_owner.session_scope

        @contextmanager
        def interrupted(factory):
            with original(factory) as session:
                yield session
                if failure == "rollback":
                    raise OSError("disposition enqueue rolled back")
            raise OSError("disposition enqueue reply lost")

        with case.service.archive_maintenance_wakeup(lambda: hints.append("hint")):
            with monkeypatch.context() as patch:
                patch.setattr(workflow_owner, "session_scope", interrupted)
                with pytest.raises(OSError):
                    _seal_dispositions(case)
            assert hints == []
            selected = case.service.process_due_disposition_sets(limit=1)
            assert selected == int(failure == "lost-reply")
        assert hints == []


@pytest.mark.parametrize("rejection", ("fence", "controller", "incomplete"))
def test_rejected_disposition_request_never_wakes_or_becomes_due(tmp_path, rejection):
    with _workflow(tmp_path) as case:
        with session_scope(case.factory) as session:
            claim = session.get(CollectionProcessingClaimRecord, case.claim_id)
            if rejection == "fence":
                claim.fence += 1
            elif rejection == "controller":
                claim.consumer_app = "another-controller"
            else:
                claim.artifact_count += 1
        hints = []
        with case.service.archive_maintenance_wakeup(lambda: hints.append("hint")):
            with pytest.raises((Conflict, NotFound)):
                _seal_dispositions(case)
        assert hints == [] and _disposition_state(case) == ("receiving", None)
        assert case.service.process_due_disposition_sets(limit=1) == 0


def test_disposition_callback_failure_does_not_replace_the_committed_acknowledgement(
    tmp_path, caplog
):
    with _workflow(tmp_path) as case:
        failure = OSError("local wake failed")

        def broken():
            raise failure

        with case.service.archive_maintenance_wakeup(broken):
            assert _seal_dispositions(case)["state"] == "sealing"
        assert case.service._archive_maintenance_wakeup is None
        assert case.service.process_due_disposition_sets(limit=1) == 1
        assert any(row.exc_info and row.exc_info[1] is failure for row in caplog.records)


@pytest.mark.parametrize("bound", (False, True))
def test_open_payload_wake_observes_committed_seal_and_actual_custody_eligibility(
    tmp_path, monkeypatch, record_property, bound
):
    with _case(tmp_path, "segment", artifact_count=1, custody_mode="custody-transfer") as case:
        artifact_id = format(1, "064x")
        if bound:
            _bind_primary(case.service, case.collection_id, artifact_id, case.content)
        original = uploads_owner.session_scope
        active, hints = [], []

        @contextmanager
        def observed(factory):
            with original(factory) as session:
                active.append(session)
                yield session
            assert not session.in_transaction()
            active.remove(session)

        def wake():
            assert active == []
            with read_snapshot(case.factory) as session:
                upload = session.get(Upload, case.collection_id)
                artifact = session.get(Artifact, (case.collection_id, artifact_id))
                assert upload.state == "open" and upload.payload_sealed_artifact_count == 1
                assert artifact.payload_sealed_at is not None
                assert artifact.custody_receipt_json is None
            selected = case.service._custody_due.select(limit=1)
            assert selected == (((case.collection_id, artifact_id),) if bound else ())
            hints.append(selected)

        with monkeypatch.context() as patch:
            patch.setattr(uploads_owner, "session_scope", observed)
            with case.service.archive_maintenance_wakeup(wake):
                _unit(case)
                _unit(case)
        assert len(hints) == 1 and active == []
        record_property(
            "payload_readiness",
            {"open": True, "hints": 1, "selected_members": len(hints[0]), "binding": bound},
        )


@pytest.mark.parametrize("failure", ("rollback", "lost-reply"))
def test_unconfirmed_payload_receiving_does_not_hint_and_preserves_timer_selection(
    tmp_path, monkeypatch, failure
):
    with _case(tmp_path, "segment", artifact_count=1, custody_mode="custody-transfer") as case:
        artifact_id = format(1, "064x")
        _bind_primary(case.service, case.collection_id, artifact_id, case.content)
        original_scope = uploads_owner.session_scope
        original_receive = case.service._record_sealed_volume
        hints = []

        @contextmanager
        def interrupted(factory):
            with original_scope(factory) as session:
                yield session
                if failure == "rollback":
                    raise OSError("payload receiving rolled back")
            raise OSError("payload receiving reply lost")

        def receive(*args, **kwargs):
            with monkeypatch.context() as patch:
                patch.setattr(uploads_owner, "session_scope", interrupted)
                original_receive(*args, **kwargs)

        with case.service.archive_maintenance_wakeup(lambda: hints.append("hint")):
            with monkeypatch.context() as patch:
                patch.setattr(case.service, "_record_sealed_volume", receive)
                with pytest.raises(OSError):
                    _unit(case)
            assert hints == []
            selected = case.service._custody_due.select(limit=1)
            assert selected == (
                ((case.collection_id, artifact_id),) if failure == "lost-reply" else ()
            )
            # Retry receives the same stored checkpoint; it cannot seal a member twice.
            _unit(case)
            assert hints == (["hint"] if failure == "rollback" else [])
            assert case.service._custody_due.select(limit=1) == ((case.collection_id, artifact_id),)


def test_idle_reaper_selects_new_dispositions_without_waiting_for_timer(
    tmp_path, monkeypatch, record_property
):
    with _workflow(tmp_path) as case:

        async def exercise():
            idle = asyncio.Event()
            finished = asyncio.Event()
            loop = asyncio.get_running_loop()
            waits, selections, hints = [], [], []
            container = _idle_container()
            container.collection_workflows = case.service
            original_wake = api_app._ArchiveMaintenanceWake
            original_due = case.service.process_due_disposition_sets

            class ObservedWake(original_wake):
                def notify(self):
                    hints.append("hint")
                    super().notify()

                async def wait(self, delay_seconds):
                    waits.append(delay_seconds)
                    if delay_seconds > 1000:
                        idle.set()
                    return await super().wait(delay_seconds)

            def process(selected, *, startup_recovery=False, execution_only=False):
                assert selected is container and not execution_only
                count = original_due(limit=1)
                selections.append(count)
                if _disposition_state(case)[0] == "sealed":
                    loop.call_soon_threadsafe(finished.set)
                return count > 0

            monkeypatch.setattr(api_app, "_ArchiveMaintenanceWake", ObservedWake)
            monkeypatch.setattr(api_app, "_process_archive_maintenance", process)
            task = _start(lambda: container)
            try:
                await asyncio.wait_for(idle.wait(), timeout=5)
                assert selections == [0] and waits[-1] == 86400
                await asyncio.to_thread(_seal_dispositions, case)
                await asyncio.wait_for(finished.wait(), timeout=5)
                assert hints == ["hint"]
                assert sum(selections) >= 2
                record_property(
                    "disposition_activation",
                    {"fallback_seconds": 86400, "hints": len(hints), "due_selections": selections},
                )
            finally:
                await _cancel(task)
            assert case.service._archive_maintenance_wakeup is None

        asyncio.run(exercise())
