from __future__ import annotations

import json
from threading import Event

import pytest
from riverhog_core.catalog_archive_write_models import ArchiveWriteControlRecord
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionArtifactRecord, CollectionRecord
from riverhog_core.catalog_models import CollectionUploadArtifactRecord as Artifact
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.services import primary_facts_jobs
from riverhog_core.services.archive_artifact_custody import ArchiveArtifactCustodyFinalizer
from riverhog_core.services.archive_finalization_admission import OriginalFinalizationAdmission
from riverhog_core.services.archive_finalization_pipeline import (
    ArchiveFinalizationPipeline,
    ArchiveFinalizationStagePlan,
)
from riverhog_protocol.errors import Conflict
from sqlalchemy import select

from tests.unit.finalization_claim_fixtures import _different_claim, _replace_claim
from tests.unit.test_archive_finalizer_registration import _terminal
from tests.unit.test_archive_finalizer_registry import _receive
from tests.unit.test_collection_finalization_plan import _metadata_case, _retire_primary_turn
from tests.unit.test_finalization_claim_readiness import _claim_snapshot


def _forbidden(*args, **kwargs):
    pytest.fail("a yielded selected turn cannot advance or select another original")


@pytest.mark.parametrize("gated", (False, True))
def test_cold_selected_custody_yields_before_catalog_and_publishes_its_exact_receipt(
    tmp_path, monkeypatch, record_property, gated
):
    with _metadata_case(tmp_path, monkeypatch, count=1) as (case, claim):
        service = case.service
        actual_catalog = service._catalog_finalization_owner
        projections, yielded, exhausted, receipts = [], [], [], {}
        retiring = []

        def catalog(selected, *, kind):
            if kind == "catalog-projection":
                with session_scope(case.factory) as session:
                    selected.guard(session)
                    assert (
                        session.scalar(
                            select(Artifact.artifact_id).where(
                                Artifact.collection_id == case.collection_id,
                                Artifact.custody_receipt_json.is_(None),
                            )
                        )
                        is None
                    )
                projections.append(selected)
            return actual_catalog(selected, kind=kind)

        monkeypatch.setattr(service, "_catalog_finalization_owner", catalog)
        for _ in range(256):
            with session_scope(case.factory) as session:
                upload = session.get(Upload, case.collection_id)
                if upload is None:
                    break
                claim.guard(session)
                for member in session.scalars(
                    select(Artifact).where(Artifact.collection_id == case.collection_id)
                ):
                    if member.custody_receipt_json is not None:
                        receipts[member.artifact_id] = member.custody_receipt_json
            if receipts and not projections:
                # Exhaustion is a fresh claim-checked read, even after all of the
                # original receipt bytes exist. Another claim cannot reuse it.
                assert service._select_finalization_custody(claim) is None
                exhausted.append(claim)
                _replace_claim(case, _different_claim(claim))
                try:
                    with pytest.raises(Conflict, match="original finalization claim"):
                        service._select_finalization_custody(claim)
                finally:
                    _replace_claim(case, claim.claim_id)
            admission = None
            if gated:
                ready = Event()
                ready.set()
                admission = OriginalFinalizationAdmission(
                    case.factory,
                    collection_id=case.collection_id,
                    claim_id=claim.claim_id,
                    ready=ready,
                )
            owner = service._finalization_owner(claim, admission=admission)
            progressed = owner.advance()
            assert isinstance(progressed, bool) and not owner.has_pending
            if not progressed:
                original = owner._original
                assert isinstance(original, ArchiveArtifactCustodyFinalizer)
                assert original._result is False and not original.has_pending
                assert not original.result_resources.pending and projections == []
                with session_scope(case.factory) as session:
                    claim.guard(session)
                    assert (
                        session.get(
                            Artifact, (case.collection_id, original._artifact_id)
                        ).custody_receipt_json
                        is None
                    )
                    job = primary_facts_jobs.find_pending(session, case.collection_id)
                    if job is not None and job.state in primary_facts_jobs.RETIRED_STATES:
                        control = session.get(ArchiveWriteControlRecord, case.collection_id)
                        index = service._primary_facts._owners.get(case.collection_id)
                        retiring.append(
                            {
                                "state": job.state,
                                "workspace_id": job.workspace_id,
                                "job_owner_id": job.owner_id,
                                "current_owner_id": service._primary_facts.owner_id,
                                "epoch_matches": job.epoch == control.epoch,
                                "construction_matches": job.construction
                                == control.construction_json,
                                "index_exists": index is not None,
                                "index_closing": None if index is None else index.closing,
                                "index_history_failed": None
                                if index is None
                                else index.history_failed,
                                "metrics": dict(service._primary_facts.metrics),
                            }
                        )
                        assert job.owner_id == service._primary_facts.owner_id
                        assert index is None
                calls = list(case.calls)
                with monkeypatch.context() as patch:
                    patch.setattr(original, "advance", _forbidden)
                    assert owner.advance() is False
                assert owner._original is original and case.calls == calls
                yielded.append(owner)
                _retire_primary_turn(case)
        else:
            pytest.fail("cold custody did not complete within the fixed workflow turn limit")
        assert yielded and retiring and exhausted and projections and len(receipts) == 1
        with session_scope(case.factory) as session:
            assert session.get(CollectionRecord, case.collection_id).is_published
            for member_id, receipt in receipts.items():
                assert (
                    session.get(
                        CollectionArtifactRecord, (case.collection_id, member_id)
                    ).custody_receipt_json
                    == receipt
                )
        record_property(
            "cold_custody_turns",
            json.dumps(
                {
                    "gated": gated,
                    "false_yields": len(yielded),
                    "claim_fenced_exhaustions": len(exhausted),
                    "exact_published_receipts": len(receipts),
                    "retiring": retiring,
                },
                sort_keys=True,
            ),
        )


@pytest.mark.parametrize("closed", (False, True))
def test_selected_custody_false_feedback_keeps_its_original_after_claim_or_gate_change(
    tmp_path, monkeypatch, closed
):
    with _metadata_case(tmp_path, monkeypatch, count=1) as (case, claim):
        service = case.service
        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=(
                ArchiveFinalizationStagePlan(lambda: service._select_finalization_custody(claim)),
                ArchiveFinalizationStagePlan.fixed(_forbidden),
            ),
        )
        received = []

        def receive(progressed):
            received.append(progressed)
            service._requeue_finalization_step(claim)
            if len(received) == 1:
                raise OSError("injected selected idle workflow reply loss")

        assert (
            service._archive_finalizer_work._submit(
                case.collection_id,
                "selected-custody",
                lambda: owner,
                lambda current: current.advance(),
                receive,
            )
            == "submitted"
        )
        (failed,) = _receive(service._archive_finalizers, service._archive_execution)
        with pytest.raises(OSError, match="selected idle workflow reply loss"):
            failed.result()
        original = owner._original
        assert isinstance(original, ArchiveArtifactCustodyFinalizer)
        assert owner._result is False and original._result is False
        assert not owner.has_pending and not original.result_resources.pending
        context = service._archive_finalizers._contexts[case.collection_id]
        retained = context.owner
        assert retained.has_pending and retained._original is owner and received == [False]
        assert not service._archive_execution._slots and case.calls == []
        replacement = service._claim_due_finalization()
        assert replacement is not None and replacement.claim_id != claim.claim_id
        with pytest.raises(Conflict, match="original finalization claim"):
            service._select_finalization_custody(claim)
        operation = _terminal(case) if closed else None
        before = _claim_snapshot(case)
        advance = owner.advance
        monkeypatch.setattr(owner, "advance", _forbidden)
        monkeypatch.setattr(original, "advance", _forbidden)
        assert (
            service._archive_finalizer_work._submit(
                case.collection_id, "replacement", _forbidden, _forbidden, _forbidden
            )
            == "submitted"
        )
        (completed,) = _receive(service._archive_finalizers, service._archive_execution)
        turn = completed.result()
        assert turn.selection == "selected-custody" and turn.progressed is False
        assert received == [False, False] and _claim_snapshot(case) == before
        assert context.owner is retained and owner._original is original
        assert not retained.has_pending and not service._archive_execution._slots
        assert case.calls == []
        if operation is not None:
            assert retained.drain_terminal(operation) == "closed"
            assert owner._original is original
            with pytest.raises(Conflict, match="stopped for its terminal"):
                advance()
        assert service._archive_finalizers.retire_idle(
            context.key, target_incarnation=context.target
        )
