from __future__ import annotations

import pytest
from riverhog_core.services import collection_uploads as source_owner
from riverhog_core.services import upload_journal_certificates as certificates
from riverhog_core.services import upload_journal_validation_owner as validation
from riverhog_provenance.graph_certificates import InvalidJournalGraphCertificate
from sqlalchemy import select

from tests.unit.test_journal_capture import retained
from tests.unit.test_journal_epoch_union import edge, raw_edges
from tests.unit.test_journal_summary_consumers import source
from tests.unit.test_journal_validation_handoff import terminal
from tests.unit.test_staged_journal_range import JOURNAL
from tests.unit.test_upload_journal_certificates import ready
from tests.unit.test_upload_journal_validation_owner import finish, selected


def after_rank_begin(monkeypatch, change):
    original = certificates.rank._begin
    calls = []

    def begin(factory, work):
        result = original(factory, work)
        assert result is not None and result.state == "complete"
        change(factory, work)
        calls.append(result)
        return result

    monkeypatch.setattr(certificates.rank, "_begin", begin)
    return calls


@pytest.mark.parametrize("field", ["version", "attempt_id", "preparation_id", "directory_id", None])
def test_current_source_with_changed_preparation_still_rejects(tmp_path, monkeypatch, field):
    with retained(tmp_path, raw_edges([edge(0)])) as (engine, factory):
        work, _ = ready(factory)

        def change(factory, work):
            with factory() as session, session.begin():
                scan = session.get(certificates.Scan, (work.collection_id, work.journal_id))
                if field is None:
                    session.delete(scan)
                elif field == "version":
                    scan.version += 1
                else:
                    setattr(scan, field, "f" * 32)

        calls = after_rank_begin(monkeypatch, change)
        with pytest.raises(InvalidJournalGraphCertificate, match="finite rank source changed"):
            certificates.UploadJournalGraphCertificates(
                factory, work, catalog=source_owner.admission_provenance_catalog()
            )
        assert len(calls) == 1
        with factory() as session:
            assert (
                session.scalar(
                    select(certificates.Journal.collection_id).where(
                        *source_owner._upload_journal_validation_fence(work)
                    )
                )
                == work.collection_id
            )
        assert engine.pool.checkedout() == 0


@pytest.mark.parametrize(
    "field", ["capture_attempt_id", "capture_directory_id", "capture_version", "sha256", None]
)
def test_source_changed_after_rank_restoration_is_stale(tmp_path, monkeypatch, field):
    with retained(tmp_path, raw_edges([edge(0)])) as (engine, factory):
        work, _ = ready(factory)

        def change(factory, work):
            with factory() as session, session.begin():
                journal = session.get(certificates.Journal, (work.collection_id, work.journal_id))
                if field is None:
                    session.delete(journal)
                elif field == "capture_version":
                    journal.capture_version += 1
                else:
                    setattr(journal, field, "f" * (64 if field == "sha256" else 32))

        calls = after_rank_begin(monkeypatch, change)
        with pytest.raises(source_owner._StaleUploadJournalValidation):
            certificates.UploadJournalGraphCertificates(
                factory, work, catalog=source_owner.admission_provenance_catalog()
            )
        assert len(calls) == 1 and engine.pool.checkedout() == 0


def test_actual_terminal_publication_during_certificate_open_receives_passive_original(
    tmp_path, monkeypatch, *, journal_constructions
):
    with retained(tmp_path, source(journal_id=JOURNAL)) as (engine, factory):
        work, _ = ready(factory)
        owner = validation.UploadJournalValidationOwner(
            factory, tmp_path / "native", construction_factory=journal_constructions.retain
        )
        try:
            outcome = finish(owner, work)
            assert outcome.failure is None
            before = selected(factory)
            assert before.state == "complete" and before.worker_epoch == 1
            assert terminal(factory)["state"] == "validating"
            assert owner.active_keys() == ()
            originals = tuple(journal_constructions.frames)
            assert originals and all(original.received for original in originals)

            def publish(factory, selected_work):
                assert selected_work == work
                assert source_owner._commit_upload_journal_validation(factory, work, outcome)

            calls = after_rank_begin(monkeypatch, publish)

            def forbidden(*_args, **_kwargs):
                pytest.fail("stale certificate selection reached a Native job or storage open")

            with monkeypatch.context() as patch:
                patch.setattr(validation.jobs, "select_job", forbidden)
                patch.setattr(validation.JournalValidationSession, "open_retained", forbidden)
                patch.setattr(validation.JournalValidationSession, "continue_retained", forbidden)
                step = owner.advance(work, catalog=source_owner.admission_provenance_catalog())
            assert len(calls) == 1
            assert not step.progressed and step.outcome is None
            assert selected(factory) == before
            assert terminal(factory)["state"] == "sealed"
            assert terminal(factory)["anchor"]["through"]["entry_id"] == outcome.terminal_entry_id
            assert owner.active_keys() == ()
            assert len(journal_constructions.frames) == len(originals) + 1
            passive = journal_constructions.frames[-1]
            assert passive.received and passive.scope.received and passive.storage is None
            status = journal_constructions.admission.status
            assert not (status.connections or status.cursors or status.blobs or status.operations)
            assert engine.pool.checkedout() == 0
        finally:
            owner.close()
