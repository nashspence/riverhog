from __future__ import annotations

from dataclasses import FrozenInstanceError, replace

import pytest
from riverhog_core.journal_validation_workspace import LostJournalValidationWorkspace
from riverhog_core.services import upload_journal_result as owner
from riverhog_provenance import JournalValidationSession, open_retained_journal_result
from sqlalchemy import delete, update
from sqlalchemy.dialects import postgresql

from tests.support.validation_workspace import leased_workspace
from tests.unit.test_upload_journal_result import JOURNAL, Job, Journal, sealed, source_owner


def prepare(session):
    return owner.prepare_upload_journal_result(
        session, 1, JOURNAL, catalog=source_owner.admission_provenance_catalog()
    )


def test_metadata_admission_detaches_original_binding_before_native_opening(
    tmp_path, monkeypatch, *, journal_constructions
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        engine,
        factory,
        root,
        job,
        raw,
    ):

        def forbidden(*args, **kwargs):
            pytest.fail("catalog-only admission opened Native storage or read source bytes")

        with monkeypatch.context() as patch:
            patch.setattr(owner, "open_retained_journal_result", forbidden)
            patch.setattr(owner, "lease_journal_validation_workspace", forbidden)
            patch.setattr(JournalValidationSession, "advance", forbidden)
            patch.setattr(source_owner, "_iter_upload_journal_chunks", forbidden)
            with factory() as session, session.begin():
                admitted = prepare(session)
        assert engine.pool.checkedout() == 0
        assert admitted.binding.to_json() == job.source_binding_json
        assert admitted.certificates.to_json() == job.certificate_binding_json
        assert admitted.confirmed.worker_epoch == job.worker_epoch
        assert admitted.confirmed.complete and admitted.binding.journal_id == JOURNAL
        with pytest.raises(FrozenInstanceError):
            admitted.job = None
        with pytest.raises(FrozenInstanceError):
            admitted.job.version = "changed"
        changed = admitted.anchor
        changed["through"]["entry_id"] = "another identity"
        assert admitted.anchor["through"]["entry_id"] != "another identity"

        class Source:
            binding = admitted.binding

            def verify_current(self):
                with factory() as session, session.begin():
                    return admitted.verify_current(session)

            def read_window(self, *args):
                forbidden()

            def read_exact(self, *args):
                forbidden()

        # Native storage is admitted after the metadata transaction has ended.
        with leased_workspace(root, job.workspace_id, shared=True) as directory:
            assert directory is not None and engine.pool.checkedout() == 0
            openings = []
            with open_retained_journal_result(
                directory,
                Source(),
                confirmed=admitted.confirmed,
                certificates=admitted.certificates,
                catalog=source_owner.admission_provenance_catalog(),
                on_storage_open=openings.append,
                construction=journal_constructions.retain(),
            ) as result:
                assert result.anchor == admitted.anchor
                assert result.journal_sha256 == admitted.binding.source_sha256
                assert openings[0].closed and engine.pool.checkedout() == 0
        assert engine.pool.checkedout() == 0


@pytest.mark.parametrize("changed", ["source", "job", "missing"])
def test_detached_admission_checks_live_authority_in_a_new_short_transaction(
    tmp_path, changed, *, journal_constructions
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        _,
        factory,
        _root,
        job,
        _raw,
    ):
        with factory() as session, session.begin():
            admitted = prepare(session)
        with factory() as session, session.begin():
            assert admitted.verify_current(session)
            if changed == "source":
                session.execute(
                    update(Journal).where(Journal.collection_id == 1).values(capture_version=0)
                )
            elif changed == "job":
                session.execute(
                    update(Job).where(Job.workspace_id == job.workspace_id).values(version="e" * 64)
                )
            else:
                session.delete(session.get(Job, job.workspace_id))
        with factory() as session, session.begin():
            assert not admitted.verify_current(session)
        with factory() as session:
            assert not admitted.verify_current(session)


def test_catalog_only_admission_does_not_autoflush_unrelated_pending_rows(
    tmp_path, *, journal_constructions
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        _,
        factory,
        _root,
        _job,
        _raw,
    ):
        with factory() as session, session.begin():
            pending = Job(
                workspace_id="invalid pending caller fixture",
                attempt_id="not selected",
                source_binding_json="{}",
                certificate_binding_json="{}",
                version="0" * 64,
                state="opening",
            )
            session.add(pending)
            assert prepare(session).binding.journal_id == JOURNAL
            assert pending in session.new
            session.expunge(pending)


def test_prepare_requires_the_callers_current_catalog_transaction(
    tmp_path, *, journal_constructions
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        _,
        factory,
        _root,
        _job,
        _raw,
    ):
        with factory() as session:
            with pytest.raises(RuntimeError, match="transaction"):
                prepare(session)


@pytest.mark.parametrize("for_update", [False, True])
def test_prepared_opening_rechecks_current_rows_with_its_selected_lock_policy(
    tmp_path, monkeypatch, for_update, *, journal_constructions, upload_result_openings
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        engine,
        factory,
        root,
        _job,
        _raw,
    ):
        with factory() as session, session.begin():
            admitted = prepare(session)
        # The earlier transaction contributes no lock or current authority.
        assert engine.pool.checkedout() == 0
        with factory() as session, session.begin():
            execute = session.execute
            probes = []

            def observed(statement, *args, **kwargs):
                sql = str(statement.compile(dialect=postgresql.dialect()))
                assert "JOIN" in sql
                probes.append("FOR UPDATE" in sql)
                return execute(statement, *args, **kwargs)

            def forbidden(*args, **kwargs):
                pytest.fail("opening decoded the already confirmed sealed metadata again")

            pending = Job(
                workspace_id="invalid pending caller fixture",
                attempt_id="not selected",
                source_binding_json="{}",
                certificate_binding_json="{}",
                version="0" * 64,
                state="opening",
            )
            session.add(pending)
            original = upload_result_openings.retain()
            with monkeypatch.context() as patch:
                patch.setattr(session, "execute", observed)
                patch.setattr(owner, "prepare_upload_journal_result", forbidden)
                patch.setattr(owner, "_confirmed", forbidden)
                with owner.open_upload_journal_result(
                    session,
                    root,
                    1,
                    JOURNAL,
                    catalog=source_owner.admission_provenance_catalog(),
                    receiver=original,
                    for_update=for_update,
                    admission=admitted,
                ) as result:
                    assert result.anchor == admitted.anchor
            assert probes == [for_update, False, False]
            assert pending in session.new
            session.expunge(pending)
            upload_result_openings.close()
            assert not upload_result_openings.originals
        assert engine.pool.checkedout() == 0


@pytest.mark.parametrize(
    "changed", ["source", "job", "missing", "collection", "journal", "catalog"]
)
def test_prepared_opening_refuses_changed_authority_before_workspace_effects(
    tmp_path, monkeypatch, changed, *, journal_constructions, upload_result_openings
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        _,
        factory,
        root,
        job,
        _raw,
    ):
        with factory() as session, session.begin():
            admitted = prepare(session)
        with factory() as session, session.begin():
            if changed == "source":
                session.execute(
                    update(Journal).where(Journal.collection_id == 1).values(capture_version=0)
                )
            elif changed == "job":
                session.execute(
                    update(Job).where(Job.workspace_id == job.workspace_id).values(version="e" * 64)
                )
            elif changed == "missing":
                session.execute(delete(Job).where(Job.workspace_id == job.workspace_id))
        if changed == "catalog":
            admitted = replace(admitted, binding=replace(admitted.binding, catalog_sha256="f" * 64))

        def forbidden(*args, **kwargs):
            pytest.fail(
                "stale metadata admission acquired workspace custody or opened Native storage"
            )

        with factory() as session, session.begin(), monkeypatch.context() as patch:
            patch.setattr(owner, "lease_journal_validation_workspace", forbidden)
            patch.setattr(owner, "open_retained_journal_result", forbidden)
            original = upload_result_openings.retain()
            with pytest.raises(LostJournalValidationWorkspace):
                owner.open_upload_journal_result(
                    session,
                    root,
                    2 if changed == "collection" else 1,
                    "urn:uuid:00000000-0000-4000-8000-000000000001"
                    if changed == "journal"
                    else JOURNAL,
                    catalog=source_owner.admission_provenance_catalog(),
                    receiver=original,
                    admission=admitted,
                )
            assert original.started and not original.transferred and original.native is None
            upload_result_openings.close()
            assert not upload_result_openings.originals
