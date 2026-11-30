"""Fresh finite authority cannot bypass the original accepted prefix's custody."""

from __future__ import annotations

import hashlib
import json

import pytest
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_journal_validation_models import JournalValidationJobRecord as Job
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalRecord as Journal
from riverhog_core.journal_validation_workspace import LostJournalValidationWorkspace
from riverhog_core.services import collection_uploads as source_owner
from riverhog_core.services import upload_journal_validation_jobs as jobs
from riverhog_core.services.journal_retirement_registry import JournalRetirementTurn
from riverhog_core.services.upload_journal_result import open_upload_journal_result
from riverhog_core.services.upload_journal_result_receiving import UploadJournalResultOpening
from riverhog_protocol import CollectionUploadProvenanceJournalCreateDocument
from sqlalchemy import select

from tests.support.validation_workspace import leased_workspace
from tests.unit.test_collection_upload_preparation import _case
from tests.unit.test_upload_journal_completed_prefix import _prefixes


def _admit(case, journal_id, raw):
    state = case.service.create_provenance_journal(
        case.collection_id,
        journal_id,
        CollectionUploadProvenanceJournalCreateDocument(
            bytes=str(len(raw)),
            sha256=hashlib.sha256(raw).hexdigest(),
            selection_role="history-dependency",
        ),
    )
    offset = int(state["accepted_bytes"])
    case.service.append_provenance_journal(
        case.collection_id, journal_id, offset=offset, content=raw[offset:]
    )


def _finish(case, journal_id):
    for _ in range(2000):
        state = case.service.get_provenance_journal(case.collection_id, journal_id)
        if state["state"] in {"sealed", "failed"}:
            assert state["state"] == "sealed", state
            return state
        case.service.process_due_provenance_journal_validations()
    pytest.fail("completed-prefix validation did not reach its finite result")


def _current_job(case, journal_id):
    with case.factory() as session:
        row = session.scalar(
            select(Job).where(Job.collection_id == case.collection_id, Job.journal_id == journal_id)
        )
        return None if row is None else jobs.ValidationJob.read(row)


def _first(case, journal_id, raw):
    _admit(case, journal_id, raw)
    case.service.seal_provenance_journal(case.collection_id, journal_id)
    _finish(case, journal_id)
    return _current_job(case, journal_id)


def test_original_borrow_and_shared_lease_receive_before_native_rebinding(
    tmp_path, record_property
):
    journal_id, prefixes = _prefixes(2, 2)
    with _case(tmp_path, "segment") as case:
        previous = _first(case, journal_id, prefixes[0])
        root = case.service._journal_validation_owner.root
        path = root / previous.directory_id / "snapshot.sqlite3"
        original_inode = path.stat().st_ino
        original_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        opening = UploadJournalResultOpening(case.service._journal_storage.journal())
        borrowed = None
        try:
            with case.factory() as session, session.begin():
                result = open_upload_journal_result(
                    session,
                    root,
                    case.collection_id,
                    journal_id,
                    catalog=source_owner.admission_provenance_catalog(),
                    receiver=opening,
                )
                borrowed = result.borrow()
            assert not opening.close_step()
            assert not opening.construction.received and not opening.lease.received
            with leased_workspace(root, previous.directory_id) as directory:
                assert directory is None
            _admit(case, journal_id, prefixes[1])
            case.service.seal_provenance_journal(case.collection_id, journal_id)
            for _ in range(2000):
                successor = _current_job(case, journal_id)
                if successor is not None and successor.attempt_id != previous.attempt_id:
                    break
                case.service.process_due_provenance_journal_validations()
            else:
                pytest.fail("fresh attempt did not reach the retained workspace admission")
            assert successor.state == "opening"
            assert successor.directory_id == previous.directory_id
            assert successor.workspace_id != previous.workspace_id
            assert successor.worker_epoch == previous.worker_epoch
            assert path.stat().st_ino == original_inode
            assert hashlib.sha256(path.read_bytes()).hexdigest() == original_hash
            assert borrowed.journal_sha256 == hashlib.sha256(prefixes[0]).hexdigest()
            assert len(borrowed.frames) == 2
            assert (
                case.service.get_provenance_journal(case.collection_id, journal_id)["state"]
                != "sealed"
            )
            borrowed.close()
            assert opening.close_step()
            assert opening.construction.received and opening.lease.received
            _finish(case, journal_id)
            completed = _current_job(case, journal_id)
            assert completed.workspace_id == successor.workspace_id
            assert completed.state == "complete"
            assert completed.worker_epoch > previous.worker_epoch
            assert path.stat().st_ino == original_inode
            status = case.service._journal_storage.status
            assert not (status.connections or status.cursors or status.blobs or status.operations)
            assert case.factory.kw["bind"].pool.checkedout() == 0
            record_property(
                "prefix_borrow_custody",
                {
                    "blocked_native_rebindings": 1,
                    "fresh_attempts": 2,
                    "retained_directories": 1,
                    "original_borrow_received": True,
                    "original_namespace_received": True,
                },
            )
        finally:
            if borrowed is not None:
                borrowed.close()
            opening.close()


def test_missing_accepted_native_database_is_not_recreated_on_extension(tmp_path):
    journal_id, prefixes = _prefixes(2, 2)
    with _case(tmp_path, "segment") as case:
        previous = _first(case, journal_id, prefixes[0])
        path = (
            case.service._journal_validation_owner.root / previous.directory_id / "snapshot.sqlite3"
        )
        path.unlink()
        _admit(case, journal_id, prefixes[1])
        with pytest.raises((LostJournalValidationWorkspace, RuntimeError)):
            case.service.seal_provenance_journal(case.collection_id, journal_id)
            _finish(case, journal_id)
        assert not path.exists()
        assert (
            case.service.get_provenance_journal(case.collection_id, journal_id)["state"] != "sealed"
        )
        status = case.service._journal_storage.status
        assert not (status.connections or status.cursors or status.blobs or status.operations)


@pytest.mark.parametrize("changed", ("malformed", "source-digest", "worker-epoch"))
def test_corrupt_or_replaced_predecessor_is_rejected_before_rebinding(tmp_path, changed):
    journal_id, prefixes = _prefixes(2, 2)
    with _case(tmp_path, "segment") as case:
        previous = _first(case, journal_id, prefixes[0])
        path = (
            case.service._journal_validation_owner.root / previous.directory_id / "snapshot.sqlite3"
        )
        original = hashlib.sha256(path.read_bytes()).hexdigest()
        _admit(case, journal_id, prefixes[1])
        with session_scope(case.factory) as session:
            journal = session.get(Journal, (case.collection_id, journal_id))
            if changed == "worker-epoch":
                session.get(Job, previous.workspace_id).worker_epoch += 1
            elif changed == "malformed":
                journal.accepted_prefix_json = "{}"
            else:
                accepted = json.loads(journal.accepted_prefix_json)
                binding = json.loads(accepted["source_binding_json"])
                binding["source_sha256"] = "0" * 64
                accepted["source_binding_json"] = canonical_json_bytes(binding).decode()
                journal.accepted_prefix_json = canonical_json_bytes(accepted).decode()
        with pytest.raises((LostJournalValidationWorkspace, RuntimeError)):
            case.service.seal_provenance_journal(case.collection_id, journal_id)
            _finish(case, journal_id)
        assert hashlib.sha256(path.read_bytes()).hexdigest() == original
        assert (
            case.service.get_provenance_journal(case.collection_id, journal_id)["state"] != "sealed"
        )


def test_old_attempt_metadata_retirement_cannot_reclaim_successor_storage(
    tmp_path, monkeypatch, record_property
):
    journal_id, prefixes = _prefixes(2, 2)
    with _case(tmp_path, "segment") as case:
        previous = _first(case, journal_id, prefixes[0])
        retirement = case.service._journal_validation_retirement
        # Hold the ordinary cleanup queue only to observe the original row before
        # its explicitly owned retirement turn. Validation itself remains real.
        with monkeypatch.context() as patch:
            patch.setattr(retirement, "advance", lambda **kwargs: 0)
            _admit(case, journal_id, prefixes[1])
            case.service.seal_provenance_journal(case.collection_id, journal_id)
            _finish(case, journal_id)
        current = _current_job(case, journal_id)
        with case.factory() as session:
            old = jobs.ValidationJob.read(session.get(Job, previous.workspace_id))
        assert old.attempt_id == previous.attempt_id
        assert old.source_binding_json == previous.source_binding_json
        assert old.certificate_binding_json == previous.certificate_binding_json
        assert old.collection_id is old.journal_id is None
        assert old.state == "retiring" and old.storage_transferred
        assert current.workspace_id != old.workspace_id
        assert current.directory_id == previous.directory_id
        path = retirement.root / current.directory_id / "snapshot.sqlite3"
        before = path.stat().st_ino, hashlib.sha256(path.read_bytes()).hexdigest()
        turn = JournalRetirementTurn(retirement, old)
        try:
            assert turn.advance(octet_budget=4096)
            assert turn.received
        finally:
            turn.close()
        with case.factory() as session:
            assert session.get(Job, old.workspace_id) is None
            assert session.get(Job, current.workspace_id).state == "complete"
        assert (path.stat().st_ino, hashlib.sha256(path.read_bytes()).hexdigest()) == before
        record_property(
            "transferred_storage_retirement",
            {
                "old_attempt_rows_removed": 1,
                "successor_database_changed": False,
                "original_retirement_received": turn.received,
            },
        )
