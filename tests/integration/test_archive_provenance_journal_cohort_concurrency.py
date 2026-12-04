from __future__ import annotations

from types import SimpleNamespace

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.services.archive_provenance_volume_checkpoint import (
    ArchiveProvenanceVolumeSource as VolumeSource,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission, _writer
from riverhog_core.services.immutable_archive_admission import ImmutableArchiveAdmission
from riverhog_core.services.immutable_archive_receiving import drain_original_immutable_report
from riverhog_protocol.errors import Conflict

from tests.integration.finalization_claim_fixtures import (
    assert_replaced_claim_refused_after_parent_wait,
)
from tests.integration.test_collection_upload_custody_concurrency import (
    database_url as database_url,
)
from tests.unit.test_archive_provenance_journal_cohort import _journals, _start, _volumes
from tests.unit.test_archive_provenance_structure_checkpoint import _admit
from tests.unit.test_archive_provenance_volume_checkpoint import _volume_source
from tests.unit.test_archive_provenance_volume_finalizer import _orphan
from tests.unit.test_archive_volume_metadata_receiving import _count
from tests.unit.test_finalization_claim_readiness import _current_claim

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("mode", ("direct", "http"))
@pytest.mark.parametrize("identical", (False, True))
def test_postgres_cohort_original_receiving_survives_claim_loss_without_cursor_progress(
    database_url, tmp_path, monkeypatch, mode, identical
):
    with _volume_source(tmp_path, monkeypatch, mode, database_url=database_url) as f:
        _journals(f, 3, identical=identical)
        _start(f)
        with session_scope(f.case.factory) as session:
            first = VolumeSource.stage_next(session, f.case.collection_id, grants=f.original_grants)
            source = first.pack_journal_cohort(session, grants=f.original_grants)
        candidate = SimpleNamespace(
            case=f.case,
            source=source,
            epoch=f.epoch,
            grants=source.write_grants(f.original_grants),
            owner=ImmutableArchiveAdmission(f.case.factory),
            ports=f.ports,
        )
        admitted, response = _admit(candidate)
        candidate.owner.report(admitted, response, apply_receipt=lambda *args: None)
        _orphan(f)
        assert drain_original_immutable_report(f.case.factory, f.case.collection_id)
        assert not drain_original_immutable_report(f.case.factory, f.case.collection_id)
        with session_scope(f.case.factory) as session:
            _writer(session)
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 1
            for volume in _volumes(session, f, 3):
                assert (
                    volume.received_payload(session).stored_sha256 == response.result.stored_sha256
                )
                assert volume.received(session).stored_sha256 == response.result.stored_sha256
            with pytest.raises(Conflict):
                source.guard(session)
        assert f.calls == {"observe": 1, "execute": 2} and _count(f.case) == 0


def test_postgres_selected_cohort_refuses_replaced_claim_after_parent_wait(
    database_url, tmp_path, monkeypatch
):
    with _volume_source(tmp_path, monkeypatch, database_url=database_url) as f:
        _journals(f, 3)
        claim = _current_claim(f.case)
        _start(f, guard=claim.guard)
        with session_scope(f.case.factory) as session:
            first = VolumeSource.stage_next(
                session, f.case.collection_id, grants=f.original_grants, forward_guard=claim.guard
            )
            source = first.pack_journal_cohort(session, grants=f.original_grants)
        owner = ArchiveWriteAdmission(f.case.factory)
        assert_replaced_claim_refused_after_parent_wait(
            f.case, claim, lambda: owner.bind_epoch(f.case.collection_id, guard=source.guard)
        )
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0
