from __future__ import annotations

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.domain.archive import SealedPackedProvenanceObject
from riverhog_core.services.archive_provenance_pack_checkpoint import ArchiveProvenancePackSource

from tests.integration.finalization_claim_fixtures import (
    assert_replaced_claim_refused_after_parent_wait,
)
from tests.integration.test_collection_upload_custody_concurrency import (
    database_url as database_url,
)
from tests.unit.test_archive_provenance_metadata_packing import _capture, _publish, _ready_metadata
from tests.unit.test_archive_provenance_volume_finalizer import _owner
from tests.unit.test_archive_provenance_volume_progress import _snapshot
from tests.unit.test_archive_volume_metadata_receiving import _count

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_postgres_metadata_group_receives_one_physical_fact_before_ordered_progress(
    database_url, tmp_path, monkeypatch, mode
):
    with _ready_metadata(tmp_path, monkeypatch, mode=mode, database_url=database_url) as ready:
        f = _capture(ready)
        before = _snapshot(f)
        calls = dict(f.calls)
        receipt = _publish(f)
        assert _snapshot(f) == before and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            cold = ArchiveProvenancePackSource.load(
                session, f.case.collection_id, f.source.descriptor.identity
            )
            assert cold.received(session) == receipt
            assert all(
                isinstance(source.received(session), SealedPackedProvenanceObject)
                for source in cold.sources
            )
        for source in f.source.sources:
            with session_scope(f.case.factory) as session:
                assert source.commit_volume(session)
        assert _snapshot(f)[0] == 4
        assert f.calls == {name: value + 1 for name, value in calls.items()}


def test_postgres_metadata_group_rechecks_replaced_claim_after_actual_parent_wait(
    database_url, tmp_path, monkeypatch
):
    with _ready_metadata(tmp_path, monkeypatch, database_url=database_url) as f:
        original = _owner(f, forward_guard=f.claim.guard)
        calls = dict(f.calls)
        assert_replaced_claim_refused_after_parent_wait(f.case, f.claim, original.owner.advance)
        assert not original.owner.has_pending
        assert _snapshot(f)[0] == 0 and _count(f.case) == 0 and f.calls == calls
