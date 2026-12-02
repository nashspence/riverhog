from __future__ import annotations

from contextlib import contextmanager

import pytest
from riverhog_core.catalog_archive_write_models import ArchiveWriteControlRecord
from riverhog_core.catalog_db import dispose_session_factory, session_scope
from riverhog_core.catalog_models import CollectionUploadRecord
from riverhog_protocol.errors import Conflict, NotFound

from tests.support.upload_api import UploadServiceApi
from tests.unit.test_collection_uploads import _CREATOR, _service_with_archive_objects


@contextmanager
def _heartbeat_api(tmp_path):
    service, _, _, _ = _service_with_archive_objects(tmp_path)
    api = UploadServiceApi(service, _CREATOR)
    try:
        opened = service.create_or_resume(
            idempotency_key="heartbeat-authority",
            ingest_source="fixture",
            archive_store=None,
            initiator=_CREATOR,
            event_context=None,
            custody_mode="custody-transfer",
        )
        yield service, api, int(opened["collection_id"])
    finally:
        api.close()
        service.close()
        dispose_session_factory(service._session_factory)


@pytest.mark.parametrize("state", ("open", "closing"))
def test_http_heartbeat_renews_only_an_active_transfer_lease(tmp_path, state):
    with _heartbeat_api(tmp_path) as (service, api, collection_id):
        with session_scope(service._session_factory) as session:
            upload = session.get(CollectionUploadRecord, collection_id)
            upload.state = state
            if state == "closing":
                upload.archive_phase = "uploading"
            original_expiry = upload.lease_expires_at
        receipt = api.heartbeat_collection_upload_session(collection_id)
        assert receipt["state"] == state
        with session_scope(service._session_factory) as session:
            assert (
                session.get(CollectionUploadRecord, collection_id).lease_expires_at
                > original_expiry
            )


@pytest.mark.parametrize("state", ("uploading", "finalizing", "orphaned", "discarding"))
def test_http_heartbeat_preserves_the_declared_state_rejection(tmp_path, state):
    with _heartbeat_api(tmp_path) as (service, api, collection_id):
        with session_scope(service._session_factory) as session:
            session.get(CollectionUploadRecord, collection_id).state = state
        with pytest.raises(Conflict) as observed:
            api.heartbeat_collection_upload_session(collection_id)
        assert observed.value.observed_status == 409
        with session_scope(service._session_factory) as session:
            assert session.get(CollectionUploadRecord, collection_id).state == state


def test_http_heartbeat_cannot_reopen_a_closed_write_gate(tmp_path):
    with _heartbeat_api(tmp_path) as (service, api, collection_id):
        with session_scope(service._session_factory) as session:
            session.get(ArchiveWriteControlRecord, collection_id).gate = "closed"
        with pytest.raises(Conflict) as observed:
            api.heartbeat_collection_upload_session(collection_id)
        assert observed.value.observed_status == 409
        with session_scope(service._session_factory) as session:
            assert session.get(ArchiveWriteControlRecord, collection_id).gate == "closed"


def test_http_heartbeat_preserves_the_declared_missing_upload_rejection(tmp_path):
    with _heartbeat_api(tmp_path) as (_, api, collection_id):
        with pytest.raises(NotFound) as observed:
            api.heartbeat_collection_upload_session(collection_id + 1)
        assert observed.value.observed_status == 404
