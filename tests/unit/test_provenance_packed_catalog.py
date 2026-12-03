from __future__ import annotations

from dataclasses import replace

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import (
    CollectionArchiveCopyRecord as Copy,
)
from riverhog_core.catalog_models import (
    CollectionArchiveObjectRecord as Object,
)
from riverhog_core.catalog_models import (
    CollectionRecord,
)
from riverhog_core.catalog_models import (
    CollectionUploadRecord as Upload,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackedObjectRecord as Point,
)
from riverhog_core.collection_construction import upload_construction_fields
from riverhog_core.services.archive_copy_jobs import (
    _archive_object_identity,
    _destination_object_path,
)
from riverhog_core.services.collection_uploads import (
    _catalog_small_archive_object,
    _parse_sealed_provenance_object,
    _provenance_custody_object,
    _sealed_provenance_object_json,
)
from riverhog_protocol.errors import Conflict
from sqlalchemy import func, select

from tests.unit.test_archive_provenance_pack_checkpoint import _pack_source, _publish


def _copy(session, f):
    upload = session.get(Upload, f.case.collection_id)
    construction = upload_construction_fields(upload)
    session.add(
        CollectionRecord(
            id=upload.collection_id,
            creation_idempotency_key=construction["idempotency_key"],
            creation_custody_mode=construction["custody_mode"],
            creation_identity_sha256=construction["creation_identity"],
            creation_archive_store=construction["archive_store"],
            archive_generation=construction["archive_generation"],
            delivery_context_id=construction["delivery_context_id"],
            artifact_set_identity="b" * 64,
            inventory_identity="c" * 64,
            provenance_identity="d" * 64,
            encryption_format=construction["encryption_format"],
            passphrase_id=construction["passphrase_id"],
            created_at="2026-01-01T00:00:00Z",
            is_published=False,
        )
    )
    session.flush()
    session.add(
        Copy(
            collection_id=upload.collection_id,
            store=upload.archive_store,
            incarnation_id=upload.archive_incarnation_id,
            archive_storage_prefix=upload.archive_storage_prefix,
        )
    )
    session.flush()
    return upload


def test_catalog_and_custody_preserve_logical_proofs_but_register_only_one_actual_container(
    tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch) as f:
        physical = _publish(f)
        with session_scope(f.case.factory) as session:
            upload = _copy(session, f)
            originals = [source.received(session) for source in f.source.sources]
            first = None
            for ordinal, original in enumerate(originals):
                encoded = _sealed_provenance_object_json(original)
                assert _parse_sealed_provenance_object(encoded) == original
                custody = _provenance_custody_object(encoded)
                assert custody.object_id == original.object_id
                assert custody.relative_path == original.relative_path
                row = _catalog_small_archive_object(
                    session=session,
                    upload=upload,
                    current=original,
                    object_order=ordinal,
                    verified_at=physical.completed_at,
                )
                session.add(row)
                if first is None:
                    first = row
                assert row is first
            session.flush()
            assert first.object_id == physical.object_id and first.object_order == 0
            assert first.object_path == f"{upload.archive_storage_prefix}/{physical.relative_path}"
            assert first.stored_sha256 == physical.stored_sha256
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(Object)
                    .where(
                        Object.collection_id == upload.collection_id,
                        Object.kind == "provenance-pack",
                    )
                )
                == 1
            )
            for original in originals:
                assert (
                    session.get(
                        Object, (upload.collection_id, upload.archive_store, original.object_id)
                    )
                    is None
                )
            destination = _destination_object_path(
                source=first, destination_storage_prefix="archives/destination"
            )
            assert destination == f"archives/destination/{physical.relative_path}"


@pytest.mark.parametrize("change", ["logical-point", "physical-proof", "catalog"])
def test_catalog_cannot_replace_exact_physical_receiving_with_a_logical_claim(
    tmp_path, monkeypatch, change
):
    with _pack_source(tmp_path, monkeypatch) as f:
        physical = _publish(f)
        with session_scope(f.case.factory) as session:
            upload = _copy(session, f)
            original = f.source.sources[0].received(session)
            if change == "logical-point":
                point = session.get(Point, (upload.collection_id, original.object_id))
                point.plaintext_offset += 1
            elif change == "physical-proof":
                original = replace(original, stored_sha256="0" * 64)
            else:
                row = _catalog_small_archive_object(
                    session=session,
                    upload=upload,
                    current=original,
                    object_order=0,
                    verified_at=physical.completed_at,
                )
                row.stored_sha256 = "0" * 64
            with pytest.raises(Conflict):
                _catalog_small_archive_object(
                    session=session,
                    upload=upload,
                    current=original,
                    object_order=1,
                    verified_at=physical.completed_at,
                )


@pytest.mark.parametrize("identity", ["bad", "A" * 64, "0" * 63])
def test_physical_copy_path_refuses_invalid_container_identity(identity):
    row = Object(kind="provenance-pack", object_id="provenance-pack-" + identity)
    with pytest.raises(Conflict):
        _destination_object_path(source=row, destination_storage_prefix="archives/destination")


def test_actual_copy_owner_transfers_exact_received_container_and_its_format_assertions(
    tmp_path, monkeypatch
):
    from riverhog_archive_contracts.provenance_packing import PROVENANCE_PACK_FORMAT

    from tests.unit.test_archive_copy_jobs import _service

    with _pack_source(tmp_path, monkeypatch) as f:
        physical = _publish(f)
        ciphertext = f.actor._admitted.prepared.content
        with session_scope(f.case.factory) as session:
            upload = _copy(session, f)
            logical = f.source.sources[0].received(session)
            row = _catalog_small_archive_object(
                session=session,
                upload=upload,
                current=logical,
                object_order=0,
                verified_at=physical.completed_at,
            )
            identity = _archive_object_identity(row)
        _config, _archive, _source, destination, service = _service(tmp_path / "copy.sqlite3")
        state = {"received": False, "opened": 0}

        class Source:
            def iter_stored_archive_object(self, *, collection_id, object):
                assert collection_id == f.case.collection_id and object == identity
                state["opened"] += 1
                try:
                    yield ciphertext
                finally:
                    state["received"] = True

        copied = service._copy_small_immutable_object(
            collection_id=f.case.collection_id,
            destination_storage_prefix="archives/destination",
            source_store=Source(),
            destination_store=destination,
            source=row,
            identity=identity,
        )
        expected = "archives/destination/" + physical.relative_path
        assert copied.object_path == expected and copied.object_id == physical.object_id
        assert destination.objects[expected] == ciphertext
        assert (
            destination.object_metadata[expected]["riverhog-format"]
            == PROVENANCE_PACK_FORMAT + "+age"
        )
        assert state == {"received": True, "opened": 1}
