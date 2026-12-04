from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID

import pytest
from riverhog_archive_contracts import PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.domain.archive import SealedPackedProvenanceObject
from riverhog_core.services.archive_provenance_pack_checkpoint import (
    ArchiveProvenancePackSource as PackSource,
)
from riverhog_core.services.archive_provenance_volume_checkpoint import (
    ArchiveProvenanceVolumeSource as VolumeSource,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission, _writer
from riverhog_core.services.immutable_archive_preparation import ImmutableArchivePreparation
from riverhog_core.services.immutable_archive_receiving import drain_original_immutable_report
from riverhog_protocol.errors import Conflict
from sqlalchemy import event

from tests.unit.finalization_claim_fixtures import _different_claim, _replace_claim
from tests.unit.test_archive_provenance_journal_checkpoint import _stage_journal
from tests.unit.test_archive_provenance_journal_writer import _lose_ack
from tests.unit.test_archive_provenance_structure_checkpoint import _admit
from tests.unit.test_archive_provenance_volume_checkpoint import _received, _volume_source
from tests.unit.test_archive_provenance_volume_finalizer import _journal_receipt, _orphan, _owner
from tests.unit.test_archive_volume_metadata_receiving import _count
from tests.unit.test_finalization_claim_readiness import _current_claim


def _capture_pair(f):
    with session_scope(f.case.factory) as session:
        _writer(session)
        if f.metadata.document.payload.kind == "journal":
            payload = f.metadata.stage_journal_payload(session, grants=f.original_grants)
        else:
            payload = VolumeSource.load(session, f.case.collection_id, 0, role="bindings")
        source = f.metadata.pack_current_payload(session, payload, grants=f.original_grants)
    assert source is not None
    return SimpleNamespace(
        **{
            **vars(f),
            "source": source,
            "grants": source.write_grants(f.original_grants),
        }
    )


@pytest.mark.parametrize("mode", ("direct", "http"))
@pytest.mark.parametrize("kind", ("bindings", "journal"))
def test_current_unreceived_payload_and_metadata_share_one_received_physical_effect(
    tmp_path, monkeypatch, mode, kind
):
    with _volume_source(tmp_path, monkeypatch, mode, kind) as f:
        owner = _owner(f).owner
        assert owner.advance()
        with session_scope(f.case.factory) as session:
            payload = f.metadata.received_payload(session)
            metadata = f.metadata.received(session)
            assert isinstance(payload, SealedPackedProvenanceObject)
            assert isinstance(metadata, SealedPackedProvenanceObject)
            assert payload.pack_id == metadata.pack_id
            assert payload.relative_path != metadata.relative_path
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 0
        assert f.calls == {"observe": 1, "execute": 1}
        assert not owner.has_pending
        assert owner.advance()
        assert _received(f, "metadata") == metadata
        with session_scope(f.case.factory) as session:
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 1
        assert f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("change", ("metadata-only", "reversed", "different-bytes", "cursor"))
def test_pair_capture_requires_both_exact_current_sources(tmp_path, monkeypatch, change):
    with _volume_source(tmp_path, monkeypatch) as f:
        with session_scope(f.case.factory) as session:
            _writer(session)
            payload = VolumeSource.load(session, f.case.collection_id, 0, role="bindings")
            if change == "different-bytes":
                payload = replace(
                    payload, publication=replace(payload.publication, plaintext=b"other")
                )
            elif change == "cursor":
                session.get(Upload, f.case.collection_id).provenance_archive_next_sequence = 9
                session.flush()
            sources = (payload, f.metadata)
            if change == "metadata-only":
                sources = (f.metadata,)
            elif change == "reversed":
                sources = (f.metadata, payload)
            with pytest.raises(Conflict):
                PackSource.capture(session, sources, grants=f.original_grants)
        assert f.calls == {"observe": 0, "execute": 0} and _count(f.case) == 0


@pytest.mark.parametrize("kind", ("bindings", "journal"))
def test_metadata_receiving_failure_rolls_back_payload_and_keeps_original_actor(
    tmp_path, monkeypatch, kind
):
    with _volume_source(tmp_path, monkeypatch, kind=kind) as f:
        owner = _owner(f).owner
        apply = VolumeSource.apply_receipt

        def refuse_metadata(source, session, receipt):
            if source.role == "metadata":
                assert source.received_payload(session) is not None
                raise OSError("original metadata acknowledgement refused")
            apply(source, session, receipt)

        with monkeypatch.context() as patch:
            patch.setattr(VolumeSource, "apply_receipt", refuse_metadata)
            with pytest.raises(OSError, match="acknowledgement refused"):
                owner.advance()
        actor, source = owner._actor, owner._source
        response = actor._response_json
        assert owner.has_pending and actor.has_pending and response is not None
        with session_scope(f.case.factory) as session:
            assert source.received(session) is None
            assert f.metadata.received_payload(session) is f.metadata.received(session) is None
        owner._config = owner._archive_stores = None
        _orphan(f)
        assert owner.advance() and not owner.has_pending
        assert actor._response_json == response and not actor.has_pending
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            assert isinstance(f.metadata.received_payload(session), SealedPackedProvenanceObject)
            assert isinstance(f.metadata.received(session), SealedPackedProvenanceObject)
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 0


@pytest.mark.parametrize("kind", ("bindings", "journal"))
@pytest.mark.parametrize("phase", ("report", "retirement"))
@pytest.mark.parametrize("committed", (False, True))
def test_pair_original_receiving_survives_lost_ack_without_new_forward_inputs(
    tmp_path, monkeypatch, kind, phase, committed
):
    with _volume_source(tmp_path, monkeypatch, kind=kind) as f:
        owner = _owner(f).owner
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                owner.advance()
        actor = owner._actor
        response = actor._response_json
        assert owner.has_pending and response is not None
        owner._config = owner._archive_stores = None
        lease = _orphan(f)

        def forbidden(*args, **kwargs):
            raise AssertionError("original receiving must not encrypt or dispatch again")

        with monkeypatch.context() as patch:
            patch.setattr(ArchiveProvenancePublisher, "publish_object", forbidden)
            assert owner.advance()
        assert not owner.has_pending and not actor.has_pending
        assert actor._response_json == response and _count(f.case) == 0
        assert f.calls == {"observe": 1, "execute": 1}
        with session_scope(f.case.factory) as session:
            upload = session.get(Upload, f.case.collection_id)
            assert upload.state == "orphaned" and upload.lease_expires_at == lease
            assert upload.provenance_archive_next_sequence == 0
            assert isinstance(f.metadata.received_payload(session), SealedPackedProvenanceObject)
            assert isinstance(f.metadata.received(session), SealedPackedProvenanceObject)


def _cold_pair_receiving(f):
    pair = _capture_pair(f)
    admitted, response = _admit(pair)
    pair.owner.report(admitted, response, apply_receipt=lambda *args: None)
    lease = _orphan(f)
    with session_scope(f.case.factory) as session:
        session.get(Upload, f.case.collection_id).provenance_archive_next_sequence = 9
    assert drain_original_immutable_report(f.case.factory, f.case.collection_id)
    assert not drain_original_immutable_report(f.case.factory, f.case.collection_id)
    with session_scope(f.case.factory) as session:
        for receipt in (f.metadata.received_payload(session), f.metadata.received(session)):
            assert isinstance(receipt, SealedPackedProvenanceObject)
            assert receipt.stored_sha256 == response.result.stored_sha256
        upload = session.get(Upload, f.case.collection_id)
        assert upload.state == "orphaned" and upload.lease_expires_at == lease
        assert upload.provenance_archive_next_sequence == 9
    with session_scope(f.case.factory) as session:
        _writer(session)
        with pytest.raises(Conflict):
            pair.source.guard(session)
    assert f.calls == {"observe": 0, "execute": 1} and _count(f.case) == 0


@pytest.mark.parametrize("mode", ("direct", "http"))
@pytest.mark.parametrize("kind", ("bindings", "journal"))
def test_cold_pair_receiving_after_forward_loss_preserves_cursor_and_original_proofs(
    tmp_path, monkeypatch, mode, kind
):
    with _volume_source(tmp_path, monkeypatch, mode, kind) as f:
        _cold_pair_receiving(f)


@pytest.mark.parametrize("kind", ("bindings", "journal"))
def test_positive_pair_data_does_not_close_unknown_execution(tmp_path, monkeypatch, kind):
    with _volume_source(tmp_path, monkeypatch, kind=kind) as f:
        owner = _owner(f).owner
        execute = f.ports.execute_write

        def unknown(invocation, *, content):
            return execute(invocation, content=content).model_copy(update={"execution": "unknown"})

        monkeypatch.setattr(f.ports, "execute_write", unknown)
        for _ in range(2):
            with pytest.raises(Conflict, match="execution remains unknown"):
                owner.advance()
            assert owner.has_pending and _count(f.case) == 1
        with pytest.raises(Conflict, match="unresolved provider writes"):
            _owner(f).owner.advance()
        assert f.calls == {"observe": 1, "execute": 1}
        with session_scope(f.case.factory) as session:
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 0


@pytest.mark.parametrize("reason", ("grant", "full-frame"))
def test_nonfitting_pair_keeps_standalone_path_before_any_encryption(tmp_path, monkeypatch, reason):
    content = b"x" * (PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX if reason == "full-frame" else 16)
    with _volume_source(tmp_path, monkeypatch, kind="journal", journal_content=content) as f:
        grants = f.original_grants
        if reason == "grant":
            grants = replace(grants, metadata_preparation_bytes=64 * 1024)
        with session_scope(f.case.factory) as session:

            def forbidden(*args, **kwargs):
                raise AssertionError("nonfitting route must not revalidate a large cohort payload")

            with monkeypatch.context() as patch:
                patch.setattr(VolumeSource, "_forward", forbidden)
                assert f.metadata.pack_journal_cohort(session, grants=grants) is None
            payload = f.metadata.stage_journal_payload(session, grants=grants)
            assert f.metadata.pack_current_payload(session, payload, grants=grants) is None
        assert f.calls == {"observe": 0, "execute": 0}
        f.original_grants = grants
        owner = _owner(f).owner
        assert owner.advance() and owner.advance() and owner.advance()
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            assert f.metadata.received_payload(session).plaintext_bytes == len(content)


def test_received_journal_keeps_original_receipt_and_is_not_repacked(tmp_path, monkeypatch):
    with _volume_source(tmp_path, monkeypatch, kind="journal") as f:
        original = _journal_receipt(f)
        owner = _owner(f).owner
        assert owner.advance()
        assert f.calls == {"observe": 1, "execute": 1}
        with session_scope(f.case.factory) as session:
            assert f.metadata.received_payload(session) == original
            assert f.metadata.received(session) is None
        assert owner.advance() and owner.advance()
        assert f.calls == {"observe": 2, "execute": 2}
        with session_scope(f.case.factory) as session:
            assert f.metadata.received_payload(session) == original
            assert not isinstance(f.metadata.received(session), SealedPackedProvenanceObject)


@pytest.mark.parametrize("kind", ("bindings", "journal"))
@pytest.mark.parametrize("boundary", ("preparation", "admission"))
def test_pair_rechecks_original_claim_after_both_sources_were_selected(
    tmp_path, monkeypatch, kind, boundary
):
    with _volume_source(tmp_path, monkeypatch, kind=kind) as f:
        claim = _current_claim(f.case)
        owner = _owner(f, forward_guard=claim.guard).owner
        owner_type, method = (
            (ArchiveWriteAdmission, "bind_epoch")
            if boundary == "preparation"
            else (ImmutableArchivePreparation, "prepare")
        )
        advance = getattr(owner_type, method)

        def changed(original, *args, **kwargs):
            result = advance(original, *args, **kwargs)
            _replace_claim(f.case, _different_claim(claim))
            return result

        with monkeypatch.context() as patch:
            patch.setattr(owner_type, method, changed)
            with pytest.raises(Conflict, match="original finalization claim"):
                owner.advance()
        assert owner.has_pending and f.calls == {"observe": 0, "execute": 0}
        assert _count(f.case) == 0
        _replace_claim(f.case, claim.claim_id)
        assert owner.advance() and not owner.has_pending
        assert f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("count", (1, 8, 32))
@pytest.mark.parametrize("metadata_grant", (128 * 1024, None))
def test_complete_volume_traversal_has_linear_physical_and_point_work(
    tmp_path, monkeypatch, count, metadata_grant, record_property
):
    with _volume_source(tmp_path, monkeypatch) as f:
        if metadata_grant is not None:
            f.original_grants = replace(
                f.original_grants, metadata_preparation_bytes=metadata_grant
            )
        for index in range(count):
            _stage_journal(f, UUID(int=index + 1).urn, f"accepted journal {index}".encode())
        owner = _owner(f).owner
        queries = {"all": 0, "full_plan": 0, "point": 0}
        engine = f.case.factory.kw["bind"]

        def capture(_conn, _cursor, statement, _parameters, _context, _many):
            queries["all"] += 1
            prefix = statement.lower().partition("from")[0]
            if prefix.lstrip().startswith("select"):
                if "collection_upload_provenance_pack_publications.source_json" in prefix:
                    queries["full_plan"] += 1
                if "collection_upload_provenance_packed_objects.object_id" in prefix:
                    queries["point"] += 1

        volumes = count + 1
        event.listen(engine, "before_cursor_execute", capture)
        try:
            steps = 0
            while owner.advance():
                assert not owner.has_pending
                steps += 1
                assert steps <= 2 * volumes
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert f.calls["observe"] == f.calls["execute"]
        if metadata_grant is None:
            assert f.calls["execute"] == 2
        else:
            assert 2 <= f.calls["execute"] <= volumes
            if count > 1:
                assert f.calls["execute"] < volumes
        assert _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            assert (
                session.get(Upload, f.case.collection_id).provenance_archive_next_sequence
                == volumes
            )
        assert 0 < queries["full_plan"] <= 16 * f.calls["execute"]
        assert 0 < queries["point"] <= 40 * volumes
        assert queries["all"] <= 1000 * volumes
        for name, value in queries.items():
            record_property("current_pair_" + name, value)
        record_property("current_pair_volumes", volumes)
        record_property("physical_publications", f.calls["execute"])
