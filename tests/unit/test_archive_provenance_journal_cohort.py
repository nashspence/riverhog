from __future__ import annotations

from dataclasses import replace
from uuid import UUID

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.domain.archive import SealedPackedProvenanceObject
from riverhog_core.services.archive_provenance_pack_checkpoint import (
    ArchiveProvenancePackSource as PackSource,
)
from riverhog_core.services.archive_provenance_volume_checkpoint import (
    ArchiveProvenanceVolumeSource as VolumeSource,
)
from riverhog_core.services.archive_write_admission import _writer
from riverhog_core.services.immutable_archive_receiving import drain_original_immutable_report
from riverhog_protocol.errors import Conflict

from tests.unit.finalization_claim_fixtures import _different_claim, _replace_claim
from tests.unit.test_archive_provenance_journal_checkpoint import _stage_journal
from tests.unit.test_archive_provenance_journal_writer import _lose_ack
from tests.unit.test_archive_provenance_structure_checkpoint import _admit
from tests.unit.test_archive_provenance_volume_checkpoint import _volume_source
from tests.unit.test_archive_provenance_volume_finalizer import _orphan, _owner
from tests.unit.test_archive_volume_metadata_receiving import _count
from tests.unit.test_finalization_claim_readiness import _current_claim


def _journals(f, count, *, identical=False):
    for index in range(count):
        content = b"same exact journal" if identical else f"accepted journal {index}".encode()
        _stage_journal(f, UUID(int=index + 1).urn, content)


def _start(f, *, guard=None):
    owner = _owner(f, forward_guard=guard).owner
    assert owner.advance() and owner.advance()
    assert f.calls == {"observe": 1, "execute": 1}
    return owner


def _volumes(session, f, count):
    return [
        VolumeSource.load(session, f.case.collection_id, sequence, role="metadata")
        for sequence in range(1, count + 1)
    ]


@pytest.mark.parametrize("mode", ("direct", "http"))
@pytest.mark.parametrize("identical", (False, True))
def test_current_sealed_journal_cohort_receives_all_originals_before_any_cursor_progress(
    tmp_path, monkeypatch, mode, identical
):
    with _volume_source(tmp_path, monkeypatch, mode) as f:
        _journals(f, 4, identical=identical)
        owner = _start(f)
        assert owner.advance() and not owner.has_pending
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            originals = _volumes(session, f, 4)
            payloads = [volume.received_payload(session) for volume in originals]
            metadata = [volume.received(session) for volume in originals]
            assert all(
                isinstance(item, SealedPackedProvenanceObject) for item in payloads + metadata
            )
            assert len({item.pack_id for item in payloads + metadata}) == 1
            assert len({item.relative_path for item in payloads}) == (1 if identical else 4)
            assert len({item.relative_path for item in metadata}) == 4
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 1
        for sequence in range(1, 5):
            assert owner.advance()
            with session_scope(f.case.factory) as session:
                _writer(session)
                assert (
                    session.get(Upload, f.case.collection_id).provenance_archive_next_sequence
                    == sequence + 1
                )
                assert not originals[sequence - 1].commit_volume(session)
        assert not owner.advance()
        assert f.calls == {"observe": 2, "execute": 2}


@pytest.mark.parametrize("committed", (False, True))
@pytest.mark.parametrize("phase", ("report", "retirement"))
def test_cohort_lost_original_ack_is_received_after_claim_loss_without_reexecution(
    tmp_path, monkeypatch, committed, phase
):
    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 3)
        claim = _current_claim(f.case)
        owner = _start(f, guard=claim.guard)
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                owner.advance()
        assert owner.has_pending
        actor = owner._actor
        response = actor._response_json
        _replace_claim(f.case, _different_claim(claim))
        config, registry = owner._config, owner._archive_stores
        owner._config = owner._archive_stores = None
        assert owner.advance() and not owner.has_pending
        assert not actor.has_pending and actor._response_json == response
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 1
            for volume in _volumes(session, f, 3):
                assert volume.received_payload(session) is not None
                assert volume.received(session) is not None
        owner._config, owner._archive_stores = config, registry
        with pytest.raises(Conflict, match="original finalization claim"):
            owner.advance()


def test_late_metadata_failure_rolls_back_the_entire_cohort_before_original_retry(
    tmp_path, monkeypatch
):
    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 3)
        owner = _start(f)
        original = VolumeSource.apply_receipt

        def refuse(source, session, receipt):
            if source.sequence == 2:
                assert source.received_payload(session) is not None
                raise OSError("late original metadata refusal")
            original(source, session, receipt)

        with monkeypatch.context() as patch:
            patch.setattr(VolumeSource, "apply_receipt", refuse)
            with pytest.raises(OSError, match="late original metadata"):
                owner.advance()
        source = owner._source
        assert owner.has_pending and source is not None
        with session_scope(f.case.factory) as session:
            assert source.received(session) is None
            for volume in _volumes(session, f, 3):
                assert volume.received_payload(session) is volume.received(session) is None
        _orphan(f)
        assert owner.advance() and not owner.has_pending
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 1
            assert all(volume.received(session) is not None for volume in _volumes(session, f, 3))


@pytest.mark.parametrize("mode", ("direct", "http"))
def test_cold_cohort_report_receives_exact_sources_after_lost_forward_authority(
    tmp_path, monkeypatch, mode
):
    with _volume_source(tmp_path, monkeypatch, mode) as f:
        _journals(f, 3)
        _start(f)
        with session_scope(f.case.factory) as session:
            first = VolumeSource.stage_next(session, f.case.collection_id, grants=f.original_grants)
            source = first.pack_journal_cohort(session, grants=f.original_grants)
        assert isinstance(source, PackSource)
        from types import SimpleNamespace

        from riverhog_core.services.immutable_archive_admission import ImmutableArchiveAdmission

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
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).provenance_archive_next_sequence = 9
        assert drain_original_immutable_report(f.case.factory, f.case.collection_id)
        assert not drain_original_immutable_report(f.case.factory, f.case.collection_id)
        with session_scope(f.case.factory) as session:
            _writer(session)
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 9
            for volume in _volumes(session, f, 3):
                assert volume.received(session).stored_sha256 == response.result.stored_sha256
            with pytest.raises(Conflict):
                source.guard(session)
        assert f.calls == {"observe": 1, "execute": 2} and _count(f.case) == 0


def test_cohort_positive_data_does_not_retire_unknown_execution(tmp_path, monkeypatch):
    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 3)
        owner = _start(f)
        execute = f.ports.execute_write

        def unknown(invocation, *, content):
            return execute(invocation, content=content).model_copy(update={"execution": "unknown"})

        monkeypatch.setattr(f.ports, "execute_write", unknown)
        for _ in range(2):
            with pytest.raises(Conflict, match="execution remains unknown"):
                owner.advance()
            assert owner.has_pending and _count(f.case) == 1
        assert f.calls == {"observe": 2, "execute": 2}
        with session_scope(f.case.factory) as session:
            assert session.get(Upload, f.case.collection_id).provenance_archive_next_sequence == 1


@pytest.mark.parametrize("change", ("gap", "context", "reversed", "payload-after-metadata"))
def test_cohort_capture_rejects_changed_contiguous_original_plan(tmp_path, monkeypatch, change):
    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 3)
        _start(f)
        with session_scope(f.case.factory) as session:
            source = VolumeSource.stage_next(
                session, f.case.collection_id, grants=f.original_grants
            )
            packed = source.pack_journal_cohort(session, grants=f.original_grants)
            sources = list(packed.sources)
            if change == "gap":
                sources = sources[:2] + sources[4:]
            elif change == "context":
                sources[3] = replace(sources[3], source_json=sources[1].source_json)
            elif change == "reversed":
                sources = list(reversed(sources))
            else:
                sources[:2] = reversed(sources[:2])
            with pytest.raises(Conflict):
                PackSource.capture(session, tuple(sources), grants=f.original_grants)
        assert f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("boundary", ("preparation", "admission"))
def test_complete_cohort_rechecks_current_claim_before_provider_effect(
    tmp_path, monkeypatch, boundary
):
    from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission
    from riverhog_core.services.immutable_archive_preparation import ImmutableArchivePreparation

    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 3)
        claim = _current_claim(f.case)
        owner = _start(f, guard=claim.guard)
        owner_type, method = (
            (ArchiveWriteAdmission, "bind_epoch")
            if boundary == "preparation"
            else (ImmutableArchivePreparation, "prepare")
        )
        original = getattr(owner_type, method)

        def changed(current, *args, **kwargs):
            result = original(current, *args, **kwargs)
            _replace_claim(f.case, _different_claim(claim))
            return result

        with monkeypatch.context() as patch:
            patch.setattr(owner_type, method, changed)
            with pytest.raises(Conflict, match="original finalization claim"):
                owner.advance()
        assert owner.has_pending and f.calls == {"observe": 1, "execute": 1}
        assert _count(f.case) == 0
        _replace_claim(f.case, claim.claim_id)
        assert owner.advance() and not owner.has_pending
        assert f.calls == {"observe": 2, "execute": 2}


@pytest.mark.parametrize("identical", (False, True))
def test_cohort_reuses_received_journal_and_keeps_every_distinct_association(
    tmp_path, monkeypatch, identical
):
    from types import SimpleNamespace

    from tests.unit.test_archive_provenance_volume_finalizer import _journal_receipt

    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 4, identical=identical)
        owner = _start(f)
        with session_scope(f.case.factory) as session:
            first = VolumeSource.stage_next(session, f.case.collection_id, grants=f.original_grants)
        original = _journal_receipt(SimpleNamespace(**{**vars(f), "metadata": first}))
        assert f.calls == {"observe": 2, "execute": 2}
        assert owner.advance() and not owner.has_pending
        assert f.calls == {"observe": 3, "execute": 3}
        with session_scope(f.case.factory) as session:
            volumes = _volumes(session, f, 4)
            assert volumes[0].received_payload(session) == original
            assert not isinstance(original, SealedPackedProvenanceObject)
            for volume in volumes:
                assert isinstance(volume.received(session), SealedPackedProvenanceObject)
                payload = volume.received_payload(session)
                if identical:
                    assert payload == original
                else:
                    assert (payload == original) == (volume.sequence == 1)
        for _ in range(4):
            assert owner.advance()
        assert not owner.advance() and _count(f.case) == 0
        assert f.calls == {"observe": 3, "execute": 3}


def test_cohort_guard_keeps_each_selected_original_forward_permission(tmp_path, monkeypatch):
    with _volume_source(tmp_path, monkeypatch) as f:
        _journals(f, 3)
        _start(f)
        with session_scope(f.case.factory) as session:
            first = VolumeSource.stage_next(session, f.case.collection_id, grants=f.original_grants)
            packed = first.pack_journal_cohort(session, grants=f.original_grants)
            sources = list(packed.sources)

            def deny(_session):
                raise Conflict("selected original permission refused")

            sources[-1] = replace(sources[-1], forward_guard=deny)
            with pytest.raises(Conflict, match="selected original permission refused"):
                PackSource.capture(session, tuple(sources), grants=f.original_grants)
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0
