from __future__ import annotations

import hashlib
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_archive_contracts import PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackPublicationRecord as PackRecord,
)
from riverhog_core.domain.archive import SealedPackedProvenanceObject
from riverhog_core.services import archive_provenance_pack_writer as writer_module
from riverhog_core.services.archive_provenance_journal_checkpoint import (
    ArchiveProvenanceJournalSource as Journal,
)
from riverhog_core.services.archive_provenance_journal_checkpoint import ProvenanceJournalRange
from riverhog_core.services.archive_provenance_pack_writer import ArchiveProvenancePackWriter
from riverhog_core.services.archive_write_admission import _writer
from riverhog_protocol.errors import Conflict
from sqlalchemy import func, select

from tests.unit import test_archive_provenance_journal_writer as journal_writer_tests
from tests.unit.test_archive_finalizer_terminal_drain import _terminal
from tests.unit.test_archive_provenance_journal_checkpoint import (
    _JOURNAL,
    _OTHER,
    _journal_source,
    _stage_journal,
)
from tests.unit.test_archive_provenance_pack_checkpoint import _pack_source
from tests.unit.test_archive_volume_metadata_receiving import _count


@contextmanager
def _lose_ack(monkeypatch, phase, committed):
    with monkeypatch.context() as patch:
        patch.setattr(journal_writer_tests, "writer_module", writer_module)
        with journal_writer_tests._lose_ack(patch, phase, committed):
            yield


def _owner(f, *, grants=None):
    with session_scope(f.case.factory) as session:
        name = session.get(Upload, f.case.collection_id).archive_store
    binding = replace(f.case.service._archive_stores.require(name), immutable_writes=f.ports)
    config = replace(
        f.case.service._config,
        archive_write=f.grants if grants is None else grants,
        archive_scrypt_work_factor=1,
    )
    return ArchiveProvenancePackWriter(
        f.case.factory,
        collection_id=f.case.collection_id,
        config=config,
        archive_stores=ArchiveStoreRegistry({name: binding}),
        forward_guard=f.forward_guard,
    )


def _selection(f):
    return tuple(
        source.journal_range if isinstance(source, Journal) else source.object_id
        for source in f.source.sources
    )


def _associations(f, *, offset=0, size=None, journal_id=_JOURNAL):
    with session_scope(f.case.factory) as session:
        selected, _ = ProvenanceJournalRange.capture(
            session,
            f.case.collection_id,
            journal_id,
            offset=offset,
            size=len(b"accepted original journal bytes") if size is None else size,
        )
        source = Journal.load(session, f.case.collection_id, selected.plaintext_sha256)
        return source.received_association(session, selected)


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_ready_cohort_receives_each_original_and_one_actual_physical_effect(
    tmp_path, monkeypatch, mode
):
    with _pack_source(tmp_path, monkeypatch, mode) as f:
        owner = _owner(f)
        assert owner.advance(selected=_selection(f))
        assert not owner.has_pending and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            receipts = [source.received(session) for source in f.source.sources]
            assert all(isinstance(receipt, SealedPackedProvenanceObject) for receipt in receipts)
            assert len({receipt.pack_id for receipt in receipts}) == 1
        assert _associations(f) is not None
        assert not owner.advance(selected=_selection(f))
        assert f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("phase", ["report", "retirement", "association"])
@pytest.mark.parametrize("committed", [False, True])
def test_original_pack_and_extra_association_precede_new_configuration_and_selection(
    tmp_path, monkeypatch, phase, committed
):
    with _pack_source(tmp_path, monkeypatch) as f:
        body = b"accepted original journal bytes"
        _stage_journal(f, _OTHER, body + body)
        with session_scope(f.case.factory) as session:
            extra, _ = ProvenanceJournalRange.capture(
                session, f.case.collection_id, _OTHER, offset=len(body), size=len(body)
            )
        owner = _owner(f)
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                owner.advance(selected=(*_selection(f), extra))
        actor = owner._actor
        assert actor is not None and owner.has_pending
        response = actor._response_json
        assert response is not None
        owner._config = owner._archive_stores = None
        owner._forward_guard = lambda session: pytest.fail("fresh forward guard during receiving")
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).state = "orphaned"
        assert owner.advance(selected=("unavailable-new-selection",))
        assert not owner.has_pending and owner._actor is owner._source is None
        assert owner._associations == () and owner._passphrase is owner._scrypt_log_n is None
        assert _associations(f, journal_id=_OTHER, offset=len(body)) == _associations(f)
        assert actor._response_json == response
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0


@pytest.mark.parametrize("committed", [False, True])
def test_receipt_only_association_keeps_original_after_commit_uncertainty(
    tmp_path, monkeypatch, committed
):
    with _journal_source(tmp_path, monkeypatch) as f:
        owner = _owner(f)
        with session_scope(f.case.factory) as session:
            first, _ = ProvenanceJournalRange.capture(
                session, f.case.collection_id, _JOURNAL, offset=0, size=8
            )
            second, _ = ProvenanceJournalRange.capture(
                session, f.case.collection_id, _JOURNAL, offset=8, size=8
            )
        assert owner.advance(selected=(first,))
        with _lose_ack(monkeypatch, "association", committed):
            with pytest.raises(OSError):
                owner.advance(selected=(second,))
        assert owner.has_pending and owner._actor is None
        owner._config = owner._archive_stores = None
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).state = "orphaned"
        assert owner.advance(selected=()) and not owner.has_pending
        assert _associations(f, offset=8, size=8) == _associations(f, size=8)
        assert f.calls == {"observe": 1, "execute": 1}


def test_large_accepted_journal_keeps_single_object_layout_without_trial_encryption(
    tmp_path, monkeypatch
):
    with _journal_source(tmp_path, monkeypatch) as f:
        body = b"x" * PROVENANCE_JOURNAL_SEGMENT_BYTES_MAX
        _stage_journal(f, _OTHER, body)
        with session_scope(f.case.factory) as session:
            selected, _ = ProvenanceJournalRange.capture(
                session, f.case.collection_id, _OTHER, offset=0, size=len(body)
            )
        owner = _owner(f)
        assert owner.advance(selected=(selected,))
        receipt = _associations(f, journal_id=_OTHER, size=len(body))
        assert receipt is not None and not isinstance(receipt, SealedPackedProvenanceObject)
        assert receipt.plaintext_sha256 == hashlib.sha256(body).hexdigest()
        with session_scope(f.case.factory) as session:
            assert session.scalar(select(func.count()).select_from(PackRecord)) == 0
        assert f.calls == {"observe": 1, "execute": 1} and not owner.has_pending


def test_small_grant_splits_ready_work_without_limiting_total_logical_extent(tmp_path, monkeypatch):
    with _journal_source(tmp_path, monkeypatch) as f:
        selections = []
        for index in range(17):
            journal = f"{index + 100:064x}"
            body = bytes([index]) * 8192
            _stage_journal(f, journal, body)
            with session_scope(f.case.factory) as session:
                _writer(session)
                selected, _ = ProvenanceJournalRange.capture(
                    session, f.case.collection_id, journal, offset=0, size=len(body)
                )
                Journal.stage(
                    session,
                    f.case.collection_id,
                    journal_id=journal,
                    offset=0,
                    size=len(body),
                    grants=f.grants,
                    forward_guard=f.forward_guard,
                    expected_range=selected,
                )
            selections.append(selected)
        owner = _owner(f, grants=replace(f.grants, metadata_preparation_bytes=128 * 1024))
        pending = list(selections)
        while pending:
            before = len(pending)
            assert owner.advance(selected=tuple(pending))
            with session_scope(f.case.factory) as session:
                pending = [
                    item
                    for item in pending
                    if Journal.load(
                        session, f.case.collection_id, item.plaintext_sha256
                    ).received_association(session, item)
                    is None
                ]
            assert len(pending) < before and not owner.has_pending
        assert f.calls == {"observe": 9, "execute": 9} and _count(f.case) == 0


def test_unknown_physical_execution_keeps_original_and_terminal_receiving(tmp_path, monkeypatch):
    with _pack_source(tmp_path, monkeypatch) as f:
        owner = _owner(f)
        execute = f.ports.execute_write

        def unknown(invocation, *, content):
            return execute(invocation, content=content).model_copy(update={"execution": "unknown"})

        monkeypatch.setattr(f.ports, "execute_write", unknown)
        with pytest.raises(Conflict, match="execution remains unknown"):
            owner.advance(selected=_selection(f))
        actor = owner._actor
        assert actor is not None and owner.has_pending and _count(f.case) == 1
        with pytest.raises(Conflict, match="execution remains unknown"):
            owner.advance(selected=("unavailable",))
        terminal = _terminal(SimpleNamespace(case=f.case, grants=f.grants))
        with pytest.raises(Conflict, match="execution remains unknown"):
            owner.drain_terminal(terminal)
        assert owner._actor is actor and owner.has_pending and _count(f.case) == 1
        with pytest.raises(Conflict, match="stopped for its terminal request"):
            owner.advance(selected=())
        assert f.calls == {"observe": 1, "execute": 1}


@contextmanager
def _late_structures(tmp_path, monkeypatch):
    from riverhog_archive_contracts import provenance_structure_identity
    from riverhog_canonical_json import canonical_json_bytes
    from riverhog_core.catalog_models import (
        CollectionUploadProvenanceStructureRecord as StructureRecord,
    )

    from tests.unit.test_archive_provenance_structure_checkpoint import _structure_source

    with _structure_source(tmp_path, monkeypatch) as f:
        import json

        value = {**json.loads(f.source.publication.plaintext), "artifact_id": "f" * 64}
        raw = canonical_json_bytes(value)
        identity = provenance_structure_identity(raw)
        with session_scope(f.case.factory) as session:
            _writer(session)
            session.add(
                StructureRecord(
                    collection_id=f.case.collection_id,
                    object_id=identity.object_id,
                    kind=identity.kind,
                    relative_path=identity.relative_path,
                    content=raw,
                )
            )
        yield f, identity.object_id


def test_late_ready_structures_share_one_physical_effect_after_complete_closure(
    tmp_path, monkeypatch
):
    from riverhog_core.services.archive_provenance_structure_checkpoint import (
        ArchiveProvenanceStructureSource as Structure,
    )

    with _late_structures(tmp_path, monkeypatch) as (f, second):
        owner = _owner(f)
        assert not owner.advance() and f.calls == {"observe": 0, "execute": 0}
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).provenance_closure_validated = True
        assert owner.advance() and not owner.has_pending
        with session_scope(f.case.factory) as session:
            receipts = [
                Structure.load(session, f.case.collection_id, identity).received(session)
                for identity in (f.source.object_id, second)
            ]
        assert all(isinstance(receipt, SealedPackedProvenanceObject) for receipt in receipts)
        assert len({receipt.pack_id for receipt in receipts}) == 1
        assert not owner.advance() and f.calls == {"observe": 1, "execute": 1}
        assert _count(f.case) == 0


def test_late_structure_closure_rechecked_before_actual_physical_dispatch(tmp_path, monkeypatch):
    with _late_structures(tmp_path, monkeypatch) as (f, _):
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).provenance_closure_validated = True
        owner = _owner(f)
        original = ArchiveProvenancePublisher.publish_object

        def revoked(publisher, publication):
            with session_scope(f.case.factory) as session:
                session.get(Upload, f.case.collection_id).provenance_closure_validated = False
            return original(publisher, publication)

        with monkeypatch.context() as patch:
            patch.setattr(ArchiveProvenancePublisher, "publish_object", revoked)
            with pytest.raises(Conflict, match="closure is no longer validated"):
                owner.advance()
        actor = owner._actor
        assert owner.has_pending and actor is not None
        assert f.calls == {"observe": 0, "execute": 0}
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).provenance_closure_validated = True
        assert owner.advance() and not owner.has_pending
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0
