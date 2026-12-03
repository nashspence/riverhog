from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackPublicationRecord as Pack,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenanceVolumePublicationRecord as Volume,
)
from riverhog_core.domain.archive import SealedPackedProvenanceObject
from riverhog_core.services.archive_provenance_journal_checkpoint import (
    ArchiveProvenanceJournalSource as Journal,
)
from riverhog_core.services.archive_provenance_pack_checkpoint import (
    ArchiveProvenancePackSource as PackSource,
)
from riverhog_core.services.archive_provenance_volume_checkpoint import (
    ArchiveProvenanceVolumeSource as Source,
)
from riverhog_core.services.immutable_archive_receiving import drain_original_immutable_report
from riverhog_core.services.immutable_archive_writes import ImmutableArchiveWrites
from riverhog_protocol.errors import Conflict
from sqlalchemy import event

from tests.unit.test_archive_provenance_journal_checkpoint import _JOURNAL, _stage_journal
from tests.unit.test_archive_provenance_journal_writer import _lose_ack
from tests.unit.test_archive_provenance_structure_checkpoint import _admit
from tests.unit.test_archive_provenance_volume_checkpoint import _volume_source
from tests.unit.test_archive_provenance_volume_finalizer import _owner
from tests.unit.test_archive_provenance_volume_progress import _snapshot
from tests.unit.test_archive_volume_metadata_receiving import _count
from tests.unit.test_finalization_claim_readiness import _current_claim


@contextmanager
def _ready_metadata(
    tmp_path, monkeypatch, count=4, mode="direct", *, database_url=None, received_count=None
):
    with _volume_source(tmp_path, monkeypatch, mode, "journal", database_url=database_url) as f:
        claim = _current_claim(f.case)
        journals = [(_JOURNAL, b"original journal corpus")]
        for index in range(1, count):
            journal_id = f"urn:uuid:2{index:07x}-2222-4222-8222-222222222222"
            payload = f"accepted distinct journal {index}".encode()
            _stage_journal(f, journal_id, payload)
            journals.append((journal_id, payload))
        for journal_id, payload in journals[:received_count]:
            with session_scope(f.case.factory) as session:
                source = Journal.stage(
                    session,
                    f.case.collection_id,
                    journal_id=journal_id,
                    offset=0,
                    size=len(payload),
                    grants=f.original_grants,
                    forward_guard=claim.guard,
                )
            actor = ImmutableArchiveWrites(
                f.case.factory,
                source=source,
                epoch=f.epoch,
                grants=source.write_grants(f.original_grants),
                executor=f.ports,
                observer=f.ports,
            )
            ArchiveProvenancePublisher(
                object_store=actor, passphrase="fixture", scrypt_log_n=1
            ).publish_object(source.publication)
        with session_scope(f.case.factory) as session:
            current = Source.load(
                session, f.case.collection_id, 0, role="metadata", forward_guard=claim.guard
            )
            current.receive_journal_payload(session)
        yield SimpleNamespace(**{**vars(f), "metadata": current, "claim": claim})


def _capture(f):
    with session_scope(f.case.factory) as session:
        group = f.metadata.stage_ready_metadata_group(session, grants=f.original_grants)
        source = PackSource.capture(session, group, grants=f.original_grants)
    actor = ImmutableArchiveWrites(
        f.case.factory,
        source=source,
        epoch=f.epoch,
        grants=source.write_grants(f.original_grants),
        executor=f.ports,
        observer=f.ports,
    )
    return SimpleNamespace(
        **{
            **vars(f),
            "source": source,
            "actor": actor,
            "grants": source.write_grants(f.original_grants),
        }
    )


def _publish(f):
    received = f.actor.resume_original()
    if received is not None:
        return f.source.publication.sealed_receipt(received)
    return ArchiveProvenancePublisher(
        object_store=f.actor, passphrase="fixture", scrypt_log_n=1
    ).publish_object(f.source.publication)


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_received_journal_metadata_is_packed_without_advancing_unreceived_cursor(
    tmp_path, monkeypatch, mode
):
    with _ready_metadata(tmp_path, monkeypatch, mode=mode) as ready:
        before = _snapshot(ready)
        f = _capture(ready)
        assert len(f.source.sources) == 4 and _snapshot(f) == before
        calls = dict(f.calls)
        receipt = _publish(f)
        assert f.calls == {name: value + 1 for name, value in calls.items()}
        assert _snapshot(f) == before and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            cold = PackSource.load(session, f.case.collection_id, f.source.descriptor.identity)
            assert cold.received(session) == receipt
            with pytest.raises(Conflict, match="forward authority"):
                cold.guard(session)
            for source in cold.sources:
                logical = source.received(session)
                assert isinstance(logical, SealedPackedProvenanceObject)
                assert logical.pack_id == f.source.descriptor.identity
        # Only actual metadata receipts permit each original, ordered commit.
        for source in f.source.sources:
            with session_scope(f.case.factory) as session:
                expected = source.successor_context(session)
                assert source.commit_volume(session)
                upload = session.get(Upload, f.case.collection_id)
                assert upload.provenance_archive_next_sequence == source.sequence + 1
                assert upload.provenance_archive_hash_state == expected["hash_state"]
                assert not source.commit_volume(session)
        assert _snapshot(f)[0] == 4
        assert f.calls == {name: value + 1 for name, value in calls.items()}


@pytest.mark.parametrize("selection", ["gap", "reverse", "later", "revoked"])
def test_group_checks_exact_current_prefix_and_every_original_authority(
    tmp_path, monkeypatch, selection
):
    with _ready_metadata(tmp_path, monkeypatch) as ready:
        with session_scope(ready.case.factory) as session:
            group = ready.metadata.stage_ready_metadata_group(session, grants=ready.original_grants)
        if selection == "gap":
            group = (group[0], group[-1])
        elif selection == "reverse":
            group = tuple(reversed(group))
        elif selection == "later":
            group = group[1:]
        else:

            def denied(session):
                raise Conflict("selected metadata authority revoked")

            group = (*group[:-1], replace(group[-1], forward_guard=denied))
        calls = dict(ready.calls)
        with session_scope(ready.case.factory) as session:
            with pytest.raises(Conflict):
                PackSource.capture(session, group, grants=ready.original_grants)
        assert ready.calls == calls and _snapshot(ready)[0] == 0


@pytest.mark.parametrize("phase", ["report", "retirement"])
@pytest.mark.parametrize("committed", [False, True])
def test_group_original_receiving_does_not_reacquire_forward_authority(
    tmp_path, monkeypatch, phase, committed
):
    with _ready_metadata(tmp_path, monkeypatch) as ready:
        f = _capture(ready)
        calls = dict(f.calls)
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                _publish(f)
        assert f.actor.has_pending
        with session_scope(f.case.factory) as session:
            upload = session.get(Upload, f.case.collection_id)
            upload.state = upload.archive_phase = "orphaned"
        with monkeypatch.context() as patch:

            def forbidden(*args, **kwargs):
                raise AssertionError("receiving must use the original provider outcome")

            patch.setattr(ArchiveProvenancePublisher, "publish_object", forbidden)
            assert f.actor.resume_original() is not None
        assert not f.actor.has_pending and _count(f.case) == 0
        assert f.calls == {name: value + 1 for name, value in calls.items()}
        assert _snapshot(f)[0] == 0
        with session_scope(f.case.factory) as session:
            assert all(source.received(session) is not None for source in f.source.sources)


def test_cold_report_receives_the_original_metadata_pack_without_advancing_progress(
    tmp_path, monkeypatch
):
    with _ready_metadata(tmp_path, monkeypatch) as ready:
        f = _capture(ready)
        admitted, response = _admit(f)
        f.owner.report(admitted, response, apply_receipt=lambda *args: None)
        assert drain_original_immutable_report(f.case.factory, f.case.collection_id)
        assert not drain_original_immutable_report(f.case.factory, f.case.collection_id)
        with session_scope(f.case.factory) as session:
            assert all(source.received(session) is not None for source in f.source.sources)
        assert _snapshot(f)[0] == 0 and _count(f.case) == 0


def test_a_failed_later_logical_receiver_rolls_back_every_pack_receipt(tmp_path, monkeypatch):
    with _ready_metadata(tmp_path, monkeypatch) as ready:
        f = _capture(ready)
        original = Source.apply_receipt

        def interrupted(self, session, receipt):
            if self.sequence == 2:
                raise OSError("later original metadata receiver interrupted")
            return original(self, session, receipt)

        with monkeypatch.context() as patch:
            patch.setattr(Source, "apply_receipt", interrupted)
            with pytest.raises(OSError, match="later original"):
                _publish(f)
        assert f.actor.has_pending
        with session_scope(f.case.factory) as session:
            assert (
                session.get(Pack, (f.case.collection_id, f.source.descriptor.identity)).receipt_json
                is None
            )
            assert all(source.received(session) is None for source in f.source.sources)
        assert f.actor.resume_original() is not None
        assert not f.actor.has_pending and _count(f.case) == 0


def test_tampered_future_context_rejects_original_receiving(tmp_path, monkeypatch):
    with _ready_metadata(tmp_path, monkeypatch) as ready:
        f = _capture(ready)
        with session_scope(f.case.factory) as session:
            row = session.get(Volume, (f.case.collection_id, 2))
            value = json.loads(row.source_json)
            value["current_journal_offset"] += 1
            row.source_json = json.dumps(value, sort_keys=True, separators=(",", ":"))
            row.source_sha256 = hashlib.sha256(row.source_json.encode()).hexdigest()
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict):
                PackSource.load(session, f.case.collection_id, f.source.descriptor.identity)
        assert _snapshot(f)[0] == 0


def test_retained_corpus_finalizer_selects_one_pack_and_keeps_progress_separate(
    tmp_path, monkeypatch
):
    with _ready_metadata(tmp_path, monkeypatch) as f:
        owner = _owner(f, forward_guard=f.claim.guard).owner
        calls = dict(f.calls)
        assert owner.advance() and not owner.has_pending
        assert f.calls == {name: value + 1 for name, value in calls.items()}
        assert _snapshot(f)[0] == 0
        for sequence in range(4):
            assert owner.advance()
            assert _snapshot(f)[0] == sequence + 1
        assert not owner.advance()
        assert f.calls == {name: value + 1 for name, value in calls.items()}


def test_low_grant_keeps_the_existing_standalone_metadata_path(tmp_path, monkeypatch):
    with _ready_metadata(tmp_path, monkeypatch) as f:
        with session_scope(f.case.factory) as session:
            assert not f.metadata.stage_ready_metadata_group(
                session, grants=replace(f.original_grants, metadata_preparation_bytes=64 * 1024)
            )
        assert _snapshot(f)[0] == 0


@pytest.mark.parametrize("count", [1, 8, 32])
def test_group_selection_and_point_receiving_do_not_walk_published_prefixes(
    tmp_path, monkeypatch, count, record_property
):
    with _ready_metadata(tmp_path, monkeypatch, count=count) as f:
        statements = []
        offsets = []
        engine = f.case.factory.kw["bind"]

        def selected(connection, cursor, statement, parameters, context, executemany):
            if statement.lstrip().upper().startswith("SELECT"):
                statements.append(statement)
                offsets.append(context.compiled.statement._offset_clause)

        event.listen(engine, "before_cursor_execute", selected)
        try:
            with session_scope(f.case.factory) as session:
                group = f.metadata.stage_ready_metadata_group(session, grants=f.original_grants)
                if count > 1:
                    packed = PackSource.capture(session, group, grants=f.original_grants)
                    assert len(packed.sources) == count
                else:
                    assert not group
        finally:
            event.remove(engine, "before_cursor_execute", selected)
        record_property("members", count)
        record_property("selected_sql", len(statements))
        assert len(statements) <= 96 * count + 64
        assert all(offset is None for offset in offsets)
        assert _snapshot(f)[0] == 0


def test_group_stops_before_unreceived_payload_without_skipping_later_ready_data(
    tmp_path, monkeypatch
):
    with _ready_metadata(tmp_path, monkeypatch, received_count=2) as f:
        with session_scope(f.case.factory) as session:
            group = f.metadata.stage_ready_metadata_group(session, grants=f.original_grants)
            assert [source.sequence for source in group] == [0, 1]
            PackSource.capture(session, group, grants=f.original_grants)
        assert _snapshot(f)[0] == 0


def test_work_quantum_splits_and_continues_without_a_total_volume_limit(tmp_path, monkeypatch):
    with _ready_metadata(tmp_path, monkeypatch, count=20) as f:
        grants = replace(f.original_grants, metadata_preparation_bytes=128 * 1024)
        groups = []
        while True:
            with session_scope(f.case.factory) as session:
                current = Source.stage_next(
                    session, f.case.collection_id, grants=grants, forward_guard=f.claim.guard
                )
                if current is None:
                    break
                if current.received_payload(session) is None:
                    current.receive_journal_payload(session)
                group = current.stage_ready_metadata_group(session, grants=grants)
                assert 1 < len(group) <= 8
                physical = PackSource.capture(session, group, grants=grants)
            groups.append(tuple(source.sequence for source in group))
            actor = ImmutableArchiveWrites(
                f.case.factory,
                source=physical,
                epoch=f.epoch,
                grants=physical.write_grants(grants),
                executor=f.ports,
                observer=f.ports,
            )
            ArchiveProvenancePublisher(
                object_store=actor, passphrase="fixture", scrypt_log_n=1
            ).publish_object(physical.publication)
            for source in group:
                with session_scope(f.case.factory) as session:
                    assert source.commit_volume(session)
        assert [sequence for group in groups for sequence in group] == list(range(20))
        assert len(groups) > 1 and _snapshot(f)[0] == 20 and _count(f.case) == 0
