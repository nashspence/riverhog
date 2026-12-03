from __future__ import annotations

import json
import threading
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_age import decrypt_age_scrypt
from riverhog_archive_contracts import provenance_structure_identity
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core import archive_provenance as publication_module
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_archive_write_models import ArchiveWritePreparationRecord
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceStructureRecord as Structure
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.services import archive_provenance_encoding as encoding_module
from riverhog_core.services.archive_construction_retention import ArchiveConstructionRetention
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource as Source,
)
from riverhog_core.services.archive_provenance_structure_writer import (
    ArchiveProvenanceStructureWriter,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission
from riverhog_core.services.physical_execution import PhysicalExecutionKey, PhysicalExecutionOwner
from riverhog_core.throughput import ArchiveTransferResources, TransferConcurrencyGate
from riverhog_protocol.errors import Conflict, ServiceUnavailable
from sqlalchemy import select, text

from tests.unit.test_archive_provenance_journal_writer import _lose_ack
from tests.unit.test_archive_provenance_publication import _case as _format_case
from tests.unit.test_archive_provenance_structure_checkpoint import _received, _structure_source
from tests.unit.test_archive_volume_metadata_receiving import _count

_KINDS = ("history", "record-page", "source-proof")


def _owner(f):
    with session_scope(f.case.factory) as session:
        name = session.get(Upload, f.case.collection_id).archive_store
    binding = replace(
        f.case.service._archive_stores.require(name),
        immutable_objects=f.physical,
        immutable_writes=f.ports,
    )
    config = replace(f.case.service._config, archive_write=f.grants)
    registry = ArchiveStoreRegistry({name: binding})
    owner = ArchiveProvenanceStructureWriter(
        f.case.factory,
        collection_id=f.case.collection_id,
        config=config,
        archive_stores=registry,
        forward_guard=f.forward_guard,
    )
    return SimpleNamespace(
        owner=owner, config=config, registry=registry, name=name, binding=binding
    )


def _closure(f, value=True):
    with session_scope(f.case.factory) as session:
        session.get(Upload, f.case.collection_id).provenance_closure_validated = value


def _orphan(f):
    with session_scope(f.case.factory) as session:
        upload = session.get(Upload, f.case.collection_id)
        upload.state = upload.archive_phase = "orphaned"
        return upload.lease_expires_at


def _advance(owner, f):
    return owner.advance(selected_object_id=f.source.object_id)


@pytest.mark.parametrize("kind", _KINDS)
@pytest.mark.parametrize("mode", ("direct", "http"))
def test_actual_retained_structure_writer_preserves_exact_original_receipt(
    tmp_path, monkeypatch, kind, mode
):
    with _structure_source(tmp_path, monkeypatch, kind, mode) as f:
        original = _owner(f)
        assert _advance(original.owner, f)
        assert _received(f) is not None and not original.owner.has_pending
        assert not _advance(original.owner, f)
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0


@pytest.mark.parametrize("kind", _KINDS)
@pytest.mark.parametrize("phase", ("report", "retirement"))
@pytest.mark.parametrize("committed", (False, True))
def test_original_structure_actor_precedes_new_key_config_target_and_selection_after_reply_loss(
    tmp_path, monkeypatch, kind, phase, committed
):
    with _structure_source(tmp_path, monkeypatch, kind) as f:
        original = _owner(f)
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                _advance(original.owner, f)
        actor = original.owner._actor
        response = actor._response_json
        assert original.owner.has_pending and response is not None
        original.owner._config = original.owner._archive_stores = None
        lease = _orphan(f)

        def forbidden(*args, **kwargs):
            raise AssertionError("original structural receiving precedes fresh publisher authority")

        original.owner._forward_guard = forbidden
        with monkeypatch.context() as patch:
            patch.setattr(ArchiveProvenancePublisher, "publish_object", forbidden)
            assert original.owner.advance(selected_object_id="another-source")
        assert not original.owner.has_pending and actor._response_json == response
        assert original.owner._source is original.owner._actor is None
        assert original.owner._passphrase is original.owner._scrypt_log_n is None
        assert _received(f) is not None and _count(f.case) == 0
        assert f.calls == {"observe": 1, "execute": 1}
        with session_scope(f.case.factory) as session:
            upload = session.get(Upload, f.case.collection_id)
            assert upload.state == "orphaned" and upload.lease_expires_at == lease


@pytest.mark.parametrize("kind", _KINDS)
def test_unknown_structural_execution_stays_with_original_actor_and_blocks_fresh_selection(
    tmp_path, monkeypatch, kind
):
    with _structure_source(tmp_path, monkeypatch, kind) as f:
        original = _owner(f)
        execute = f.ports.execute_write

        def unknown(invocation, *, content):
            return execute(invocation, content=content).model_copy(update={"execution": "unknown"})

        monkeypatch.setattr(f.ports, "execute_write", unknown)
        with pytest.raises(Conflict, match="execution remains unknown"):
            _advance(original.owner, f)
        actor = original.owner._actor
        assert original.owner.has_pending and _count(f.case) == 1
        with pytest.raises(Conflict, match="execution remains unknown"):
            _advance(original.owner, f)
        with pytest.raises(Conflict, match="unresolved provider writes"):
            _advance(_owner(f).owner, f)
        assert original.owner._actor is actor and f.calls == {"observe": 1, "execute": 1}


def _cold_and_live(f, monkeypatch):
    original = _owner(f)
    with _lose_ack(monkeypatch, "report", True):
        with pytest.raises(OSError, match="injected journal writer"):
            _advance(original.owner, f)
    _orphan(f)
    cold = _owner(f).owner
    cold._config = cold._archive_stores = None
    assert cold.advance() and _count(f.case) == 0
    original.owner._config = original.owner._archive_stores = None
    assert original.owner.advance() and not original.owner.has_pending
    assert _received(f) is not None and f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("kind", _KINDS)
def test_cold_and_live_structure_writers_converge_on_original_closed_fact(
    tmp_path, monkeypatch, kind
):
    with _structure_source(tmp_path, monkeypatch, kind) as f:
        _cold_and_live(f, monkeypatch)


@pytest.mark.parametrize("kind", _KINDS)
def test_default_structural_selection_waits_for_closure_but_exact_early_source_keeps_caller_guard(
    tmp_path, monkeypatch, kind
):
    with _structure_source(tmp_path, monkeypatch, kind) as f:
        original = _owner(f)
        assert not original.owner.advance()
        assert f.calls == {"observe": 0, "execute": 0}
        assert _advance(original.owner, f)
        assert not original.owner.advance() and _received(f) is not None


def _complete_all(f):
    with session_scope(f.case.factory) as session:
        session.get(Upload, f.case.collection_id).provenance_closure_validated = True
        for kind in ("record-page", "source-proof"):
            publication, *_ = _format_case(kind)
            identity = provenance_structure_identity(publication.plaintext)
            session.add(
                Structure(
                    collection_id=f.case.collection_id,
                    object_id=identity.object_id,
                    kind=identity.kind,
                    relative_path=identity.relative_path,
                    content=publication.plaintext,
                )
            )
    original = _owner(f)
    seen = []
    for _ in range(3):
        assert original.owner.advance() and not original.owner.has_pending
        with session_scope(f.case.factory) as session:
            rows = list(
                session.scalars(
                    select(Structure)
                    .where(
                        Structure.collection_id == f.case.collection_id,
                        Structure.receipt_json.is_not(None),
                    )
                    .order_by(Structure.object_id)
                )
            )
            assert len(rows) == len(seen) + 1
            current = [r.object_id for r in rows]
            assert current[:-1] == seen
            seen = current
    assert not original.owner.advance()
    assert _count(f.case) == 0 and f.calls == {"observe": 3, "execute": 3}


@pytest.mark.parametrize("mode", ("direct", "http"))
def test_pending_structure_selection_visits_each_staged_kind_once(tmp_path, monkeypatch, mode):
    with _structure_source(tmp_path, monkeypatch, mode=mode) as f:
        _complete_all(f)


def test_actual_pending_selection_uses_its_partial_index_after_published_prefix(
    tmp_path, monkeypatch
):
    with _structure_source(tmp_path, monkeypatch) as f:
        _closure(f)
        original = _owner(f)
        assert original.owner.advance()
        with session_scope(f.case.factory) as session:
            plan = list(
                session.execute(
                    text(
                        "EXPLAIN QUERY PLAN SELECT object_id "
                        "FROM collection_upload_provenance_structure "
                        "WHERE collection_id = :cid AND receipt_json IS NULL "
                        "ORDER BY object_id LIMIT 1"
                    ),
                    {"cid": f.case.collection_id},
                )
            )
        assert any("ix_upload_structure_publication" in row[-1] for row in plan)
        assert not original.owner.advance() and f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("change", ("capability", "incarnation"))
def test_new_structural_effect_requires_exact_selected_explicit_ports(
    tmp_path, monkeypatch, change
):
    with _structure_source(tmp_path, monkeypatch) as f:
        original = _owner(f)
        binding = replace(
            original.binding,
            **(
                {"immutable_writes": None}
                if change == "capability"
                else {"incarnation_id": "f" * 64}
            ),
        )
        original.owner._archive_stores = ArchiveStoreRegistry({original.name: binding})
        with pytest.raises(ServiceUnavailable):
            _advance(original.owner, f)
        assert not original.owner.has_pending and _count(f.case) == 0
        assert f.calls == {"observe": 0, "execute": 0}


@pytest.mark.parametrize("kind", _KINDS)
def test_structure_source_and_actual_preparation_share_one_operator_grant(
    tmp_path, monkeypatch, kind
):
    with _structure_source(tmp_path, monkeypatch, kind) as f:
        original = _owner(f)
        small = replace(f.grants, metadata_preparation_bytes=f.source.reserved_source_bytes)
        original.owner._config = replace(original.config, archive_write=small)
        with pytest.raises(Conflict, match="source exceeds its preparation grant"):
            _advance(original.owner, f)
        assert not original.owner.has_pending and f.calls == {"observe": 0, "execute": 0}
        original.owner._config = original.config
        assert _advance(original.owner, f)
        with session_scope(f.case.factory) as session:
            source = Source.load(session, f.case.collection_id, f.source.object_id)
            assert source.publication == f.source.publication
            prepared = session.scalar(
                select(ArchiveWritePreparationRecord).where(
                    ArchiveWritePreparationRecord.collection_id == f.case.collection_id
                )
            )
            retained = len(prepared.preparation_json.encode()) + len(
                prepared.identity_json.encode()
            )
            assert json.loads(prepared.preparation_json)["capacity_bytes"] == (
                f.grants.metadata_preparation_bytes - source.reserved_source_bytes
            )
            assert retained + source.reserved_source_bytes <= f.grants.metadata_preparation_bytes
        assert f.calls == {"observe": 1, "execute": 1} and _count(f.case) == 0


@pytest.mark.parametrize("change", ("caller", "closure"))
def test_structural_current_authority_is_rechecked_before_new_original_actor(
    tmp_path, monkeypatch, change
):
    with _structure_source(tmp_path, monkeypatch) as f:
        original = _owner(f)
        _closure(f)
        if change == "caller":

            def refuse(session):
                raise Conflict("injected current structural authority refusal")

            original.owner._forward_guard = refuse
        else:
            bind = ArchiveWriteAdmission.bind_epoch

            def revoke(self, collection_id, *, guard):
                _closure(f, False)
                return bind(self, collection_id, guard=guard)

            monkeypatch.setattr(ArchiveWriteAdmission, "bind_epoch", revoke)
        with pytest.raises(Conflict, match="authority refusal|closure is no longer validated"):
            original.owner.advance()
        assert not original.owner.has_pending and f.calls == {"observe": 0, "execute": 0}


@contextmanager
def _paired_owner(f, *, gate=2, **limits):
    original = _owner(f)
    config = replace(
        original.config,
        archive_execution=replace(original.config.archive_execution, **limits),
    )
    execution = PhysicalExecutionOwner(config.archive_execution)
    retention = ArchiveConstructionRetention(config.archive_execution)
    resources = replace(
        ArchiveTransferResources.from_tuning(config.throughput_tuning),
        age_derivations=TransferConcurrencyGate(gate),
    )
    original.owner = ArchiveProvenanceStructureWriter(
        f.case.factory,
        collection_id=f.case.collection_id,
        config=config,
        archive_stores=original.registry,
        forward_guard=f.forward_guard,
        execution=execution,
        retention=retention,
        resources=resources,
    )
    original.execution, original.retention, original.resources = execution, retention, resources
    try:
        yield original
    finally:
        execution.close()


def _stage_pair(f):
    _closure(f)
    publication, *_ = _format_case("record-page")
    identity = provenance_structure_identity(publication.plaintext)
    with session_scope(f.case.factory) as session:
        session.add(
            Structure(
                collection_id=f.case.collection_id,
                object_id=identity.object_id,
                kind=identity.kind,
                relative_path=identity.relative_path,
                content=publication.plaintext,
            )
        )
    with session_scope(f.case.factory) as session:
        return tuple(
            session.scalars(
                select(Structure.object_id)
                .where(Structure.collection_id == f.case.collection_id)
                .order_by(Structure.object_id)
            )
        )


def _received_ids(f):
    with session_scope(f.case.factory) as session:
        return tuple(
            session.scalars(
                select(Structure.object_id)
                .where(
                    Structure.collection_id == f.case.collection_id,
                    Structure.receipt_json.is_not(None),
                )
                .order_by(Structure.object_id)
            )
        )


@pytest.mark.parametrize("mode", ("direct", "http"))
def test_fixed_pair_overlaps_real_encoding_but_receives_serial_provider_effects(
    tmp_path, monkeypatch, mode, *, database_url=None
):
    with _structure_source(tmp_path, monkeypatch, mode=mode, database_url=database_url) as f:
        expected = _stage_pair(f)
        with _paired_owner(f) as original:
            lock = threading.Lock()
            rendezvous = threading.Barrier(2)
            active = peak = 0
            calls = []
            encrypt = publication_module.encrypt_age_scrypt
            gate = original.resources.age_derivations

            def overlapping(content, passphrase, *, log_n):
                nonlocal active, peak
                with lock:
                    active += 1
                    peak = max(peak, active)
                    calls.append((content, log_n))
                    assert gate._semaphore._value == 0 or active == 1
                try:
                    rendezvous.wait(timeout=10)
                    result = encrypt(content, passphrase, log_n=log_n)
                    assert decrypt_age_scrypt(result, passphrase) == content
                    return result
                finally:
                    with lock:
                        active -= 1

            monkeypatch.setattr(publication_module, "encrypt_age_scrypt", overlapping)
            monkeypatch.setattr(encoding_module, "encrypt_age_scrypt", overlapping)
            execute = f.ports.execute_write
            effects = []

            def ordered(invocation, *, content):
                assert gate._semaphore._value >= 1
                assert len(_received_ids(f)) == len(effects)
                effects.append(invocation.operation.request.object_path)
                return execute(invocation, content=content)

            monkeypatch.setattr(f.ports, "execute_write", ordered)
            assert original.owner.advance() and not original.owner.has_pending
            assert _received_ids(f) == expected
            assert len(calls) == 2 and peak == 2 and {log_n for _, log_n in calls} == {1}
            assert len({content for content, _ in calls}) == 2
            assert len(effects) == 2 and f.calls == {"observe": 2, "execute": 2}
            assert not original.execution.has_unreceived_work()
            assert original.retention._counts[False] == 0 and _count(f.case) == 0
            assert original.owner._passphrase is original.owner._scrypt_log_n is None
            assert not original.owner.advance()


@pytest.mark.parametrize(
    "limit", ("gate", "workers", "target-workers", "retention", "target-retention", "exact")
)
def test_serial_capacity_and_exact_selection_never_start_extra_encoding(
    tmp_path, monkeypatch, limit
):
    values = {
        "workers": {"forward_workers": 1},
        "target-workers": {"forward_workers_per_target": 1},
        "retention": {"retained_constructions": 1},
        "target-retention": {"retained_constructions_per_target": 1},
    }.get(limit, {})
    with _structure_source(tmp_path, monkeypatch) as f:
        expected = _stage_pair(f)
        with _paired_owner(f, gate=1 if limit == "gate" else 2, **values) as original:

            def forbidden(*args, **kwargs):
                raise AssertionError("serial capacity must not construct a child encoding")

            monkeypatch.setattr(encoding_module, "encrypt_age_scrypt", forbidden)
            selected = expected[0] if limit == "exact" else None
            assert original.owner.advance(selected_object_id=selected)
            assert _received_ids(f) == expected[:1] and not original.owner.has_pending
            assert f.calls == {"observe": 1, "execute": 1}
            assert original.retention._counts[False] == 0


@pytest.mark.parametrize("capacity", ("physical", "retention"))
def test_runtime_capacity_refusal_falls_back_without_extra_kdf_or_leaked_charge(
    tmp_path, monkeypatch, capacity
):
    with _structure_source(tmp_path, monkeypatch) as f:
        expected = _stage_pair(f)
        with _paired_owner(
            f, forward_workers_per_target=2, retained_constructions_per_target=2
        ) as original:
            target = original.binding.incarnation_id
            reservations = []
            for number in range(2):
                key = PhysicalExecutionKey(
                    f.case.collection_id + 10 + number, "f" * 63 + str(number)
                )
                if capacity == "physical":
                    assert (
                        original.execution.try_submit(
                            key, target_incarnation=target, terminal=False, owner=f, work=lambda: 1
                        )
                        == "submitted"
                    )
                else:
                    item = original.retention.try_retain(key, target_incarnation=target, owner=f)
                    assert not isinstance(item, str)
                    reservations.append(item)

            def forbidden(*args, **kwargs):
                raise AssertionError("capacity refusal must perform no child KDF")

            monkeypatch.setattr(encoding_module, "encrypt_age_scrypt", forbidden)
            assert original.owner.advance() and not original.owner.has_pending
            assert _received_ids(f) == expected[:1]
            if capacity == "physical":
                original.execution.close()
                outcomes = original.execution.collect(limit=2, owner=f)
                assert len(outcomes) == 2 and all(outcome.result() == 1 for outcome in outcomes)
            else:
                for reservation in reservations:
                    assert original.retention.retire(reservation, owner=f)
            assert original.retention._counts[False] == 0


@pytest.mark.parametrize("phase", ("report", "retirement"))
@pytest.mark.parametrize("committed", (False, True))
def test_failed_pair_discards_unused_encoding_after_original_receiving(
    tmp_path, monkeypatch, phase, committed, *, database_url=None
):
    with _structure_source(tmp_path, monkeypatch, database_url=database_url) as f:
        expected = _stage_pair(f)
        with _paired_owner(f) as original:
            with _lose_ack(monkeypatch, phase, committed):
                with pytest.raises(OSError, match="injected journal writer"):
                    original.owner.advance()
            assert original.owner.has_pending and original.owner._encoding is not None
            actor = original.owner._actor
            original.owner._config = original.owner._archive_stores = None
            _orphan(f)

            def forbidden(*args, **kwargs):
                raise AssertionError(
                    "original receiving must not acquire fresh authority or encrypt"
                )

            monkeypatch.setattr(publication_module, "encrypt_age_scrypt", forbidden)
            monkeypatch.setattr(encoding_module, "encrypt_age_scrypt", forbidden)
            assert original.owner.advance(selected_object_id="another-source")
            assert actor._retired and not original.owner.has_pending
            assert _received_ids(f) == expected[:1]
            assert f.calls == {"observe": 1, "execute": 1}
            assert original.retention._counts[False] == 0
            assert not original.execution.has_unreceived_work()


@pytest.mark.parametrize("change", ("closure", "source", "policy", "caller"))
def test_encoded_next_object_retains_current_source_and_permission_checks(
    tmp_path, monkeypatch, change
):
    with _structure_source(tmp_path, monkeypatch) as f:
        expected = _stage_pair(f)
        with _paired_owner(f) as original:
            receive = Source.apply_prepared_receipt
            changed = False

            def mutate(self, session, prepared, receipt):
                nonlocal changed
                result = receive(self, session, prepared, receipt)
                if not changed:
                    changed = True
                    upload = session.get(Upload, f.case.collection_id)
                    if change == "closure":
                        upload.provenance_closure_validated = False
                    elif change == "source":
                        session.get(Structure, (f.case.collection_id, expected[1])).content += b" "
                    elif change == "policy":
                        value = json.loads(upload.planner_checkpoint_json)
                        value["policy"]["pack_source_bytes"] = str(
                            int(value["policy"]["pack_source_bytes"]) + 1
                        )
                        upload.planner_checkpoint_json = canonical_json_bytes(value).decode()
                    else:
                        upload.state = upload.archive_phase = "orphaned"
                return result

            monkeypatch.setattr(Source, "apply_prepared_receipt", mutate)
            with pytest.raises(Conflict):
                original.owner.advance()
            assert changed and f.calls == {"observe": 1, "execute": 1}
            assert original.owner.has_pending
            # A terminal fence owns abandonment; encoded bytes alone never
            # authorize a replacement provider invocation.
            assert original.owner._encoding.discard(wait=True)


@pytest.mark.parametrize("phase", ("join", "collect"))
def test_lost_pair_encoding_receiving_reply_never_repeats_or_publishes_the_unused_child(
    tmp_path, monkeypatch, phase
):
    with _structure_source(tmp_path, monkeypatch) as f:
        expected = _stage_pair(f)
        with _paired_owner(f) as original:
            method = getattr(original.execution, phase)
            failed = False

            def lost(*args, **kwargs):
                nonlocal failed
                result = method(*args, **kwargs)
                if not failed:
                    failed = True
                    raise OSError("injected pure encoding receiving reply loss")
                return result

            monkeypatch.setattr(original.execution, phase, lost)
            with pytest.raises(OSError, match="pure encoding"):
                original.owner.advance()
            assert _received_ids(f) == expected[:1]
            assert original.owner._actor is None and original.owner.has_pending
            assert original.owner.advance() and not original.owner.has_pending
            assert _received_ids(f) == expected[:1]
            assert original.retention._counts[False] == 0
            assert not original.execution.has_unreceived_work()


def test_failed_lookahead_encoding_is_received_without_replacing_its_first_successful_effect(
    tmp_path, monkeypatch
):
    with _structure_source(tmp_path, monkeypatch) as f:
        expected = _stage_pair(f)
        with _paired_owner(f) as original:

            def fail(*args, **kwargs):
                raise ValueError("injected pure encryption failure")

            monkeypatch.setattr(encoding_module, "encrypt_age_scrypt", fail)
            with pytest.raises(ValueError, match="pure encryption"):
                original.owner.advance()
            assert _received_ids(f) == expected[:1] and original.owner.has_pending
            assert original.owner.advance() and not original.owner.has_pending
            assert _received_ids(f) == expected[:1]
            assert f.calls == {"observe": 1, "execute": 1}
            assert original.retention._counts[False] == 0


def test_pair_terminal_drain_waits_for_actual_encoding_exit_without_blocking_coordination(
    tmp_path, monkeypatch
):
    from riverhog_core.services import physical_execution as physical

    with _structure_source(tmp_path, monkeypatch) as f:
        _stage_pair(f)
        published, release = threading.Event(), threading.Event()
        thread = threading.Thread

        class WorkerTail(thread):
            def run(self):
                super().run()
                published.set()
                assert release.wait(10), "fixture failed to release actual encoding worker"

        with _paired_owner(f) as original:
            monkeypatch.setattr(physical, "Thread", WorkerTail)
            try:
                with _lose_ack(monkeypatch, "report", True):
                    with pytest.raises(OSError, match="injected journal writer"):
                        original.owner.advance()
                assert published.wait(10)
                operation = ArchiveWriteAdmission(f.case.factory).select_terminal(
                    f.case.collection_id,
                    kind="cancel",
                    request={"fixture": "paired-terminal"},
                    principal_id="uploader",
                    key_id=None,
                    grants=f.grants,
                    guard=lambda session: None,
                    validate_selection=lambda *args: None,
                )
                assert original.owner.drain_terminal(operation) == "pending"
                assert original.retention._counts[False] == 1
                assert original.execution.has_unreceived_work()
                with pytest.raises(Conflict, match="stopped for its terminal"):
                    original.owner.advance()
            finally:
                release.set()
                original.execution.close()
            assert original.owner.drain_terminal(operation) == "closed"
            assert original.retention._counts[False] == 0
            assert not original.execution.has_unreceived_work()
            assert f.calls == {"observe": 1, "execute": 1}
            assert original.owner.drain_terminal(operation) == "closed"


def test_unknown_first_pair_effect_keeps_its_original_and_never_publishes_the_prepared_next(
    tmp_path, monkeypatch
):
    with _structure_source(tmp_path, monkeypatch) as f:
        _stage_pair(f)
        with _paired_owner(f) as original:
            execute = f.ports.execute_write

            def unknown(invocation, *, content):
                return execute(invocation, content=content).model_copy(
                    update={"execution": "unknown"}
                )

            monkeypatch.setattr(f.ports, "execute_write", unknown)
            with pytest.raises(Conflict, match="execution remains unknown"):
                original.owner.advance()
            actor, encoding = original.owner._actor, original.owner._encoding
            with pytest.raises(Conflict, match="execution remains unknown"):
                original.owner.advance()
            assert original.owner._actor is actor and original.owner._encoding is encoding
            assert original.owner.has_pending and _count(f.case) == 1
            assert f.calls == {"observe": 1, "execute": 1}
            assert encoding.discard(wait=True)


@pytest.mark.parametrize("population", (2, 128, 2048))
def test_actual_next_selection_seeks_past_growing_pending_and_completed_prefixes(
    tmp_path, monkeypatch, population, record_property
):
    from riverhog_archive_contracts import MemberHistoryDocument
    from riverhog_core.services.archive_write_admission import _writer
    from sqlalchemy import event

    with _structure_source(tmp_path, monkeypatch) as f:
        expected = _stage_pair(f)
        history = MemberHistoryDocument.from_json_bytes(f.source.publication.plaintext)
        history_ids = [f.source.object_id]
        with session_scope(f.case.factory) as session:
            for number in range(population):
                content = replace(history, artifact_id=f"{number:064x}").to_json_bytes()
                identity = provenance_structure_identity(content)
                history_ids.append(identity.object_id)
                session.add(
                    Structure(
                        collection_id=f.case.collection_id,
                        object_id=identity.object_id,
                        kind=identity.kind,
                        relative_path=identity.relative_path,
                        content=content,
                        # This index workload distinguishes received from
                        # pending rows; receipt verification has separate owners.
                        receipt_json="{}" if number % 2 else None,
                    )
                )
        after = max(history_ids)
        engine = f.case.factory.kw["bind"]
        statements = []
        steps = 0

        def count_vm():
            nonlocal steps
            steps += 1
            return 0

        def capture(connection, cursor, statement, parameters, context, executemany):
            statements.append((statement, parameters))

        with session_scope(f.case.factory) as session:
            # Enter the required SQLite writer transaction before instrumenting
            # its bounded source selection; no connection warning is suppressed.
            _writer(session)
            connection = session.connection().connection.driver_connection
            event.listen(engine, "before_cursor_execute", capture)
            connection.set_progress_handler(count_vm, 1)
            try:
                source = Source.select_current(
                    session,
                    f.case.collection_id,
                    forward_guard=f.forward_guard,
                    grants=f.grants,
                    after_object_id=after,
                )
            finally:
                connection.set_progress_handler(None, 0)
                event.remove(engine, "before_cursor_execute", capture)
        assert source is not None and source.object_id == expected[1]
        structural = [
            (statement, parameters)
            for statement, parameters in statements
            if "FROM collection_upload_provenance_structure" in statement
        ]
        assert len(structural) == 1 and "object_id >" in structural[0][0]
        # SQLite's dialect renders a literal zero offset alongside LIMIT 1.
        assert "LIMIT" in structural[0][0] and structural[0][1][-2:] == (1, 0)
        assert len(statements) <= 8 and steps < 1500
        record_property(
            "growth_observations",
            {
                "preceding_structures": population + 1,
                "selected_rows": 1,
                "sql_statements_after_writer_entry": len(statements),
                "sqlite_vm_steps_after_writer_entry": steps,
            },
        )
        with engine.connect() as connection:
            plan = connection.execute(
                text(
                    "EXPLAIN QUERY PLAN SELECT object_id "
                    "FROM collection_upload_provenance_structure "
                    "WHERE collection_id = :cid AND receipt_json IS NULL AND object_id > :after "
                    "ORDER BY object_id LIMIT 1"
                ),
                {"cid": f.case.collection_id, "after": after},
            ).all()
        assert any("ix_upload_structure_publication" in row[-1] for row in plan)


def test_exact_structural_selection_cannot_bypass_closure_with_a_next_seek(tmp_path, monkeypatch):
    with _structure_source(tmp_path, monkeypatch) as f:
        with session_scope(f.case.factory) as session:
            with pytest.raises(ValueError, match="cannot also seek"):
                Source.select_current(
                    session,
                    f.case.collection_id,
                    forward_guard=f.forward_guard,
                    grants=f.grants,
                    selected_object_id=f.source.object_id,
                    after_object_id=f.source.object_id,
                )
