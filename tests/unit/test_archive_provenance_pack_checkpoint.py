from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_archive_contracts import provenance_structure_identity
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceStructureRecord as Structure
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackedObjectRecord as Point,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackPublicationRecord as Pack,
)
from riverhog_core.domain.archive import SealedPackedProvenanceObject
from riverhog_core.services.archive_provenance_journal_checkpoint import (
    ArchiveProvenanceJournalSource as JournalSource,
)
from riverhog_core.services.archive_provenance_pack_checkpoint import (
    ArchiveProvenancePackSource as Source,
)
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource as StructureSource,
)
from riverhog_core.services.archive_write_admission import _writer
from riverhog_core.services.immutable_archive_receiving import drain_original_immutable_report
from riverhog_core.services.immutable_archive_writes import ImmutableArchiveWrites
from riverhog_protocol.errors import Conflict

from tests.unit.test_archive_provenance_journal_checkpoint import _JOURNAL, _stage_journal
from tests.unit.test_archive_provenance_journal_writer import _lose_ack
from tests.unit.test_archive_provenance_publication import _case as _format_case
from tests.unit.test_archive_provenance_structure_checkpoint import _admit, _structure_source
from tests.unit.test_archive_volume_metadata_receiving import _count


@contextmanager
def _pack_source(tmp_path, monkeypatch, mode="direct", *, database_url=None):
    with _structure_source(tmp_path, monkeypatch, mode=mode, database_url=database_url) as f:
        publication, *_ = _format_case("record-page")
        identity = provenance_structure_identity(publication.plaintext)
        _stage_journal(f, _JOURNAL, b"accepted original journal bytes")
        with session_scope(f.case.factory) as session:
            _writer(session)
            session.add(
                Structure(
                    collection_id=f.case.collection_id,
                    object_id=identity.object_id,
                    kind=identity.kind,
                    relative_path=identity.relative_path,
                    content=publication.plaintext,
                )
            )
            session.flush()
            page = StructureSource.load(
                session, f.case.collection_id, identity.object_id, forward_guard=f.forward_guard
            )
            journal = JournalSource.stage(
                session,
                f.case.collection_id,
                journal_id=_JOURNAL,
                offset=0,
                size=len(b"accepted original journal bytes"),
                grants=f.grants,
                forward_guard=f.forward_guard,
            )
            source = Source.capture(session, (f.source, page, journal), grants=f.grants)
        actor = ImmutableArchiveWrites(
            f.case.factory,
            source=source,
            epoch=f.epoch,
            grants=source.write_grants(f.grants),
            executor=f.ports,
            observer=f.ports,
        )
        yield SimpleNamespace(**{**vars(f), "source": source, "actor": actor})


def _publish(f):
    receipt = f.actor.resume_original()
    if receipt is not None:
        return f.source.publication.sealed_receipt(receipt)
    return ArchiveProvenancePublisher(
        object_store=f.actor, passphrase="fixture", scrypt_log_n=1
    ).publish_object(f.source.publication)


def _received(f):
    with session_scope(f.case.factory) as session:
        return Source.load(session, f.case.collection_id, f.source.descriptor.identity).received(
            session
        )


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_one_actual_physical_effect_preserves_three_distinct_original_sources(
    tmp_path, monkeypatch, mode
):
    with _pack_source(tmp_path, monkeypatch, mode) as f:
        assert _received(f) is None
        receipt = _publish(f)
        assert receipt == _received(f) == _publish(f)
        assert f.calls == {"observe": 1, "execute": 1}
        assert _count(f.case) == 0 and not f.actor.has_pending
        with session_scope(f.case.factory) as session:
            # Each exact logical fact is acknowledged only with its actual pack;
            # no member safe-release receipt is manufactured by this source.
            logical = [source.received(session) for source in f.source.sources]
            assert all(isinstance(item, SealedPackedProvenanceObject) for item in logical)
            assert all(item.pack_id == f.source.descriptor.identity for item in logical)
            assert all(item.stored_sha256 == receipt.stored_sha256 for item in logical)
            cold = Source.load(session, f.case.collection_id, f.source.descriptor.identity)
            with pytest.raises(Conflict, match="current forward authority"):
                cold.guard(session)
        assert len(f.source.descriptor.objects) == 3


@pytest.mark.parametrize("ordinal", [0, 1, 2])
def test_each_original_current_guard_can_refuse_the_whole_pack_before_provider_execution(
    tmp_path, monkeypatch, ordinal
):
    with _pack_source(tmp_path, monkeypatch) as f:

        def denied(session):
            raise Conflict("selected original is no longer authorized")

        changed = list(f.source.sources)
        changed[ordinal] = replace(changed[ordinal], forward_guard=denied)
        source = replace(f.source, sources=tuple(changed))
        actor = ImmutableArchiveWrites(
            f.case.factory,
            source=source,
            epoch=f.epoch,
            grants=source.write_grants(f.grants),
            executor=f.ports,
            observer=f.ports,
        )
        with pytest.raises(Conflict, match="no longer authorized"):
            ArchiveProvenancePublisher(
                object_store=actor, passphrase="fixture", scrypt_log_n=1
            ).publish_object(source.publication)
        assert f.calls == {"observe": 0, "execute": 0} and _received(f) is None


@pytest.mark.parametrize("phase", ["report", "retirement"])
@pytest.mark.parametrize("committed", [False, True])
def test_original_batch_receiving_survives_lost_ack_and_fenced_forward_authority(
    tmp_path, monkeypatch, phase, committed
):
    with _pack_source(tmp_path, monkeypatch) as f:
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                _publish(f)
        assert f.actor.has_pending
        response = f.actor._response_json
        with session_scope(f.case.factory) as session:
            upload = session.get(Upload, f.case.collection_id)
            upload.state = upload.archive_phase = "orphaned"
            lease = upload.lease_expires_at
        with monkeypatch.context() as patch:

            def forbidden(*args, **kwargs):
                raise AssertionError("receiving acquired new forward authority or republished")

            patch.setattr(ArchiveProvenancePublisher, "publish_object", forbidden)
            actual = f.actor.resume_original()
        assert f.actor._response_json == response
        assert f.source.publication.sealed_receipt(actual) == _received(f)
        assert not f.actor.has_pending and _count(f.case) == 0
        assert f.calls == {"observe": 1, "execute": 1}
        with session_scope(f.case.factory) as session:
            upload = session.get(Upload, f.case.collection_id)
            assert upload.state == "orphaned" and upload.lease_expires_at == lease
            assert all(
                isinstance(source.received(session), SealedPackedProvenanceObject)
                for source in f.source.sources
            )


def test_cold_report_routes_to_exact_pack_source_without_recreating_dispatch_authority(
    tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch) as f:
        admitted, response = _admit(f)
        assert response.outcome == "completed"
        assert _received(f) is None
        f.owner.report(admitted, response, apply_receipt=lambda *args: None)
        assert drain_original_immutable_report(f.case.factory, f.case.collection_id)
        assert _received(f) is not None
        assert not drain_original_immutable_report(f.case.factory, f.case.collection_id)
        assert _count(f.case) == 0 and f.calls == {"observe": 0, "execute": 1}


def test_changed_original_logical_bytes_reject_cold_pack_receiving(tmp_path, monkeypatch):
    with _pack_source(tmp_path, monkeypatch) as f:
        admitted, response = _admit(f)
        f.owner.report(admitted, response, apply_receipt=lambda *args: None)
        with session_scope(f.case.factory) as session:
            row = session.get(Structure, (f.case.collection_id, f.source.sources[0].object_id))
            row.content += b"changed original"
        with pytest.raises((Conflict, ValueError)):
            drain_original_immutable_report(f.case.factory, f.case.collection_id)
        with session_scope(f.case.factory) as session:
            row = session.get(Pack, (f.case.collection_id, f.source.descriptor.identity))
            assert row.receipt_json is None
        assert _count(f.case) > 0


def test_pack_plan_cannot_widen_original_construction_or_omit_logical_coverage(
    tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch) as f:
        with session_scope(f.case.factory) as session:
            row = session.get(Pack, (f.case.collection_id, f.source.descriptor.identity))
            value = json.loads(row.source_json)
            value["sources"].pop()
            row.source_json = json.dumps(value, sort_keys=True, separators=(",", ":"))
            row.source_sha256 = hashlib.sha256(row.source_json.encode()).hexdigest()
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict, match="coverage changed"):
                Source.load(session, f.case.collection_id, f.source.descriptor.identity)
        assert f.calls == {"observe": 0, "execute": 0}


def test_preparation_grant_charges_both_logical_sources_and_physical_plan(tmp_path, monkeypatch):
    with _pack_source(tmp_path, monkeypatch) as f:
        source = f.source
        expected = (
            len(source.source_json.encode())
            + len(source.publication.plaintext)
            + sum(item.reserved_source_bytes for item in source.sources)
        )
        assert source.reserved_source_bytes == expected
        assert (
            source.write_grants(f.grants).metadata_preparation_bytes
            == f.grants.metadata_preparation_bytes - expected
        )
        with pytest.raises(Conflict, match="preparation grant"):
            source.write_grants(replace(f.grants, metadata_preparation_bytes=expected))


def test_real_age_workfactor_pack_and_directory_recover_through_independent_archive_io(
    tmp_path, monkeypatch
):
    from a_riverhog_recovery_tool._archive_io import EncryptedArchive
    from riverhog_age import encrypt_age_scrypt
    from riverhog_archive_contracts.provenance_packing import (
        PROVENANCE_PACK_INDEX_DOMAIN,
        ProvenancePackIndexIdentity,
        ProvenancePackIndexPage,
        VerifiedProvenancePack,
        provenance_pack_index_object_path,
        read_provenance_pack_directory,
        update_provenance_pack_index_commitment,
    )
    from riverhog_core import archive_provenance as publisher_module

    with _pack_source(tmp_path, monkeypatch) as f:
        expected = {
            source.publication.relative_path: source.publication.plaintext
            for source in f.source.sources
        }
        actual_encrypt = publisher_module.encrypt_age_scrypt
        invocations = []
        ciphertexts = []
        execute = f.ports.execute_write

        def encrypt(content, passphrase, *, log_n):
            invocations.append(log_n)
            return actual_encrypt(content, passphrase, log_n=log_n)

        def receive(invocation, *, content):
            ciphertexts.append(content)
            return execute(invocation, content=content)

        monkeypatch.setattr(publisher_module, "encrypt_age_scrypt", encrypt)
        monkeypatch.setattr(f.ports, "execute_write", receive)
        receipt = ArchiveProvenancePublisher(
            object_store=f.actor, passphrase="fixture", scrypt_log_n=18
        ).publish_object(f.source.publication)
        assert invocations == [18] and len(ciphertexts) == 1
        assert receipt == _received(f) and not f.actor.has_pending
        assert f.calls == {"observe": 1, "execute": 1}
        archive = tmp_path / "independent-physical-archive"
        physical = archive / f.source.descriptor.relative_path
        physical.parent.mkdir(parents=True)
        physical.write_bytes(ciphertexts[0])
        page = ProvenancePackIndexPage(0, (f.source.descriptor,))
        directory = archive / provenance_pack_index_object_path(0)
        directory.parent.mkdir(parents=True)
        directory.write_bytes(encrypt_age_scrypt(page.to_json_bytes(), "fixture", log_n=18))
        digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
        update_provenance_pack_index_commitment(digest, page)
        identity = ProvenancePackIndexIdentity(1, digest.hexdigest())
        encrypted = EncryptedArchive(
            archive,
            passphrase="fixture",
            age_command="age",
            scratch=tmp_path / "independent-read-scratch",
        )
        descriptors = []
        read_provenance_pack_directory(identity, encrypted.iter_plaintext, descriptors.append)
        [descriptor] = descriptors
        verified = VerifiedProvenancePack.read(
            descriptor, encrypted.iter_plaintext(descriptor.relative_path)
        )
        assert {path: verified.object_bytes(path) for path in expected} == expected
        # This is a real physical-format/crypto proof, not a complete CLI archive
        # publication, Native acceptance, archive-only member recovery or budget.


def test_positive_pack_data_does_not_turn_unknown_execution_into_retirement(tmp_path, monkeypatch):
    with _pack_source(tmp_path, monkeypatch) as f:
        admitted, response = _admit(f)
        f.owner.report(
            admitted,
            response.model_copy(update={"execution": "unknown"}),
            apply_receipt=f.source.apply_prepared_receipt,
        )
        assert _received(f) is not None and _count(f.case) == 1
        assert not drain_original_immutable_report(f.case.factory, f.case.collection_id)
        with session_scope(f.case.factory) as session:
            assert all(
                isinstance(source.received(session), SealedPackedProvenanceObject)
                for source in f.source.sources
            )
            with pytest.raises(Conflict, match="unresolved provider writes"):
                f.source.guard(session)


@pytest.mark.parametrize(
    "change", ["pack_id", "pack_bytes", "pack_sha256", "pack_offset", "stored_sha256"]
)
def test_logical_packed_receipt_cannot_change_its_exact_physical_point_proof(
    tmp_path, monkeypatch, change
):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        source = f.source.sources[0]
        with session_scope(f.case.factory) as session:
            receipt = source.received(session)
            assert isinstance(receipt, SealedPackedProvenanceObject)
            value = getattr(receipt, change)
            wrong = replace(receipt, **{change: value + 1 if type(value) is int else "00" * 32})
            with pytest.raises((Conflict, ValueError)):
                source.verify_receipt(session, wrong)


@pytest.mark.parametrize("change", ["missing-physical", "changed-point"])
def test_logical_receiving_needs_the_actual_physical_receipt_and_original_locator(
    tmp_path, monkeypatch, change
):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        source = f.source.sources[0]
        with session_scope(f.case.factory) as session:
            if change == "missing-physical":
                session.get(
                    Pack, (f.case.collection_id, f.source.descriptor.identity)
                ).receipt_json = None
            else:
                session.get(
                    Point, (f.case.collection_id, source.publication.object_id)
                ).plaintext_offset += 1
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict):
                source.received(session)


def test_failure_after_first_logical_receiving_rolls_back_the_whole_batch_and_keeps_original_actor(
    tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch) as f:
        apply = StructureSource.apply_receipt
        state = {"count": 0}

        def fail_second(source, session, receipt):
            state["count"] += 1
            if state["count"] == 2:
                raise OSError("second original logical acknowledgement refused")
            apply(source, session, receipt)

        with monkeypatch.context() as patch:
            patch.setattr(StructureSource, "apply_receipt", fail_second)
            with pytest.raises(OSError, match="acknowledgement refused"):
                _publish(f)
        assert f.actor.has_pending and f.actor._response_json is not None
        response = f.actor._response_json
        assert _received(f) is None
        with session_scope(f.case.factory) as session:
            assert all(source.received(session) is None for source in f.source.sources)
        actual = f.actor.resume_original()
        assert f.actor._response_json == response
        assert f.source.publication.sealed_receipt(actual) == _received(f)
        assert not f.actor.has_pending and _count(f.case) == 0
        assert f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("count", [1, 8, 32])
def test_actual_batch_receiving_uses_point_proofs_without_per_item_whole_plan_scans(
    tmp_path, monkeypatch, count, record_property
):
    from riverhog_canonical_json import canonical_json_bytes
    from sqlalchemy import event

    with _structure_source(tmp_path, monkeypatch) as f:
        original = json.loads(f.source.publication.plaintext)
        sources = []
        with session_scope(f.case.factory) as session:
            _writer(session)
            for ordinal in range(count):
                value = {**original, "artifact_id": f"{100 + ordinal:064x}"}
                raw = canonical_json_bytes(value)
                identity = provenance_structure_identity(raw)
                session.add(
                    Structure(
                        collection_id=f.case.collection_id,
                        object_id=identity.object_id,
                        kind=identity.kind,
                        relative_path=identity.relative_path,
                        content=raw,
                    )
                )
                session.flush()
                sources.append(
                    StructureSource.load(
                        session,
                        f.case.collection_id,
                        identity.object_id,
                        forward_guard=f.forward_guard,
                    )
                )
            source = Source.capture(session, tuple(sources), grants=f.grants)
        actor = ImmutableArchiveWrites(
            f.case.factory,
            source=source,
            epoch=f.epoch,
            grants=source.write_grants(f.grants),
            executor=f.ports,
            observer=f.ports,
        )
        queries = {"full_plan": 0, "point": 0}
        engine = f.case.factory.kw["bind"]

        def capture(_conn, _cursor, statement, _parameters, _context, _many):
            prefix = statement.lower().partition("from")[0]
            if not prefix.lstrip().startswith("select"):
                return
            if "collection_upload_provenance_pack_publications.source_json" in prefix:
                queries["full_plan"] += 1
            if "collection_upload_provenance_packed_objects.object_id" in prefix:
                queries["point"] += 1

        event.listen(engine, "before_cursor_execute", capture)
        try:
            receipt = ArchiveProvenancePublisher(
                object_store=actor, passphrase="fixture", scrypt_log_n=1
            ).publish_object(source.publication)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert not actor.has_pending and _count(f.case) == 0
        assert f.calls == {"observe": 1, "execute": 1}
        # Actual primitive limits: a fixed number of whole-plan checks per
        # physical invocation, linear point checks for all logical receiving.
        assert 0 < queries["full_plan"] <= 12
        record_property("physical_pack_whole_plan_selects", queries["full_plan"])
        record_property("physical_pack_point_selects", queries["point"])
        assert 0 < queries["point"] <= 12 * count
        logical_receipts = []
        with session_scope(f.case.factory) as session:
            for item in sources:
                logical = item.received(session)
                assert isinstance(logical, SealedPackedProvenanceObject)
                assert logical.stored_sha256 == receipt.stored_sha256
                logical_receipts.append(logical)

        from riverhog_core.services.collection_uploads import _catalog_small_archive_object

        from tests.unit.test_provenance_packed_catalog import _copy

        catalog_selects = []

        def catalog_query(_conn, _cursor, statement, _parameters, _context, _many):
            if statement.lstrip().lower().startswith("select"):
                catalog_selects.append(statement.lower())

        with session_scope(f.case.factory) as session:
            upload = _copy(session, f)
            event.listen(engine, "before_cursor_execute", catalog_query)
            try:
                rows = []
                for ordinal, logical in enumerate(logical_receipts):
                    rows.append(
                        _catalog_small_archive_object(
                            session=session,
                            upload=upload,
                            current=logical,
                            object_order=ordinal,
                            verified_at=receipt.completed_at,
                        )
                    )
                assert all(row is rows[0] for row in rows)
            finally:
                event.remove(engine, "before_cursor_execute", catalog_query)
        assert 0 < len(catalog_selects) <= 3 * count
        assert not any("source_json" in statement for statement in catalog_selects)
        record_property("physical_pack_catalog_selects", len(catalog_selects))
        record_property("physical_pack_catalog_whole_plan_selects", 0)


def test_retained_pack_checks_current_sources_without_rebuilding_immutable_bytes(
    tmp_path, monkeypatch
):
    from riverhog_core.services import archive_provenance_pack_checkpoint as pack_module

    with _pack_source(tmp_path, monkeypatch) as f:

        def rebuilt(*args, **kwargs):
            raise AssertionError("retained pack rebuilt its immutable publication")

        with monkeypatch.context() as patch:
            patch.setattr(pack_module, "_publication", rebuilt)
            patch.setattr(StructureSource, "load", rebuilt)
            with session_scope(f.case.factory) as session:
                f.source.guard(session)
            with session_scope(f.case.factory) as session:
                f.source.guard(session)
        assert f.calls == {"observe": 0, "execute": 0}
        with session_scope(f.case.factory) as session:
            assert (
                Source.load(session, f.case.collection_id, f.source.descriptor.identity) == f.source
            )


@pytest.mark.parametrize("change", ["pack-plan", "pack-sha", "point", "content", "kind"])
def test_retained_pack_rechecks_changed_records_after_a_successful_guard(
    tmp_path, monkeypatch, change
):
    with _pack_source(tmp_path, monkeypatch) as f:
        with session_scope(f.case.factory) as session:
            f.source.guard(session)
        with session_scope(f.case.factory) as session:
            if change in {"pack-plan", "pack-sha"}:
                row = session.get(Pack, (f.case.collection_id, f.source.descriptor.identity))
                if change == "pack-plan":
                    value = json.loads(row.source_json)
                    value["sources"].pop()
                    row.source_json = json.dumps(value, sort_keys=True, separators=(",", ":"))
                    row.source_sha256 = hashlib.sha256(row.source_json.encode()).hexdigest()
                else:
                    row.source_sha256 = "00" * 32
            elif change == "point":
                row = session.get(Point, (f.case.collection_id, f.source.sources[0].object_id))
                row.plaintext_offset += 1
            else:
                row = session.get(Structure, (f.case.collection_id, f.source.sources[0].object_id))
                if change == "content":
                    row.content += b"changed original"
                else:
                    row.kind = "source-proof"
        with session_scope(f.case.factory) as session:
            with pytest.raises((Conflict, ValueError)):
                f.source.guard(session)
        assert f.calls == {"observe": 0, "execute": 0}


@pytest.mark.parametrize(
    "field",
    ["archive_storage_prefix", "object_id", "kind", "relative_path", "storage_format", "plaintext"],
)
def test_retained_pack_rejects_substituted_physical_publication(tmp_path, monkeypatch, field):
    with _pack_source(tmp_path, monkeypatch) as f:
        value = getattr(f.source.publication, field)
        changed = value + (b"changed" if isinstance(value, bytes) else "-changed")
        source = replace(f.source, publication=replace(f.source.publication, **{field: changed}))
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict):
                source.guard(session)
        assert f.calls == {"observe": 0, "execute": 0}
