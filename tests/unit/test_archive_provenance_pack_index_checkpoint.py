from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_archive_contracts import provenance_structure_identity
from riverhog_archive_contracts.provenance_packing import (
    PROVENANCE_PACK_INDEX_DOMAIN,
    ProvenancePackIndexIdentity,
    ProvenancePackIndexPage,
    read_provenance_pack_directory,
    update_provenance_pack_index_commitment,
)
from riverhog_canonical_json import canonical_json_bytes
from riverhog_core.archive_provenance import ArchiveProvenancePublisher
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceStructureRecord as Structure
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackDirectoryRecord as Directory,
)
from riverhog_core.catalog_provenance_publication_models import (
    CollectionUploadProvenancePackIndexPublicationRecord as Page,
)
from riverhog_core.services import archive_provenance_pack_index_finalizer as finalizer_module
from riverhog_core.services.archive_provenance_pack_checkpoint import (
    ArchiveProvenancePackSource as PackSource,
)
from riverhog_core.services.archive_provenance_pack_index_checkpoint import (
    ArchiveProvenancePackIndexSource as Source,
)
from riverhog_core.services.archive_provenance_pack_index_checkpoint import completed_pack_directory
from riverhog_core.services.archive_provenance_pack_index_finalizer import (
    ArchiveProvenancePackIndexFinalizer,
)
from riverhog_core.services.archive_provenance_structure_checkpoint import (
    ArchiveProvenanceStructureSource as StructureSource,
)
from riverhog_core.services.archive_write_admission import _writer
from riverhog_core.services.collection_uploads import _FinalizationClaim
from riverhog_core.services.immutable_archive_receiving import drain_original_immutable_report
from riverhog_core.services.immutable_archive_writes import ImmutableArchiveWrites
from riverhog_protocol.errors import Conflict
from sqlalchemy import event, select

from tests.unit.test_archive_provenance_journal_writer import _lose_ack
from tests.unit.test_archive_provenance_pack_checkpoint import _pack_source, _publish
from tests.unit.test_archive_provenance_structure_checkpoint import _admit, _structure_source
from tests.unit.test_archive_volume_metadata_receiving import _count


def _ready(f):
    with session_scope(f.case.factory) as session:
        upload = session.get(Upload, f.case.collection_id)
        upload.state = upload.archive_phase = "finalizing"
        upload.archive_claim_id = "b" * 64
        upload.provenance_closure_validated = True
        upload.archive_tree_sha256 = "a" * 64
    f.forward_guard = _FinalizationClaim(f.case.collection_id, "b" * 64).guard


def _stage(f, *, grants=None):
    with session_scope(f.case.factory) as session:
        return Source.stage_next(
            session, f.case.collection_id, grants=grants or f.grants, forward_guard=f.forward_guard
        )


def _original(f, source):
    actor = ImmutableArchiveWrites(
        f.case.factory,
        source=source,
        epoch=f.epoch,
        grants=source.write_grants(f.grants),
        executor=f.ports,
        observer=f.ports,
    )
    return SimpleNamespace(**{**vars(f), "source": source, "actor": actor})


def _owner(f, *, grants=None):
    with session_scope(f.case.factory) as session:
        name = session.get(Upload, f.case.collection_id).archive_store
    binding = replace(f.case.service._archive_stores.require(name), immutable_writes=f.ports)
    config = replace(
        f.case.service._config, archive_write=grants or f.grants, archive_scrypt_work_factor=1
    )
    return ArchiveProvenancePackIndexFinalizer(
        f.case.factory,
        collection_id=f.case.collection_id,
        config=config,
        archive_stores=ArchiveStoreRegistry({name: binding}),
        forward_guard=f.forward_guard,
    )


def _complete(f, *, grants=None):
    owner = _owner(f, grants=grants)
    while owner.advance():
        assert not owner.has_pending
    with session_scope(f.case.factory) as session:
        return completed_pack_directory(session, session.get(Upload, f.case.collection_id))


@pytest.mark.parametrize("mode", ["direct", "http"])
def test_directory_binds_exact_received_pack_and_independent_root_commitment(
    tmp_path, monkeypatch, mode
):
    with _pack_source(tmp_path, monkeypatch, mode) as f:
        physical = _publish(f)
        _ready(f)
        source = _stage(f)
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict, match="not complete"):
                completed_pack_directory(session, session.get(Upload, f.case.collection_id))
        original = _original(f, source)
        directory_receipt = _publish(original)
        with session_scope(f.case.factory) as session:
            _writer(session)
            assert source.received(session) == directory_receipt
            assert session.get(Directory, f.case.collection_id).next_sequence == 0
            assert source.commit_progress(session)
            assert not source.commit_progress(session)
        assert _stage(f) is None
        with session_scope(f.case.factory) as session:
            proof = completed_pack_directory(session, session.get(Upload, f.case.collection_id))
        page = ProvenancePackIndexPage.from_json_bytes(source.publication.plaintext)
        assert page.packs == (f.source.descriptor,)
        digest = hashlib.sha256(PROVENANCE_PACK_INDEX_DOMAIN)
        update_provenance_pack_index_commitment(digest, page)
        identity = ProvenancePackIndexIdentity.from_mapping(proof["identity"])
        assert identity == ProvenancePackIndexIdentity(1, digest.hexdigest())
        selected = []
        read_provenance_pack_directory(
            identity, lambda path: iter([source.publication.plaintext]), selected.append
        )
        assert selected == [f.source.descriptor]
        assert directory_receipt.stored_sha256 != physical.stored_sha256
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0


def test_unreceived_pack_blocks_freeze_and_preserves_original_progress(tmp_path, monkeypatch):
    with _pack_source(tmp_path, monkeypatch) as f:
        _ready(f)
        with pytest.raises(Conflict, match="unreceived physical"):
            _stage(f)
        with session_scope(f.case.factory) as session:
            assert session.get(Directory, f.case.collection_id) is None
        assert f.calls == {"observe": 0, "execute": 0}
        original = replace(
            f.source,
            sources=tuple(
                replace(child, forward_guard=f.forward_guard) for child in f.source.sources
            ),
        )
        _publish(_original(f, original))
        assert _stage(f) is not None


def test_directory_freeze_refuses_fresh_pack_capture_and_forward_effect(tmp_path, monkeypatch):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        _stage(f)
        # The exact old logical sources have already received physical facts;
        # stub only their already-qualified guards to isolate the pack-set fence.
        with monkeypatch.context() as patch:
            for kind in {type(source) for source in f.source.sources}:
                patch.setattr(kind, "guard", lambda self, session: None)
            with session_scope(f.case.factory) as session:
                with pytest.raises(Conflict, match="pack set is frozen"):
                    PackSource.capture(session, f.source.sources, grants=f.grants)
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict, match="pack set is frozen"):
                f.source.guard(session)
        assert f.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize("phase", ["report", "retirement"])
@pytest.mark.parametrize("committed", [False, True])
def test_directory_original_receiving_precedes_fresh_authority_and_crypto(
    tmp_path, monkeypatch, phase, committed
):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        owner = _owner(f)
        with _lose_ack(monkeypatch, phase, committed):
            with pytest.raises(OSError, match="injected journal writer"):
                owner.advance()
        actor = owner._actor
        response = actor._response_json
        assert owner.has_pending and response is not None
        owner._config = owner._archive_stores = None
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).state = "orphaned"
        with monkeypatch.context() as patch:
            patch.setattr(
                ArchiveProvenancePublisher,
                "publish_object",
                lambda *args: pytest.fail("republished original directory"),
            )
            assert owner.advance()
        assert actor._response_json == response and not owner.has_pending
        assert f.calls == {"observe": 2, "execute": 2} and _count(f.case) == 0
        with session_scope(f.case.factory) as session:
            assert session.get(Directory, f.case.collection_id).next_sequence == 0


def test_cold_directory_report_receives_exact_original_without_forward_permission(
    tmp_path, monkeypatch
):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        original = _original(f, _stage(f))
        admitted, response = _admit(original)
        f.owner.report(admitted, response, apply_receipt=lambda *args: None)
        with session_scope(f.case.factory) as session:
            session.get(Upload, f.case.collection_id).state = "orphaned"
        assert drain_original_immutable_report(f.case.factory, f.case.collection_id)
        with session_scope(f.case.factory) as session:
            assert original.source.received(session) is not None
            assert session.get(Directory, f.case.collection_id).next_sequence == 0
        assert f.calls == {"observe": 1, "execute": 2} and _count(f.case) == 0


@contextmanager
def _lose_progress_ack(monkeypatch, committed):
    from tests.unit import test_archive_provenance_authority_finalizer as controls

    with monkeypatch.context() as patch:
        patch.setattr(controls, "finalizer_module", finalizer_module)
        patch.setattr(controls, "Source", Source)
        with controls._lose_progress_ack(patch, committed):
            yield


@pytest.mark.parametrize("committed", [False, True])
def test_directory_progress_receives_exact_original_after_lost_ack(
    tmp_path, monkeypatch, committed
):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        owner = _owner(f)
        assert owner.advance()
        with _lose_progress_ack(monkeypatch, committed):
            with pytest.raises(OSError, match="authority progress"):
                owner.advance()
        assert owner.has_pending and owner._actor is None
        owner._config = owner._archive_stores = None
        if committed:
            with session_scope(f.case.factory) as session:
                session.get(Upload, f.case.collection_id).state = "orphaned"
        assert owner.advance() and not owner.has_pending
        with session_scope(f.case.factory) as session:
            assert session.get(Directory, f.case.collection_id).next_sequence == 1
        assert f.calls == {"observe": 2, "execute": 2}


@pytest.mark.parametrize("field", ["hash_state", "last_progress_sha256", "completion_json"])
def test_root_directory_point_proof_refuses_changed_cursor(tmp_path, monkeypatch, field):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        _complete(f)
        with session_scope(f.case.factory) as session:
            state = session.get(Directory, f.case.collection_id)
            setattr(state, field, "f" * 64)
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict):
                completed_pack_directory(session, session.get(Upload, f.case.collection_id))


@pytest.mark.parametrize("count", [1, 8, 32])
def test_directory_real_keyset_work_and_root_proof_do_not_revisit_published_prefix(
    tmp_path, monkeypatch, count, record_property
):
    with _structure_source(tmp_path, monkeypatch) as f:
        template = json.loads(f.source.publication.plaintext)
        expected = []
        for ordinal in range(count):
            raw = canonical_json_bytes({**template, "artifact_id": f"{ordinal + 100:064x}"})
            identity = provenance_structure_identity(raw)
            with session_scope(f.case.factory) as session:
                _writer(session)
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
                source = StructureSource.load(
                    session, f.case.collection_id, identity.object_id, forward_guard=f.forward_guard
                )
                pack = PackSource.capture(session, (source,), grants=f.grants)
            _publish(_original(f, pack))
            expected.append(pack.descriptor)
        _ready(f)
        queries = []
        engine = f.case.factory.kw["bind"]

        def capture(connection, cursor, statement, parameters, context, executemany):
            if statement.lstrip().upper().startswith("SELECT"):
                queries.append(statement)

        event.listen(engine, "before_cursor_execute", capture)
        try:
            proof = _complete(f, grants=replace(f.grants, metadata_preparation_bytes=8192))
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        pack_queries = [
            q for q in queries if "FROM collection_upload_provenance_pack_publications" in q
        ]
        assert 0 < len(pack_queries) <= 80 * count
        assert all("LIMIT" in q or "pack_id =" in q for q in pack_queries)
        record_property("directory_physical_pack_selects", len(pack_queries))
        queries.clear()
        event.listen(engine, "before_cursor_execute", capture)
        try:
            with session_scope(f.case.factory) as session:
                assert (
                    completed_pack_directory(session, session.get(Upload, f.case.collection_id))
                    == proof
                )
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert len(queries) <= 5
        assert not any("FROM collection_upload_provenance_pack_publications" in q for q in queries)
        record_property("root_directory_point_selects", len(queries))
        with session_scope(f.case.factory) as session:
            rows = list(
                session.scalars(
                    select(Page)
                    .where(Page.collection_id == f.case.collection_id)
                    .order_by(Page.sequence)
                )
            )
        pages = [
            ProvenancePackIndexPage.from_json_bytes(row.document_json.encode()) for row in rows
        ]
        assert [p for page in pages for p in page.packs] == sorted(
            expected, key=lambda p: p.identity
        )
        identity = ProvenancePackIndexIdentity.from_mapping(proof["identity"])
        assert identity.pages == len(pages)
        if count > 1:
            assert len(pages) > 1
        assert f.calls == {"observe": count + len(pages), "execute": count + len(pages)}
        assert _count(f.case) == 0


def test_terminal_and_root_require_received_directory_and_bind_its_exact_completion(
    tmp_path, monkeypatch
):
    from riverhog_archive_contracts import ProvenanceRootDocument

    from tests.unit import test_archive_provenance_authority_checkpoint as authorities
    from tests.unit.test_archive_provenance_publication import _case as format_case
    from tests.unit.test_archive_provenance_volume_checkpoint import _volume_source
    from tests.unit.test_archive_provenance_volume_finalizer import _two_volumes
    from tests.unit.test_finalization_claim_readiness import _current_claim

    with _volume_source(tmp_path, monkeypatch) as f:
        _two_volumes(f)
        f.grants = f.original_grants
        f.forward_guard = _current_claim(f.case).guard
        publication, *_ = format_case("history")
        identity = provenance_structure_identity(publication.plaintext)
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
            logical = StructureSource.load(
                session, f.case.collection_id, identity.object_id, forward_guard=f.forward_guard
            )
            pack = PackSource.capture(session, (logical,), grants=f.grants)
        _publish(_original(f, pack))
        with pytest.raises(Conflict, match="directory is not complete"):
            authorities._stage(f)
        proof = _complete(f)
        f.authority_actors = {}
        f.authority = authorities._stage(f)
        assert f.authority.role == "terminal"
        authorities._publish(f)
        assert authorities._commit(f)
        f.authority = authorities._stage(f)
        assert f.authority.role == "root"
        root = ProvenanceRootDocument.from_json_bytes(f.authority.publication.plaintext)
        assert root.packing.to_mapping() == proof["identity"]
        authorities._publish(f)
        assert authorities._commit(f)
        assert authorities._stage(f) is None
        with session_scope(f.case.factory) as session:
            state = session.get(Directory, f.case.collection_id)
            state.completion_json += " "
        with pytest.raises(Conflict, match="directory completion changed"):
            authorities._stage(f)
        assert _count(f.case) == 0


def test_catalog_projects_actual_directory_ciphertext_before_roots_and_copy_uses_exact_path(
    tmp_path, monkeypatch
):
    from riverhog_core.catalog_models import CollectionArchiveObjectRecord as Object
    from riverhog_core.services.archive_copy_jobs import _destination_object_path
    from riverhog_core.services.collection_uploads import _catalog_cursor, _set_catalog_cursor

    from tests.unit.test_provenance_packed_catalog import _copy

    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        _complete(f)
        with session_scope(f.case.factory) as session:
            upload = _copy(session, f)
            _set_catalog_cursor(
                upload, {"section": "pack-index", "next_sequence": 0, "next_order": 42}
            )
            f.case.service._advance_catalog_archive_objects(session, upload)
        with session_scope(f.case.factory) as session:
            row = session.scalar(select(Object).where(Object.collection_id == f.case.collection_id))
            assert row.kind == "provenance-pack-index"
            assert row.object_order == 42
            assert (
                _destination_object_path(source=row, destination_storage_prefix="copied")
                == "copied/provenance/pack-index/page-" + "0" * 64 + ".json.age"
            )
            upload = session.get(Upload, f.case.collection_id)
            f.case.service._advance_catalog_archive_objects(session, upload)
            assert _catalog_cursor(upload)["section"] == "roots"


@pytest.mark.parametrize("field", ["source_sha256", "receipt_json"])
def test_root_directory_completion_refuses_changed_actual_tail_receiving_proof(
    tmp_path, monkeypatch, field
):
    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        _complete(f)
        with session_scope(f.case.factory) as session:
            row = session.get(Page, (f.case.collection_id, 0))
            if field == "receipt_json":
                value = json.loads(row.receipt_json)
                value["stored_sha256"] = "f" * 64
                row.receipt_json = json.dumps(value, sort_keys=True, separators=(",", ":"))
            else:
                row.source_sha256 = "f" * 64
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict, match="received cursor changed"):
                completed_pack_directory(session, session.get(Upload, f.case.collection_id))


@pytest.mark.parametrize("field", ["source_json", "receipt_json"])
def test_directory_page_refuses_changed_original_physical_pack(tmp_path, monkeypatch, field):
    from riverhog_core.catalog_provenance_publication_models import (
        CollectionUploadProvenancePackPublicationRecord as Pack,
    )

    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        source = _stage(f)
        with session_scope(f.case.factory) as session:
            row = session.get(Pack, (f.case.collection_id, f.source.descriptor.identity))
            value = json.loads(getattr(row, field))
            if field == "source_json":
                value["archive_incarnation_id"] = "f" * 64
            else:
                value["stored_sha256"] = "f" * 64
            setattr(row, field, json.dumps(value, sort_keys=True, separators=(",", ":")))
        with session_scope(f.case.factory) as session:
            with pytest.raises(Conflict):
                source.received(session)


def test_unknown_directory_execution_retains_original_and_refuses_terminal_completion(
    tmp_path, monkeypatch
):
    from tests.unit.test_archive_finalizer_terminal_drain import _terminal

    with _pack_source(tmp_path, monkeypatch) as f:
        _publish(f)
        _ready(f)
        owner = _owner(f)
        execute = f.ports.execute_write
        monkeypatch.setattr(
            f.ports,
            "execute_write",
            lambda invocation, *, content: execute(invocation, content=content).model_copy(
                update={"execution": "unknown"}
            ),
        )
        with pytest.raises(Conflict, match="execution remains unknown"):
            owner.advance()
        actor = owner._actor
        assert owner.has_pending and _count(f.case) == 1
        terminal = _terminal(SimpleNamespace(case=f.case, grants=f.grants))
        with pytest.raises(Conflict, match="execution remains unknown"):
            owner.drain_terminal(terminal)
        assert owner._actor is actor and owner.has_pending and _count(f.case) == 1
        assert f.calls == {"observe": 2, "execute": 2}
