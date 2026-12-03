from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from a_riverhog_filesystem_store import FilesystemStorageAdapter, FilesystemStorageAdapterConfig
from a_riverhog_filesystem_store import incarnation as filesystem_incarnation
from riverhog_archive_contracts import (
    MEMBER_HISTORY_IMPORTS_SCHEMA,
    RecordPage,
    RecordSetCommitment,
)
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalChunkRecord as Chunk
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalRecord as Journal
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.services import archive_artifact_custody as module
from riverhog_core.services.archive_artifact_custody_receipt import (
    ArchiveArtifactCustodyReceiptSource as Receipt,
)
from riverhog_core.services.collection_upload_authority import require_open_upload_writes
from riverhog_core.stores.storage_adapter_archive_objects import (
    StorageAdapterImmutableArchiveObjectStore,
)
from riverhog_protocol import ArtifactId
from riverhog_protocol.collection_completion import (
    COMPLETION_REQUIRED_RECORD_KINDS,
    CollectionCompletionRequirementDocument,
)
from riverhog_protocol.errors import Conflict
from sqlalchemy import select

from tests.unit.test_archive_artifact_custody_receipt import (
    _counts,
    _terminal,
)
from tests.unit.test_archive_artifact_custody_receipt import (
    _lose_reply as _lose_receipt_reply,
)
from tests.unit.test_archive_finalizer_registry import _receive
from tests.unit.test_archive_provenance_pack_writer import _lose_ack
from tests.unit.test_archive_write_execution import _executor
from tests.unit.test_canonical_upload_custody import _construction, _seal_payload, _select_custody


@contextmanager
def _case(tmp_path, monkeypatch, *, mode="direct", later_checkpoint=False):
    requirement = CollectionCompletionRequirementDocument(
        execution_id="a" * 64,
        execution_envelope_sha256="b" * 64,
        controller_evidence_sha256="c" * 64,
        record_kinds=COMPLETION_REQUIRED_RECORD_KINDS,
    )
    case = _construction(tmp_path, requirement, later_checkpoint=later_checkpoint)
    _seal_payload(case)
    inputs = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
    case.service.stage_history_structure(1, RecordPage(inputs, 0, (), True).to_json_bytes())
    case.service.set_member_history_inputs(1, ArtifactId(case.member_id), inputs)
    with session_scope(case.factory) as session:
        incarnation = session.get(Upload, 1).archive_incarnation_id
    root = tmp_path / "custody-provider"
    root.mkdir()
    with monkeypatch.context() as patch:
        patch.setattr(filesystem_incarnation, "uuid4", lambda: uuid.UUID(incarnation))
        assert filesystem_incarnation.provision_storage_root(root) == incarnation
    try:
        with (
            FilesystemStorageAdapter(
                FilesystemStorageAdapterConfig(root=root, minimum_free_bytes=0)
            ) as adapter,
            _executor(adapter, mode) as transport,
        ):
            physical = StorageAdapterImmutableArchiveObjectStore(transport)
            calls = {"observe": 0, "execute": 0}

            class Ports:
                def observe_immutable_object(self, request):
                    calls["observe"] += 1
                    return physical.observe_immutable_object(request)

                def execute_write(self, invocation, *, content):
                    calls["execute"] += 1
                    return physical.execute_write(invocation, content=content)

            ports = Ports()
            binding = SimpleNamespace(
                immutable_objects=physical, require_immutable_writes=lambda: ports
            )

            def require_incarnation(name, selected):
                assert name == "archive" and selected == incarnation
                return binding

            case.service._archive_stores = SimpleNamespace(
                require_incarnation=require_incarnation, require=lambda name: binding
            )
            case.calls = calls
            case.ports = ports
            yield case
    finally:
        case.factory.kw["bind"].dispose()


def _owner(case):
    def guard(session):
        require_open_upload_writes(session, session.get(Upload, 1))

    return case.service._artifact_custody_owner(1, case.member_id, forward_guard=guard)


def _kind(selection):
    return "dependencies" if selection.dependencies else "receipt"


def _prime(case, kind):
    for _ in range(4):
        selected = _select_custody(case)
        assert selected is not None
        if (
            (kind == "receipt" and selected.receipt_source is not None)
            or (
                kind == "structure" and any(isinstance(item, str) for item in selected.dependencies)
            )
            or (
                kind == "journal"
                and any(not isinstance(item, str) for item in selected.dependencies)
            )
        ):
            return selected
        assert _owner(case).advance()
    pytest.fail("the verified custody stage was not reached")


def _forbidden(*args, **kwargs):
    pytest.fail("original custody work cannot select or construct a replacement")


@pytest.mark.parametrize("mode", ("direct", "http"))
def test_verified_member_custody_uses_actual_retained_dependencies_before_the_receipt(
    tmp_path, monkeypatch, mode
):
    with _case(tmp_path, monkeypatch, mode=mode) as case:
        for kind in ("dependencies", "receipt"):
            assert _kind(_select_custody(case)) == kind
            owner = _owner(case)
            assert not owner.has_pending
            assert owner.advance() is True and not owner.has_pending
            calls = dict(case.calls)
            owner._select_source = _forbidden
            assert owner.advance() is True and case.calls == calls
        assert _counts(case) == (1, 3)
        empty = _owner(case)
        assert empty.advance() is False and not empty.has_pending
        empty._select_source = _forbidden
        assert empty.advance() is False
        assert case.calls == {"observe": 1, "execute": 1}


@pytest.mark.parametrize(
    ("kind", "phase"),
    (
        ("structure", "report"),
        ("structure", "retirement"),
        ("journal", "report"),
        ("journal", "retirement"),
        ("journal", "association"),
        ("receipt", "receipt"),
    ),
)
@pytest.mark.parametrize("committed", (False, True))
def test_custody_selection_and_child_survive_actual_acknowledgement_loss(
    tmp_path, monkeypatch, kind, phase, committed
):
    with _case(tmp_path, monkeypatch) as case:
        _prime(case, kind)
        owner = _owner(case)
        fault = (
            _lose_receipt_reply(monkeypatch, committed)
            if kind == "receipt"
            else _lose_ack(monkeypatch, phase, committed)
        )
        with fault:
            with pytest.raises(OSError):
                owner.advance()
        selected, original = owner._selection, owner._original
        assert selected is not None and original is not None and owner.has_pending
        assert original.has_pending
        calls = dict(case.calls)
        owner._select_source = _forbidden
        owner._config = owner._archive_stores = None
        monkeypatch.setattr(case.service, "_select_artifact_custody", _forbidden)
        assert owner.advance() is True and not owner.has_pending
        assert owner._selection is selected and owner._original is original
        assert owner.advance() is True and case.calls == calls
        assert _counts(case) == ((1, 3) if kind == "receipt" else (0, 0))


@pytest.mark.parametrize("change", ("sha256", "content"))
def test_verified_journal_selection_cannot_be_replaced_before_child_execution(
    tmp_path, monkeypatch, change
):
    with _case(tmp_path, monkeypatch) as case:
        verified = _prime(case, "journal")
        original = case.service._select_artifact_custody
        selections = []

        def select(*args, **options):
            selected = original(*args, **options)
            selections.append(selected)
            journal = next(item for item in verified.dependencies if not isinstance(item, str))
            with session_scope(case.factory) as session:
                if change == "sha256":
                    session.get(Journal, (1, journal.journal_id)).sha256 = "f" * 64
                else:
                    chunk = session.get(Chunk, (1, journal.journal_id, 0))
                    chunk.content = b"!" + chunk.content[1:]
            return selected

        monkeypatch.setattr(case.service, "_select_artifact_custody", select)
        owner = _owner(case)
        calls = dict(case.calls)
        with pytest.raises(Conflict, match="verified artifact custody journal selection changed"):
            owner.advance()
        assert owner.has_pending and len(selections) == 1 and case.calls == calls
        owner._select_source = _forbidden
        with pytest.raises(Conflict, match="verified artifact custody journal selection changed"):
            owner.advance()
        assert case.calls == calls


@pytest.mark.parametrize("returned", (False, True))
def test_unconfirmed_custody_child_constructor_cannot_be_replayed_or_drained_as_closed(
    tmp_path, monkeypatch, returned
):
    with _case(tmp_path, monkeypatch) as case:
        owner = _owner(case)
        constructed = []

        def unknown(*args, **kwargs):
            constructed.append(1)
            if returned:
                return None
            raise OSError("synthetic unconfirmed custody constructor")

        with monkeypatch.context() as patch:
            patch.setattr(module, "ArchiveProvenancePackWriter", unknown)
            with pytest.raises(ValueError if returned else OSError):
                owner.advance()
        owner._select_source = _forbidden
        with pytest.raises(Conflict, match="constructor remains unresolved"):
            owner.advance()
        assert constructed == [1] and owner.has_pending
        operation = _terminal(case)
        assert owner.drain_terminal(operation) == "pending"
        assert owner.drain_terminal(operation) == "pending"
        assert case.calls == {"observe": 0, "execute": 0}


def test_custody_terminal_drain_keeps_the_original_physical_report(tmp_path, monkeypatch):
    with _case(tmp_path, monkeypatch) as case:
        _prime(case, "journal")
        owner = _owner(case)
        with _lose_ack(monkeypatch, "report", True):
            with pytest.raises(OSError):
                owner.advance()
        selected, original = owner._selection, owner._original
        owner._select_source = _forbidden
        operation = _terminal(case)
        assert owner.drain_terminal(operation) == "closed"
        assert owner._selection is selected and owner._original is original and owner.has_pending
        with pytest.raises(Conflict, match="stopped for its terminal"):
            owner.advance()
        assert _counts(case) == (0, 0)


def test_custody_terminal_poll_does_not_wait_for_original_logical_receiving(tmp_path, monkeypatch):
    with _case(tmp_path, monkeypatch) as case:
        _prime(case, "receipt")
        owner = _owner(case)
        entered, release = threading.Event(), threading.Event()
        actual = Receipt.apply

        def held(source, session):
            entered.set()
            assert release.wait(10)
            return actual(source, session)

        monkeypatch.setattr(Receipt, "apply", held)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                active = pool.submit(owner.advance)
                assert entered.wait(5) and owner.has_pending
                assert owner.drain_terminal("not-selected") == "busy"
                release.set()
                assert active.result(timeout=5) is True
        finally:
            release.set()
        assert _counts(case) == (1, 3)


def test_registry_receives_the_original_custody_turn_without_another_verification_walk(
    tmp_path, monkeypatch
):
    with _case(tmp_path, monkeypatch) as case:
        _prime(case, "journal")
        owner = _owner(case)
        received = []

        def feedback(progressed):
            received.append(progressed)
            if len(received) == 1:
                raise OSError("synthetic custody workflow reply loss")

        def completed():
            (result,) = _receive(case.service._archive_finalizers, case.service._archive_execution)
            return result.result()

        work = case.service._archive_finalizer_work
        assert (
            work._submit(
                1, "member-custody", lambda: owner, lambda current: current.advance(), feedback
            )
            == "submitted"
        )
        with pytest.raises(OSError, match="workflow reply loss"):
            completed()
        owner._select_source = _forbidden
        calls = dict(case.calls)
        assert work._submit(1, "fresh-selection", _forbidden, _forbidden, _forbidden) == "submitted"
        result = completed()
        assert result.selection == "member-custody" and result.progressed
        assert received == [True, True] and case.calls == calls and _counts(case) == (0, 0)


def test_custody_reuses_exact_terminal_semantics_but_rereads_current_bytes(tmp_path, monkeypatch):
    from riverhog_core.services import collection_uploads as source
    from riverhog_provenance import JournalValidationSession, history

    with _case(tmp_path, monkeypatch) as case:
        reads = []
        original = source._iter_upload_journal_chunks

        def read(*args, **options):
            chunks = tuple(original(*args, **options))
            reads.append(sum(map(len, chunks)))
            yield from chunks

        monkeypatch.setattr(source, "_iter_upload_journal_chunks", read)
        monkeypatch.setattr(history, "validate_journal_chunks", _forbidden)
        monkeypatch.setattr(JournalValidationSession, "advance", _forbidden)
        for _ in range(2):
            owner = _owner(case)
            assert owner.advance() and not owner.has_pending
            assert not owner.result_resources.pending
        assert len(reads) >= 4 and set(reads) == {len(case.primary.content)}
        assert _counts(case) == (1, 3)
        assert case.service._journal_storage.status.connections == 0


@pytest.mark.parametrize("fault", ("bytes", "job"))
def test_custody_result_reuse_rejects_changed_current_inputs_before_provider_work(
    tmp_path, monkeypatch, fault
):
    from riverhog_core.catalog_journal_validation_models import JournalValidationJobRecord as Job
    from riverhog_core.journal_validation_workspace import LostJournalValidationWorkspace
    from riverhog_provenance import ProvenanceValidationError

    with _case(tmp_path, monkeypatch) as case:
        with session_scope(case.factory) as session:
            if fault == "bytes":
                chunk = session.get(Chunk, (1, case.primary.journal_id, 0))
                chunk.content = b"!" + chunk.content[1:]
            else:
                job = session.scalar(select(Job))
                job.state = "failed"
        owner = _owner(case)
        with pytest.raises(
            ProvenanceValidationError if fault == "bytes" else LostJournalValidationWorkspace
        ):
            owner.advance()
        assert case.calls == {"observe": 0, "execute": 0}
        owner.result_resources.close()
        assert not owner.has_pending
        assert case.service._journal_storage.status.connections == 0


def test_custody_keeps_earlier_prefix_semantics_instead_of_terminal_substitution(
    tmp_path, monkeypatch
):
    from riverhog_provenance import history

    with _case(tmp_path, monkeypatch, later_checkpoint=True) as case:
        actual, selected = history.validate_journal_chunks, []

        def validate(*args, **options):
            selected.append(options["expected_anchor"])
            return actual(*args, **options)

        monkeypatch.setattr(history, "validate_journal_chunks", validate)
        for _ in range(2):
            assert _owner(case).advance()
        expected = case.primary.binding.journal.model_dump(mode="json")
        assert selected == [expected] * 2
        assert int(expected["prefix_bytes"]) < len(case.primary.content)
        assert _counts(case) == (1, 3)


def test_unreceived_selection_result_blocks_effects_without_reselecting(tmp_path, monkeypatch):
    with _case(tmp_path, monkeypatch) as case:
        owner = _owner(case)
        original, closes = owner.result_resources.close, []

        def close():
            closes.append(True)
            if len(closes) == 2:
                raise OSError("synthetic unconfirmed selected result receiving")
            original()

        monkeypatch.setattr(owner.result_resources, "close", close)
        with pytest.raises(OSError, match="unconfirmed selected result"):
            owner.advance()
        selected = owner._selection
        assert selected is not None and owner.has_pending
        assert case.calls == {"observe": 0, "execute": 0}
        owner._select_source = _forbidden
        assert owner.advance() and not owner.has_pending
        assert owner._selection is selected and not owner.result_resources.pending


@pytest.mark.parametrize("quantum", [1, 2])
def test_ready_dependency_quantum_limits_one_turn_without_limiting_complete_member(
    tmp_path, monkeypatch, quantum
):
    from riverhog_core.services import collection_uploads

    monkeypatch.setattr(collection_uploads, "PROVENANCE_PACK_OBJECTS_MAX", quantum)
    with _case(tmp_path, monkeypatch) as case:
        completed = False
        for _ in range(5):
            selected = _select_custody(case)
            assert selected is not None
            assert len(selected.dependencies) <= quantum
            assert _owner(case).advance()
            assert case.service._journal_storage.status.connections == 0
            if selected.receipt_source is not None:
                completed = True
                break
        assert completed and _select_custody(case) is None
        assert _counts(case) == (1, 3)
        physical = 2 if quantum == 1 else 1
        assert case.calls == {"observe": physical, "execute": physical}
