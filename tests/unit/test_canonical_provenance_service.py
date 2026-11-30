from __future__ import annotations

import hashlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event
from unittest.mock import Mock

import pytest
from riverhog_archive_contracts import (
    MemberHistoryBinding,
    member_history_object_path,
    provenance_structure_object_id,
)
from riverhog_core.app_permissions import (
    CATALOG_READ,
    PROVENANCE_EXPORT,
    PROVENANCE_READ,
    ApplicationAccess,
    Principal,
)
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import initialize_db, make_session_factory, session_scope
from riverhog_core.catalog_models import (
    CollectionArtifactProvenanceRecord,
    CollectionArtifactRecord,
    CollectionProvenanceJournalRecord,
    CollectionRecord,
)
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services.canonical_provenance import SqlAlchemyCanonicalProvenanceService
from riverhog_protocol.errors import NotFound, PreconditionFailed
from riverhog_provenance import PreparedHistorySource

from tests.support.provenance_archive import archive_reader_fixture
from tests.support.sqlite_admission import Population
from tests.unit.db_helpers import sqlite_url


def _service(path: Path) -> tuple[SqlAlchemyCanonicalProvenanceService, str]:
    database_url = sqlite_url(path)
    initialize_db(database_url)
    reader, _objects, journal_id, journal_text = archive_reader_fixture()
    with session_scope(make_session_factory(database_url)) as session:
        session.add(
            CollectionRecord(
                id=1,
                creation_idempotency_key="provenance-test",
                creation_identity_sha256="1" * 64,
                creation_custody_mode="custody-transfer",
                delivery_context_id="urn:uuid:cabfc827-91d5-4cde-8f0f-81255b75b1c4",
                artifact_set_identity="2" * 64,
                encryption_format="none",
                passphrase_id="test",
                provenance_identity="3" * 64,
                inventory_identity="4" * 64,
                archive_root_sha256="5" * 64,
                created_at="2026-01-01T00:00:00Z",
            )
        )
        session.flush()
        session.add(
            CollectionArtifactRecord(
                collection_id=1, artifact_id="c" * 64, bytes=7, sha256="a" * 64
            )
        )
        session.add(
            CollectionProvenanceJournalRecord(
                collection_id=1,
                journal_id=journal_id,
                bytes=len(journal_text.encode()),
                sha256="a" * 64,
                entries=1,
                terminal_entry_id="urn:uuid:33333333-3333-4333-8333-333333333333",
                terminal_sequence=0,
                terminal_json_sha256="d" * 64,
            )
        )
        session.flush()
        final_binding = next(reader.iter_bindings())
        session.add(
            CollectionArtifactProvenanceRecord(
                collection_id=1,
                artifact_id="c" * 64,
                journal_id=journal_id,
                through_entry_id="urn:uuid:33333333-3333-4333-8333-333333333333",
                through_sequence=0,
                through_json_sha256="d" * 64,
                prefix_sha256=hashlib.sha256(journal_text.encode()).hexdigest(),
                prefix_bytes=len(journal_text.encode()),
                delivery_association_id="urn:uuid:22222222-2222-4222-8222-222222222222",
                history_sha256=final_binding["history_sha256"],
                history_bytes=int(final_binding["history_bytes"]),
            )
        )
    service = SqlAlchemyCanonicalProvenanceService(
        RuntimeConfig.for_testing(database_url=database_url),
        ArchiveStoreRegistry({}),
    )
    service._archives = Mock()
    service._archives.reader.return_value = reader
    return service, journal_id


def _principal(*permissions: str) -> Principal:
    return Principal(
        id="fixture-reader",
        key_id="fixture-key",
        access=frozenset(
            ApplicationAccess(permission, "collection:1") for permission in permissions
        ),
    )


def test_prepared_scope_is_current_principal_and_exact_root_identity(tmp_path):
    service, _ = _service(tmp_path / "catalog.sqlite3")
    principal = _principal(CATALOG_READ, PROVENANCE_EXPORT)
    first = service.require_history_preparation(
        1, "c" * 64, expected_root="5" * 64, principal=principal
    )
    assert len(first) == 64
    assert first == service.require_history_preparation(
        1, "c" * 64, expected_root="5" * 64, principal=principal
    )
    second = service.require_history_preparation(
        1, "c" * 64, expected_root="5" * 64, principal=replace(principal, id="another-reader")
    )
    assert first != second
    with pytest.raises(PreconditionFailed):
        service.require_history_preparation(
            1, "c" * 64, expected_root="0" * 64, principal=principal
        )


def test_service_refuses_new_preparation_until_original_failed_close_receives(tmp_path):
    service, _ = _service(tmp_path / "catalog.sqlite3")
    population = Population()

    def make():
        return PreparedHistorySource(
            read_structure=lambda _: iter(()),
            read_journal=lambda _: iter(()),
            require_current=lambda: None,
            member_role="member",
            connection_factory=population,
            on_storage_open=service.retain_history_source,
        )

    original, active = make(), make()
    population.connections[0].close_failures = 1
    with pytest.raises(OSError, match="unconfirmed"):
        service.receive_history_source(original)
    assert original in service._preparation_receiving and population.active == 2
    with pytest.raises(RuntimeError, match="original preparation receiving"):
        service.require_history_preparation_admission()
    reads = service._archives.reader.call_count
    with pytest.raises(RuntimeError, match="original preparation receiving"):
        next(
            service.iter_history_preparation(
                1, expected_root="5" * 64, principal=_principal(CATALOG_READ, PROVENANCE_EXPORT)
            )
        )
    assert reads == service._archives.reader.call_count
    with pytest.raises(RuntimeError, match="active original"):
        service.close()
    assert original.cleanup_complete and not active.cleanup_complete
    assert population.active == 1 and population.connections[0].close_calls == 2
    service.receive_history_source(active)
    service.close()
    assert population.active == 0 and not service._preparation_owners


def test_service_serializes_original_receiving_without_closing_active_stream_twice(tmp_path):
    service, _ = _service(tmp_path / "catalog.sqlite3")
    source = PreparedHistorySource(
        read_structure=lambda _: iter(()),
        read_journal=lambda _: iter(()),
        require_current=lambda: None,
        member_role="member",
        on_storage_open=service.retain_history_source,
    )
    original_close = source.close
    entered, release = Event(), Event()
    calls = []

    def close():
        calls.append(True)
        entered.set()
        assert release.wait(timeout=5)
        original_close()

    source.close = close
    with ThreadPoolExecutor(max_workers=1) as worker:
        receiving = worker.submit(service.receive_history_source, source)
        assert entered.wait(timeout=5)
        try:
            with pytest.raises(RuntimeError, match="already in progress"):
                service.receive_history_source(source)
            with pytest.raises(RuntimeError, match="already in progress"):
                service.close()
        finally:
            release.set()
        receiving.result()
    service.close()
    assert calls == [True] and source.cleanup_complete


def test_service_retains_passive_constructor_refused_after_shutdown_without_directory_acquisition(
    tmp_path, monkeypatch
):
    from riverhog_provenance import history_source

    service, _ = _service(tmp_path / "catalog.sqlite3")
    service.close()
    originals = []

    def retain(source):
        originals.append(source)
        service.retain_history_source(source)

    def acquire(*args, **kwargs):
        pytest.fail("a refused passive constructor acquired a directory")

    monkeypatch.setattr(history_source, "mkdtemp", acquire)
    with pytest.raises(RuntimeError, match="original preparation receiving"):
        PreparedHistorySource(
            read_structure=lambda _: iter(()),
            read_journal=lambda _: iter(()),
            require_current=lambda: None,
            member_role="member",
            on_storage_open=retain,
        )
    source = originals[0]
    try:
        assert source in service._preparation_owners
        assert source not in service._preparation_receiving
        assert source.cleanup_complete and source._directory is None
        with pytest.raises(RuntimeError, match="active original"):
            service.close()
        # The operation's finally block begins original receiving only after
        # its constructor has returned; shutdown never races that constructor.
        service.receive_history_source(source)
        service.close()
        assert source.cleanup_complete and not service._preparation_owners
    finally:
        if not source.cleanup_complete:
            source.close()


def test_exact_journal_corpus_is_root_fenced_and_export_authorized(tmp_path: Path) -> None:
    service, journal_id = _service(tmp_path / "catalog.sqlite3")
    exporter = _principal(CATALOG_READ, PROVENANCE_EXPORT)
    page = service.list_journals(1, page_size=1, after_journal_id=None, principal=exporter)
    assert page == {
        "collection_id": "1",
        "archive_root_sha256": "5" * 64,
        "journals": [
            {
                "journal_id": journal_id,
                "bytes": str(len(b"first-frame\nsecond-frame\n")),
                "sha256": service.journal_metadata(1, journal_id, principal=exporter)[1],
            }
        ],
        "next_journal_id": None,
    }
    assert (
        service.list_journals(1, page_size=1, after_journal_id=journal_id, principal=exporter)[
            "journals"
        ]
        == []
    )
    with pytest.raises(NotFound):
        service.list_journals(
            1, page_size=1, after_journal_id=None, principal=_principal(CATALOG_READ)
        )
    with pytest.raises(NotFound):
        service.list_journals(
            1, page_size=1, after_journal_id=None, principal=_principal(PROVENANCE_EXPORT)
        )


def test_member_provenance_requires_root_selected_binding_and_read_permission(
    tmp_path: Path,
) -> None:
    service, journal_id = _service(tmp_path / "catalog.sqlite3")
    reader = _principal(CATALOG_READ, PROVENANCE_READ)
    detail = service.get_artifact(1, "c" * 64, principal=reader)
    assert detail["artifact"]["artifact_id"] == "c" * 64
    assert detail["binding"]["journal"]["journal_id"] == journal_id
    with pytest.raises(NotFound):
        service.get_artifact(1, "c" * 64, principal=_principal(CATALOG_READ))
    with session_scope(service._session_factory) as session:
        projection = session.get(CollectionArtifactProvenanceRecord, (1, "c" * 64))
        assert projection is not None
        projection.prefix_sha256 = "0" * 64
    with pytest.raises(NotFound, match="archive does not confirm"):
        service.get_artifact(1, "c" * 64, principal=reader)


def test_one_read_reuses_verified_objects_without_reusing_the_next_request(tmp_path: Path) -> None:
    service, journal_id = _service(tmp_path / "catalog.sqlite3")
    source = service._archives.reader.return_value
    original = source._read_object
    reads: Counter[str] = Counter()

    def counted(path: str):
        reads[path] += 1
        yield from original(path)

    source._read_object = counted
    principal = _principal(CATALOG_READ, PROVENANCE_READ, PROVENANCE_EXPORT)
    for operation in (
        lambda: service.get_artifact(1, "c" * 64, principal=principal),
        lambda: service.list_journals(1, page_size=1, after_journal_id=None, principal=principal),
        lambda: service.journal_metadata(1, journal_id, principal=principal),
        lambda: b"".join(service.iter_journal_range(1, journal_id, principal=principal)),
    ):
        reads.clear()
        operation()
        assert reads["provenance/root.json.age"] == 1
        assert max(reads.values()) == 1
        previous = reads.copy()
        operation()
        assert reads == Counter({path: 2 * count for path, count in previous.items()})


def test_history_structure_read_checks_export_authority_and_root_before_and_after(
    tmp_path: Path,
) -> None:
    service, _ = _service(tmp_path / "catalog.sqlite3")
    source = service._archives.reader.return_value
    binding = MemberHistoryBinding.from_mapping(next(source.iter_bindings()))
    path = member_history_object_path(binding.history_sha256)
    object_id = provenance_structure_object_id(path)
    exporter = _principal(CATALOG_READ, PROVENANCE_EXPORT)
    assert service.get_structure_object(1, object_id, expected_root="5" * 64, principal=exporter)
    with pytest.raises(NotFound):
        service.get_structure_object(
            1,
            object_id,
            expected_root="5" * 64,
            principal=_principal(CATALOG_READ, PROVENANCE_READ),
        )
    with pytest.raises(PreconditionFailed):
        service.get_structure_object(1, object_id, expected_root="0" * 64, principal=exporter)

    original = source._read_object

    def changed_root(selected_path: str):
        yield from original(selected_path)
        if selected_path == path:
            with session_scope(service._session_factory) as session:
                collection = session.get(CollectionRecord, 1)
                assert collection is not None
                collection.archive_root_sha256 = "0" * 64

    source._read_object = changed_root
    with pytest.raises(PreconditionFailed):
        service.get_structure_object(1, object_id, expected_root="5" * 64, principal=exporter)
