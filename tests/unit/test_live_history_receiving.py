from __future__ import annotations

import hashlib
from dataclasses import replace
from types import SimpleNamespace

import pytest
from riverhog_archive_contracts import (
    MEMBER_HISTORY_IMPORTS_SCHEMA,
    RecordPage,
    RecordSetCommitment,
)
from riverhog_core.archive_store_registry import ArchiveStoreRegistry
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadArtifactProvenanceBindingRecord as Binding
from riverhog_core.runtime_config import RuntimeConfig
from riverhog_core.services import primary_facts_jobs
from riverhog_core.services.archive_artifact_custody import ArchiveArtifactCustodyFinalizer
from riverhog_core.services.upload_journal_result_receiving import UploadJournalResultOpening
from riverhog_core.services.upload_journal_validation_jobs import retire_source
from riverhog_protocol import ArtifactId
from riverhog_protocol.errors import Conflict
from riverhog_provenance import JournalResultOpening, ProvenanceValidationError, new_id

from tests.unit.test_canonical_upload_custody import _construction
from tests.unit.test_primary_facts_lifecycle import (
    Cleanup,
    current,
    finish,
    lifecycle_case,
    registered,
)
from tests.unit.test_upload_journal_result import open_result, sealed


@pytest.mark.parametrize("fault", ["callback", "close-before", "close-after"])
def test_custody_selection_keeps_original_native_receiving_before_retry(
    tmp_path, monkeypatch, journal_constructions, fault
):
    with sealed(tmp_path, journal_constructions=journal_constructions) as (
        engine,
        factory,
        root,
        _job,
        _raw,
    ):
        selections = []

        def select(resources):
            selections.append(resources)
            if len(selections) > 1:
                return None
            with factory() as session, session.begin():
                result = open_result(session, root, upload_result_openings=resources)
                assert result.journal_id
            raise OSError("selection reply lost after actual result admission")

        owner = ArchiveArtifactCustodyFinalizer(
            factory,
            collection_id=1,
            artifact_id="a" * 64,
            config=RuntimeConfig.for_testing(database_url=str(engine.url)),
            archive_stores=ArchiveStoreRegistry({}),
            forward_guard=lambda _: None,
            select_source=select,
            construction_factory=journal_constructions.retain,
        )
        with monkeypatch.context() as patch:
            if fault == "callback":
                retain = UploadJournalResultOpening.retain_native
                callbacks = []

                def fail_callback(self, native):
                    retain(self, native)
                    callbacks.append((self, native))
                    assert self.native is native
                    raise OSError("original opening callback failed after retention")

                def refuse_native_close(self):
                    assert callbacks[-1][1] is self
                    raise OSError("original callback cleanup remains unconfirmed")

                patch.setattr(UploadJournalResultOpening, "retain_native", fail_callback)
                patch.setattr(JournalResultOpening, "close", refuse_native_close)
            with pytest.raises(OSError):
                owner.advance()
        assert owner.has_pending and owner._selection is None
        (original,) = owner.result_resources._openings
        assert original.native is not None
        if fault == "callback":
            assert callbacks == [(original, original.native)]
        assert selections == [owner.result_resources]
        if fault != "callback":
            result = original.result
            assert result is not None
            close = type(result).close

            def uncertain_close(self):
                if self is result:
                    if fault == "close-after":
                        close(self)
                    raise OSError("original result close remains unconfirmed")
                return close(self)

            with monkeypatch.context() as patch:
                patch.setattr(type(result), "close", uncertain_close)
                with pytest.raises(OSError, match="unconfirmed"):
                    owner.advance()
                assert owner.result_resources._openings == [original]
                assert selections == [owner.result_resources]
        assert owner.advance() is False
        assert not owner.has_pending and not owner.result_resources.pending
        assert selections == [owner.result_resources, owner.result_resources]


def test_new_history_wake_observes_committed_inputs_and_failed_mutation_does_not_wake(tmp_path):
    case = _construction(tmp_path)
    authority = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
    case.service.stage_history_structure(1, RecordPage(authority, 0, (), True).to_json_bytes())
    notifications = []

    def notify():
        with session_scope(case.factory) as independent:
            binding = independent.get(Binding, (1, case.member_id))
            assert binding.history_imports_ref_json is not None
            notifications.append(binding.history_imports_ref_json)

    try:
        with case.service.archive_maintenance_wakeup(notify):
            case.service.set_member_history_inputs(1, ArtifactId(case.member_id), authority)
            assert len(notifications) == 1
            with pytest.raises(Conflict, match="cannot be replaced"):
                case.service.set_member_history_inputs(
                    1,
                    ArtifactId(case.member_id),
                    replace(authority, records_sha256="f" * 64),
                )
            assert len(notifications) == 1
    finally:
        case.service.close()
        case.factory.kw["bind"].dispose()


def test_source_replacement_fences_shared_owner_but_sanctioned_extension_keeps_identity(tmp_path):
    with lifecycle_case(tmp_path) as case:
        original = registered(case)
        with session_scope(case.factory) as session:
            retire_source(session, 1, "journal", "attempt", accepted_prefix_extension=True)
        assert current(case, original.workspace_id) == original
        with session_scope(case.factory) as session:
            assert primary_facts_jobs.current(session, original)
            retire_source(session, 1, "journal", "attempt")
            assert not primary_facts_jobs.current(session, original)
        changed = current(case, original.workspace_id)
        assert changed.workspace_id == original.workspace_id
        assert changed.version != original.version and changed.failure is not None
        assert changed.state == original.state


def test_rejected_imported_state_receives_partial_owner_before_corrected_admission(
    tmp_path, record_property
):
    from tests.unit.test_collection_uploads import _upload_provenance_journal
    from tests.unit.test_imported_history_finalization import _source_material

    case = _construction(tmp_path)
    material = _source_material()
    old = case.service._primary_facts._owners[1]
    before = dict(case.service._primary_facts.metrics)

    def stage(imported):
        commitment = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA)
        commitment.update(imported.key, imported.to_mapping())
        authority = commitment.ref()
        page = RecordPage(
            authority, 0, ({"key": imported.key, "value": imported.to_mapping()},), False
        )
        case.service.stage_history_structure(1, page.to_json_bytes())
        case.service.stage_history_structure(1, RecordPage(authority, 1, (), True).to_json_bytes())
        return authority

    try:
        _upload_provenance_journal(
            case.service,
            1,
            material.primary.journal.journal_id,
            material.raw,
            hashlib.sha256(material.raw).hexdigest(),
        )
        for content in material.objects.values():
            case.service.stage_history_structure(1, content)
        wrong = replace(
            material.imported,
            input_state={**material.imported.input_state, "assertion_id": new_id()},
        )
        with pytest.raises(ProvenanceValidationError, match="source primary"):
            case.service.set_member_history_inputs(1, ArtifactId(case.member_id), stage(wrong))
        with session_scope(case.factory) as session:
            assert session.get(Binding, (1, case.member_id)).history_imports_ref_json is None
        assert old.history_failed and old.corpus is not None
        assert old.corpus._db.execute("SELECT count(*) FROM history_nodes").fetchone()[0] > 0
        correct = stage(material.imported)
        with pytest.raises(Conflict, match="original resource receiving"):
            case.service.set_member_history_inputs(1, ArtifactId(case.member_id), correct)
        assert old.closing and old.workspace.received and not old.input_results.pending
        assert 1 not in case.service._primary_facts._owners
        cleanup = SimpleNamespace(
            factory=case.factory,
            root=case.service._primary_facts._root,
            originals=[],
            cleanup=Cleanup(case.factory, case.service._primary_facts._root),
        )
        finish(cleanup, old.job.workspace_id)
        for original in cleanup.originals:
            original.close()
        assert (
            case.service.set_member_history_inputs(1, ArtifactId(case.member_id), correct)
            == correct
        )
        replacement = case.service._primary_facts._owners[1]
        assert replacement.job.workspace_id != old.job.workspace_id
        assert not replacement.history_failed
        record_property(
            "growth_observations",
            {
                "scope": "rejected-state-and-corrected-current-admission",
                "primary_owner": {
                    key: value - before.get(key, 0)
                    for key, value in case.service._primary_facts.metrics.items()
                },
            },
        )
    finally:
        case.service.close()
        case.factory.kw["bind"].dispose()


def test_history_constructor_capacity_receives_original_before_releasing_turn(tmp_path):
    case = _construction(tmp_path)
    preparation = case.service._primary_facts
    old = preparation._owners[1]
    cleanup = SimpleNamespace(
        factory=case.factory,
        root=preparation._root,
        originals=[],
        cleanup=Cleanup(case.factory, preparation._root),
    )
    holders = []
    try:
        with session_scope(case.factory) as session:
            assert preparation.retire(session, 1)
        finish(cleanup, old.job.workspace_id)
        authority = RecordSetCommitment(MEMBER_HISTORY_IMPORTS_SCHEMA).ref()
        case.service.stage_history_structure(1, RecordPage(authority, 0, (), True).to_json_bytes())
        storage = case.service._journal_storage
        assert storage.status.connections == 0
        for _ in range(storage.status.connection_limit - 1):
            original = storage.journal()
            holders.append(original)
            original.scope.reserve()
        before = preparation.metrics["capacity_deferrals"]
        with pytest.raises(Conflict, match="original resource receiving"):
            case.service.set_member_history_inputs(1, ArtifactId(case.member_id), authority)
        assert preparation.metrics["capacity_deferrals"] == before + 1
        assert 1 not in preparation._owners
        assert storage.status.connections == len(holders)
        with session_scope(case.factory) as session:
            retired = primary_facts_jobs.find_pending(session, 1)
            assert retired is not None and retired.state == "corpus"
        for original in holders:
            assert original.close_step()
        holders.clear()
        finish(cleanup, retired.workspace_id)
        assert (
            case.service.set_member_history_inputs(1, ArtifactId(case.member_id), authority)
            == authority
        )
    finally:
        for original in reversed(holders):
            original.close_step()
        for original in cleanup.originals:
            original.close()
        case.service.close()
        case.factory.kw["bind"].dispose()
