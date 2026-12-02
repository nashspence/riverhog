from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.services.archive_finalization_pipeline import (
    ArchiveFinalizationPipeline,
    ArchiveFinalizationStagePlan,
)
from riverhog_core.services.archive_write_admission import ArchiveWriteAdmission
from riverhog_core.services.immutable_archive_receiving import OriginalImmutableArchiveReport
from riverhog_protocol.errors import Conflict

from tests.unit.test_archive_catalog_finalizer import (
    _cursor,
    _lose_commit_reply,
)
from tests.unit.test_archive_catalog_finalizer import (
    _original as _catalog_case,
)
from tests.unit.test_archive_finalizer_registry import _receive
from tests.unit.test_archive_immutable_source_receiving import _original_report
from tests.unit.test_archive_volume_metadata_receiving import _count
from tests.unit.test_finalization_claim_readiness import _claim_snapshot
from tests.unit.test_original_immutable_archive_report import _lose_reply


def _pipeline(case, *stages):
    return ArchiveFinalizationPipeline(
        case.factory,
        collection_id=case.collection_id,
        stages=tuple(ArchiveFinalizationStagePlan.fixed(create) for create in stages),
    )


def _forbidden(*args, **kwargs):
    pytest.fail("a retained pipeline cannot select fresh work")


def _terminal(case):
    return ArchiveWriteAdmission(case.factory).select_terminal(
        case.collection_id,
        kind="cancel",
        request={"fixture": "original-pipeline"},
        principal_id="uploader",
        key_id=None,
        grants=case.service._config.archive_write,
        guard=lambda session: None,
        validate_selection=lambda *args: None,
    )


@pytest.mark.parametrize("progressed", (False, True))
def test_real_pipeline_skips_closed_false_stages_and_caches_one_original_turn(
    tmp_path, monkeypatch, progressed
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        if not progressed:
            with session_scope(case.factory) as session:
                session.get(Upload, case.collection_id).archive_tree_sha256 = "a" * 64
        report = OriginalImmutableArchiveReport(case.factory, case.collection_id)
        created = []

        def stage(name, owner):
            def create():
                created.append(name)
                return owner

            return create

        owner = _pipeline(case, stage("reports", report), stage("tree", catalog))
        assert created == [] and not owner.has_pending
        assert owner.advance() is progressed and not owner.has_pending
        cursor = _cursor(case, catalog)
        assert created == ["reports", "tree"] and report._result is False
        assert owner.advance() is progressed and _cursor(case, catalog) == cursor
        assert created == ["reports", "tree"]


@pytest.mark.parametrize("phase", ("receive", "retire"))
@pytest.mark.parametrize("committed", (False, True))
def test_pipeline_keeps_the_original_closed_report_before_any_next_stage(
    tmp_path, monkeypatch, phase, committed
):
    with _original_report(tmp_path, monkeypatch, "volume", receive=False) as (
        fixture,
        source,
        admission,
        admitted,
        receipt,
    ):
        case = fixture.case
        report = OriginalImmutableArchiveReport(case.factory, case.collection_id)
        owner = _pipeline(case, lambda: report, _forbidden)
        with _lose_reply(monkeypatch, report, phase, committed):
            with pytest.raises(OSError):
                owner.advance()
        selected = report._selected
        assert owner.has_pending and owner._original is report and owner._index == 0
        monkeypatch.setattr(report._admission, "load_next_collection_report", _forbidden)
        assert owner.advance() is True and not owner.has_pending
        assert report._selected is selected and _count(case) == 0
        assert owner.advance() is True


@pytest.mark.parametrize("committed", (False, True))
def test_pipeline_retries_the_same_catalog_cursor_after_commit_reply_loss(
    tmp_path, monkeypatch, committed
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        report = OriginalImmutableArchiveReport(case.factory, case.collection_id)
        owner = _pipeline(case, lambda: report, lambda: catalog, _forbidden)
        with _lose_commit_reply(monkeypatch, committed=committed):
            with pytest.raises(OSError):
                owner.advance()
        assert owner.has_pending and owner._original is catalog and owner._index == 1
        assert report._result is False and catalog.has_pending
        assert owner.advance() is True and not owner.has_pending
        after = _cursor(case, catalog)
        assert owner.advance() is True and _cursor(case, catalog) == after


@pytest.mark.parametrize("returned", (False, True))
def test_unconfirmed_pipeline_constructor_stays_charged_and_is_never_replaced(
    tmp_path, monkeypatch, returned
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        calls = []

        def create():
            calls.append(catalog)
            if returned:
                return None
            raise OSError("synthetic unconfirmed constructor")

        owner = _pipeline(case, create, _forbidden)
        with pytest.raises(ValueError if returned else OSError):
            owner.advance()
        assert owner.has_pending and owner._construction_failure
        assert owner._selected_create is create
        with pytest.raises(Conflict, match="constructor remains unresolved"):
            owner.advance()
        assert calls == [catalog]
        operation = _terminal(case)
        assert owner.drain_terminal(operation) == "pending"
        assert owner.drain_terminal(operation) == "pending" and owner.has_pending
        with pytest.raises(Conflict, match="stopped for its terminal"):
            owner.advance()


def test_pipeline_terminal_drain_preserves_selected_report_without_advancing_plan(
    tmp_path, monkeypatch
):
    with _original_report(tmp_path, monkeypatch, "volume", receive=False) as (
        fixture,
        source,
        admission,
        admitted,
        receipt,
    ):
        case = fixture.case
        report = OriginalImmutableArchiveReport(case.factory, case.collection_id)
        owner = _pipeline(case, lambda: report, _forbidden)
        with _lose_reply(monkeypatch, report, "receive", False):
            with pytest.raises(OSError):
                owner.advance()
        selected = report._selected
        operation = _terminal(case)
        monkeypatch.setattr(report._admission, "load_next_collection_report", _forbidden)
        assert owner.drain_terminal(operation) == "closed"
        assert owner._original is report and report._selected is selected and owner._index == 0
        assert owner.has_pending and not report.has_pending and _count(case) == 0
        with pytest.raises(Conflict, match="stopped for its terminal"):
            owner.advance()


def test_pipeline_terminal_poll_does_not_wait_for_its_original_catalog_transaction(
    tmp_path, monkeypatch
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        entered, release = threading.Event(), threading.Event()
        actual = catalog._advance

        def held(session, upload):
            entered.set()
            assert release.wait(10)
            return actual(session, upload)

        catalog._advance = held
        owner = _pipeline(case, lambda: catalog, _forbidden)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                active = pool.submit(owner.advance)
                assert entered.wait(5) and owner.has_pending
                assert owner.drain_terminal("not-selected") == "busy"
                release.set()
                assert active.result(timeout=5) is True
        finally:
            release.set()
        assert not owner.has_pending


def test_registry_retries_original_pipeline_feedback_without_advancing_a_new_claim(
    tmp_path, monkeypatch
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        service = case.service
        owner = _pipeline(case, lambda: catalog, _forbidden)
        received = []

        def receive(progressed):
            service._requeue_finalization_step(claim)
            received.append(progressed)
            if len(received) == 1:
                raise OSError("synthetic pipeline feedback acknowledgement")

        def completed():
            (result,) = _receive(service._archive_finalizers, service._archive_execution)
            return result.result()

        assert (
            service._archive_finalizer_work._submit(
                case.collection_id,
                "pipeline",
                lambda: owner,
                lambda current: current.advance(),
                receive,
            )
            == "submitted"
        )
        with pytest.raises(OSError, match="feedback acknowledgement"):
            completed()
        context = service._archive_finalizers._contexts[case.collection_id]
        retained = context.owner
        assert retained._original is owner and retained.has_pending and not owner.has_pending
        cursor = _cursor(case, catalog)
        replacement = service._claim_due_finalization()
        assert replacement is not None and replacement.claim_id != claim.claim_id
        before = _claim_snapshot(case)
        assert (
            service._archive_finalizer_work._submit(
                case.collection_id,
                "new-selection",
                _forbidden,
                _forbidden,
                _forbidden,
            )
            == "submitted"
        )
        turn = completed()
        assert turn.selection == "pipeline" and turn.progressed and received == [True, True]
        assert context.owner is retained and not retained.has_pending
        assert _cursor(case, catalog) == cursor and _claim_snapshot(case) == before
        assert service._archive_finalizers.retire_idle(
            context.key, target_incarnation=context.target
        )


def test_read_only_stage_selection_failure_does_not_create_an_unknown_constructor(
    tmp_path, monkeypatch
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        reads, constructors = [], []

        def create():
            constructors.append(catalog)
            return catalog

        def select():
            with session_scope(case.factory) as session:
                claim.guard(session)
            reads.append(claim)
            if len(reads) == 1:
                raise OSError("injected read-only stage selection failure")
            return create

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=(ArchiveFinalizationStagePlan(select),),
        )
        with pytest.raises(OSError, match="read-only stage selection"):
            owner.advance()
        assert not owner.has_pending and not owner._construction_failure
        assert owner._selected_create is owner._original is None
        assert constructors == [] and reads == [claim]
        assert owner.advance() is True and not owner.has_pending
        assert constructors == [catalog] and reads == [claim, claim]
        cursor = _cursor(case, catalog)
        assert owner.advance() is True and _cursor(case, catalog) == cursor
        assert constructors == [catalog] and reads == [claim, claim]


def test_empty_dynamic_stage_skips_construction_and_continues_the_fixed_plan(tmp_path, monkeypatch):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        selected = []

        def absent():
            selected.append("absent")
            return None

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=(
                ArchiveFinalizationStagePlan(absent),
                ArchiveFinalizationStagePlan.fixed(lambda: catalog),
            ),
        )
        assert owner.advance() is True and not owner.has_pending
        assert owner._index == 1 and owner._original is catalog and selected == ["absent"]
        assert owner.advance() is True and selected == ["absent"]


def test_dynamic_member_selection_and_actual_custody_constructor_survive_reply_loss(
    tmp_path, monkeypatch
):
    from riverhog_core.catalog_models import CollectionUploadArtifactRecord as Artifact
    from sqlalchemy import select

    from tests.unit.test_archive_artifact_custody import _case as custody_case
    from tests.unit.test_archive_artifact_custody import _owner as custody_owner
    from tests.unit.test_archive_provenance_journal_writer import _lose_ack

    with custody_case(tmp_path, monkeypatch) as case:
        reads, constructed = [], []

        def choose():
            with session_scope(case.factory) as session:
                member = session.scalar(
                    select(Artifact.artifact_id)
                    .where(
                        Artifact.collection_id == 1,
                        Artifact.custody_receipt_json.is_(None),
                    )
                    .order_by(Artifact.artifact_id)
                    .limit(1)
                )
            reads.append(member)
            if member is None:
                return None

            def create():
                assert member == case.member_id
                original = custody_owner(case)
                constructed.append(original)
                return original

            return create

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=1,
            stages=(ArchiveFinalizationStagePlan(choose),),
        )
        with _lose_ack(monkeypatch, "report", True):
            with pytest.raises(OSError):
                owner.advance()
        original = owner._original
        selected_create = owner._selected_create
        assert owner.has_pending and original is constructed[0]
        assert reads == [case.member_id] and len(constructed) == 1
        assert owner.advance() is True and not owner.has_pending
        assert owner._original is original and owner._selected_create is selected_create
        assert reads == [case.member_id] and len(constructed) == 1
        assert case.calls == {"observe": 1, "execute": 1}
        assert owner.advance() is True
        assert reads == [case.member_id] and len(constructed) == 1


def test_useful_pulse_receives_two_real_catalog_units_without_reprobing_prior_stages(
    tmp_path, monkeypatch
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, _catalog):
        selected, children = [], []

        def closed():
            selected.append("closed")
            return OriginalImmutableArchiveReport(case.factory, case.collection_id)

        def tree():
            child = case.service._catalog_finalization_owner(claim, kind="artifact-tree")
            children.append(child)
            return child

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=tuple(
                ArchiveFinalizationStagePlan.fixed(create) for create in (closed, tree, _forbidden)
            ),
            work_limit=2,
        )
        assert owner.advance() is True and not owner.has_pending
        assert selected == ["closed"] and len(children) == owner._completed_units == 2
        assert children[0]._after == children[1]._before
        assert all(child._completed and not child.has_pending for child in children)
        cursor = _cursor(case, children[-1])
        assert owner.advance() is True and _cursor(case, children[-1]) == cursor
        assert len(children) == 2 and selected == ["closed"]


@pytest.mark.parametrize("committed", (False, True))
@pytest.mark.parametrize("work_limit", (2, 8))
def test_useful_pulse_keeps_prior_progress_and_the_second_original_through_reply_loss(
    tmp_path, monkeypatch, committed, work_limit
):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, _catalog):
        children = []

        def tree():
            child = case.service._catalog_finalization_owner(claim, kind="artifact-tree")
            children.append(child)
            if len(children) == 2:
                actual = child.advance
                first = True

                def interrupted():
                    nonlocal first
                    if first:
                        first = False
                        with _lose_commit_reply(monkeypatch, committed=committed):
                            return actual()
                    return actual()

                child.advance = interrupted
            return child

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=tuple(
                ArchiveFinalizationStagePlan.fixed(create) for create in (tree, _forbidden)
            ),
            work_limit=work_limit,
        )
        with pytest.raises(OSError, match="catalog commit acknowledgement"):
            owner.advance()
        assert len(children) == 2 and owner._original is children[1]
        assert owner.has_pending and owner._completed_units == 1
        assert children[0]._completed and children[1].has_pending
        assert owner.advance() is True and not owner.has_pending
        assert len(children) == owner._completed_units == 2
        assert children[1]._before == children[0]._after
        assert _cursor(case, children[1]) == children[1]._after
        assert owner.advance() is True and len(children) == 2


def test_final_stage_returns_its_first_progress_before_another_constructor(tmp_path, monkeypatch):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, catalog):
        children = []

        def final():
            assert not children
            children.append(catalog)
            return catalog

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=(ArchiveFinalizationStagePlan.fixed(final),),
            work_limit=8,
        )
        assert owner.advance() is True and owner._completed_units == 1
        assert owner.advance() is True and children == [catalog]


def test_terminal_between_received_units_prevents_the_next_catalog_effect(tmp_path, monkeypatch):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, claim, _catalog):
        children, operations = [], []

        def tree():
            child = case.service._catalog_finalization_owner(claim, kind="artifact-tree")
            children.append(child)
            if len(children) == 1:
                actual = child.advance

                def close_after_receiving():
                    result = actual()
                    assert result and not child.has_pending
                    operations.append(_terminal(case))
                    return result

                child.advance = close_after_receiving
            return child

        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=tuple(
                ArchiveFinalizationStagePlan.fixed(create) for create in (tree, _forbidden)
            ),
            work_limit=2,
        )
        with pytest.raises(Conflict):
            owner.advance()
        assert len(children) == 2 and owner._completed_units == 1 and owner.has_pending
        assert _cursor(case, children[0]) == children[0]._after
        assert children[1]._before is None and not children[1].has_pending
        assert owner.drain_terminal(operations[0]) == "closed"
        with pytest.raises(Conflict, match="stopped for its terminal"):
            owner.advance()
        assert _cursor(case, children[0]) == children[0]._after and len(children) == 2


def test_retried_empty_original_returns_before_selecting_fresh_work(tmp_path, monkeypatch):
    with _catalog_case(tmp_path, monkeypatch, "artifact-tree") as (case, _claim, _catalog):
        original = OriginalImmutableArchiveReport(case.factory, case.collection_id)
        advance = original.advance
        calls = 0

        def interrupted():
            nonlocal calls
            calls += 1
            result = advance()
            assert result is False and not original.has_pending
            if calls == 1:
                raise OSError("empty original result acknowledgement lost")
            return result

        monkeypatch.setattr(original, "advance", interrupted)
        owner = ArchiveFinalizationPipeline(
            case.factory,
            collection_id=case.collection_id,
            stages=tuple(
                ArchiveFinalizationStagePlan.fixed(create)
                for create in (lambda: original, _forbidden)
            ),
            work_limit=8,
        )
        with pytest.raises(OSError, match="original result acknowledgement"):
            owner.advance()
        assert owner.has_pending and owner._original is original
        assert owner.advance() is False and not owner.has_pending
        assert calls == 2 and owner._original is original
        assert owner.advance() is False and calls == 2


def test_production_pulse_batches_eight_catalog_projection_transactions(tmp_path, monkeypatch):
    from riverhog_core.catalog_models import CollectionRecord

    from tests.unit.test_archive_catalog_publication_receiving import _publication_case

    with _publication_case(tmp_path, monkeypatch, phase="artifact-set-identity") as (
        case,
        claim,
        _catalog,
    ):
        children = []
        create = case.service._catalog_finalization_owner

        def catalog(*args, **kwargs):
            child = create(*args, **kwargs)
            if kwargs["kind"] == "catalog-projection":
                children.append(child)
            return child

        monkeypatch.setattr(case.service, "_catalog_finalization_owner", catalog)
        owner = case.service._finalization_owner(claim)
        assert owner.advance() is True and not owner.has_pending
        assert len(children) == owner._completed_units == owner._work_limit == 8
        assert all(child._completed and not child.has_pending for child in children)
        assert all(
            left._after == right._before
            for left, right in zip(children[:-1], children[1:], strict=True)
        )
        with session_scope(case.factory) as session:
            upload = session.get(Upload, case.collection_id)
            assert upload is not None and children[-1]._cursor(upload) == children[-1]._after
            collection = session.get(CollectionRecord, case.collection_id)
            assert collection is not None and not collection.is_published
        assert owner.advance() is True and len(children) == 8


def test_catalog_projection_yields_terminal_publication_to_the_final_stage(tmp_path, monkeypatch):
    from riverhog_core.catalog_models import CollectionRecord

    from tests.unit.test_archive_catalog_publication_receiving import _publication_case

    with _publication_case(tmp_path, monkeypatch) as (case, claim, publication):
        projection = case.service._catalog_finalization_owner(
            claim, kind="catalog-projection", publish_collection=False
        )
        assert projection.advance() is False and not projection.has_pending
        assert projection._published_after is None and projection._before == projection._after
        with session_scope(case.factory) as session:
            assert session.get(Upload, case.collection_id).catalog_phase == "terminal"
            assert not session.get(CollectionRecord, case.collection_id).is_published
        assert publication.advance() is True and not publication.has_pending
        assert publication._published_after is not None
        with session_scope(case.factory) as session:
            assert session.get(Upload, case.collection_id) is None
            assert publication._publication(session) == publication._published_after
        assert projection.advance() is False


@pytest.mark.parametrize("committed", (False, True))
def test_catalog_pulse_receives_its_second_original_after_commit_reply_loss(
    tmp_path, monkeypatch, committed
):
    from tests.unit.test_archive_catalog_publication_receiving import _publication_case

    with _publication_case(tmp_path, monkeypatch, phase="artifact-set-identity") as (
        case,
        claim,
        _catalog,
    ):
        children = []
        create = case.service._catalog_finalization_owner

        def catalog(*args, **kwargs):
            child = create(*args, **kwargs)
            if kwargs["kind"] == "catalog-projection":
                children.append(child)
                if len(children) == 2:
                    actual = child.advance
                    first = True

                    def interrupted():
                        nonlocal first
                        if first:
                            first = False
                            with _lose_commit_reply(monkeypatch, committed=committed):
                                return actual()
                        return actual()

                    child.advance = interrupted
            return child

        monkeypatch.setattr(case.service, "_catalog_finalization_owner", catalog)
        owner = case.service._finalization_owner(claim)
        with pytest.raises(OSError, match="catalog commit acknowledgement"):
            owner.advance()
        assert owner.has_pending and owner._completed_units == 1
        assert len(children) == 2 and owner._original is children[1]
        assert children[0]._completed and children[1].has_pending
        assert children[0]._after == children[1]._before
        assert _cursor(case, children[1]) == (
            children[1]._after if committed else children[1]._before
        )
        assert owner.advance() is True and not owner.has_pending
        assert len(children) == owner._completed_units == 2
        assert _cursor(case, children[1]) == children[1]._after
        assert owner.advance() is True and len(children) == 2


def test_terminal_between_catalog_pages_stops_the_next_effect(tmp_path, monkeypatch):
    from tests.unit.test_archive_catalog_publication_receiving import _publication_case

    with _publication_case(tmp_path, monkeypatch, phase="artifact-set-identity") as (
        case,
        claim,
        _catalog,
    ):
        children, operations = [], []
        create = case.service._catalog_finalization_owner

        def catalog(*args, **kwargs):
            child = create(*args, **kwargs)
            if kwargs["kind"] == "catalog-projection":
                children.append(child)
                if len(children) == 1:
                    actual = child.advance

                    def close_after_receiving():
                        result = actual()
                        assert result and not child.has_pending
                        operations.append(_terminal(case))
                        return result

                    child.advance = close_after_receiving
            return child

        monkeypatch.setattr(case.service, "_catalog_finalization_owner", catalog)
        owner = case.service._finalization_owner(claim)
        with pytest.raises(Conflict):
            owner.advance()
        assert owner.has_pending and owner._completed_units == 1 and len(children) == 2
        assert children[0]._completed and children[1]._before is None
        assert _cursor(case, children[0]) == children[0]._after
        assert owner.drain_terminal(operations[0]) == "closed"
        with pytest.raises(Conflict, match="stopped for its terminal"):
            owner.advance()
        assert _cursor(case, children[0]) == children[0]._after and len(children) == 2
