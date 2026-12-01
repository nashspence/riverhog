from __future__ import annotations

import hashlib
from collections import Counter
from contextlib import contextmanager

import pytest
from riverhog_archive_contracts import (
    HistoryJournalAnchor,
    MemberHistoryBuilder,
    MemberHistoryPrimary,
    MemberHistoryRoot,
)
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_journal_validation_models import JournalValidationJobRecord as Job
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalChunkRecord as Chunk
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalRecord as Journal
from riverhog_core.journal_validation_workspace import LostJournalValidationWorkspace
from riverhog_core.services import collection_uploads as service_owner
from riverhog_core.services import upload_journal_result as result_owner
from riverhog_core.services import upload_terminal_reference as reference_owner
from riverhog_protocol import MemberHistoryBindingBatchDocument
from riverhog_protocol.errors import Conflict
from riverhog_provenance import (
    CanonicalCorpusValidator,
    JournalValidationSession,
    ProvenanceValidationError,
    assertion,
    create_journal,
    external_reference,
    new_id,
    validate_journal,
)
from sqlalchemy import event, select, update

from tests.unit.test_collection_upload_preparation import _case
from tests.unit.test_collection_uploads import _bind_primary, _upload_provenance_journal
from tests.unit.test_finalization_claim_readiness import _seal
from tests.unit.test_imported_history_finalization import (
    _observe_terminal,
    _prepare_terminal,
    _terminal,
)
from tests.unit.test_journal_summary_consumers import source
from tests.unit.test_selected_upload_journal_prefix import _owner, _shared_source, _state
from tests.unit.test_upload_journal_result import JOURNAL, sealed


def _select(session, corpus, selected):
    return reference_owner.selected_upload_terminal_reference_anchor(
        session, 1, selected, catalog=service_owner.admission_provenance_catalog(), corpus=corpus
    )


def test_terminal_reference_requires_complete_admission_and_keeps_three_current_catalog_reads(
    tmp_path, monkeypatch, journal_constructions
):
    raw, first = _shared_source(4096, journal_id=JOURNAL)
    catalog = service_owner.admission_provenance_catalog()
    with (
        sealed(tmp_path, raw=raw, journal_constructions=journal_constructions) as (
            engine,
            factory,
            _root,
            _job,
            _raw,
        ),
        validate_journal(raw, catalog=catalog) as summary,
        CanonicalCorpusValidator() as corpus,
    ):
        selected = external_reference(summary, summary.states[0]["id"])
        with factory() as session, session.begin():
            with pytest.raises(ProvenanceValidationError, match="indexed endpoint"):
                _select(session, corpus, selected)
            assert not corpus.advance_source(summary, frame_budget=1).complete
            with pytest.raises(ProvenanceValidationError, match="indexed endpoint"):
                _select(session, corpus, selected)
            assert corpus.advance_source(summary, frame_budget=1).complete

            def forbidden(*_args, **_options):
                pytest.fail("terminal point selection reopened or read a Native source")

            monkeypatch.setattr(service_owner, "_iter_upload_journal_chunks", forbidden)
            monkeypatch.setattr(result_owner, "open_upload_journal_result", forbidden)
            monkeypatch.setattr(JournalValidationSession, "advance", forbidden)
            statements = []

            def observed(_connection, _cursor, statement, _parameters, _context, _many):
                statements.append(statement)

            event.listen(engine, "before_cursor_execute", observed)
            try:
                assert _select(session, corpus, selected) == first
                assert _select(session, corpus, selected) == first
            finally:
                event.remove(engine, "before_cursor_execute", observed)
            assert len(statements) == 6
            assert all(query.lstrip().upper().startswith("SELECT ") for query in statements)
        assert engine.pool.checkedout() == 0
    assert summary.storage_received and corpus._connection_closed


def test_terminal_reference_rejects_a_shorter_current_source_even_when_its_prefix_is_indexed(
    tmp_path, journal_constructions
):
    raw, first = _shared_source(0, journal_id=JOURNAL)
    catalog = service_owner.admission_provenance_catalog()
    with validate_journal(raw, catalog=catalog) as full, CanonicalCorpusValidator() as corpus:
        corpus.add(full)
        selected = external_reference(full, full.states[0]["id"])
        assert corpus.reference_anchor(selected) == first
        with sealed(
            tmp_path, raw=raw[: first.prefix_bytes], journal_constructions=journal_constructions
        ) as (_engine, factory, _root, _job, _raw):
            with factory() as session, session.begin():
                admitted = result_owner.prepare_upload_journal_result(
                    session, 1, JOURNAL, catalog=catalog
                )
                assert admitted.anchor == first.to_mapping()
                assert admitted.verify_current(session)
                with pytest.raises(ProvenanceValidationError, match="indexed endpoint"):
                    _select(session, corpus, selected)


def test_terminal_reference_rechecks_source_capture_and_job_authority_before_and_after_lookup(
    tmp_path, monkeypatch, journal_constructions
):
    catalog = service_owner.admission_provenance_catalog()
    with (
        sealed(tmp_path, journal_constructions=journal_constructions) as (
            _engine,
            factory,
            _root,
            _job,
            raw,
        ),
        validate_journal(raw, catalog=catalog) as summary,
        CanonicalCorpusValidator() as corpus,
    ):
        corpus.add(summary)
        selected = external_reference(summary, summary.states[0]["id"])
        original = corpus.reference_anchor
        for table, field in (
            (Journal, "sha256"),
            (Journal, "capture_version"),
            (Journal, "capture_attempt_id"),
            (Job, "worker_epoch"),
            (Job, "state"),
            (Job, "version"),
        ):
            for after in (False, True):
                with factory() as session, session.begin():

                    def change(table=table, field=field):
                        column = getattr(table, field)
                        where = (table.collection_id == 1, table.journal_id == JOURNAL)
                        value = session.scalar(select(column).where(*where))
                        replacement = (
                            value + 1
                            if type(value) is int
                            else "opening"
                            if field == "state"
                            else "0" * 64
                        )
                        assert replacement != value
                        session.execute(update(table).where(*where).values({column: replacement}))

                    def point(reference):
                        result = original(reference)
                        change()
                        return result

                    with monkeypatch.context() as patch:
                        if after:
                            patch.setattr(corpus, "reference_anchor", point)
                        else:
                            change()
                        if field == "version" and not after:
                            # The opaque revision is freshly admitted, not historical authority.
                            assert _select(session, corpus, selected).journal_id == JOURNAL
                        else:
                            with pytest.raises(
                                Conflict if after else LostJournalValidationWorkspace
                            ):
                                _select(session, corpus, selected)
                    session.rollback()
        with factory() as session, session.begin():
            assert _select(session, corpus, selected) == HistoryJournalAnchor.from_mapping(
                summary.anchor
            )


@contextmanager
def _staged_references(directory, monkeypatch, *, roots=1, padding=0):
    monkeypatch.setattr(service_owner, "_FINALIZATION_FILE_BATCH", 1)
    shared = source(padding)
    with validate_journal(shared) as summary:
        shared_anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
        selected = external_reference(summary, summary.states[0]["id"])
    journals = [(shared, shared_anchor)]
    for _ in range(roots):
        who = new_id()
        raw = create_journal(
            {
                "agents": [assertion("agent", who, id=who, kind="software")],
                "extensions": [
                    assertion(
                        "extension",
                        who,
                        subject=selected,
                        property="urn:test:shared-documentary-source",
                        value={"type": "text", "value": "required retained fact"},
                    )
                ],
            },
            recorded_by_agent_id=who,
        )
        with validate_journal(raw) as summary:
            journals.append((raw, HistoryJournalAnchor.from_mapping(summary.anchor)))
    with _case(directory, "segment", artifact_count=1) as case:
        primary = _bind_primary(case.service, case.collection_id, format(1, "064x"), case.content)
        for raw, anchor in journals:
            _upload_provenance_journal(
                case.service,
                case.collection_id,
                anchor.journal_id,
                raw,
                hashlib.sha256(raw).hexdigest(),
            )
        with MemberHistoryBuilder(
            artifact_id=primary.binding.artifact_id,
            bytes=len(case.content),
            sha256=hashlib.sha256(case.content).hexdigest(),
            primary=MemberHistoryPrimary.from_mapping(
                {
                    "journal": primary.binding.journal.model_dump(mode="json"),
                    "delivery_association_id": primary.binding.delivery_association_id,
                }
            ),
        ) as builder:
            for _raw, anchor in journals:
                builder.add_root(MemberHistoryRoot(anchor, "retained"))
            binding, _ = builder.seal()
            for raw in builder.objects():
                case.service.stage_history_structure(case.collection_id, raw)
            case.service.bind_member_histories(
                case.collection_id,
                MemberHistoryBindingBatchDocument.model_validate(
                    {"bindings": [binding.to_mapping()]}
                ),
            )
        _seal(case)
        case.claim = case.service._claim_due_finalization()
        assert case.claim is not None
        for _ in range(3):
            if not case.service._stage_next_member_histories(case.collection_id):
                break
        else:
            pytest.fail("bounded documentary history staging did not terminate")
        case.members = 1
        case.shared, case.shared_anchor, case.reference = shared, shared_anchor, selected
        case.source_count = roots + 2
        yield case


def _received(observed):
    assert all(row["received"] for rows in observed.reads.values() for row in rows)
    assert all(summary.storage_received for summary in observed.summaries)
    assert all(
        closure._connection_closed and closure._directory_removed for closure in observed.closures
    )
    assert all(
        corpus._closed
        and corpus._connection_closed
        and not corpus._owns_directory
        and not corpus._directory.exists()
        for corpus in observed.corpora
    )


@pytest.mark.growth_witness(
    "riverhog-terminal-reference-fanout-work/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
)
def test_terminal_reference_fanout_does_not_multiply_current_source_bytes(
    tmp_path, monkeypatch, record_property
):
    samples = []
    for roots in (1, 4):
        with _staged_references(
            tmp_path / str(roots), monkeypatch, roots=roots, padding=4096
        ) as case:
            _prepare_terminal(case)
            with _observe_terminal(case, monkeypatch) as observed:
                _terminal(case)
            _received(observed)
            assert _state(case) == (1, True, None)
            reads = observed.reads[case.shared_anchor.journal_id]
            assert len(reads) == 2
            assert sum(row["octets"] for row in reads) == 2 * len(case.shared)
            assert len(observed.references) == roots
            assert all(point["sql_statements"] == 3 for point in observed.references)
            assert all(point["native_metadata_queries"] == 2 for point in observed.references)
            full_selections = 2 * case.source_count
            assert (
                observed.native_openings
                == observed.native_result_openings
                == observed.workspace_leases
                == full_selections
            )
            assert len(observed.raw_admissions) == case.source_count + full_selections
            assert set(Counter(observed.opening_journals).values()) == {2}
            assert set(Counter(row["journal_id"] for row in observed.raw_admissions).values()) == {
                3
            }
            assert len(observed.raw_current_checks) == case.source_count
            assert all(row["sql_statements"] == 2 for row in observed.raw_admissions)
            assert all(row["sql_statements"] == 1 for row in observed.raw_current_checks)
            assert not observed.validations and observed.advances == 0
            samples.append(
                {
                    "roots": roots,
                    "shared_bytes": len(case.shared),
                    "shared_reads": len(reads),
                    "shared_returned_bytes": 2 * len(case.shared),
                    "reference_points": observed.references,
                }
            )
    record_property(
        "growth_observations",
        {
            f"{label}_{metric}": value
            for label, sample in zip(("small", "large"), samples, strict=True)
            for metric, value in {
                "roots": sample["roots"],
                "shared_bytes": sample["shared_bytes"],
                "shared_reads": sample["shared_reads"],
                "shared_returned_bytes": sample["shared_returned_bytes"],
                "reference_points": len(sample["reference_points"]),
                "reference_catalog_statements": sum(
                    point["sql_statements"] for point in sample["reference_points"]
                ),
                "reference_metadata_queries": sum(
                    point["native_metadata_queries"] for point in sample["reference_points"]
                ),
                "reference_metadata_octets": sum(
                    point["metadata_octets"] for point in sample["reference_points"]
                ),
            }.items()
        },
    )
    record_property("terminal_reference_profile", samples)


def test_terminal_reference_cold_corruption_interruption_and_retry_receive_original_resources(
    tmp_path, monkeypatch
):
    with _staged_references(tmp_path, monkeypatch, padding=128) as case:
        _prepare_terminal(case)
        identity = case.shared_anchor.journal_id
        with session_scope(case.factory) as session:
            chunk = session.get(Chunk, (case.collection_id, identity, 0))
            original_bytes = bytes(chunk.content)
            changed = original_bytes.replace(b"x" * 128, b"y" + b"x" * 127, 1)
            assert changed != original_bytes
            chunk.content = changed
        with _observe_terminal(case, monkeypatch) as observed:
            owner = _owner(case)
            with pytest.raises(ProvenanceValidationError):
                owner.advance()
            assert owner.has_pending and not owner.result_resources.pending
            original_cursor = owner._before
            assert original_cursor is not None and owner._after is None
        _received(observed)
        assert not observed.references
        assert _state(case) == (1, False, None)
        with session_scope(case.factory) as session:
            session.get(Chunk, (case.collection_id, identity, 0)).content = original_bytes

        original = reference_owner.selected_upload_terminal_reference_anchor
        seen = []

        def interrupted(*args, **options):
            # No documentary callback can succeed before complete raw population.
            corpus = options["corpus"]
            assert (
                corpus._db.execute("SELECT count(*) FROM source_extents").fetchone()[0]
                == case.source_count
            )
            assert original(*args, **options).journal_id == identity
            seen.append(corpus)
            raise InterruptedError("terminal point interrupted")

        with monkeypatch.context() as patch:
            patch.setattr(reference_owner, "selected_upload_terminal_reference_anchor", interrupted)
            with _observe_terminal(case, patch) as aborted:
                with pytest.raises(InterruptedError, match="interrupted"):
                    owner.advance()
                assert owner.has_pending and not owner.result_resources.pending
                assert owner._before == original_cursor and owner._after is None
        _received(aborted)
        assert len(seen) == 1 and _state(case) == (1, False, None)
        with _observe_terminal(case, monkeypatch) as retried:
            assert owner.advance()
            assert not owner.has_pending and not owner.result_resources.pending
        _received(retried)
        assert _state(case) == (1, True, None)
        assert len(retried.raw_admissions) == 3 * case.source_count
        retried_admissions = Counter(row["journal_id"] for row in retried.raw_admissions)
        aborted_admissions = Counter(row["journal_id"] for row in aborted.raw_admissions)
        assert set(retried_admissions.values()) == {3}
        # Interruption can precede some history selections, after complete corpus admission.
        assert set(aborted_admissions) == set(retried_admissions)
        assert set(aborted_admissions.values()) <= {2, 3}
        assert aborted_admissions <= retried_admissions
        assert len(aborted.raw_admissions) == case.source_count + aborted.native_openings
        assert (
            len(aborted.raw_current_checks) == len(retried.raw_current_checks) == case.source_count
        )
        assert (
            retried.native_openings
            == retried.native_result_openings
            == retried.workspace_leases
            == 2 * case.source_count
        )
        assert all(current is not seen[0] for current in retried.corpora)


def test_terminal_frozen_summary_rechecks_raw_bytes_before_history_success(tmp_path, monkeypatch):
    with _staged_references(tmp_path, monkeypatch, padding=128) as case:
        _prepare_terminal(case)
        original = service_owner._staged_history_closure
        changed = []

        def closure(session, *args, **options):
            result = original(session, *args, **options)
            actual = result.resolve

            def resolve(*args, **options):
                if not changed:
                    identity = case.shared_anchor.journal_id
                    assert observed.opening_journals.count(identity) == 1
                    assert any(row["journal_id"] == identity for row in observed.corpus_sources)
                    assert len(observed.reads[identity]) == 1
                    assert observed.reads[identity][0]["octets"] == len(case.shared)
                    chunk = session.get(Chunk, (case.collection_id, identity, 0))
                    raw = bytes(chunk.content)
                    replacement = raw.replace(b"x" * 128, b"y" + b"x" * 127, 1)
                    assert replacement != raw
                    session.execute(
                        update(Chunk)
                        .where(
                            Chunk.collection_id == case.collection_id, Chunk.journal_id == identity
                        )
                        .values(content=replacement)
                    )
                    session.expire(chunk)
                    changed.append(identity)
                return actual(*args, **options)

            result.resolve = resolve
            return result

        with monkeypatch.context() as patch:
            patch.setattr(service_owner, "_staged_history_closure", closure)
            with _observe_terminal(case, patch) as observed:
                owner = _owner(case)
                with pytest.raises(ProvenanceValidationError, match="prefix identity changed"):
                    owner.advance()
                assert owner.has_pending and not owner.result_resources.pending
        _received(observed)
        assert changed == [case.shared_anchor.journal_id]
        assert _state(case) == (1, False, None)


def test_terminal_summary_keeps_post_read_source_job_fence(tmp_path, monkeypatch):
    with _staged_references(tmp_path, monkeypatch, padding=128) as case:
        _prepare_terminal(case)
        original = service_owner._iter_upload_journal_chunks
        changed = []

        def read(session, record, **options):
            try:
                yield from original(session, record, **options)
            finally:
                if not changed and record.journal_id == case.shared_anchor.journal_id:
                    session.execute(
                        update(Job)
                        .where(
                            Job.collection_id == case.collection_id,
                            Job.journal_id == record.journal_id,
                        )
                        .values(worker_epoch=Job.worker_epoch + 1)
                    )
                    changed.append(record.journal_id)

        with monkeypatch.context() as patch:
            patch.setattr(service_owner, "_iter_upload_journal_chunks", read)
            with _observe_terminal(case, patch) as observed:
                owner = _owner(case)
                with pytest.raises(Conflict, match="source or validation job changed"):
                    owner.advance()
                assert owner.has_pending and not owner.result_resources.pending
        _received(observed)
        assert changed == [case.shared_anchor.journal_id]
        assert not observed.resolutions and _state(case) == (1, False, None)
