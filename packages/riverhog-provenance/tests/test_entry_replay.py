from __future__ import annotations

import hashlib
import sqlite3
from copy import deepcopy

import pytest
from riverhog_provenance import (
    JournalFrame,
    JournalSummary,
    JournalValidationCapacity,
    ProvenanceValidationError,
    append_checkpoint,
    append_correction,
    assertion_reference,
    iter_journal_frames,
    new_id,
    validate_journal,
)
from riverhog_provenance._entry_replay import EntryReplay, EntryReplayCapacity, ReplayBudget
from riverhog_provenance._entry_replay import install as install_replay
from riverhog_provenance._journal_prefix import JournalPrefix
from riverhog_provenance._online_dag import OnlineDag
from riverhog_provenance._session_checkpoint import ValidationLedger
from riverhog_provenance._session_checkpoint import install as install_parent
from riverhog_provenance.journal_store import JournalStore

ATTEMPT = "a" * 32


def make(store, catalog, **options):
    prefix = JournalPrefix(
        store.db,
        attempt_id=ATTEMPT,
        source_binding="exact-test-source",
        catalog=catalog,
        require_profiles=True,
        **options,
    )
    parent = ValidationLedger(store.db, attempt_id=ATTEMPT, binding=prefix.binding, worker_epoch=2)
    return EntryReplay(store, prefix=prefix, ledger=parent, catalog=catalog)


def initialize(store, catalog, **options):
    install_parent(store.db)
    install_replay(store.db)
    result = make(store, catalog, **options)
    result.prefix.initialize()
    result.ledger.initialize()
    return result


def owned_summary(store, state):
    store.frame_count = state.frame_count
    store.freeze()
    summary = JournalSummary(
        state.journal_id,
        store.frames,
        store.graph_validation,
        store.retired,
        state.hexdigest,
        state.byte_count,
        store.origins,
    )
    object.__setattr__(summary, "_store", store)
    return summary


def replay(raw, catalog, *, budget=1, reopen=False, **options):
    store = JournalStore()
    try:
        current = initialize(store, catalog, **options)
        phases = set()
        steps = 0
        for frame in iter_journal_frames((raw,)):
            current.admit(frame, ReplayBudget(rows=budget))
            while current.ledger.load().checkpoint.phase != "frame":
                if reopen:
                    path = store._storage.directory / "snapshot.sqlite3"
                    store.db.close()
                    store._storage.connection = sqlite3.connect(path, check_same_thread=False)
                    store.db.execute("PRAGMA synchronous=FULL").close()
                    current = make(store, catalog, **options)
                before = current.ledger.load()
                phases.add(before.checkpoint.phase)
                after = current.advance(ReplayBudget(rows=budget))
                assert not store.db.in_transaction
                assert current.ledger.load() == after
                assert after.checkpoint.version == before.checkpoint.version + 1
                steps += 1
                assert steps < 100000
        state = current.prefix.finish()
        assert current.ledger.load().checkpoint.frame_ordinal == state.frame_count
        assert store.db.execute("SELECT 1 FROM journal_validation_frame LIMIT 1").fetchone() is None
        return owned_summary(store, state), phases, steps
    except BaseException:
        store.close()
        raise


@pytest.mark.parametrize("budget", [1, 16, 64])
def test_checkpointed_entry_replay_preserves_native_summary(journal, catalog, budget):
    with validate_journal(journal, catalog=catalog) as expected:
        actual, _, steps = replay(journal, catalog, budget=budget)
        with actual:
            assert actual.materialize() == expected.materialize()
            assert actual.journal_sha256 == hashlib.sha256(journal).hexdigest()
            assert actual.journal_bytes == len(journal)
        assert steps > 0


def test_connection_replacement_reconstructs_only_inflight_atoms(journal, catalog):
    actual, phases, _ = replay(journal, catalog, reopen=True)
    with actual, validate_journal(journal, catalog=catalog) as expected:
        assert actual.materialize() == expected.materialize()
    assert "lifecycle" in phases and "publish" in phases


@pytest.mark.parametrize("reopen", [False, True])
def test_real_correction_retires_and_reseeds_the_native_view(journal, catalog, who, reopen):
    with validate_journal(journal, catalog=catalog) as initial:
        original = initial.graph["artifacts"][0]
        replacement = deepcopy(original)
        replacement["assertion_id"] = new_id()
        target = assertion_reference(initial, original["assertion_id"])
    raw = append_correction(
        journal,
        [target],
        reason="Retain the artifact while replacing its documentary assertion.",
        recorded_by_agent_id=who,
        assertions={"artifacts": [replacement]},
        catalog=catalog,
    )
    actual, phases, _ = replay(raw, catalog, reopen=reopen)
    with actual, validate_journal(raw, catalog=catalog) as expected:
        assert actual.materialize() == expected.materialize()
        assert original["assertion_id"] in actual.retracted_assertion_ids
    assert {
        "targets",
        "retire",
        "derivation-replace",
        "derivation-retire",
        "specialization-replace",
        "specialization-retire",
        "seed",
    } <= phases


@pytest.mark.parametrize("budget", [512, 4096, 16384])
@pytest.mark.parametrize(
    "phase,table,keys",
    [
        (0, "dag_levels", ("vertex",)),
        (1, "dag_edges", ("source", "target")),
        (2, "dag_incoming", ("target", "source")),
        (3, "dag_seen", ("operation_id", "vertex")),
        (4, "dag_queue", ("operation_id", "direction", "vertex")),
        (5, "dag_undo", ("operation_id", "relation", "first_key", "second_key")),
    ],
)
def test_graph_retirement_admits_actual_keys_and_write_plan_before_transaction(
    budget, phase, table, keys
):
    store = JournalStore()
    try:
        graph = OnlineDag(store.db, "derivation", store._dag_runs["derivation"])
        old = "b" * 32
        rows = []
        for index in range(97):
            identity = f"urn:uuid:{index:08x}-0000-4000-8000-000000000000"
            values = {
                "vertex": identity,
                "source": identity,
                "target": identity,
                "operation_id": f"{index:032x}",
                "direction": "back",
                "relation": "edge",
                "first_key": identity,
                "second_key": identity,
            }
            rows.append(("derivation", old, *(values[key] for key in keys)))
        extra = ", level" if table == "dag_levels" else ", old_value" if table == "dag_undo" else ""
        if extra:
            rows = [
                (*row, "7" if table == "dag_levels" else "unread payload" * 1024) for row in rows
            ]
        columns = "kind, run_id, " + ", ".join(keys) + extra
        placeholders = ",".join("?" for _ in rows[0])
        store.db.executemany(f"INSERT INTO {table} ({columns}) VALUES({placeholders})", rows)
        store.db.execute("INSERT INTO dag_retired VALUES(?,?,?)", ("derivation", old, phase))
        store.db.commit()
        statements = []
        store.db.set_trace_callback(statements.append)
        changed = store.db.total_changes
        with pytest.raises(JournalValidationCapacity):
            graph._prepare_retirement(64, byte_budget=1)
        assert store.db.total_changes == changed and not store.db.in_transaction
        assert not any(sql.startswith("SELECT " + ", ".join(keys) + " FROM") for sql in statements)
        store.db.set_trace_callback(None)

        def authorize(action, selected, column, *_rest):
            return (
                sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ
                and selected == table
                and column in {"level", "old_value"}
                else sqlite3.SQLITE_OK
            )

        store.db.set_authorizer(authorize)
        batch = graph._prepare_retirement(64, byte_budget=budget)
        store.db.set_authorizer(None)
        assert batch is not None and 0 < batch.octets <= budget
        assert store.db.total_changes == changed and not store.db.in_transaction
        store.db.execute("BEGIN IMMEDIATE")
        graph._apply_retirement(batch)
        store.db.commit()
        remaining = store.db.execute(
            f"SELECT count(*) FROM {table} WHERE kind=? AND run_id=?", ("derivation", old)
        ).fetchone()[0]
        deleted = 97 - remaining
        assert 0 < deleted <= 64
        assert store.db.total_changes - changed == deleted + 1
        assert graph._load().version == batch.after.version
    finally:
        store.close()


def test_parent_charges_each_prepared_graph_retirement_before_publishing(
    journal, catalog, who, monkeypatch
):
    with validate_journal(journal, catalog=catalog) as initial:
        replacement = deepcopy(initial.graph["artifacts"][0])
        target = assertion_reference(initial, replacement["assertion_id"])
    replacement["assertion_id"] = new_id()
    raw = append_correction(
        journal,
        [target],
        reason="Replace the documentary assertion.",
        recorded_by_agent_id=who,
        assertions={"artifacts": [replacement]},
        catalog=catalog,
    )
    prepared, charged = [], []
    original_prepare, original_claim = OnlineDag._prepare_retirement, EntryReplay._claim

    def prepare(self, budget=64, *, byte_budget=None):
        assert byte_budget is not None
        batch = original_prepare(self, budget, byte_budget=byte_budget)
        if batch is not None:
            assert batch.octets <= byte_budget
            prepared.append(batch.octets)
        return batch

    original_graph_step = EntryReplay._graph_step
    retiring = False

    def graph_step(self, before):
        nonlocal retiring
        prior = retiring
        retiring = before.checkpoint.phase.endswith("-retire")
        try:
            return original_graph_step(self, before)
        finally:
            retiring = prior

    def claim(self, octets):
        if retiring:
            charged.append(octets)
        return original_claim(self, octets)

    monkeypatch.setattr(OnlineDag, "_prepare_retirement", prepare)
    monkeypatch.setattr(EntryReplay, "_graph_step", graph_step)
    monkeypatch.setattr(EntryReplay, "_claim", claim)
    actual, _, _ = replay(raw, catalog, budget=64)
    with actual:
        assert actual.journal_sha256 == hashlib.sha256(raw).hexdigest()
    assert prepared and prepared == charged


def test_accepted_frames_are_never_read_to_continue_the_next_entry(journal, catalog, who):
    raw = append_checkpoint(
        journal, recorded_by_agent_id=who, purpose="urn:test:replay", catalog=catalog
    )
    store = JournalStore()
    try:
        current = initialize(store, catalog)

        def authorize(action, table, column, *_rest):
            return (
                sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and table == "frames" and column == "value"
                else sqlite3.SQLITE_OK
            )

        store.db.set_authorizer(authorize)
        try:
            for frame in iter_journal_frames((raw,)):
                current.admit(frame)
                while current.ledger.load().checkpoint.phase != "frame":
                    current.advance(ReplayBudget(rows=1))
            assert current.prefix.finish().byte_count == len(raw)
        finally:
            store.db.set_authorizer(None)
    finally:
        store.close()


def test_current_frame_is_hashed_a_fixed_number_of_times(journal, catalog, monkeypatch):
    original = JournalFrame.sha256.fget
    counts = []

    def digest(frame):
        counts[-1] += 1
        return original(frame)

    monkeypatch.setattr(JournalFrame, "sha256", property(digest))
    for budget in (1, 64):
        counts.append(0)
        actual, _, _ = replay(journal, catalog, budget=budget)
        actual.close()
    assert counts[0] == counts[1]
    assert counts[0] < 20


def test_capacity_refuses_before_the_owned_frame_is_published(journal, catalog):
    store = JournalStore()
    try:
        current = initialize(store, catalog)
        before = current.ledger.load()
        frame = next(iter_journal_frames((journal,)))
        with pytest.raises(EntryReplayCapacity):
            current.admit(frame, ReplayBudget(rows=1, octets=1))
        assert current.ledger.load() == before and not store.db.in_transaction
        assert store.db.execute("SELECT 1 FROM journal_validation_frame LIMIT 1").fetchone() is None
    finally:
        store.close()


def test_semantic_failure_precedes_a_later_framing_failure(journal, catalog, monkeypatch):
    def reject(_self, _document):
        raise ProvenanceValidationError("earlier recorder failure")

    monkeypatch.setattr(JournalStore, "_check_entry_recording", reject)
    for run in (
        lambda raw: validate_journal(raw, catalog=catalog),
        lambda raw: replay(raw, catalog),
    ):
        with pytest.raises(ProvenanceValidationError, match="earlier recorder failure"):
            run(journal + b"later invalid RFC7464 octets")


def test_unacknowledged_batch_rolls_back_frame_and_continuation(journal, catalog, monkeypatch):
    store = JournalStore()
    try:
        current = initialize(store, catalog)
        current.admit(next(iter_journal_frames((journal,))))
        while current.ledger.load().checkpoint.phase != "recording":
            current.advance(ReplayBudget(rows=1))
        before = current.ledger.load()
        prefix = current.prefix.load()
        rows = tuple(store.db.iterdump())
        frames = store.frame_count
        publish = EntryReplay._publish

        def interrupted(owner, *args):
            result = publish(owner, *args)
            if owner is current:
                raise RuntimeError("frame acknowledgement interrupted")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(EntryReplay, "_publish", interrupted)
            with pytest.raises(RuntimeError, match="acknowledgement interrupted"):
                current.advance(ReplayBudget(rows=64))
        assert not store.db.in_transaction
        assert current.ledger.load() == before
        assert current.prefix.load() == prefix
        assert store.frame_count == frames
        assert tuple(store.db.iterdump()) == rows
        reopened = make(store, catalog)
        after = reopened.advance(ReplayBudget(rows=64))
        assert after.checkpoint.phase == "frame"
        assert after.checkpoint.frame_ordinal == before.checkpoint.frame_ordinal + 1
    finally:
        store.close()


def test_capacity_receives_prior_work_and_rolls_back_unadmitted_step(journal, catalog, monkeypatch):
    store = JournalStore()
    try:
        current = initialize(store, catalog)
        frame = next(iter_journal_frames((journal,)))
        current.admit(frame)
        before = current.ledger.load()
        child_step = EntryReplay._child_step
        calls = 0

        def constrained(owner, *args):
            nonlocal calls
            result = child_step(owner, *args)
            if owner is current:
                calls += 1
                if calls == 2:
                    raise EntryReplayCapacity("next admitted workspace grant unavailable")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(EntryReplay, "_child_step", constrained)
            after = current.advance(ReplayBudget(rows=64))
        assert calls == 2 and not store.db.in_transaction
        assert current.ledger.load() == after
        assert after.checkpoint.version == before.checkpoint.version + 1
        assert after.prefix == before.prefix
        assert after.checkpoint.phase == "entry"
        assert (
            store.db.execute(
                "SELECT 1 FROM identities WHERE id = ?", (frame.document["journal_id"],)
            ).fetchone()
            is None
        )

        def reread(_owner, *_args):
            raise AssertionError("capacity pause discarded the admitted current frame")

        with monkeypatch.context() as patch:
            patch.setattr(JournalPrefix, "prepare", reread)
            while current.ledger.load().checkpoint.phase != "frame":
                current.advance(ReplayBudget(rows=64))
        assert current.prefix.load().frame_count == 1
    finally:
        store.close()


@pytest.mark.parametrize("fence", ["source", "worker", "certificate"])
def test_batch_rechecks_its_exact_bindings_before_parent_publication(
    journal, catalog, monkeypatch, fence
):
    from types import SimpleNamespace

    from riverhog_provenance._session_checkpoint import StaleValidationCheckpoint

    store = JournalStore()
    try:
        current = initialize(store, catalog)
        current.admit(next(iter_journal_frames((journal,))))
        before = current.ledger.load()
        original = tuple(store.db.iterdump())
        binding, epoch = current.ledger.binding, current.ledger.worker_epoch
        certificate = SimpleNamespace(binding=b"admitted-certificate")
        current.certificates = certificate
        current.certificate_binding = certificate.binding
        step = current._advance_step
        calls = 0

        def changed(parent, entry):
            nonlocal calls
            result = step(parent, entry)
            calls += 1
            if calls == 1:
                if fence == "source":
                    current.ledger.binding = binding + b"changed"
                elif fence == "worker":
                    current.ledger.worker_epoch = epoch + 1
                else:
                    certificate.binding = b"replaced-certificate"
            return result

        monkeypatch.setattr(current, "_advance_step", changed)
        with pytest.raises(StaleValidationCheckpoint):
            current.advance(ReplayBudget(rows=2))
        current.ledger.binding, current.ledger.worker_epoch = binding, epoch
        assert calls == 2
        assert not store.db.in_transaction and current._working is None
        assert current.ledger.load() == before
        assert tuple(store.db.iterdump()) == original
    finally:
        store.close()


def test_batch_interrupt_after_private_mutation_rolls_back_exact_checkpoint(
    journal, catalog, monkeypatch
):
    store = JournalStore()
    try:
        current = initialize(store, catalog)
        current.admit(next(iter_journal_frames((journal,))))
        before = current.ledger.load()
        original = tuple(store.db.iterdump())
        runs, frames = dict(store._dag_runs), store.frame_count
        step = current._advance_step

        def interrupted(parent, entry):
            step(parent, entry)
            raise KeyboardInterrupt("private Native mutation interrupted")

        monkeypatch.setattr(current, "_advance_step", interrupted)
        with pytest.raises(KeyboardInterrupt, match="Native mutation interrupted"):
            current.advance(ReplayBudget(rows=64))
        assert not store.db.in_transaction and current._working is None
        assert current.ledger.load() == before
        assert tuple(store.db.iterdump()) == original
        assert store._dag_runs == runs and store.frame_count == frames
    finally:
        store.close()


@pytest.mark.parametrize("cold", [False, True])
def test_first_step_capacity_rollback_keeps_the_admitted_frame(journal, catalog, monkeypatch, cold):
    store = JournalStore()
    try:
        current = initialize(store, catalog)
        current.admit(next(iter_journal_frames((journal,))))
        before = current.ledger.load()
        original = tuple(store.db.iterdump())
        step = current._advance_step
        if cold:
            current._current = None

        def refused(parent, entry):
            step(parent, entry)
            raise EntryReplayCapacity("first private transition cannot fit")

        with monkeypatch.context() as patch:
            patch.setattr(current, "_advance_step", refused)
            with pytest.raises(EntryReplayCapacity, match="first private transition"):
                current.advance(ReplayBudget(rows=64))
        assert current.ledger.load() == before
        assert tuple(store.db.iterdump()) == original
        assert not store.db.in_transaction
        assert current._current is not None and current._current.child is None

        def reparsed(*_args, **_kwargs):
            raise AssertionError("first-step capacity refusal discarded the admitted frame")

        with monkeypatch.context() as patch:
            patch.setattr(JournalPrefix, "prepare", reparsed)
            with monkeypatch.context() as refusal:
                refusal.setattr(current, "_advance_step", refused)
                with pytest.raises(EntryReplayCapacity, match="first private transition"):
                    current.advance(ReplayBudget(rows=64))
            assert current.ledger.load() == before
            assert tuple(store.db.iterdump()) == original
            while current.ledger.load().checkpoint.phase != "frame":
                current.advance(ReplayBudget(rows=64))
        assert current.prefix.load().frame_count == 1
    finally:
        store.close()


def test_first_publication_capacity_rolls_back_prefix_without_reparsing(
    journal, catalog, monkeypatch
):
    store = JournalStore()
    try:
        current = initialize(store, catalog)
        current.admit(next(iter_journal_frames((journal,))))
        while current.ledger.load().checkpoint.phase != "publish":
            current.advance(ReplayBudget(rows=1))
        before = current.ledger.load()
        original = tuple(store.db.iterdump())
        frames = store.frame_count
        publish = current._publish

        def refused(parent, entry):
            publish(parent, entry)
            raise EntryReplayCapacity("publication could not be received")

        with monkeypatch.context() as patch:
            patch.setattr(current, "_publish", refused)
            with pytest.raises(EntryReplayCapacity, match="publication could not"):
                current.advance(ReplayBudget(rows=64))
        assert current.ledger.load() == before
        assert tuple(store.db.iterdump()) == original
        assert not store.db.in_transaction and store.frame_count == frames
        assert current._current is not None

        def reparsed(*_args, **_kwargs):
            raise AssertionError("publication rollback discarded the admitted frame")

        with monkeypatch.context() as patch:
            patch.setattr(JournalPrefix, "prepare", reparsed)
            result = current.advance(ReplayBudget(rows=64))
        assert result.checkpoint.phase == "frame"
        assert result.checkpoint.frame_ordinal == before.checkpoint.frame_ordinal + 1
    finally:
        store.close()


@pytest.mark.parametrize("phase", ["entry", "generic", "finish"])
def test_native_batch_spans_child_work_within_one_aggregate_grant(
    journal, catalog, monkeypatch, phase
):
    from riverhog_provenance._entry_preparation import EntryPreparation
    from riverhog_provenance._generic_semantics import GenericSemantics
    from riverhog_provenance._semantic_finish import SemanticFinish

    store = JournalStore()
    try:
        current = initialize(store, catalog)
        current.admit(next(iter_journal_frames((journal,))))
        for _ in range(10000):
            before = current.ledger.load()
            if before.checkpoint.phase == phase:
                break
            current.advance(ReplayBudget(rows=1))
        else:
            pytest.fail("complete fixture did not reach its selected semantic child")
        child_type = {
            "entry": EntryPreparation,
            "generic": GenericSemantics,
            "finish": SemanticFinish,
        }[phase]
        prepare = child_type.prepare
        grants = []

        def observed(child, *args, **kwargs):
            grants.append(kwargs["step_budget" if phase == "generic" else "row_budget"])
            return prepare(child, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(child_type, "prepare", observed)
            after = current.advance(ReplayBudget(rows=64))
        assert len(grants) > 1
        if phase == "entry":
            assert grants[:2] == [1, 1]
        elif phase == "finish":
            assert grants[:3] == [1, 1, 1]
            assert 8 in grants
        assert all(1 <= grant < 64 for grant in grants)
        assert sum(grants) <= 64
        assert after == current.ledger.load()
        assert after.checkpoint.version == before.checkpoint.version + 1
        assert not store.db.in_transaction
    finally:
        store.close()
