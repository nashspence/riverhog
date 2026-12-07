"""Small actual heterogeneous Native batches with independently admitted inputs."""

from __future__ import annotations

import sqlite3
from contextlib import closing, contextmanager
from copy import deepcopy

import pytest
from riverhog_growth_contracts import (
    COUNT,
    OCTETS,
    OCTETS_PER_COUNT,
    SCALAR,
    growth_binding,
    project_bindings,
    validate_execution_samples,
)
from riverhog_provenance import iter_journal_frames
from riverhog_provenance._entry_replay import EntryReplay, EntryReplayCapacity, ReplayBudget
from riverhog_provenance._session_checkpoint import ValidationLedger
from riverhog_provenance.journal_store import JournalStore
from test_child_admission_growth import octets
from test_entry_replay import initialize, make
from test_entry_replay_advance_growth import AdvanceConnection, advance_observer
from test_entry_replay_child_growth import dimensions_for
from test_semantic_edge import observed_work
from test_semantic_owner import snapshot

from tests.support.growth_batch import SampleBatch


@contextmanager
def input_reading(current):
    """Exclude observer-only source inspection, retaining no production mutation."""
    db = current.db
    metrics = dict(db.metrics)
    recording, authorizer = db.recording, db.observer_authorizer
    spent, cached = current._spent, current._current
    changes = db.total_changes
    db.recording = False
    sqlite3.Connection.set_authorizer(db, None)
    try:
        yield
    finally:
        current._spent, current._current = spent, cached
        assert db.total_changes == changes
        db.set_authorizer(authorizer)
        db.recording = recording
        db.metrics.clear()
        db.metrics.update(metrics)


def entry_inputs(current, state, width, *, cold):
    cached = current._current
    assert cached is not None
    return {
        "retained_frames": state.frame_ordinal,
        "frame_octets": len(cached.frame.encoded),
        "initial_tail_octets": cached.prepared.before.byte_count % 64,
        "source_blocks": (cached.prepared.before.byte_count % 64 + len(cached.frame.encoded)) // 64,
        "cold_cache": int(cold),
        "quarantine_octets": len(cached.frame.json_bytes),
        "metadata_row_octets": width,
    }


def input_envelope(current, before, budget, *, cold):
    """Derive caps before execution from this admitted first-entry shape.

    Admission and the fixed journal/entry transitions each cost one grant. The
    changes phase consumes the remaining grant, so this call visits at most four
    preparation steps and cannot enter a later child family. Only its header and
    two identities can be added; existing changed-row keys can be removed.
    Neither caps nor call counts use a resulting trace or observed work maximum.
    """
    original = snapshot(current.db)
    width = 65536 + 8 * octets(original) + 16 * len(current._current.frame.json_bytes)
    retained = sum(len(rows) for rows in original.values()) + 3
    ledger = {
        "retained_rows": sum(
            len(original[name]) for name in ("journal_validation", "journal_prefix", "frames")
        ),
        "metadata_row_octets": width,
    }
    frame = entry_inputs(current, before.checkpoint, width, cold=cold)
    values = {"metadata_row_octets": width, "row_budget": budget.rows}
    children = dict(growth_binding(EntryReplay.advance).delegates)
    for tag, operation in children.items():
        calls = (
            min(budget.rows, 4)
            if tag == "child"
            else int(tag in {"load", "entry", "fence", "publication"})
        )
        values[tag + "_calls"] = calls
        for dimension in growth_binding(operation).declaration.dimensions:
            name = dimension.name
            cap = 0
            if tag in {"load", "fence", "publication"}:
                cap = ledger[name]
            elif tag == "entry":
                cap = frame[name]
            elif tag == "child":
                if name in {
                    "retained_rows",
                    "row_budget",
                    "metadata_row_octets",
                    "bare_load_calls",
                    "constructor_frame_octets",
                    "planning_byte_budget",
                }:
                    cap = {
                        "retained_rows": retained,
                        "row_budget": budget.rows,
                        "metadata_row_octets": width,
                        "bare_load_calls": 1,
                        "constructor_frame_octets": len(current._current.frame.json_bytes),
                        "planning_byte_budget": budget.octets,
                    }[name]
                elif name.startswith(
                    ("entry_admission_", "entry_admit_", "entry_planning_", "entry_application_")
                ):
                    if name.endswith("_calls"):
                        cap = 1
                    elif dimension.unit == OCTETS_PER_COUNT or name.endswith("control_octets"):
                        cap = width
                    elif name.endswith(("row_budget", "step_budget")):
                        cap = budget.rows
                    elif dimension.unit == COUNT:
                        cap = retained
                    elif dimension.unit == OCTETS:
                        cap = budget.octets
                    elif dimension.unit == SCALAR:
                        cap = 1
                    else:
                        raise AssertionError(dimension)
            values[tag + "_" + name] = cap
    return values, ledger, frame


def batch_sample(journal, catalog, numeric_policy, *, quantum, cold, refuse=False, stray_sql=False):
    with closing(JournalStore()) as store:
        current = initialize(store, catalog)
        frame = next(iter_journal_frames((journal,)))
        current.admit(frame)
        before = current.ledger.load()
        cached = current._current
        budget = ReplayBudget(rows=quantum)
        dimensions, ledger, frame_dimensions = input_envelope(current, before, budget, cold=cold)
        path = store._storage.directory / "snapshot.sqlite3"
        store.db.close()
        store._storage.connection = sqlite3.connect(path, factory=AdvanceConnection)
        store.db.execute("PRAGMA synchronous=FULL").close()
        current = make(store, catalog)
        current._current = None if cold else cached
        refused_work = []
        if refuse:
            step = current._advance_step
            calls = 0

            def capacity(parent, entry):
                nonlocal calls
                changed = current.db.total_changes
                step(parent, entry)
                calls += 1
                if calls == 2:
                    refused_work.append(current.db.total_changes - changed)
                    raise EntryReplayCapacity("actual private mutation refused")

            current._advance_step = capacity
        if stray_sql:
            step = current._advance_step

            def unscoped(parent, entry):
                step(parent, entry)
                with closing(
                    current.db.execute("SELECT singleton FROM journal_validation WHERE singleton=1")
                ) as rows:
                    rows.fetchone()

            current._advance_step = unscoped
        root_children = dict(growth_binding(EntryReplay.advance).delegates)
        child_operation, restoration = EntryReplay._child_step, EntryReplay._entry
        row_operation = EntryReplay._row
        ledger_operations = {
            ValidationLedger.load,
            ValidationLedger._fence,
            ValidationLedger._publish,
        }

        def inputs(parent, operation, args, kwargs):
            if set(parent) != set(dimensions):
                return None
            if operation in ledger_operations:
                return dict(ledger)
            if operation is restoration:
                return dict(frame_dimensions)
            assert operation is child_operation
            with input_reading(current):
                state = args[1].checkpoint
                current_entry = current._current
                case = {"before": args[1], "family": "entry", "candidate": frame}
                cold_child = current_entry.child is None or current_entry.child_id != state.child_id
                with pytest.MonkeyPatch.context() as source:
                    source.setattr(EntryReplay, "_row", row_operation)
                    source.setattr(EntryReplay, "_child_step", child_operation)
                    values, _ = dimensions_for(
                        current,
                        case,
                        cold_child=cold_child,
                        cold_row=False,
                        budget=ReplayBudget(rows=current._unit_rows, octets=budget.octets),
                    )
                for tag in ("fence", "publication"):
                    values[tag + "_calls"] = 0
                    operation = dict(growth_binding(child_operation).delegates)[tag]
                    for dimension in growth_binding(operation).declaration.dimensions:
                        values[tag + "_" + dimension.name] = 0
                return values

        with SampleBatch((EntryReplay.advance,), limit=1, numeric_policy=numeric_policy) as batch:
            with advance_observer(current, dimensions, input_override=inputs, batch=batch) as (
                observed,
                complete,
            ):
                with current.db.observe():
                    result = current.advance(budget)
                work = observed_work(current.db, {key: 0 for key in current.db.metrics}, 0, 0)
                work.update(
                    changed_rows=current.db.metrics["changed_rows"],
                    indexed_containers=current.db.all_node_containers,
                    index_python_opcode_events=current.db.all_node_opcodes,
                )
                sample = complete(observed, work)
                batch.receive(EntryReplay.advance, sample)
        assert result == current.ledger.load()
        assert result.checkpoint.version == before.checkpoint.version + 1
        assert result.checkpoint.phase == "entry"
        assert result.prefix == before.prefix
        assert not current.db.in_transaction
        children = sample["delegates"]["child"]
        assert len(children) == min(quantum, 4)
        assert children[0]["dimensions"] != children[1]["dimensions"]
        assert children[0]["dimensions"]["entry_admission_calls"] == 1
        assert all(item["dimensions"]["entry_planning_calls"] == 1 for item in children[1:])
        assert children[1]["dimensions"]["entry_planning_row_budget"] == 1
        if quantum > 2:
            assert children[2]["dimensions"]["entry_planning_row_budget"] == 1
            assert children[3]["dimensions"]["entry_planning_row_budget"] == quantum - 3
        assert all(
            not item["delegates"]["fence"] and not item["delegates"]["publication"]
            for item in children
        )
        assert (
            sample["metrics"]["phase_attempts"]
            == sample["metrics"]["phase_calls"]
            == min(quantum, 4)
        )
        assert sample["metrics"]["granted_rows"] == quantum
        assert sample["metrics"]["frame_restorations"] == int(cold)
        if refuse:
            assert refused_work and refused_work[0] > 0
            assert sample["metrics"]["changed_rows"] > refused_work[0]
            assert (
                store.db.execute(
                    "SELECT 1 FROM identities WHERE id = ?", (frame.document["journal_id"],)
                ).fetchone()
                is None
            )
        assert all(tag in root_children for tag in sample["delegates"])
        return sample


@pytest.mark.parametrize("quantum,cold", [(2, False), (4, True), (64, False)])
def test_actual_native_batch_has_heterogeneous_validated_children(
    journal, catalog, numeric_policy, quantum, cold
):
    batch_sample(journal, catalog, numeric_policy, quantum=quantum, cold=cold)


def test_native_batch_rejects_work_and_input_and_multiplicity_mutations(
    journal, catalog, numeric_policy
):
    sample = batch_sample(journal, catalog, numeric_policy, quantum=2, cold=False)
    root = growth_binding(EntryReplay.advance)
    projection = project_bindings((root,), numeric_policy=numeric_policy)
    changed = deepcopy(sample)
    changed["delegates"]["child"][0]["dimensions"]["constructor_frame_octets"] = (
        sample["dimensions"]["child_constructor_frame_octets"] + 1
    )
    with pytest.raises(ValueError):
        validate_execution_samples(
            projection, root.declaration.id, [changed], numeric_policy=numeric_policy
        )
    changed = deepcopy(sample)
    changed["delegates"]["child"][1]["metrics"]["sql_statements"] = 10**12
    with pytest.raises(ValueError):
        validate_execution_samples(
            projection, root.declaration.id, [changed], numeric_policy=numeric_policy
        )
    changed = deepcopy(sample)
    changed["delegates"]["child"].append(deepcopy(changed["delegates"]["child"][0]))
    changed["dimensions"]["child_calls"] = 3
    with pytest.raises(ValueError):
        validate_execution_samples(
            projection, root.declaration.id, [changed], numeric_policy=numeric_policy
        )
    for metric in ("phase_attempts", "granted_rows"):
        changed = deepcopy(sample)
        changed["metrics"][metric] = sample["dimensions"]["row_budget"] + 1
        with pytest.raises(ValueError):
            validate_execution_samples(
                projection, root.declaration.id, [changed], numeric_policy=numeric_policy
            )


def test_native_batch_accounts_for_the_refused_steps_actual_mutations(
    journal, catalog, numeric_policy
):
    batch_sample(journal, catalog, numeric_policy, quantum=2, cold=False, refuse=True)


def test_batch_envelope_cannot_hide_unscoped_database_work(journal, catalog, numeric_policy):
    with pytest.raises(ValueError, match="declared growth bound"):
        batch_sample(journal, catalog, numeric_policy, quantum=4, cold=False, stray_sql=True)
