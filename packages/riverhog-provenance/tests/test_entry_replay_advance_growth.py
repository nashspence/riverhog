"""Actual whole entry-replay work on native checkpoints and fresh bounded pagers."""

from __future__ import annotations

import hashlib
import importlib
import json
import shutil
import sqlite3
from collections import defaultdict
from contextlib import closing, contextmanager
from dataclasses import replace
from itertools import count
from pathlib import Path
from tempfile import mkdtemp
from types import SimpleNamespace

import pytest
from riverhog_growth_contracts import COUNT, OCTETS, OCTETS_PER_COUNT, SCALAR, growth_binding
from riverhog_provenance import _entry_replay as replay_owner
from riverhog_provenance import validate_journal
from riverhog_provenance._entry_replay import EntryReplay, ReplayBudget
from riverhog_provenance._journal_prefix import JournalPrefix, PrefixState
from riverhog_provenance._observation_coverage import ObservationCoverage
from riverhog_provenance._semantic_program import Nodes
from riverhog_provenance._session_checkpoint import ValidationLedger
from riverhog_provenance.journal_store import JournalStore
from test_child_admission_growth import octets
from test_entry_replay import owned_summary
from test_entry_replay_child_growth import (
    _STAGING_IDENTITY_LINK,
    FAMILIES,
    TRAJECTORIES,
    ChildConnection,
    ChildCursor,
    ChildRows,
    dimensions_for,
    family_for,
    node_kernels,
    trajectories,
)
from test_entry_replay_graph_growth import graph_histories as graph_histories
from test_entry_replay_graph_growth import graph_inputs, initialize_graph_cache
from test_entry_replay_growth import REGIMES, observe_replay, owner
from test_entry_replay_growth import admission_histories as admission_histories
from test_entry_replay_publication_growth import PUBLICATION_CASES, publication_fixture, restore
from test_entry_replay_restoration_growth import _METADATA, _PAYLOAD
from test_entry_replay_transitions_growth import (
    ROW_TRANSITIONS,
    transition_cases,
    transition_inputs,
)
from test_generic_semantics import semantic_child_input_dimensions
from test_semantic_edge import observed_work
from test_semantic_owner import snapshot

from tests.support.growth_batch import SampleBatch


class AdvanceRows(ChildRows):
    def record(self, row):
        result = super().record(row)
        if row is not None:
            if self.sql == _METADATA:
                self.connection.frame_metadata = row
            elif self.sql == _PAYLOAD:
                size = len(row[0])
                self.connection.metrics["returned_metadata_octets"] -= size
                self.connection.metrics["source_payload_octets"] += size
        return result


class AdvanceCursor(AdvanceRows, ChildCursor):
    _row_observer = AdvanceRows


class AdvanceConnection(ChildConnection):
    frame_metadata = None
    frame_admitted = None
    graph_key_only = False

    @contextmanager
    def observe(self):
        with super().observe() as metrics:
            metrics["admitted_graph_octets"] = 0
            yield metrics

    def execute(self, sql, parameters=()):
        if self.recording and sql in {_METADATA, _PAYLOAD}:
            self.active_sql, self.active_parameters = sql, parameters
            if sql == _PAYLOAD:
                assert self.frame_metadata is not None
                assert self.frame_admitted == self.frame_metadata[2]
            cursor = self.cursor(factory=AdvanceCursor)
            cursor.sql, cursor.parameters = sql, parameters
            self.statements.append((sql, parameters, cursor))
            return cursor.execute(sql, parameters)
        return super().execute(sql, parameters)

    def set_authorizer(self, callback):
        self.observer_authorizer = callback
        if callback is None:
            return sqlite3.Connection.set_authorizer(self, None)

        def authorize(action, table, column, database, trigger):
            if (
                action == sqlite3.SQLITE_READ
                and self.graph_key_only
                and (
                    (table == "dag_levels" and column == "level")
                    or (table == "dag_undo" and column == "old_value")
                )
            ):
                return sqlite3.SQLITE_DENY
            if action == sqlite3.SQLITE_READ and column == "value":
                sql = self.active_sql
                if table == "frames":
                    return sqlite3.SQLITE_DENY
                if table == "journal_validation_frame":
                    return (
                        sqlite3.SQLITE_OK
                        if (sql == _METADATA or sql == _PAYLOAD and self.frame_admitted is not None)
                        else sqlite3.SQLITE_DENY
                    )
                if table == "identities":
                    if sql == _STAGING_IDENTITY_LINK:
                        return sqlite3.SQLITE_OK
                    return (
                        sqlite3.SQLITE_OK
                        if sql.startswith(
                            (
                                "SELECT domain,length(value)",
                                "SELECT domain,typeof(value),length(value)",
                                "SELECT value=?",
                            )
                        )
                        else sqlite3.SQLITE_DENY
                    )
                if table == "assertions":
                    if sql.startswith("SELECT length(value)"):
                        return sqlite3.SQLITE_OK
                    if sql == "SELECT value FROM assertions WHERE assertion_id = ? AND active = 1":
                        return (
                            sqlite3.SQLITE_OK
                            if (
                                self.selected_length is not None
                                and self.byte_budget is not None
                                and self.selected_length <= self.byte_budget
                                and self.active_parameters == (self.selected_identity,)
                            )
                            else sqlite3.SQLITE_DENY
                        )
                    if self.family == "finish" and sql.startswith("SELECT value "):
                        return sqlite3.SQLITE_OK
                    if (
                        self.family == "targets"
                        and sql.startswith("SELECT t.position")
                        and "length(" in sql
                    ):
                        return sqlite3.SQLITE_OK
                    return sqlite3.SQLITE_DENY
            return callback(action, table, column, database, trigger)

        return sqlite3.Connection.set_authorizer(self, authorize)


@contextmanager
def advance_observer(
    current,
    dimensions,
    *,
    root_operation=None,
    extra_owners=None,
    operation_aliases=None,
    kernel_hook=None,
    primitive_hook=None,
    failed_operations=(),
    batch=None,
    advance_invocations=None,
    input_override=None,
):
    db = current.db
    native_advance = EntryReplay.advance
    root_operation = native_advance if root_operation is None else root_operation
    binding = growth_binding(root_operation)
    coordinators = [
        growth_binding(operation)
        for operation in (
            root_operation,
            native_advance,
            EntryReplay._child_step,
            EntryReplay._graph_step,
            EntryReplay._admit_row,
            EntryReplay._lifecycle,
        )
    ]
    dimension_sets = [
        (item, {value.name for value in item.declaration.dimensions}) for item in coordinators
    ]
    advance_inputs_by_call = advance_invocations
    invocation_positions = defaultdict(int)
    batch_work = {"phase_attempts": 0, "phase_calls": 0, "granted_rows": 0, "frame_restorations": 0}
    child_work = {"sql_statements": 0, "returned_rows": 0, "sqlite_vm_instructions": 0}
    native_children = {operation for _, operation in growth_binding(native_advance).delegates}

    def coordination(work):
        return {
            "coordination_" + metric: work[metric] - total for metric, total in child_work.items()
        }

    selected, row, node, coverage = (
        replay_owner.read_changed_assertion,
        EntryReplay._row,
        Nodes.__init__,
        ObservationCoverage.__init__,
    )
    frame_operation = EntryReplay._entry
    child_operation = EntryReplay._child_step
    graph_operation = EntryReplay._graph_step
    graph_application = replay_owner.OnlineDag._apply
    ledger_publication = ValidationLedger._publish
    operations, pending = set(), [binding]
    while pending:
        for _tag, operation in pending.pop().delegates:
            if operation not in operations:
                operations.add(operation)
                pending.append(growth_binding(operation))
    owners = {}
    for operation in operations:
        if operation is selected:
            owners[operation] = replay_owner
        elif "." in operation.__qualname__:
            module = importlib.import_module(operation.__module__)
            owners[operation] = getattr(module, operation.__qualname__.split(".")[0])

    if extra_owners is not None:
        owners.update(extra_owners)

    def tagged(parent, operation):
        for parent_binding, keys in dimension_sets:
            if keys != set(parent):
                continue
            tags = [tag for tag, child in parent_binding.delegates if child is operation]
            assert tags
            if len(tags) == 1:
                return tags[0]
            assert operation is row and set(tags) == {"row_constructor", "row_completion"}
            return (
                "row_constructor"
                if parent["row_constructor_calls"] and db.row_invocations == 0
                else "row_completion"
            )
        return None

    def inputs(parent, operation, _args, kwargs):
        if input_override is not None:
            result = input_override(parent, operation, _args, kwargs)
            if result is not None:
                return result
        tag = tagged(parent, operation)
        if advance_inputs_by_call is not None and set(parent) == {
            item.name for item in growth_binding(native_advance).declaration.dimensions
        }:
            position = invocation_positions[tag]
            invocation_positions[tag] += 1
            return dict(advance_inputs_by_call[tag][position])
        declaration = growth_binding(operation).declaration
        if tag is not None:
            result = {item.name: parent[tag + "_" + item.name] for item in declaration.dimensions}
            if operation is row:
                db.row_invocations += 1
            if operation.__name__ == "prepare" and "byte_budget" in result:
                assert kwargs["byte_budget"] == result["byte_budget"]
        elif operation is selected:
            result = {item.name: parent[item.name] for item in declaration.dimensions}
        elif operation is node:
            result = {
                item.name: parent["atom_input_items" if item.name == "input_items" else item.name]
                for item in declaration.dimensions
            }
        elif operation is coverage:
            result = {
                "input_rows": parent["coverage_rows"],
                "key_octets": parent["coverage_key_octets"],
            }
        elif operation.__qualname__.startswith(("ValidationLedger.", "JournalPrefix.")):
            result = {}
            for item in declaration.dimensions:
                ledger_rows = (
                    operation.__qualname__.startswith("ValidationLedger.")
                    and item.name == "retained_rows"
                )
                result[item.name] = parent["checkpoint_retained_rows" if ledger_rows else item.name]
                if ledger_rows and operation is ledger_publication and "padding_blocks" in parent:
                    result[item.name] += 1
        else:
            result = semantic_child_input_dimensions(parent, operation)
        if operation is selected:
            db.byte_budget = kwargs["byte_budget"]
        return result

    def selector(parent, operation, _args, _kwargs, tags):
        assert operation is row and set(tags) == {"row_constructor", "row_completion"}
        tag = (
            "row_constructor"
            if parent["dimensions"]["row_constructor_calls"]
            and not parent["delegates"]["row_constructor"]
            else "row_completion"
        )
        return tag

    index_owners = {
        native_advance,
        EntryReplay._row,
        EntryReplay._child_step,
        EntryReplay._admit_row,
        EntryReplay._lifecycle,
    }
    marks = {}
    db.all_node_containers = db.all_node_opcodes = 0

    def primitive(operation, _args, _result, work):
        if operation is native_advance:
            work.update(batch_work)
            work.update(coordination(work))
        if operation in native_children and (
            (not active and root_operation is native_advance)
            or active
            and active[-1] is native_advance
        ):
            for metric in child_work:
                child_work[metric] += work[metric]
        if operation is node:
            db.all_node_containers += work["indexed_containers"]
            db.all_node_opcodes += work["python_opcode_events"]
        if operation in index_owners:
            containers, opcodes = marks.pop(operation)
            work.update(
                indexed_containers=db.all_node_containers - containers,
                index_python_opcode_events=db.all_node_opcodes - opcodes,
            )
        if any(
            bound.metric == "metadata_octets"
            for bound in growth_binding(operation).declaration.bounds
        ):
            work["metadata_octets"] = work["returned_metadata_octets"]
        work.setdefault("historical_payload_octets", 0)
        return work if primitive_hook is None else primitive_hook(operation, _args, _result, work)

    real_claim = current._claim
    real_step, real_cache = current._advance_step, current._cache

    def step(before, entry):
        batch_work["phase_attempts"] += 1
        batch_work["phase_calls"] += 1
        try:
            return real_step(before, entry)
        finally:
            batch_work["granted_rows"] += current._step_charge

    def cache(frame):
        batch_work["frame_restorations"] += 1
        return real_cache(frame)

    active = []

    def admitted(octets):
        if db.recording and frame_operation in active:
            assert db.frame_metadata is not None and octets == db.frame_metadata[2]
            assert db.frame_admitted is None
            db.frame_admitted = octets
        if db.recording and graph_operation in active:
            db.metrics["admitted_graph_octets"] += octets
        return real_claim(octets)

    db.row_invocations = db.node_containers = db.node_opcodes = 0
    with node_kernels() as kernel:

        @contextmanager
        def context(operation, args):
            if operation is native_advance:
                child_work.update({metric: 0 for metric in child_work})
                batch_work.update({metric: 0 for metric in batch_work})
            previous = db.family
            previous_key_only = db.graph_key_only
            if operation is graph_operation:
                db.graph_key_only = True
            if operation in index_owners:
                assert operation not in marks
                marks[operation] = (db.all_node_containers, db.all_node_opcodes)
            selected_family = operation.__qualname__.split(".")[0]
            db.family = next(
                (family for family, cls in FAMILIES.items() if cls.__name__ == selected_family),
                previous,
            )
            if operation is child_operation:
                db.row_invocations = 0
            active.append(operation)
            try:
                with kernel(operation, args) as callback:
                    if kernel_hook is None:
                        yield callback
                    else:
                        with kernel_hook(operation, args) as extra:
                            assert callback is None or extra is None
                            yield callback if extra is None else extra
            finally:
                assert active.pop() is operation
                db.family = previous
                db.graph_key_only = previous_key_only

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(current, "_claim", admitted)
            patch.setattr(current, "_advance_step", step)
            patch.setattr(current, "_cache", cache)
            with observe_replay(
                db,
                current.catalog,
                dimensions,
                root_operation=root_operation,
                input_dimensions=inputs,
                operation_owners=owners,
                operation_aliases=operation_aliases,
                kernel_observer=context,
                failed_operations=failed_operations,
                delegate_selector=selector,
                validation_policy=lambda _schema, _value: None,
                primitive_adapter=primitive,
                batch=batch,
                inclusive_operation=lambda parent, operation: (
                    parent.declaration.id
                    == "riverhog-provenance.sqlite-online-graph-retirement-application.growth/v1"
                    and operation is graph_application
                ),
            ) as (observed, complete):

                def finish(root, work):
                    if root["binding"].operation is native_advance:
                        work = {**work, **batch_work, **coordination(work)}
                    return complete(root, work)

                yield observed, finish


def advance_cases(root, catalog, build, graphs, *, early=False):
    child_specs = tuple(
        TRAJECTORIES[i] for i in ((0, 3, 4, 5, 6) if early else range(len(TRAJECTORIES)))
    )
    row_specs = tuple(
        ROW_TRANSITIONS[i] for i in ((0, 4, 5, 6, 7) if early else range(len(ROW_TRANSITIONS)))
    )
    for regime in sorted(
        {regime for regime, _ in (*child_specs, *row_specs)}, key=lambda value: value[0]
    ):
        build(regime)
    children = root / "children"
    children.mkdir()
    rows = root / "rows"
    rows.mkdir()
    result = trajectories(children, catalog, build, child_specs)
    result.extend(transition_cases(rows, catalog, build, row_specs))
    result.extend(graphs((0 if early else 17, 1, 2, 64)))
    for ordinal, specification in enumerate(
        tuple(PUBLICATION_CASES[i] for i in ((0, 9, 10) if early else (0, 8, 9, 10, 11, 12, 14)))
    ):
        with publication_fixture(build, specification, catalog) as (store, case):
            path = root / f"publication-{ordinal}.sqlite3"
            with closing(sqlite3.connect(path)) as saved:
                store.db.backup(saved)
            result.append({**case, "path": path})
    # Genuine pre-admission and recording checkpoints supplement the phase-specific histories.
    for ordinal, regime in enumerate((REGIMES[0], REGIMES[10], REGIMES[12])):
        case = dict(build(regime))
        with closing(JournalStore()) as store:
            current = restore(store, case, catalog)
            before = current.ledger.load()
            path = root / f"idle-{ordinal}.sqlite3"
            with closing(sqlite3.connect(path)) as saved:
                store.db.backup(saved)
            result.append({**case, "path": path, "before": before, "cached": None})
            current.admit(case["candidate"])
            for _ in range(100000):
                before = current.ledger.load()
                if before.checkpoint.phase == "recording":
                    path = root / f"recording-{ordinal}.sqlite3"
                    with closing(sqlite3.connect(path)) as saved:
                        store.db.backup(saved)
                    result.append(
                        {
                            **case,
                            "path": path,
                            "before": before,
                            "cached": replace(
                                current._current, child_kind=None, child_id=None, child=None
                            ),
                        }
                    )
                if before.checkpoint.phase == "frame":
                    break
                current.advance(ReplayBudget(rows=1))
            else:
                pytest.fail("finite whole-entry recording trajectory did not complete")
            with validate_journal(case["raw"], catalog=catalog) as expected:
                with owned_summary(store, current.prefix.finish()) as actual:
                    assert actual.materialize() == expected.materialize()
                    assert actual.journal_sha256 == hashlib.sha256(case["raw"]).hexdigest()
    return result


@contextmanager
def input_oracle_store(construction_factory):
    if construction_factory is None:
        with closing(JournalStore()) as store:
            yield store
        return
    construction = construction_factory()
    directory = Path(mkdtemp(prefix="native-input-oracle-"))
    try:
        with closing(
            JournalStore.open_retained(directory, construction=construction, create=True)
        ) as store:
            yield store
    finally:
        assert construction.close_step(), "input oracle's original construction remains active"
        shutil.rmtree(directory)


def unique_child_ids():
    identities = count(1)
    return lambda: SimpleNamespace(hex=f"ffffffffffffffff{next(identities):016x}")


def advance_inputs(
    current,
    case,
    budget,
    *,
    cold,
    invocations=None,
    expected_failure=None,
    construction_factory=None,
):
    """Derive input envelopes on an independent unobserved native pager.

    Each input is captured before its original child executes. The observed
    invocation must later match that input and satisfy its own child bound.
    Parent caps are derived separately from the initial source and grants.
    """
    original = snapshot(current.db)
    before = current.ledger.load()
    if before.checkpoint.phase not in {"frame", "terminal", "done"}:
        quarantined = original["journal_validation_frame"]
        assert len(quarantined) == 1
        frame = replay_owner.JournalFrame(quarantined[0][-1])
        assert frame.sha256 == before.checkpoint.frame_sha256
        assert len(frame.encoded) == before.checkpoint.frame_octets
        case = {**case, "candidate": frame}
    width = 16384 + 2 * octets((before, original["journal_validation"], original["journal_prefix"]))
    calls = defaultdict(list)
    # Before the first child plan, transitions only admit fixed-shape private
    # headers, retire graph run headers, advance keys, or update one lifecycle
    # extremum. The first plan consumes all remaining rows and ends the batch.
    # Existing child mutation bounds fit 32 rows per charged unit. In-memory
    # native node/coverage indexes have no more slots than their admitted atom
    # has encoded octets. These caps depend only on the original input/grants;
    # the independent oracle supplies exact invocation records, not permission.
    initial_rows = sum(len(rows) for rows in original.values())
    frame_octets = len(case["candidate"].encoded) if "candidate" in case else 0
    largest_row = max((octets(row) for rows in original.values() for row in rows), default=0)
    atom_cap = max(frame_octets, largest_row, budget.octets)
    domain_cap = initial_rows + 32 * budget.rows + atom_cap
    header_octets = octets(
        tuple(
            rows
            for name, rows in original.items()
            if name.startswith("journal_") and name != "journal_validation_frame"
        )
    )
    metadata_cap = 65536 + 16 * (header_octets + largest_row + frame_octets)
    octet_cap = max(budget.octets, atom_cap, metadata_cap)
    ledger = {
        "retained_rows": sum(
            len(original[name]) for name in ("journal_validation", "journal_prefix", "frames")
        ),
        "metadata_row_octets": width,
    }
    calls["load"].append(ledger)
    binding = json.loads(current.prefix.binding)
    with input_oracle_store(construction_factory) as store:
        current.db.backup(store.db)
        initialize_graph_cache(store)
        prefix = JournalPrefix(
            store.db,
            attempt_id=current.prefix.attempt_id,
            source_binding=binding["source_binding"],
            catalog=current.catalog,
            require_profiles=binding["require_profiles"],
            expected_anchor=binding["expected_anchor"],
            require_exact_tail=binding["require_exact_tail"],
        )
        replay = EntryReplay(
            store,
            prefix=prefix,
            ledger=ValidationLedger(
                store.db,
                attempt_id=current.ledger.attempt_id,
                binding=current.ledger.binding,
                worker_epoch=current.ledger.worker_epoch,
            ),
            catalog=current.catalog,
            certificates=current.certificates,
        )
        cached = current._current
        replay._current = (
            None
            if cold or cached is None
            else replace(cached, child=None, child_kind=None, child_id=None)
        )
        if (
            not cold
            and cached is not None
            and cached.child is not None
            and cached.child_kind == before.checkpoint.phase
            and cached.child_id == before.checkpoint.child_id
        ):
            replay._start(before, budget)
            replay._child(
                before.checkpoint,
                replay._current,
                before.checkpoint.phase,
                before.checkpoint.child_id,
            )

        def dimensions(tag, args):
            selected = replay._working if tag == "recording" else args[0]
            state = selected if tag == "entry" else selected.checkpoint
            rows = snapshot(replay.db)
            envelope = 16384 + 2 * octets(
                (selected, rows["journal_validation"], rows["journal_prefix"])
            )
            if tag == "entry":
                frame = case["candidate"]
                accepted = PrefixState.from_json(before.prefix[2])
                return {
                    "retained_frames": state.frame_ordinal,
                    "frame_octets": len(frame.encoded),
                    "initial_tail_octets": accepted.byte_count % 64,
                    "source_blocks": (accepted.byte_count % 64 + len(frame.encoded)) // 64,
                    "cold_cache": int(replay._current is None),
                    "quarantine_octets": len(frame.json_bytes),
                    "metadata_row_octets": envelope,
                }
            if tag in {"fence", "publication"}:
                return {
                    "retained_rows": sum(
                        len(rows[name])
                        for name in ("journal_validation", "journal_prefix", "frames")
                    ),
                    "metadata_row_octets": envelope,
                }
            local = {**case, "before": selected}
            local_budget = ReplayBudget(replay._unit_rows, replay._budget.octets)
            if tag == "child":
                kind = state.phase.removesuffix("-admission")
                local["family"] = family_for(kind)
                warm = replay._current
                cold_child = warm.child is None or (warm.child_kind, warm.child_id) != (
                    kind,
                    state.child_id,
                )
                return dimensions_for(
                    replay,
                    local,
                    cold_child=cold_child,
                    cold_row=warm.row is None,
                    budget=local_budget,
                )[0]
            if tag == "graph":
                return graph_inputs(replay, local, local_budget)[0]
            if tag in {"row_admission", "lifecycle"}:
                if tag == "row_admission":
                    atom = replay_owner.read_changed_assertion(
                        replay.db, after=state.row_after, byte_budget=replay._remaining()
                    )
                    local["row"] = (
                        None if atom is None or atom.raw is None else json.loads(atom.raw)
                    )
                else:
                    local["row"] = replay._current.row or json.loads(
                        replay.db.execute(
                            "SELECT value FROM assertions WHERE assertion_id=?", (state.row_key,)
                        ).fetchone()[0]
                    )
                return transition_inputs(replay, local, cold=replay._current.row is None)[1]
            if tag == "recording":
                return {"indexed_assertions": len(rows["assertions"])}
            assert tag == "entry_publication"
            prepared = replay._current.prepared
            publication = prefix.prepare_publication(prepared)
            anchor = prefix.expected_anchor
            matched = (
                anchor is not None
                and prepared.frame.reference["entry_id"] == anchor["through"]["entry_id"]
            )
            return {
                "parent_commit": 0,
                "retained_rows": sum(len(values) for values in rows.values()),
                "checkpoint_retained_rows": sum(
                    len(rows[name]) for name in ("journal_validation", "journal_prefix", "frames")
                ),
                "metadata_row_octets": envelope,
                "retained_frames": state.frame_ordinal,
                "frame_octets": len(prepared.frame.encoded),
                "padding_blocks": (1 if publication.after.byte_count % 64 < 56 else 2)
                if matched
                else 0,
            }

        def wrapped(tag, original):
            def run(*args, **kwargs):
                calls[tag].append(dimensions(tag, args))
                return original(*args, **kwargs)

            return run

        with pytest.MonkeyPatch.context() as patch:
            for tag, operation in growth_binding(EntryReplay.advance).delegates:
                if tag == "load":
                    continue
                owner = (
                    replay.ledger
                    if tag in {"fence", "publication"}
                    else store
                    if tag == "recording"
                    else replay
                )
                patch.setattr(
                    owner, operation.__name__, wrapped(tag, getattr(owner, operation.__name__))
                )
            patch.setattr(replay_owner, "uuid4", unique_child_ids())
            after = before
            if expected_failure is None:
                after = replay.advance(budget)
            else:
                with pytest.raises(expected_failure):
                    replay.advance(budget)
    values = {"row_budget": budget.rows, "metadata_row_octets": width}
    for tag, operation in growth_binding(EntryReplay.advance).delegates:
        values[tag + "_calls"] = len(calls[tag])
        for item in growth_binding(operation).declaration.dimensions:
            if tag in {"load", "entry", "fence", "publication"}:
                # These operations execute at most once, so their independently
                # derived pre-call vector is already a complete source input.
                cap = calls[tag][0][item.name] if calls[tag] else 0
            elif item.name.endswith(("row_budget", "step_budget")):
                cap = budget.rows
            elif tag == "graph" and item.name == "digest_calls":
                # A retirement batch checks both the retained and new graph
                # digests even when the admitted row grant is one.
                cap = 2
            elif item.name.endswith("_calls") or item.name == "bare_load_calls":
                cap = budget.rows
            elif item.unit == SCALAR:
                cap = int(item.name != "parent_commit")
            elif item.unit == COUNT:
                cap = domain_cap
            elif item.unit == OCTETS:
                cap = octet_cap
            elif item.unit == OCTETS_PER_COUNT:
                cap = metadata_cap
            else:
                raise AssertionError(item)
            values[tag + "_" + item.name] = cap
    if invocations is not None:
        invocations.update(calls)
    return values, original, after


@contextmanager
def advance_fixture(case, catalog, budget, *, cold, measured=False):
    with closing(JournalStore()) as store:
        with closing(sqlite3.connect(case["path"])) as seed:
            seed.backup(store.db)
        initialize_graph_cache(store)
        options = {} if "anchor" not in case else {"expected_anchor": case["anchor"]}
        current = owner(store, catalog, case["source_binding"], case["epoch"], **options)
        state = case["before"].checkpoint
        active = state.phase not in {"frame", "terminal", "done"}
        if active:
            current._start(case["before"], budget)
            current._current = (
                replace(case["cached"]) if case.get("cached") is not None else current._entry(state)
            )
        cached = current._current
        if not measured:
            if not cold and active and "family" in case and not state.phase.endswith("-admission"):
                current._start(case["before"], budget)
                current._child(state, current._current, state.phase, state.child_id)
            yield current
            return
        path = store._storage.directory / "snapshot.sqlite3"
        store.db.close()
        store._storage.connection = sqlite3.connect(path, factory=AdvanceConnection)
        store.db.execute("PRAGMA synchronous=FULL").close()
        store.db.execute("PRAGMA cache_size=-64").close()
        current = owner(store, catalog, case["source_binding"], case["epoch"], **options)
        current._current = None if cold or cached is None else replace(cached)
        if not cold and active and "family" in case and not state.phase.endswith("-admission"):
            current._start(case["before"], budget)
            current._child(state, current._current, state.phase, state.child_id)
        yield current


def _growth_error_note(error):
    """Report only primitive bound coordinates, preserving the original error."""
    pointer = error.__traceback__
    while pointer is not None:
        values = pointer.tb_frame.f_locals
        if pointer.tb_frame.f_code.co_name == "composition":
            row = values["row"]
            error.add_note(
                json.dumps(
                    {
                        "declaration": row["declaration"],
                        "argument": values.get("name"),
                        "actual": values.get("value"),
                        "limit": values.get("limit"),
                        "actual_calls": values.get("actual_count"),
                        "expected_calls": values.get("count"),
                    }
                )
            )
        elif pointer.tb_frame.f_code.co_name == "_validate_sample":
            bound = values.get("bound")
            if bound is not None:
                error.add_note(
                    json.dumps(
                        {
                            "declaration": values["context"].declaration.id,
                            "metric": bound.metric,
                            "actual": values["metrics"][bound.metric],
                            "limit": values.get("expected"),
                        }
                    )
                )
        pointer = pointer.tb_next


def advance_samples(
    root, catalog, build, graphs, *, samples, numeric_policy, early=False, checkpoints=None
):
    try:
        with SampleBatch((EntryReplay.advance,), limit=4, numeric_policy=numeric_policy) as batch:
            _advance_samples(
                root,
                catalog,
                build,
                graphs,
                samples=samples,
                early=early,
                checkpoints=checkpoints,
                batch=batch,
            )
    except ValueError as error:
        _growth_error_note(error)
        raise


def _advance_samples(root, catalog, build, graphs, *, samples, early, checkpoints, batch):
    cases = (
        advance_cases(root, catalog, build, graphs, early=early)
        if checkpoints is None
        else checkpoints
    )
    for ordinal, case in enumerate(cases):
        state = case["before"].checkpoint
        rows = (1, 16, 64) if ordinal % 7 == 0 and not early else (16,)
        for quantum in rows:
            budget = ReplayBudget(rows=quantum)
            for cold in (False,) if state.phase in {"frame", "terminal", "done"} else (False, True):
                invocations = {}
                with advance_fixture(case, catalog, budget, cold=cold) as setup:
                    dimensions, original, _ = advance_inputs(
                        setup, case, budget, cold=cold, invocations=invocations
                    )
                with advance_fixture(case, catalog, budget, cold=cold, measured=True) as current:
                    # Same native cold/warm cache state on a separate uninstrumented pager.
                    with advance_fixture(case, catalog, budget, cold=cold, measured=True) as oracle:
                        with pytest.MonkeyPatch.context() as patch:
                            patch.setattr(replay_owner, "uuid4", unique_child_ids())
                            expected = oracle.advance(budget)
                        expected_rows = snapshot(oracle.db)
                        expected_runs = dict(oracle.store._dag_runs)
                    with pytest.MonkeyPatch.context() as patch:
                        patch.setattr(replay_owner, "uuid4", unique_child_ids())
                        with advance_observer(
                            current, dimensions, batch=batch, advance_invocations=invocations
                        ) as (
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
                    samples.append(sample)
                    if len(samples) == 1 or len(samples) % 32 == 0:
                        (root / "whole-advance-progress.json").write_text(
                            json.dumps(
                                {
                                    "samples": len(samples),
                                    "phase": state.phase,
                                    "case_index": ordinal,
                                    "cases": len(cases),
                                    "cold": cold,
                                }
                            )
                            + "\n"
                        )
                    assert result == expected == current.ledger.load()
                    assert snapshot(current.db) == expected_rows and not current.db.in_transaction
                    assert current.store._dag_runs == expected_runs
                    assert result.checkpoint.version == state.version + int(
                        state.phase not in {"frame", "terminal", "done"}
                    )
                    for tag, children in sample["delegates"].items():
                        assert len(children) == len(invocations[tag])
                    assert sample["metrics"]["phase_attempts"] <= budget.rows
                    assert sample["metrics"]["granted_rows"] <= budget.rows
                    if not sample["delegates"]["entry_publication"]:
                        assert original["journal_prefix"] == expected_rows["journal_prefix"]
    assert samples


@pytest.mark.growth_witness(
    "riverhog-whole-entry-replay-advance-work/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance._entry_replay.EntryReplay.advance",
)
def test_actual_whole_entry_advance(
    tmp_path, catalog, admission_histories, graph_histories, record_property, numeric_policy
):
    samples = []
    record_property("growth_samples", samples)
    advance_samples(
        tmp_path,
        catalog,
        admission_histories,
        graph_histories,
        samples=samples,
        numeric_policy=numeric_policy,
    )


@pytest.mark.growth_witness(
    "riverhog-batched-native-phase-trajectory-work/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance._entry_replay.EntryReplay.advance",
)
def test_actual_batched_phase_trajectory(
    tmp_path, catalog, admission_histories, graph_histories, record_property, numeric_policy
):
    children = tmp_path / "children"
    children.mkdir()
    cases = trajectories(children, catalog, admission_histories, ((REGIMES[0], False),))
    cases.extend(graph_histories((1, 1, 2, 64)))
    lifecycle = tmp_path / "lifecycle"
    lifecycle.mkdir()
    cases.extend(
        transition_cases(lifecycle, catalog, admission_histories, ((REGIMES[0], "lifecycle"),))
    )
    samples = []
    record_property("growth_samples", samples)
    advance_samples(
        tmp_path,
        catalog,
        admission_histories,
        graph_histories,
        samples=samples,
        numeric_policy=numeric_policy,
        checkpoints=cases,
    )
    assert any(sample["metrics"]["phase_attempts"] > 1 for sample in samples)
