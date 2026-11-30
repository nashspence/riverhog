from __future__ import annotations

from contextlib import closing

import pytest
from riverhog_canonical_json import canonical_json_bytes
from riverhog_growth_contracts import growth_binding
from riverhog_provenance._index_key import encode_index_key
from riverhog_provenance._semantic_edge import SemanticEdge
from test_online_dag import graph_dimensions
from test_semantic_edge import (
    WorkConnection,
    complete_sample,
    connect,
    create,
    finish,
    identity,
    observe_graph_tree,
    parameter_octets,
    work,
)


def seed_samples(tmp_path, operation, samples):
    binding = growth_binding(getattr(SemanticEdge, operation))
    for count in (1, 33, 129, 1025):
        for budget in (1, 3, 16, 64):
            path = tmp_path / f"{operation}-{count}-{budget}.sqlite3"
            create(path)
            with closing(connect(path)) as db:
                current = work(db)
                # Disjoint accepted arcs exercise all five writes per seeded
                # arc instead of relying on repeated vertices to hide work.
                edges = {
                    (identity(100000 + 2 * ordinal), identity(100001 + 2 * ordinal))
                    for ordinal in range(count)
                }
                name = current._certified_name()
                encoded = [canonical_json_bytes({"source": a, "target": b}) for a, b in edges]
                db.executemany(
                    "INSERT INTO maps VALUES (?,?,?)",
                    [(name, encode_index_key(value), value) for value in encoded],
                ).close()
                db.commit()
                assert current.initialize().phase == "seed"
                native = graph_dimensions(current.checker, budget)
                retained = sum(
                    db.execute("SELECT count(*) FROM " + table).fetchone()[0]
                    for (table,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
                )
                prefix = db.execute("SELECT binding,checkpoint FROM journal_prefix").fetchone()
                envelope = max(
                    1024 + len(current.binding) + sum(map(len, prefix)),
                    native["metadata_row_octets"],
                    len(name) + 2 * max(map(len, encoded)) + 1,
                )
                all_dimensions = {
                    "retained_rows": retained,
                    "row_budget": budget,
                    "metadata_row_octets": envelope,
                    "graph_retained_rows": native["retained_rows"] + count,
                    "graph_metadata_row_octets": native["metadata_row_octets"],
                    "graph_start_calls": 0,
                    "graph_transition_calls": 0,
                    "graph_application_calls": 1,
                }
                dimensions = {
                    dimension.name: all_dimensions[dimension.name]
                    for dimension in binding.declaration.dimensions
                }
            # The measured unit restores a fresh file-backed pager. The shared
            # recorder denies documentary payload reads and checks indexed plans.
            with closing(connect(path, factory=WorkConnection)) as db:
                current = work(db)
                with observe_graph_tree(db, binding, dimensions) as frame:
                    if operation == "prepare":
                        before = db.total_changes
                        with db.observe() as metrics:
                            batch = current.prepare(row_budget=budget)
                        assert db.total_changes == before
                        assert len(batch.graph_plan.writes) == 5 * min(count, max(1, budget // 2))
                        current.commit(batch)
                    elif operation == "_apply":
                        batch = current.prepare(row_budget=budget)
                        db.execute("BEGIN IMMEDIATE").close()
                        try:
                            with db.observe() as metrics:
                                current._apply(batch)
                            assert db.in_transaction
                            db.commit()
                        except BaseException:
                            db.rollback()
                            raise
                    else:
                        with db.observe() as metrics:
                            current.advance(row_budget=budget)
                primitive = dict(metrics)
                primitive["bound_parameter_octets"] = sum(
                    parameter_octets(parameters) for _, parameters, _ in db.statements
                )
                primitive["written_value_octets"] = sum(
                    parameter_octets(parameters)
                    for sql, parameters, _ in db.statements
                    if sql.startswith(("INSERT", "UPDATE", "DELETE"))
                )
                samples.append(complete_sample(frame, primitive))
                assert metrics["adjacency_rows"] == (
                    0 if operation == "_apply" else min(count, max(1, budget // 2))
                )
                finish(current, budget=64)
                current.result()
                assert set(db.execute("SELECT source,target FROM dag_edges")) == edges | {
                    (current.source, current.target)
                }
                assert db.execute("SELECT count(*) FROM maps WHERE name=?", (name,)).fetchone() == (
                    0,
                )
    assert len(samples) == 16


@pytest.mark.growth_witness(
    "riverhog-native-certified-seed-plan/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance._semantic_edge.SemanticEdge.prepare",
)
def test_certified_seed_planning_owns_bounded_direct_arc_work(tmp_path, record_property):
    samples = []
    record_property("growth_samples", samples)
    seed_samples(tmp_path, "prepare", samples)


@pytest.mark.growth_witness(
    "riverhog-native-certified-seed-application/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance._semantic_edge.SemanticEdge._apply",
)
def test_certified_seed_application_composes_actual_graph_writes(tmp_path, record_property):
    samples = []
    record_property("growth_samples", samples)
    seed_samples(tmp_path, "_apply", samples)


@pytest.mark.growth_witness(
    "riverhog-native-certified-seed-unit/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance._semantic_edge.SemanticEdge.advance",
)
def test_certified_seed_units_preserve_inclusive_primitive_bounds(tmp_path, record_property):
    samples = []
    record_property("growth_samples", samples)
    seed_samples(tmp_path, "advance", samples)
