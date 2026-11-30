"""Real nonempty finite-prefix continuations retain and repair owning graph facts."""

from __future__ import annotations

import json

import pytest
from riverhog_core.services import upload_journal_rank as rank
from riverhog_core.services import upload_journal_union as union
from riverhog_provenance import (
    BoundedSourceObserver,
    BytesSource,
    append_assertions,
    assertion,
    create_journal,
    reference,
)

from tests.unit import test_upload_journal_completed_prefix as prefix_owner


def _prefixes(depth, count, shape):
    observed = BoundedSourceObserver().observe(BytesSource(b"nonempty topology prefix"))
    graph = observed.graph_fragment()
    who = observed.observer_agent_id
    previous = graph["states"][0]

    def additions():
        nonlocal previous
        new = assertion(
            "state",
            who,
            occurrence_id=previous["occurrence_id"],
            extent={"kind": "unknown", "reason": "prefix topology fixture"},
        )
        source, target = (previous, new) if shape == "forward" else (new, previous)
        relation = assertion(
            "derivation",
            who,
            used_state=reference(source["id"], "state"),
            generated_state=reference(target["id"], "state"),
            kind="copy",
        )
        previous = new
        return {"states": [new], "relations": [relation]}

    first = additions()
    graph["states"].extend(first["states"])
    graph.setdefault("relations", []).extend(first["relations"])
    raw = create_journal(graph, recorded_by_agent_id=who)
    values = []
    for frame in range(depth + count - 1):
        if frame:
            raw = append_assertions(raw, additions(), recorded_by_agent_id=who)
        if frame + 1 >= depth:
            values.append(raw)
    document = json.loads(raw.split(b"\x1e", 1)[1].split(b"\n", 1)[0])
    return document["journal_id"], values


@pytest.mark.parametrize("shape", ["forward", "prepend"])
@pytest.mark.parametrize(("depth", "count"), [(2, 2), (4, 2), (2, 3)])
def test_nonempty_completed_prefixes_retain_direct_graphs_and_charge_rank_repair(
    tmp_path, monkeypatch, record_property, shape, depth, count
):
    receipts = []
    rank_work = {"reset_vertices": 0, "new_result_vertices": 0, "reused_results": 0}
    advance = rank._compute
    plan = union.plan_epoch_union_additions
    direct = {"assertions": 0, "arcs": 0}

    def compute(*args, **kwargs):
        result = advance(*args, **kwargs)
        if result is not None:
            rank_work["reset_vertices"] += len(result.deleted)
            rank_work["new_result_vertices"] += sum(
                change.after.rank is not None
                and change.before is not None
                and change.before.rank is None
                for change in result.changes
            )
            rank_work["reused_results"] += int(result.reused_result)
        return result

    def additions(*args, **kwargs):
        result = plan(*args, **kwargs)
        direct["assertions"] += len(result.assertions)
        direct["arcs"] += len(result.arcs)
        return result

    def record(name, value):
        record_property(name, value)
        if name == "completed_prefix_receipts":
            receipts.extend(json.loads(value))

    monkeypatch.setattr(prefix_owner, "_prefixes", lambda d, c: _prefixes(d, c, shape))
    monkeypatch.setattr(rank, "_compute", compute)
    monkeypatch.setattr(union, "plan_epoch_union_additions", additions)
    prefix_owner.test_completed_prefixes_process_only_new_source_frames(
        tmp_path, monkeypatch, record, depth, count
    )
    assert direct == {"assertions": depth + count - 1, "arcs": depth + count - 1}
    assert len(receipts) == count
    assert all(row["native_old_prefix_octets"] == 0 for row in receipts)
    if shape == "forward":
        assert rank_work["reset_vertices"] == 0
        assert all(row["rank_work_items"] == 0 for row in receipts[1:])
        assert rank_work["reused_results"] == 2 * (count - 1)
    else:
        assert rank_work["reset_vertices"] == sum(depth + index for index in range(1, count))
        assert all(row["rank_work_items"] > 0 for row in receipts[1:])
    record_property(
        "nonempty_rank_continuation",
        json.dumps(
            {
                "shape": shape,
                "depth": depth,
                "prefixes": count,
                "direct": direct,
                "rank_work": rank_work,
            },
            sort_keys=True,
        ),
    )
