from __future__ import annotations

import copy
import hashlib
import os
import weakref

import pytest
from riverhog_canonical_json import canonical_json_bytes
from riverhog_growth_contracts import (
    COUNT,
    OCTETS,
    Bound,
    Declaration,
    Dimension,
    Expression,
    NumericWorkPolicy,
    NumericWorkRefused,
    declare_growth,
    evaluate_bound,
    growth_binding,
    project_bindings,
    validate_execution_roots,
    validate_execution_samples,
    validate_projection,
)

from scripts.validation_numeric import numeric_policy_from_environment


def dimension(name):
    return Expression("dimension", name=name)


def declaration(name, dimensions, bounds):
    return Declaration(
        id=f"fixture.{name}.growth/v1",
        authority="fixture",
        subjects=(f"fixture.{name}",),
        scope="complete-bounded-owner-call",
        starts_at="receive the independently admitted source and grant",
        ends_at="receive all actual child visits",
        dimensions=tuple(Dimension(name, COUNT, meaning) for name, meaning in dimensions),
        bounds=tuple(bounds),
        conditions=("Actual inputs and primitive visits are independently observed.",),
        invariants=("Source grants, not invocation records, bound dispatch.",),
        limitations=("The upper envelope need not equal the actual cumulative work.",),
    )


def bindings(*, op="delegate_upper", relation="upper", child_expression=None):
    @declare_growth(
        declaration(
            "heterogeneous_leaf",
            (("items", "Actual items consumed by this invocation."),),
            (
                Bound(
                    "visits",
                    COUNT,
                    "equal",
                    child_expression or dimension("items"),
                    "One observed visit per actual item.",
                ),
            ),
        )
    )
    def leaf(values):
        visits = 0
        for _value in values:
            visits += 1
        return visits

    invocation = Expression(
        op,
        name="leaf",
        metric="visits",
        terms=(dimension("calls"), *((dimension("grant"),) if op == "delegate_upper" else ())),
        arguments=(("items", dimension("max_items")),),
    )

    @declare_growth(
        declaration(
            "heterogeneous_parent",
            (
                ("calls", "Actual independently counted leaf invocations."),
                ("grant", "Source-owned maximum admitted dispatches."),
                ("max_items", "Input envelope established before invoking children."),
            ),
            (
                Bound("visits", COUNT, relation, invocation, "Inclusive actual child visits."),
                Bound("dispatches", COUNT, "upper", dimension("grant"), "Actual loop dispatches."),
            ),
        ),
        delegates=(("leaf", leaf),),
    )
    def parent(sources, grant):
        records = []
        for values in sources[:grant]:
            records.append((len(values), leaf(values)))
        return records

    return growth_binding(parent), growth_binding(leaf)


def sample(binding, dimensions, metrics, delegates=None):
    return {
        "declaration": binding.declaration.id,
        "declaration_sha256": hashlib.sha256(canonical_json_bytes(binding.project())).hexdigest(),
        "dimensions": dimensions,
        "metrics": metrics,
        "delegates": {} if delegates is None else delegates,
    }


def observed(*, op="delegate_upper", sizes=(2, 7, 1)):
    parent, leaf = bindings(op=op)
    sources, grant = tuple(tuple(range(size)) for size in sizes), 3
    envelope = max(map(len, sources), default=0)
    actual = parent.operation(sources, grant)
    root = sample(
        parent,
        {"calls": len(actual), "grant": grant, "max_items": envelope},
        {"visits": sum(visits for _items, visits in actual), "dispatches": len(actual)},
        {"leaf": [sample(leaf, {"items": items}, {"visits": visits}) for items, visits in actual]},
    )
    policy = numeric_policy_from_environment(os.environ)
    return parent, leaf, project_bindings((parent,), numeric_policy=policy), root


def validate(projection, parent, root, *, literal=False, policy=None):
    policy = policy or numeric_policy_from_environment(os.environ)
    if literal:
        return validate_execution_roots(
            canonical_json_bytes(projection),
            [(parent.declaration.id, [root])],
            numeric_policy=policy,
        )
    return validate_execution_samples(
        projection, parent.declaration.id, [root], numeric_policy=policy
    )


@pytest.mark.parametrize("literal", [False, True])
def test_same_owner_accepts_actual_heterogeneous_inputs_without_inventing_inputs(literal):
    parent, leaf, projection, root = observed()
    assert [row["dimensions"]["items"] for row in root["delegates"]["leaf"]] == [2, 7, 1]
    assert root["metrics"] == {"visits": 10, "dispatches": 3}
    assert dict(parent.delegates)["leaf"] is leaf.operation
    assert (
        evaluate_bound(
            parent,
            "visits",
            root["dimensions"],
            numeric_policy=numeric_policy_from_environment(os.environ),
        )
        == 21
    )
    usage = validate(projection, parent, root, literal=literal)
    assert usage.original_metric_validations == 4
    assert usage.composition_nodes and usage.consumed
    exact, _leaf, exact_projection, exact_root = observed(op="delegate")
    with pytest.raises(ValueError, match="contradict the declared composition"):
        validate(exact_projection, exact, exact_root, literal=literal)


@pytest.mark.parametrize("literal", [False, True])
@pytest.mark.parametrize("sizes", [(), (7,), (7, 7, 7)])
def test_zero_and_identical_calls_keep_exact_multiplicity(literal, sizes):
    parent, _leaf, projection, root = observed(sizes=sizes)
    validate(projection, parent, root, literal=literal)
    exact, _leaf, exact_projection, exact_root = observed(op="delegate", sizes=sizes)
    validate(exact_projection, exact, exact_root, literal=literal)


@pytest.mark.parametrize("literal", [False, True])
@pytest.mark.parametrize(
    "defect", ["omitted", "extra", "oversized", "primitive", "digest", "identity", "grant"]
)
def test_invalid_child_records_and_unadmitted_work_fail(literal, defect):
    parent, leaf, projection, root = observed()
    children = root["delegates"]["leaf"]
    if defect == "omitted":
        children.pop()
    elif defect == "extra":
        children.append(copy.deepcopy(children[-1]))
    elif defect == "oversized":
        children[0] = sample(leaf, {"items": 8}, {"visits": 8})
    elif defect == "primitive":
        children[0]["metrics"]["visits"] += 1
    elif defect == "digest":
        children[0]["declaration_sha256"] = "0" * 64
    elif defect == "identity":
        children[0]["declaration"] = parent.declaration.id
    else:
        children.append(copy.deepcopy(children[-1]))
        root["dimensions"]["calls"] = 4
        # A forged lower loop/visit counter cannot turn records into a grant.
        root["metrics"] = {"visits": 0, "dispatches": 0}
    with pytest.raises(ValueError):
        validate(projection, parent, root, literal=literal)


def test_source_evaluation_rejects_call_count_above_admitted_limit():
    parent, _leaf = bindings()
    with pytest.raises(ValueError, match="source call limit"):
        evaluate_bound(
            parent,
            "visits",
            {"calls": 4, "grant": 3, "max_items": 7},
            numeric_policy=numeric_policy_from_environment(os.environ),
        )


@pytest.mark.parametrize("relation", ["equal", "big_o"])
def test_envelopes_cannot_establish_a_stronger_or_asymptotic_relation(relation):
    with pytest.raises(ValueError, match="upper parent relation"):
        bindings(relation=relation)


@pytest.mark.parametrize("defect", ["missing_limit", "unit", "unknown", "equality"])
def test_literal_envelope_is_closed_typed_and_declaration_bound(defect):
    parent, _leaf, projection, root = observed()
    bound = projection["declarations"][parent.declaration.id]["bounds"]["visits"]
    expression = bound["expression"]
    if defect == "missing_limit":
        del expression["call_limit"]
    elif defect == "unit":
        expression["call_limit"] = {"op": "constant", "value": 3, "unit": [list(t) for t in OCTETS]}
    elif defect == "unknown":
        expression["op"] = "subtract"
    else:
        bound["relation"] = "equal"
    with pytest.raises(ValueError):
        validate_projection(projection, numeric_policy=numeric_policy_from_environment(os.environ))
    with pytest.raises(ValueError):
        validate(projection, parent, root, literal=True)


def test_mutated_source_callee_cannot_introduce_nonmonotone_algebra():
    child_expression = dimension("items")
    parent, _leaf = bindings(child_expression=child_expression)
    object.__setattr__(child_expression, "op", "subtract")
    try:
        with pytest.raises(ValueError, match="closed monotone algebra"):
            evaluate_bound(
                parent,
                "visits",
                {"calls": 1, "grant": 3, "max_items": 7},
                numeric_policy=numeric_policy_from_environment(os.environ),
            )
    finally:
        object.__setattr__(child_expression, "op", "dimension")


@pytest.mark.parametrize("literal", [False, True])
def test_numeric_allowance_is_independent_and_refusal_is_not_partial_success(literal):
    parent, _leaf, projection, root = observed()
    policy = numeric_policy_from_environment(os.environ)
    usage = validate(projection, parent, root, literal=literal, policy=policy)
    with pytest.raises(NumericWorkRefused, match="work_allowance_exhausted"):
        validate(
            projection,
            parent,
            root,
            literal=literal,
            policy=NumericWorkPolicy(usage.consumed - 1, policy.max_integer_bits),
        )
    wide = copy.deepcopy(root)
    wide["dimensions"]["max_items"] = 1 << policy.max_integer_bits
    with pytest.raises(NumericWorkRefused, match="operand_width"):
        validate(projection, parent, wide, literal=literal, policy=policy)
    validate(projection, parent, root, literal=literal, policy=policy)


@pytest.mark.parametrize("literal", [False, True])
def test_successful_envelope_scope_releases_original_child_mappings(literal):
    class WeakDict(dict):
        pass

    parent, _leaf, projection, root = observed()
    root["delegates"]["leaf"][0]["dimensions"] = WeakDict(items=2)
    reference = weakref.ref(root["delegates"]["leaf"][0]["dimensions"])
    validate(projection, parent, root, literal=literal)
    del root
    assert reference() is None


@pytest.mark.parametrize("literal", [False, True])
@pytest.mark.parametrize("changed", [None, -1, "wide"])
def test_envelope_rereads_and_admits_original_mutable_child_values(literal, changed):
    parent, _leaf, projection, root = observed()
    policy = numeric_policy_from_environment(os.environ)
    replacement = 1 << policy.max_integer_bits if changed == "wide" else changed

    class ChangingDimensions(dict):
        reads = 0

        def __getitem__(self, key):
            self.reads += 1
            return super().__getitem__(key) if self.reads == 1 else replacement

    dimensions = ChangingDimensions(items=2)
    root["delegates"]["leaf"][0]["dimensions"] = dimensions
    with pytest.raises(ValueError):
        validate(projection, parent, root, literal=literal, policy=policy)
    assert dimensions.reads == 2


def test_envelope_identity_differs_from_exact_delegate_identity():
    parent, _leaf, _projection, root = observed()
    exact, _leaf, projection, _root = observed(op="delegate")
    assert parent.declaration.id == exact.declaration.id
    assert parent.project() != exact.project()
    with pytest.raises(ValueError, match="declaration digest"):
        validate(projection, exact, root)
