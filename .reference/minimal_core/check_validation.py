"""Run pinned upstream semantic witnesses against the direct validation adapter.

Substitution is scoped to this explicit test process and restored after pytest.
This is focused reference evidence, not the authoritative integration CI rail.
Run from the audited repository root:
    PYTHONPATH=.reference .venv/bin/python -m minimal_core.check_validation
"""

from __future__ import annotations

import argparse
import json
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import pytest
import riverhog_provenance
import riverhog_provenance.journal as journal

from .validation import validate_dataset, validate_journal_chunks_once


def check_fixture(root):
    """Compare this small fixture to current semantics and forbid replay owners."""
    from riverhog_protocol.collection_production_provenance import collection_production_contract
    from riverhog_provenance._assertion_staging import AssertionStaging
    from riverhog_provenance._entry_preparation import EntryPreparation
    from riverhog_provenance._entry_replay import EntryReplay
    from riverhog_provenance._generic_semantics import GenericSemantics
    from riverhog_provenance._semantic_finish import SemanticFinish
    from riverhog_provenance._session_checkpoint import ValidationLedger
    from riverhog_provenance.journal_session import JournalValidationSession
    from riverhog_provenance_contracts import ContractCatalog

    from .dataset import Dataset

    spec = json.loads((root / "source_spec.json").read_text())
    catalog = ContractCatalog((collection_production_contract(),))
    compared = 0
    with Dataset(root) as dataset:
        dataset.load_inventory(root / "inventory.jsonl", expected_sha256=spec["inventory_sha256"])
        for identity in dataset.journal_ids():
            with (
                journal.validate_journal_chunks(
                    dataset.read_journal(identity), catalog=catalog, require_profiles=False
                ) as original,
                validate_journal_chunks_once(
                    dataset.read_journal(identity), catalog=catalog, require_profiles=False
                ) as direct,
            ):
                assert original.materialize() == direct.materialize()
                for ordinal in range(len(original.frames)):
                    assert original.anchor_at(ordinal) == direct.anchor_at(ordinal)
            compared += 1
        owners = (
            JournalValidationSession,
            ValidationLedger,
            EntryReplay,
            GenericSemantics,
            EntryPreparation,
            AssertionStaging,
            SemanticFinish,
        )
        with ExitStack() as stack:
            for owner in owners:
                stack.enter_context(
                    patch.object(
                        owner,
                        "__init__",
                        side_effect=AssertionError(
                            "disabled continuation constructor: " + owner.__name__
                        ),
                    )
                )
            counts = validate_dataset(dataset)
    print(
        json.dumps(
            {
                "matched_journals": compared,
                "matched_every_prefix": True,
                "forbidden_continuation_constructors": [owner.__name__ for owner in owners],
                "counts": counts,
            },
            sort_keys=True,
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, help="also compare a small prepared actual fixture")
    parser.add_argument("--fixture-only", action="store_true")
    args = parser.parse_args()
    if args.fixture_only:
        if args.fixture is None:
            parser.error("--fixture-only requires --fixture")
        check_fixture(args.fixture)
        return 0
    with (
        patch.object(journal, "validate_journal_chunks", validate_journal_chunks_once),
        patch.object(riverhog_provenance, "validate_journal_chunks", validate_journal_chunks_once),
    ):
        result = pytest.main(
            [
                "packages/riverhog-provenance/tests/test_journal.py",
                "packages/riverhog-provenance/tests/test_corpus.py",
                "-q",
                "--tb=short",
            ]
        )
    if result == 0 and args.fixture is not None:
        check_fixture(args.fixture)
    return result


if __name__ == "__main__":
    raise SystemExit(main())
