"""Finite diagnostic: current prepared checks versus an unsafe cached-positive probe.

This patches only the test process. It does not propose adopting the bypass.
The maintained prepared-continuation fixtures exercise real catalog and Native
owners; the comparison stops after one next service unit, not archive publication.
"""

from __future__ import annotations

import argparse
import json
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

from tests.unit.test_upload_journal_prepared_continuation import (
    JOURNAL,
    admitted,
    damaged_preparation,
    replay,
    selected,
    terminal,
    validation_service,
    warm,
)


def one(root: Path, *, fault: str, bypass: bool) -> dict[str, object]:
    with admitted(root) as (engine, factory, work):
        with validation_service(factory, root / "native") as service:
            before = warm(service, factory)
            key = (1, JOURNAL, work.attempt_id)
            original = service._journal_validation_owner._slots[key].session
            with damaged_preparation(factory, work, fault):
                error = None
                try:
                    if bypass:
                        with patch.object(
                            replay, "is_upload_journal_replay_prepared", return_value=True
                        ):
                            service._advance_provenance_journal_validation_unit(1, JOURNAL)
                    else:
                        service._advance_provenance_journal_validation_unit(1, JOURNAL)
                except Exception as exc:
                    error = {"type": type(exc).__name__, "message": str(exc)}
                after = selected(factory)
                current = service._journal_validation_owner._slots.get(key)
                result = {
                    "fault": fault,
                    "mode": "unsafe-cached-positive-diagnostic" if bypass else "maintained-source",
                    "exception": error,
                    "job_state_before": before.state,
                    "job_state_after": after.state,
                    "catalog_progress_changed": before.progress_json != after.progress_json,
                    "same_original_native_owner": current is not None
                    and current.session is original,
                    "terminal_anchor": terminal(factory)["anchor"],
                    "catalog_readers_closed": engine.pool.checkedout() == 0,
                }
            # Damaged source is restored by its original fixture before cleanup.
        result["original_owner_received"] = not service._journal_validation_owner.active_keys()
        result["catalog_readers_closed_after_receiving"] = engine.pool.checkedout() == 0
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    began = time.perf_counter()
    results = []
    with tempfile.TemporaryDirectory(prefix="prepared-currentness-") as raw:
        root = Path(raw)
        for fault in ("epoch-frame", "topology-fact", "union-arc", "rank-vertex"):
            for bypass in (False, True):
                case = root / f"{fault}-{bypass}"
                case.mkdir()
                results.append(one(case, fault=fault, bypass=bypass))
    evidence = {
        "source": "3597c8a11162cfd8b737b5d8817333ec114b8fa7",
        "boundary": (
            "One actual next service unit after a warmed prepared Native owner; "
            "no whole-operation timing or terminal acceptance claim."
        ),
        "diagnostic_only": (
            "Unsafe cached-positive monkeypatch is a counterexample, not candidate production code."
        ),
        "wall_seconds": time.perf_counter() - began,
        "results": results,
    }
    args.output.write_text(json.dumps(evidence, indent=2) + "\n")
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
