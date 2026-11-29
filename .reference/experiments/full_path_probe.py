#!/usr/bin/env python3
"""Bounded F1/F2 actual publication/receiving witness; KDF=1, no latency claim.

This disposable observer changes no product behavior. It invokes the maintained
publication fixture and exactly one maintained full ciphertext/history verifier.
Counts wrap actual byte iterators and actual methods; nested count layers must
not be added. Each observation owns a separate subprocess and workspace.
"""
from __future__ import annotations

import argparse
import collections
import dataclasses
import functools
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from contextlib import ExitStack
from unittest.mock import patch


SOURCE_PATHS = (
    "riverhog/src/riverhog_core/services/collection_uploads.py",
    "riverhog/src/riverhog_core/services/upload_terminal_reference.py",
    "packages/riverhog-provenance/src/riverhog_provenance/corpus.py",
    "packages/riverhog-provenance/src/riverhog_provenance/history.py",
    "tests/support/qualification/canonical_history_scale.py",
    "tests/support/qualification/publication_evidence.py",
    "tests/support/qualification/publication_geometry.py",
    "tests/support/qualification/publication_profile.py",
    "tests/unit/test_operation_lifecycle_api.py",
    "tests/support/runtime_config.py",
    "uv.lock",
)


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


def source_identity(root: Path) -> dict:
    diff = subprocess.check_output(["git", "-C", str(root), "diff", "--binary", "HEAD"])
    return {
        "repository": str(root),
        "head": git(root, "rev-parse", "HEAD"),
        "tracked_diff_sha256": hashlib.sha256(diff).hexdigest(),
        "git_status": git(root, "status", "--porcelain"),
        "source_sha256": {
            name: hashlib.sha256((root / name).read_bytes()).hexdigest()
            if (root / name).exists() else None
            for name in SOURCE_PATHS
        },
    }


def write_json(path: Path, value: dict) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def child(args) -> int:
    observer_before = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    root = Path(args.repo).resolve()
    workspace = Path(args.workspace).resolve()
    out = Path(args.output).resolve()
    # The shared venv supplies unchanged dependencies; these intended source
    # roots override its editable installs before any riverhog import occurs.
    sys.path[:0] = [str(root / "riverhog/src"),
                   str(root / "packages/riverhog-provenance/src"), str(root)]
    from riverhog_core.services import collection_uploads as uploads
    # Register source-owned growth composition against the real methods before
    # the disposable observer wraps those methods. The adapter is deliberately
    # lazy-imported by the terminal owner in the candidate product.
    terminal_reference = None
    if (root / "riverhog/src/riverhog_core/services/upload_terminal_reference.py").exists():
        import importlib
        terminal_reference = importlib.import_module(
            "riverhog_core.services.upload_terminal_reference")
    from riverhog_core.services.physical_execution import PhysicalExecutionOwner
    from riverhog_core.canonical_provenance_archive import PublishedCanonicalProvenance
    from riverhog_provenance import history, corpus
    from tests.support.qualification import canonical_history_scale as fixture_owner
    from tests.support.qualification.publication_evidence import measure_published_history
    from tests.support.qualification.publication_geometry import PublicationGeometry
    from tests.support.qualification.publication_profile import _StoredReadCounter
    from tests.support.runtime_config import write_test_runtime_config
    from tests.support.finalization import drive_finalization_turn
    from tests.unit import test_operation_lifecycle_api as fixture_http
    from sqlalchemy import func, select

    intended = {
        "collection_uploads": uploads.__file__, "history": history.__file__,
        "corpus": corpus.__file__, "publication_fixture": fixture_owner.__file__,
    }
    if terminal_reference is not None:
        intended["upload_terminal_reference"] = terminal_reference.__file__
    assert all(Path(path).is_relative_to(root) for path in intended.values()), intended
    source_before = source_identity(root)
    result = {
        "format": "riverhog-991-faithful-core-full-path/v1",
        "label": args.label, "members": args.members,
        "source_before": source_before, "intended_module_origins": intended,
        "observer_sha256": observer_before,
        "conditions": {
            "python": sys.version, "sqlite": sqlite3.sqlite_version,
            "transport": "in-process-TestClient-HTTP", "database": "SQLite",
            "ciphertext_store": "encrypted-in-memory-test-store",
            "archive_scrypt_work_factor": 1, "logging_enabled": False,
            "progress_reporting_enabled": False, "producer_cache": False,
            "append_mode": "one-member-at-a-time", "finalization_poll_seconds": .05,
            "finalization_timeout_seconds": 240,
            "comparison": "fresh fixtures; matched geometry, not identical history bytes",
            "verification_passes": 1, "reader": "fresh-Native-reader",
            "wall_time_use": "diagnostic only; no production timing or budget claim",
            "installed_independent_recovery": False,
            "growth_qualification": False, "production_memory_qualification": False,
            "counter_rule": "Nested method, closure-read and upload-read layers overlap; never add them.",
        },
    }
    geometry = PublicationGeometry((65536,) * args.members, args.members,
                                   shared_claim_members=args.members)
    result["geometry"] = dataclasses.asdict(geometry)
    counts = collections.defaultdict(collections.Counter)
    counters_lock = threading.Lock()
    local = threading.local()
    phase = "publication"
    containers, apis, transports, executions = [], [], [], []
    events = []
    receiving_completions = []

    def scope():
        return "terminal" if getattr(local, "terminal_depth", 0) else phase

    def add(layer, key, value=1):
        with counters_lock:
            counts[layer][key] += value

    def event(value):
        events.append(value)
        print(json.dumps(value, sort_keys=True), flush=True)

    original_terminal = uploads._validate_staged_canonical_journal_set
    @functools.wraps(original_terminal)
    def terminal(*a, **kw):
        previous = getattr(local, "terminal_depth", 0)
        local.terminal_depth = previous + 1
        add("terminal", "transaction_calls")
        try:
            return original_terminal(*a, **kw)
        finally:
            local.terminal_depth = previous

    original_chunks = uploads._iter_upload_journal_chunks
    @functools.wraps(original_chunks)
    def upload_chunks(*a, **kw):
        selected_scope = scope()
        layer = f"{selected_scope}.upload_journal_reads"
        add(layer, "calls")
        iterator = iter(original_chunks(*a, **kw))
        try:
            for chunk in iterator:
                add(layer, "chunks")
                add(layer, "bytes", len(chunk))
                yield chunk
            add(layer, "fully_consumed_calls")
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()

    original_closure_init = history.MemberHistoryClosure.__init__
    @functools.wraps(original_closure_init)
    def closure_init(self, store, read_journal, *a, **kw):
        add(f"{scope()}.closure_methods", "created")
        def read(*read_args, **read_kw):
            selected_scope = scope()
            operation = getattr(local, "closure_operation", "other")
            layer = f"{selected_scope}.closure_reads.{operation}"
            add(layer, "calls")
            iterator = iter(read_journal(*read_args, **read_kw))
            try:
                for chunk in iterator:
                    add(layer, "chunks")
                    add(layer, "bytes", len(chunk))
                    yield chunk
                add(layer, "fully_consumed_calls")
            finally:
                close = getattr(iterator, "close", None)
                if close is not None:
                    close()
        return original_closure_init(self, store, read, *a, **kw)

    def closure_method(original, name):
        @functools.wraps(original)
        def wrapped(*a, **kw):
            add(f"{scope()}.closure_methods", name)
            previous = getattr(local, "closure_operation", "other")
            local.closure_operation = name
            try:
                return original(*a, **kw)
            finally:
                local.closure_operation = previous
        return wrapped

    original_scrypt = hashlib.scrypt
    @functools.wraps(original_scrypt)
    def scrypt(*a, **kw):
        # Record only work parameters, never passwords, salts or returned keys.
        add(f"{scope()}.scrypt", f"n={kw.get('n')},r={kw.get('r')},p={kw.get('p')}")
        return original_scrypt(*a, **kw)

    def capture(original, into):
        @functools.wraps(original)
        def wrapper(*a, **kw):
            value = original(*a, **kw)
            into.append(value)
            return value
        return wrapper

    original_execution_init = PhysicalExecutionOwner.__init__
    def execution_init(self, *a, **kw):
        original_execution_init(self, *a, **kw)
        executions.append(self)

    def physical_snapshot():
        states = []
        for owner in executions:
            with owner._lock:
                slots = list(owner._slots.values())
                states.append({"closed": owner._closed, "slots": len(slots),
                               "live_workers": sum(slot.worker.is_alive() for slot in slots),
                               "completed_outcomes": sum(slot.future.done() for slot in slots),
                               "slot_owner_types": [type(slot.owner).__name__ for slot in slots],
                               "original_slots": [{"slot_id": id(slot),
                                   "owner_id": id(slot.owner), "identity_id": id(slot.identity),
                                   "future_id": id(slot.future), "worker_id": id(slot.worker),
                                   "key": repr(slot.key)} for slot in slots]})
        return states

    original_collect = PhysicalExecutionOwner._collect
    @functools.wraps(original_collect)
    def collect_originals(self, *a, **kw):
        # Observe actual owner-routed collection; never collect for another owner
        # or synthesize receipts. IDs are local diagnostics, not authority tokens.
        observing = getattr(local, "finish_receiving", False)
        if observing:
            with self._lock:
                originals = {id(slot.future): {"slot_id": id(slot),
                    "owner_id": id(slot.owner), "identity_id": id(slot.identity),
                    "future_id": id(slot.future), "worker_id": id(slot.worker),
                    "key": repr(slot.key)} for slot in self._slots.values()}
        outcomes = original_collect(self, *a, **kw)
        if observing:
            for outcome in outcomes:
                future_id = id(outcome._future)
                original = originals.get(future_id)
                observed = {"owner_id": id(outcome.owner),
                    "identity_id": id(outcome.identity), "future_id": future_id,
                    "key": repr(outcome.key)}
                receiving_completions.append({"original_slot": original,
                    "received_completion": observed,
                    "same_original": original is not None and all(
                        observed[key] == original[key] for key in observed)})
        return outcomes

    original_finish = fixture_owner.IncrementalCollectionProducer.finish
    @functools.wraps(original_finish)
    def receive_finish(self, *a, **kw):
        finalized = original_finish(self, *a, **kw)
        # A finalized receipt can become visible before the original physical
        # turn's result is received. The fixture deletes upload state next, so
        # receive through its existing bounded coordinator helper now. Do not
        # remove slots, consume futures directly, or treat a join as receipt.
        assert len(containers) == 1
        service = containers[0].collection_uploads
        before = physical_snapshot()
        event({"phase": "finalized-receipt-original-receiving"})
        start = time.perf_counter()
        local.finish_receiving = True
        try:
            progressed = drive_finalization_turn(service, limit=1)
        finally:
            local.finish_receiving = False
        after = physical_snapshot()
        result["finalized_original_receiving"] = {
            "helper": "tests.support.finalization.drive_finalization_turn",
            "helper_calls": 1, "limit": 1, "progressed": progressed,
            "before": before, "after": after,
            "actual_original_completions": list(receiving_completions),
            "remaining_finalizer_contexts": len(service._archive_finalizers._contexts),
            "seconds_diagnostic": time.perf_counter() - start,
        }
        assert all(not state["slots"] and not state["live_workers"] for state in after), (
            "maintained original receiving left pending physical work", after)
        assert all(row["same_original"] for row in receiving_completions), (
            "original completion identities differ", receiving_completions)
        assert not service._archive_finalizers._contexts, (
            "maintained original receiving retained a finalizer context")
        return finalized

    workspace.mkdir(parents=True, exist_ok=True)
    config = write_test_runtime_config(workspace, logging_enabled=False,
                                       progress_reporting_enabled=False)
    all_started = time.perf_counter()
    cleanup_errors = []
    with ExitStack() as patches:
        patches.enter_context(patch.dict(os.environ, {"RIVERHOG_CONFIG": str(config)}))
        patches.enter_context(patch.object(uploads, "_validate_staged_canonical_journal_set", terminal))
        patches.enter_context(patch.object(uploads, "_iter_upload_journal_chunks", upload_chunks))
        patches.enter_context(patch.object(history.MemberHistoryClosure, "__init__", closure_init))
        for method in ("summary_at", "_reference_anchor"):
            patches.enter_context(patch.object(history.MemberHistoryClosure, method,
                closure_method(getattr(history.MemberHistoryClosure, method), method)))
        patches.enter_context(patch.object(hashlib, "scrypt", scrypt))
        patches.enter_context(patch.object(PhysicalExecutionOwner, "__init__", execution_init))
        patches.enter_context(patch.object(PhysicalExecutionOwner, "_collect", collect_originals))
        patches.enter_context(patch.object(fixture_owner.IncrementalCollectionProducer,
                                           "finish", receive_finish))
        patches.enter_context(patch.object(fixture_owner, "_container",
            capture(fixture_owner._container, containers)))
        api_capture = capture(fixture_http._api, apis)
        patches.enter_context(patch.object(fixture_owner, "_api", api_capture))
        patches.enter_context(patch.object(fixture_http, "_api", api_capture))
        patches.enter_context(patch.object(fixture_owner, "TestClient",
            capture(fixture_owner.TestClient, transports)))
        try:
            event({"phase": "publication", "members": args.members})
            start = time.perf_counter()
            fixture = fixture_owner.publish_shared_history(
                workspace / "collection", members=args.members, geometry=geometry,
                progress=event, finalization_timeout_seconds=240,
                logging_enabled=False, progress_reporting_enabled=False)
            result["publication_seconds_diagnostic"] = time.perf_counter() - start
            # The fixture already asserts finalized receipt, exact final members,
            # custody receipts, archive root and active final catalog generation.
            with fixture_owner.session_scope(fixture.container.session_factory) as session:
                state = session.get(fixture_owner.State, fixture.collection_id)
                generation = session.get(fixture_owner.Generation, state.active_build_id)
                snapshots = session.scalar(select(func.count()).select_from(fixture_owner.Snapshot)
                    .where(fixture_owner.Snapshot.build_id == state.active_build_id))
                assert generation.generation_id == fixture.generation_id
                assert snapshots == fixture.expected_snapshots
                result["final_catalog_projection"] = {
                    "active_generation_present": True,
                    "generation_matches_finalized_fixture": True,
                    "snapshots": snapshots,
                    "exact_members_and_payloads_and_custody_receipts_asserted": True,
                }
            # Producer and PrimaryStore originals were closed by the fixture.
            primary = workspace / "collection" / "prepared-primary"
            result["prepared_primary_existed_after_owned_close"] = primary.exists()
            if primary.exists():
                shutil.rmtree(primary)
            result["prepared_primary_removed_before_verification"] = not primary.exists()
            result["physical_after_publication"] = physical_snapshot()
            event({"phase": "publication-received", "members": args.members})
            phase = "verification"
            archives = fixture.container.provenance._archives
            fixture.container.provenance._archives = PublishedCanonicalProvenance(
                fixture.container.session_factory, archives._archive_stores,
                read_order=archives._read_order)
            store = fixture.container.collection_uploads._archive_stores.require("primary").store
            stored_reads = _StoredReadCounter(store.read_stored)
            event({"phase": "full-verification", "passes": 1})
            with patch.object(store, "read_stored", stored_reads.read):
                result["verified"] = measure_published_history(fixture)
            result["stored_reads"] = {"calls": stored_reads.calls,
                "bytes": stored_reads.octets, "distinct_objects": len(stored_reads.paths)}
            result["completion_verified"] = True
            event({"phase": "full-verification-received"})
        except BaseException as exc:
            result["completion_verified"] = False
            result["failure"] = {"type": type(exc).__name__, "message": str(exc),
                                 "traceback": traceback.format_exc(), "phase": phase}
            event({"phase": "failed", "type": type(exc).__name__})
        finally:
            phase = "receiving"
            start = time.perf_counter()
            result["physical_before_close"] = physical_snapshot()
            closed = {"api": 0, "transport": 0, "container": 0}
            # Original API clients include producer-spawned clients; idempotent
            # closes receive clients already closed by the producer as well.
            for kind, values in (("api", apis), ("transport", transports),
                                 ("container", containers)):
                seen = set()
                for value in reversed(values):
                    if id(value) in seen:
                        continue
                    seen.add(id(value))
                    try:
                        value.close()
                        closed[kind] += 1
                    except BaseException as exc:
                        cleanup_errors.append({"kind": kind, "type": type(exc).__name__,
                                               "message": str(exc)})
            states = physical_snapshot()
            result["physical_after_close"] = states
            result["receiving"] = {
                "original_owner_close_returns": closed, "errors": cleanup_errors,
                "all_physical_owners_closed": all(s["closed"] for s in states),
                "unreceived_physical_slots": sum(s["slots"] for s in states),
                "live_physical_workers": sum(s["live_workers"] for s in states),
                "seconds_diagnostic": time.perf_counter() - start,
                "tmp_directory_children_after_close": sorted(
                    str(p.relative_to(workspace / "tmp"))
                    for p in (workspace / "tmp").iterdir()),
            }
            result["cleanup_confirmed"] = (not cleanup_errors
                and bool(containers) and all(s["closed"] and not s["slots"]
                    and not s["live_workers"] for s in states))
            event({"phase": "cleanup-received", "confirmed": result["cleanup_confirmed"]})

    result["counts"] = {layer: dict(values) for layer, values in sorted(counts.items())}
    result["events"] = events
    result["source_after"] = source_identity(root)
    result["source_files_unchanged_during_observation"] = (
        result["source_before"]["source_sha256"] == result["source_after"]["source_sha256"])
    imported = {name: str(Path(module.__file__).resolve())
        for name, module in sys.modules.copy().items()
        if getattr(module, "__file__", None) and name.startswith(
            ("riverhog_core", "riverhog_api", "riverhog_provenance", "tests.support.qualification"))}
    checked = {name: path for name, path in imported.items()
        if name == "riverhog_provenance" or name.startswith("riverhog_provenance.")
        or name.startswith(("riverhog_core", "riverhog_api", "tests.support.qualification"))}
    result["intended_root_module_count"] = len(checked)
    result["unexpected_intended_source_origins"] = {
        name: path for name, path in checked.items() if not Path(path).is_relative_to(root)}
    result["all_seconds_diagnostic"] = time.perf_counter() - all_started
    result["observer_sha256_after"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    result["observer_file_unchanged_during_observation"] = (
        result["observer_sha256_after"] == observer_before)
    result["success"] = (result.get("completion_verified", False)
        and result["cleanup_confirmed"] and result["source_files_unchanged_during_observation"]
        and not result["unexpected_intended_source_origins"]
        and result["observer_file_unchanged_during_observation"])
    write_json(out, result)
    return 0 if result["success"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--members", type=int, choices=(1, 2))
    parser.add_argument("--workspace")
    parser.add_argument("--child", action="store_true")
    args = parser.parse_args()
    if args.child:
        return child(args)
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    # Freeze the exact observer before launching children; later commentary or
    # instrumentation edits to the working script cannot race child imports.
    frozen_observer = output / f"{args.label}-observer.py"
    if frozen_observer.exists():
        raise RuntimeError("refusing to overwrite the frozen observer")
    shutil.copyfile(Path(__file__).resolve(), frozen_observer)
    overall_ok = True
    observations = []
    for members in (1, 2):
        name = f"{args.label}-f{members}"
        result_path = output / f"{name}.json"
        workspace = output / f"{name}-workspace"
        if result_path.exists() or workspace.exists():
            raise RuntimeError(f"refusing to overwrite prior observation: {name}")
        (workspace / "tmp").mkdir(parents=True)
        environment = dict(os.environ, TMPDIR=str(workspace / "tmp"),
                           PYTHONUNBUFFERED="1", PYTHONDONTWRITEBYTECODE="1")
        command = [sys.executable, str(frozen_observer), "--child",
                   "--repo", args.repo, "--label", args.label, "--members", str(members),
                   "--output", str(result_path), "--workspace", str(workspace)]
        print(json.dumps({"starting": name, "repo": args.repo}), flush=True)
        with (output / f"{name}.log").open("w") as log:
            process = subprocess.Popen(command, cwd=args.repo, env=environment,
                                       stdout=log, stderr=subprocess.STDOUT)
            timed_out = False
            try:
                process.wait(timeout=360)
            except subprocess.TimeoutExpired:
                timed_out = True
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        result = json.loads(result_path.read_text()) if result_path.exists() else {
            "success": False, "cleanup_confirmed": False,
            "failure": {"type": "MissingCompletion", "log": f"{name}.log"}}
        result["process_receiving"] = {"exit_code": process.returncode,
            "timed_out": timed_out, "actual_child_exit_received": True}
        if result.get("cleanup_confirmed") and process.returncode == 0:
            shutil.rmtree(workspace)
        result["workspace_removed_after_child_received"] = not workspace.exists()
        result["success"] = (result.get("success", False) and process.returncode == 0
                             and result["workspace_removed_after_child_received"])
        write_json(result_path, result)
        observations.append({"members": members, "file": str(result_path),
                             "success": result["success"]})
        print(json.dumps(observations[-1]), flush=True)
        overall_ok &= result["success"]
        if not result["success"]:
            # Diagnose an actual failure before attempting the larger fixture.
            break
    write_json(output / f"{args.label}-summary.json", {"observations": observations,
               "success": overall_ok and len(observations) == 2})
    return 0 if overall_ok and len(observations) == 2 else 1


if __name__ == "__main__":
    raise SystemExit(main())
