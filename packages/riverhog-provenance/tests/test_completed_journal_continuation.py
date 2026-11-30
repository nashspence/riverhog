from __future__ import annotations

import hashlib
from dataclasses import replace
from functools import partial

import pytest
from riverhog_provenance import (
    IncompleteSourceError,
    JournalValidationPredecessor,
    JournalValidationSession,
    ProvenanceValidationError,
    append_checkpoint,
    assertion,
    encode_entry,
    iter_journal_frames,
    new_id,
    validate_journal,
)
from riverhog_provenance._session_checkpoint import StaleValidationCheckpoint
from test_retained_journal_session import OwnedSource, directory, finish


def extend(raw, who, catalog):
    return append_checkpoint(raw, recorded_by_agent_id=who, purpose="urn:transfer", catalog=catalog)


def source(raw, catalog, generation):
    selected = OwnedSource(raw, catalog)
    selected.binding = replace(
        selected.binding,
        attempt_id=f"capture-{generation}",
        source_version=str(generation),
    )
    return selected


def accepted(path, selected, catalog, constructions):
    construction = constructions.retain()
    session = JournalValidationSession.open_retained(
        path,
        selected,
        attempt_id="1" * 32,
        worker_epoch=1,
        create=True,
        catalog=catalog,
        construction=construction,
    )
    finish(session)
    return session, construction


def predecessor(session, construction, selected, *, current=lambda: True):
    return JournalValidationPredecessor(
        session.attempt_id,
        session._ledger.worker_epoch,
        selected.binding,
        None,
        lambda: session.storage_received and construction.received and current(),
    )


@pytest.mark.parametrize("initial,extensions", [(2, 2), (4, 2), (2, 3)])
def test_completed_prefix_reads_only_new_source_and_preserves_exact_native_result(
    tmp_path, journal, catalog, who, initial, extensions, *, journal_constructions
):
    raw = journal
    for _ in range(initial):
        raw = extend(raw, who, catalog)
    path = directory(tmp_path)
    selected = source(raw, catalog, 1)
    session, construction = accepted(path, selected, catalog, journal_constructions)
    old_source_bytes = len(raw)
    for generation in range(2, extensions + 2):
        previous = predecessor(session, construction, selected)
        before = session._ledger.load()
        session.close()
        assert construction.close_step()
        selected.current = False
        raw = extend(raw, who, catalog)
        selected = source(raw, catalog, generation)
        construction = journal_constructions.retain()
        session = JournalValidationSession.continue_retained(
            path,
            selected,
            predecessor=previous,
            attempt_id=f"{generation:032x}",
            worker_epoch=generation,
            catalog=catalog,
            construction=construction,
        )
        assert not selected.calls
        assert session._ledger.load().prefix[2] == before.prefix[2]
        assert session.progress().accepted_octets == old_source_bytes
        progress = finish(session)
        assert all(offset >= old_source_bytes for offset, _ in selected.calls)
        assert progress.accepted_sha256 == hashlib.sha256(raw).hexdigest()
        assert progress.accepted_octets == len(raw)
        with session.result() as actual, validate_journal(raw, catalog=catalog) as expected:
            assert actual.materialize() == expected.materialize()
        old_source_bytes = len(raw)
    session.close()
    assert construction.close_step()


@pytest.mark.parametrize("fault", ["open", "reader", "constructor", "authority"])
def test_continuation_waits_for_all_previous_original_receiving(
    tmp_path, journal, catalog, who, fault, *, journal_constructions
):
    path = directory(tmp_path)
    old = source(journal, catalog, 1)
    session, construction = accepted(path, old, catalog, journal_constructions)
    reader = session.result() if fault == "reader" else None
    if fault != "open":
        session.close()
    if fault not in {"open", "reader", "constructor"}:
        assert construction.close_step()
    previous = predecessor(session, construction, old, current=lambda: fault != "authority")
    new = source(extend(journal, who, catalog), catalog, 2)
    before = (path / "snapshot.sqlite3").read_bytes()
    with pytest.raises(IncompleteSourceError, match="no longer authorized"):
        JournalValidationSession.continue_retained(
            path,
            new,
            predecessor=previous,
            attempt_id="2" * 32,
            worker_epoch=2,
            catalog=catalog,
            construction=journal_constructions.retain(),
        )
    assert (path / "snapshot.sqlite3").read_bytes() == before
    assert not new.calls
    if reader is not None:
        reader.close()
    session.close()
    assert construction.close_step()


@pytest.mark.parametrize(
    "fault", ["directory", "catalog", "profile", "attempt", "extent", "version", "epoch", "old"]
)
def test_continuation_rejects_changed_lineage_without_mutation(
    tmp_path, journal, catalog, who, fault, *, journal_constructions
):
    path = directory(tmp_path)
    old = source(journal, catalog, 1)
    session, construction = accepted(path, old, catalog, journal_constructions)
    previous = predecessor(session, construction, old)
    session.close()
    assert construction.close_step()
    new = source(extend(journal, who, catalog), catalog, 2)
    if fault == "old":
        previous = replace(previous, source=replace(old.binding, source_sha256="0" * 64))
    else:
        changes = {
            "directory": {"directory_id": "different-owned-directory"},
            "catalog": {"catalog_sha256": "0" * 64},
            "profile": {"require_profiles": False},
            "attempt": {"attempt_id": old.binding.attempt_id},
            "extent": {"source_bytes": old.binding.source_bytes},
            "version": {"source_version": old.binding.source_version},
            "epoch": {},
        }
        new.binding = replace(new.binding, **changes[fault])
    before = (path / "snapshot.sqlite3").read_bytes()
    with pytest.raises((StaleValidationCheckpoint, ValueError)):
        JournalValidationSession.continue_retained(
            path,
            new,
            predecessor=previous,
            attempt_id="2" * 32,
            worker_epoch=1 if fault == "epoch" else 2,
            catalog=catalog,
            construction=journal_constructions.retain(),
        )
    assert (path / "snapshot.sqlite3").read_bytes() == before
    assert not new.calls


def test_continuation_fences_authority_again_inside_atomic_transition(
    tmp_path, journal, catalog, who, *, journal_constructions
):
    path = directory(tmp_path)
    old = source(journal, catalog, 1)
    session, construction = accepted(path, old, catalog, journal_constructions)
    checks = iter((True, False))
    previous = predecessor(session, construction, old, current=lambda: next(checks))
    session.close()
    assert construction.close_step()
    before = (path / "snapshot.sqlite3").read_bytes()
    with pytest.raises(IncompleteSourceError, match="no longer authorized"):
        JournalValidationSession.continue_retained(
            path,
            source(extend(journal, who, catalog), catalog, 2),
            predecessor=previous,
            attempt_id="2" * 32,
            worker_epoch=2,
            catalog=catalog,
            construction=journal_constructions.retain(),
        )
    assert (path / "snapshot.sqlite3").read_bytes() == before


def test_exact_committed_continuation_reopens_after_unreceived_application_publication(
    tmp_path, journal, catalog, who, *, journal_constructions
):
    path = directory(tmp_path)
    old = source(journal, catalog, 1)
    session, construction = accepted(path, old, catalog, journal_constructions)
    previous = predecessor(session, construction, old)
    session.close()
    assert construction.close_step()
    new = source(extend(journal, who, catalog), catalog, 2)
    current = JournalValidationSession.continue_retained(
        path,
        new,
        predecessor=previous,
        attempt_id="2" * 32,
        worker_epoch=2,
        catalog=catalog,
        construction=journal_constructions.retain(),
    )
    before = current.progress()
    current.close()
    with JournalValidationSession.continue_retained(
        path,
        new,
        predecessor=previous,
        attempt_id="2" * 32,
        worker_epoch=3,
        catalog=catalog,
        construction=journal_constructions.retain(),
    ) as resumed:
        assert resumed.progress().accepted_octets == before.accepted_octets
        assert resumed.progress().version == before.version + 1
        finish(resumed)
        resumed.result().close()
    assert all(offset >= len(journal) for offset, _ in new.calls)


def test_certified_prefix_cyclic_extension_seeds_direct_arcs_and_keeps_native_failure(
    tmp_path, journal, catalog, who, monkeypatch, *, journal_constructions
):
    from riverhog_provenance._semantic_edge import SemanticEdge
    from test_journal_graph_certificates import Certificates, related

    raw, relation = related(journal, catalog, who)
    path = directory(tmp_path)
    old = source(raw, catalog, 1)
    certificates = Certificates(old)
    construction = journal_constructions.retain()
    session = JournalValidationSession.open_retained(
        path,
        old,
        attempt_id="1" * 32,
        worker_epoch=1,
        create=True,
        catalog=catalog,
        certificates=certificates,
        construction=construction,
    )
    finish(session)
    assert session._store.db.execute("SELECT count(*) FROM dag_edges").fetchone()[0] == 0
    previous = replace(predecessor(session, construction, old), certificates=certificates.binding)
    session.close()
    assert construction.close_step()
    frames = list(iter_journal_frames((raw,)))
    document = frames[-1].document
    document.update(id=new_id(), sequence=str(len(frames)), previous_entry=frames[-1].reference)
    document["body"] = {
        "assertions": {
            "relations": [
                assertion(
                    "specialization",
                    who,
                    specific=relation["general"],
                    general=relation["specific"],
                )
            ]
        }
    }
    bad = raw + encode_entry(document, catalog=catalog)
    with pytest.raises(ProvenanceValidationError) as expected:
        validate_journal(bad, catalog=catalog)
    new = source(bad, catalog, 2)
    seeds = []
    original = SemanticEdge._seed_certified

    def observe_seed(self, graph, row_budget):
        result = original(self, graph, row_budget)
        seeds.append(result[0].adjacency_visits)
        return result

    monkeypatch.setattr(SemanticEdge, "_seed_certified", observe_seed)
    with JournalValidationSession.continue_retained(
        path,
        new,
        predecessor=previous,
        attempt_id="2" * 32,
        worker_epoch=2,
        catalog=catalog,
        certificates=Certificates(new, disabled=True),
        construction=journal_constructions.retain(),
    ) as continued:
        with pytest.raises(type(expected.value)) as actual:
            finish(continued)
        assert str(actual.value) == str(expected.value)
        assert continued.progress().accepted_octets == len(raw)
    assert sum(seeds) == 1
    assert all(offset >= len(raw) for offset, _ in new.calls)


@pytest.mark.growth_witness(
    "riverhog-native-completed-prefix-continuation/v1",
    gates=("unit", "unit-unit", "check-in", "linux-qualification"),
    operation="riverhog_provenance.journal_session.JournalValidationSession.continue_retained",
)
def test_completed_transition_has_fixed_controls_and_no_payload_or_graph_scan(
    tmp_path, journal, catalog, who, record_property, *, journal_constructions
):
    from test_child_admission_growth import octets
    from test_journal_session_lifecycle_growth import LifecycleRecorder, lifecycle_dimensions
    from test_semantic_owner import snapshot

    samples = []
    record_property("growth_samples", samples)
    operation = JournalValidationSession.continue_retained.__func__
    for initial in (2, 4):
        raw = journal
        for _ in range(initial):
            raw = extend(raw, who, catalog)
        path = tmp_path / str(initial)
        path.mkdir(mode=0o700)
        old = source(raw, catalog, 1)
        session, construction = accepted(path, old, catalog, journal_constructions)
        previous = predecessor(session, construction, old)
        before = snapshot(session._store.db)
        session.close()
        assert construction.close_step()
        new = source(extend(raw, who, catalog), catalog, 2)
        metadata = 32768 + 2 * octets((old.binding.to_json(), new.binding.to_json()))
        dimensions = lifecycle_dimensions(
            operation,
            metadata=metadata,
            rows=sum(len(rows) for rows in before.values()),
            checkpoint_rows=sum(
                len(before[name]) for name in ("journal_validation", "journal_prefix", "frames")
            ),
        )
        dimensions.update(source_checks=2, replacement_calls=0, load_calls=2, fence_calls=1)
        recorder = LifecycleRecorder()
        following = journal_constructions.retain()
        recorder.retain_construction(following)
        with recorder.kernel():
            current, sample = recorder.measured(
                operation,
                catalog,
                dimensions,
                partial(
                    JournalValidationSession.continue_retained,
                    path,
                    recorder.source(new),
                    predecessor=previous,
                    attempt_id="2" * 32,
                    worker_epoch=2,
                    catalog=catalog,
                    construction=following,
                ),
            )
            samples.append(sample)
            after = snapshot(current._store.db)
            controls = {"journal_validation", "journal_prefix", "journal_validation_input"}
            assert {key: value for key, value in before.items() if key not in controls} == {
                key: value for key, value in after.items() if key not in controls
            }
            assert not new.calls
            current.close()
            assert following.close_step()
