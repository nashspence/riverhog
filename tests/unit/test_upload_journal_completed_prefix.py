"""Completed finite prefixes retain accepted work under fresh source authority."""

from __future__ import annotations

import hashlib
import json

import pytest
from riverhog_core.catalog_journal_validation_models import JournalValidationJobRecord as Job
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalRecord as Journal
from riverhog_core.services import collection_uploads as capture
from riverhog_core.services import upload_journal_epochs as epochs
from riverhog_core.services import upload_journal_rank as rank
from riverhog_core.services import upload_journal_topology as topology
from riverhog_core.services.journal_storage_resources import JournalStorageResources
from riverhog_core.services.upload_journal_source import UploadJournalValidationSource
from riverhog_protocol import CollectionUploadProvenanceJournalCreateDocument
from riverhog_provenance import (
    BoundedSourceObserver,
    BytesSource,
    append_assertions,
    assertion,
    create_journal,
    reference,
)
from sqlalchemy import select

from tests.unit.test_collection_upload_preparation import _case


def _prefixes(depth, count):
    observed = BoundedSourceObserver().observe(BytesSource(b"prefix extension counterexample"))
    graph = observed.graph_fragment()
    subject = reference(graph["artifacts"][0]["id"], "artifact")

    def statement(index):
        return assertion(
            "extension",
            observed.observer_agent_id,
            subject=subject,
            property="urn:test:prefix-extension-cost",
            value={"type": "text", "value": str(index)},
        )

    graph["extensions"] = [statement(0)]
    raw = create_journal(graph, recorded_by_agent_id=observed.observer_agent_id)
    for index in range(1, depth):
        raw = append_assertions(
            raw,
            {"extensions": [statement(index)]},
            recorded_by_agent_id=observed.observer_agent_id,
        )
    values = [raw]
    for index in range(depth, depth + count - 1):
        raw = append_assertions(
            raw,
            {"extensions": [statement(index)]},
            recorded_by_agent_id=observed.observer_agent_id,
        )
        values.append(raw)
    first = json.loads(raw.split(b"\x1e", 1)[1].split(b"\n", 1)[0])
    return first["journal_id"], values


@pytest.mark.parametrize(("depth", "count"), [(2, 2), (4, 2), (2, 3)])
def test_completed_prefixes_process_only_new_source_frames(
    tmp_path, monkeypatch, record_property, depth, count
):
    journal_id, prefixes = _prefixes(depth, count)
    phases = []
    samples = []
    current = {}
    old_bytes = 0
    constructions = []
    originals = {
        "capture": capture._read_upload_journal_capture,
        "epoch": epochs._compute_scan,
        "topology": topology._compute,
        "frame": epochs._read_frame,
        "window": UploadJournalValidationSource.read_window,
        "exact": UploadJournalValidationSource.read_exact,
        "rank": rank._compute,
        "construction": JournalStorageResources.journal,
    }

    def captured(*args, **kwargs):
        work = originals["capture"](*args, **kwargs)
        if work is not None:
            current["capture_octets"] += len(work.content)
        return work

    def phase(name):
        def call(*args, **kwargs):
            phases.append(name)
            try:
                return originals[name](*args, **kwargs)
            finally:
                phases.pop()

        return call

    def frame(*args, **kwargs):
        raw = originals["frame"](*args, **kwargs)
        if raw is not None:
            current[phases[-1] + "_json_octets"] += len(raw)
            current[phases[-1] + "_frames"] += 1
        return raw

    def window(self, offset, maximum_octets):
        raw = originals["window"](self, offset, maximum_octets)
        current["native_window_octets"] += len(raw)
        return raw

    def exact(self, offset, octets):
        raw = originals["exact"](self, offset, octets)
        current["native_exact_octets"] += len(raw)
        current["native_frames"] += 1
        if offset < old_bytes:
            current["native_old_prefix_octets"] += len(raw)
            current["native_old_prefix_frames"] += 1
        return raw

    def ranked(*args, **kwargs):
        result = originals["rank"](*args, **kwargs)
        if result is not None:
            current["rank_preparation_calls"] += 1
            current["rank_work_items"] += result.work_items
        return result

    def construction(self):
        original = originals["construction"](self)
        constructions.append(original)
        return original

    monkeypatch.setattr(capture, "_read_upload_journal_capture", captured)
    monkeypatch.setattr(epochs, "_compute_scan", phase("epoch"))
    monkeypatch.setattr(topology, "_compute", phase("topology"))
    monkeypatch.setattr(epochs, "_read_frame", frame)
    monkeypatch.setattr(UploadJournalValidationSource, "read_window", window)
    monkeypatch.setattr(UploadJournalValidationSource, "read_exact", exact)
    monkeypatch.setattr(rank, "_compute", ranked)
    monkeypatch.setattr(JournalStorageResources, "journal", construction)
    with _case(tmp_path, "segment") as case:
        for index, raw in enumerate(prefixes):
            current = dict.fromkeys(
                (
                    "capture_octets",
                    "epoch_json_octets",
                    "epoch_frames",
                    "topology_json_octets",
                    "topology_frames",
                    "native_window_octets",
                    "native_exact_octets",
                    "native_frames",
                    "native_old_prefix_octets",
                    "native_old_prefix_frames",
                    "scheduler_zero_turns",
                    "rank_preparation_calls",
                    "rank_work_items",
                ),
                0,
            )
            status = case.service.create_provenance_journal(
                case.collection_id,
                journal_id,
                CollectionUploadProvenanceJournalCreateDocument(
                    bytes=str(len(raw)),
                    sha256=hashlib.sha256(raw).hexdigest(),
                    selection_role="history-dependency",
                ),
            )
            offset = int(status["accepted_bytes"])
            assert offset == old_bytes
            case.service.append_provenance_journal(
                case.collection_id, journal_id, offset=offset, content=raw[offset:]
            )
            case.service.seal_provenance_journal(case.collection_id, journal_id)
            for _ in range(2000):
                status = case.service.get_provenance_journal(case.collection_id, journal_id)
                if status["state"] in {"sealed", "failed"}:
                    break
                progressed = case.service.process_due_provenance_journal_validations()
                # Bounded old-attempt cleanup can change its own retirement rows
                # without changing the scheduler's validation progress stamp.
                current["scheduler_zero_turns"] += int(progressed == 0)
            record_property(
                "prefix_extension_turn_" + str(index), json.dumps(current, sort_keys=True)
            )
            assert status["state"] == "sealed", status
            with case.factory() as session:
                journal = session.get(Journal, (case.collection_id, journal_id))
                job = session.scalar(
                    select(Job).where(
                        Job.collection_id == case.collection_id, Job.journal_id == journal_id
                    )
                )
                assert journal is not None and job is not None
                current.update(
                    capture_directory=journal.capture_directory_id,
                    capture_attempt=journal.capture_attempt_id,
                    native_workspace=job.workspace_id,
                    native_directory=job.retained_storage_id or job.workspace_id,
                    source_octets=len(raw),
                    appended_octets=len(raw) - offset,
                    selected_frames=depth + index,
                )
            samples.append(current)
            old_bytes = len(raw)
            status = case.service._journal_storage.status
            assert not (status.connections or status.cursors or status.blobs or status.operations)
            assert all(original.received for original in constructions)
            current["original_native_constructions_received"] = len(constructions)
            current["original_native_storage_received"] = sum(
                original.storage is not None and original.storage.storage_received
                for original in constructions
            )
            current["pending_original_constructions"] = 0
            current["checked_out_catalog_connections"] = case.factory.kw["bind"].pool.checkedout()
            assert current["checked_out_catalog_connections"] == 0

    assert len({sample["capture_directory"] for sample in samples}) == 1
    assert len({sample["capture_attempt"] for sample in samples}) == count
    assert len({sample["native_workspace"] for sample in samples}) == count
    assert len({sample["native_directory"] for sample in samples}) == 1
    assert sum(sample["capture_octets"] for sample in samples) == len(prefixes[-1])
    assert all(sample["scheduler_zero_turns"] == 0 for sample in samples)
    for index, sample in enumerate(samples):
        assert sample["native_frames"] == sample["epoch_frames"] == (depth if index == 0 else 1)
        assert sample["native_old_prefix_frames"] == 0
    record_property("completed_prefix_receipts", json.dumps(samples, sort_keys=True))
