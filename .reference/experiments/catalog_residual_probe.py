"""Finite catalog-owner unit witness, not complete archive publication.

Use the maintained synthetic catalog header from test_canonical_discovery_index,
actual staged/sealed import fixtures, and the real catalog-projection owner.
No source or history callback semantics are replaced; wrappers count work only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path
from time import perf_counter

import pytest
from riverhog_core.catalog_db import session_scope
from riverhog_core.catalog_models import CollectionUploadProvenanceJournalRecord as Journal
from riverhog_core.catalog_models import CollectionUploadRecord as Upload
from riverhog_core.catalog_provenance_index_models import CollectionProvenanceIndexStateRecord
from riverhog_core.services import collection_uploads as service_owner
from riverhog_core.services import upload_journal_result as result_owner
from sqlalchemy import select

from tests.support.runtime_config import write_test_runtime_config
from tests.unit.test_canonical_discovery_index import _collection
from tests.unit.test_imported_history_finalization import _source_material, _staged_imports


def one(directory, *, material, fanout):
    directory.mkdir(parents=True)
    config = directory / "config"
    config.mkdir()
    started = perf_counter()
    observed = {
        "fanout": fanout,
        "members": 2,
        "shared_source": {
            "journal_id": material.primary.journal.journal_id,
            "full_bytes": len(material.raw),
            "selected_prefix_bytes": len(material.prefix),
            "sha256": hashlib.sha256(material.raw).hexdigest(),
            "full_anchor": material.full_anchor.to_mapping(),
        },
        "reads": [],
        "native_admissions": [],
        "native_current_results": [],
        "native_source_current_results": [],
        "owner_results": [],
    }
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(
            "RIVERHOG_CONFIG",
            str(
                write_test_runtime_config(
                    config, logging_enabled=False, progress_reporting_enabled=False
                )
            ),
        )
        patch.setenv("RIVERHOG_PROVENANCE_STATE_HOME", str(directory / "user-state"))
        with _staged_imports(
            directory / "service", patch, material, fanout=fanout, members=2
        ) as case:
            with session_scope(case.factory) as session:
                upload = session.get(Upload, case.collection_id)
                assert upload is not None
                header = _collection()
                header.id = case.collection_id
                header.archive_generation = upload.archive_generation
                header.delivery_context_id = upload.delivery_context_id
                header.is_published = False
                session.add(header)
                upload.catalog_phase = "index"
                upload.catalog_cursor_json = "{}"
                observed["source_endpoints_before"] = [
                    service_owner._sealed_journal_history_anchor(row).to_mapping()
                    for row in session.scalars(
                        select(Journal)
                        .where(Journal.collection_id == case.collection_id)
                        .order_by(Journal.journal_id)
                    )
                ]

            closures, summaries, actors = [], [], []
            original_read = service_owner._iter_upload_journal_chunks
            original_closure = service_owner._staged_history_closure
            original_open = result_owner.open_upload_journal_result
            original_prepare = result_owner.prepare_upload_journal_result
            original_current = result_owner.SealedJournalResultAdmission.verify_current
            original_source_current = result_owner._SealedSource.verify_current

            def read(session, record, **options):
                row = {
                    "journal_id": record.journal_id,
                    "through_bytes": options.get("through_bytes"),
                    "octets": 0,
                    "exhausted": False,
                    "received": False,
                }
                observed["reads"].append(row)
                source = original_read(session, record, **options)
                try:
                    for chunk in source:
                        row["octets"] += len(chunk)
                        yield chunk
                    row["exhausted"] = True
                finally:
                    source.close()
                    row["received"] = True

            def closure(*args, **options):
                result = original_closure(*args, **options)
                closures.append(result)
                return result

            def opened(*args, **options):
                result = original_open(*args, **options)
                summaries.append(result)
                return result

            def prepare(*args, **options):
                result = original_prepare(*args, **options)
                observed["native_admissions"].append(dict(result.anchor))
                return result

            def verify_current(self, session):
                result = original_current(self, session)
                observed["native_current_results"].append(result)
                return result

            def source_current(self):
                result = original_source_current(self)
                observed["native_source_current_results"].append(result)
                return result

            patch.setattr(service_owner, "_iter_upload_journal_chunks", read)
            patch.setattr(service_owner, "_staged_history_closure", closure)
            patch.setattr(result_owner, "open_upload_journal_result", opened)
            patch.setattr(result_owner, "prepare_upload_journal_result", prepare)
            patch.setattr(
                result_owner.SealedJournalResultAdmission, "verify_current", verify_current
            )
            patch.setattr(result_owner._SealedSource, "verify_current", source_current)

            # Begin, two actual member turns, complete index. Stop before archive
            # publication: the maintained synthetic header owns no such claim.
            for _ in range(4):
                actor = case.service._catalog_finalization_owner(
                    case.claim, kind="catalog-projection"
                )
                actors.append(actor)
                observed["owner_results"].append(actor.advance())

            with session_scope(case.factory) as session:
                upload = session.get(Upload, case.collection_id)
                assert upload is not None and upload.catalog_phase == "terminal"
                state = session.get(CollectionProvenanceIndexStateRecord, case.collection_id)
                assert state is not None and state.phase == "ready"
                observed["source_endpoints_after"] = [
                    service_owner._sealed_journal_history_anchor(row).to_mapping()
                    for row in session.scalars(
                        select(Journal)
                        .where(Journal.collection_id == case.collection_id)
                        .order_by(Journal.journal_id)
                    )
                ]
                observed["catalog_phase"] = upload.catalog_phase
                observed["index_phase"] = state.phase
                observed["collection_published"] = session.get(type(header), header.id).is_published

            observed["cleanup"] = {
                "readers_received": all(row["received"] for row in observed["reads"]),
                "original_actors_received": all(
                    not actor.has_pending and not actor.result_resources.pending for actor in actors
                ),
                "native_summaries_received": all(summary.storage_received for summary in summaries),
                "closures_received": all(
                    item._connection_closed and item._directory_removed for item in closures
                ),
            }
            observed["native_summary_count"] = len(summaries)
            observed["closure_count"] = len(closures)
            (directory / "owner-observations.json").write_text(
                json.dumps(observed, indent=2) + "\n"
            )
            assert observed["source_endpoints_before"] == observed["source_endpoints_after"]
            assert observed["native_source_current_results"]
            assert all(observed["native_source_current_results"])
            assert all(observed["native_current_results"])
            assert all(observed["owner_results"])
            assert all(observed["cleanup"].values())
            assert observed["collection_published"] is False
            shared_reads = [
                row
                for row in observed["reads"]
                if row["journal_id"] == material.primary.journal.journal_id
            ]
            observed["shared_read_calls"] = len(shared_reads)
            observed["shared_read_octets"] = sum(row["octets"] for row in shared_reads)
            observed["shared_prefix_read_calls"] = sum(
                row["through_bytes"] == len(material.prefix) for row in shared_reads
            )
            observed["shared_full_read_calls"] = sum(
                row["through_bytes"] in (None, len(material.raw)) for row in shared_reads
            )
    observed["elapsed_seconds_including_fixture"] = perf_counter() - started
    return observed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", required=True, type=Path)
    args = parser.parse_args()
    args.directory.mkdir(parents=True)
    preparation_config = args.directory / "preparation-config"
    preparation_config.mkdir()
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("RIVERHOG_CONFIG", str(write_test_runtime_config(preparation_config)))
        patch.setenv("RIVERHOG_PROVENANCE_STATE_HOME", str(args.directory / "preparation-state"))
        material = _source_material(text_octets=0)
    record = {
        "scope": (
            "catalog-owner unit witness with maintained synthetic catalog header; "
            "not full publication"
        ),
        "source_head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "samples": [],
    }
    for fanout in (1, 2):
        sample = one(args.directory / str(fanout), material=material, fanout=fanout)
        record["samples"].append(sample)
        (args.directory / "catalog-residual.json").write_text(json.dumps(record, indent=2) + "\n")
        print(
            json.dumps(
                {
                    key: sample[key]
                    for key in (
                        "fanout",
                        "shared_read_calls",
                        "shared_read_octets",
                        "shared_prefix_read_calls",
                        "shared_full_read_calls",
                        "elapsed_seconds_including_fixture",
                    )
                }
            ),
            flush=True,
        )
    first, second = record["samples"]
    assert second["shared_read_calls"] == 2 * first["shared_read_calls"]
    assert second["shared_read_octets"] == 2 * first["shared_read_octets"]


if __name__ == "__main__":
    main()
