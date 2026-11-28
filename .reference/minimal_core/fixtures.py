"""Prepare frozen canonical research inputs outside the timed direct-core boundary.

Only payload generation is deterministic. Canonical provenance constructors assign
fresh UUIDs and recording times; each generated corpus is frozen and reused across
matched runs. Temporary KDF1 qualification archives are construction scaffolding,
never candidate output or a production-security performance observation.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import traceback
from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Literal

AUDITED_SOURCE = "60612eded1e0e4e5188c28a84697435eb969fad0"
HistoryExtent = Literal["bound-and-required-history", "complete-retained-history"]


def _canonical(value: object) -> bytes:
    from riverhog_canonical_json import canonical_json_bytes

    return canonical_json_bytes(value)


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _write_once(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("xb") as stream:
            stream.write(raw)
    except FileExistsError:
        if path.read_bytes() != raw:
            raise ValueError(f"fixture path collision: {path}") from None


def _reference_count(value: object, *, key: str = "") -> int:
    """Count explicit semantic reference occurrences, not their encoding fields.

    A scoped object reference is one relationship even though its external anchor
    contains several IDs/hashes. Bare *_id fields name reference targets except
    assertion_id, which identifies the record itself. This is an explicit research
    workload definition; it is not an adopted canonical budget binding.
    """
    if isinstance(value, dict):
        if value.get("scope") in ("local", "external") and "object_id" in value:
            return 1
        return sum(_reference_count(child, key=str(name)) for name, child in value.items())
    if isinstance(value, list):
        return sum(_reference_count(child, key=key) for child in value)
    return int(isinstance(value, str) and key.endswith("_id") and key != "assertion_id")


def _logical_counts(
    journals: Mapping[str, bytes], structures: Mapping[str, bytes], member_count: int
) -> tuple[dict[str, int], dict[str, int]]:
    """Count original required records and relations before candidate execution."""
    from riverhog_provenance import parse_journal

    assertion_records = 0
    assertion_references = 0
    journal_attributions = 0
    journal_chain_links = 0
    frame_count = 0
    for raw in journals.values():
        for frame in parse_journal(raw):
            document = frame.document
            frame_count += 1
            journal_attributions += 1
            journal_chain_links += int("previous_entry" in document)
            for values in document["body"].get("assertions", {}).values():
                for assertion in values:
                    assertion_records += 1
                    assertion_references += _reference_count(assertion)

    documents = {path: json.loads(raw) for path, raw in structures.items()}
    record_sets: dict[str, list[dict[str, Any]]] = {}
    histories: list[dict[str, Any]] = []
    proofs = 0
    page_count = 0
    for document in documents.values():
        format_name = document["format"]
        if format_name == "riverhog-archive-record-page/v1":
            page_count += 1
            record_sets.setdefault(document["authority"]["records_sha256"], []).extend(
                item["value"] for item in document["records"]
            )
        elif format_name == "riverhog-member-history/v1":
            histories.append(document)
        elif format_name == "riverhog-source-member-history-proof/v1":
            proofs += 1
        else:
            raise ValueError(f"unaccounted canonical history structure: {format_name}")

    history_primary = len(histories)
    added_history_roots = 0
    history_imports = 0
    for history in histories:
        primary = _canonical(history["primary"]["journal"])
        roots = record_sets.get(history["roots"]["records_sha256"], [])
        # The canonical roots set repeats the primary anchor. It does not create
        # another logical relationship or earn another term in the target.
        added_history_roots += sum(_canonical(root["journal"]) != primary for root in roots)
        history_imports += len(record_sets.get(history["imports"]["records_sha256"], []))

    vertices = {
        "assertion_records": assertion_records,
        "history_descriptors": len(histories),
        "source_binding_proofs": proofs,
    }
    edges = {
        "assertion_reference_occurrences": assertion_references,
        "journal_recording_attributions": journal_attributions,
        "journal_previous_entry_links": journal_chain_links,
        "collection_membership": member_count,
        "selected_member_history_bindings": member_count,
        "history_primary_journals": history_primary,
        "additional_history_roots": added_history_roots,
        "history_imports": history_imports,
        "source_proof_authority_and_binding": 2 * proofs,
    }
    counts = {"V": sum(vertices.values()), "E": sum(edges.values())}
    details = {
        **{f"V_{name}": value for name, value in vertices.items()},
        **{f"E_{name}": value for name, value in edges.items()},
        "journal_frames": frame_count,
        "distinct_journals": len(journals),
        "history_record_pages": page_count,
        "distinct_history_structures": len(structures),
    }
    return counts, details


def prepare_fixture(
    directory: Path | str,
    members_count: int,
    payload_bytes: int,
    shared: bool = True,
    imported: bool = True,
    journal_segment_bytes: int = 65_536,
    inherited_extent: HistoryExtent = "complete-retained-history",
) -> dict[str, Any]:
    """Write source_spec.json, ordered inventory.jsonl, and exact input objects.

    Inventory rows carry ``name, source, kind, bytes, sha256`` plus the relevant
    artifact_id/journal_id/structure_path. The first object is collection.json.
    Names describe archive contents; source paths are relative to ``directory``.
    Production code can consume this inventory one row at a time. This fixture
    constructor intentionally holds small qualification data in memory and is
    outside the measured direct-core entry point.

    Imported history defaults to the predecessor's complete retained extent,
    including its retained-only supplemental journal. Its unselected later tail
    remains outside the exact anchored prefixes. The separately selectable bound
    extent exercises the narrower explicit contract without changing the default.

    On a setup failure, retain setup-evidence.json and any constructed raw input;
    temporary cheap-encrypted fixture archives are still removed.
    """
    if type(members_count) is not int or members_count < 1:
        raise ValueError("members_count must be a positive integer")
    if type(payload_bytes) is not int or payload_bytes < 0:
        raise ValueError("payload_bytes must be a nonnegative integer")
    if type(journal_segment_bytes) is not int or journal_segment_bytes < 1:
        raise ValueError("journal_segment_bytes must be a positive integer")
    if type(shared) is not bool or type(imported) is not bool:
        raise ValueError("shared and imported must be booleans")
    if inherited_extent not in ("bound-and-required-history", "complete-retained-history"):
        raise ValueError("inherited_extent must select a current canonical history extent")
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        raise ValueError("fixture destination must be empty")
    wall_start = time.perf_counter()
    cpu_start = time.process_time()
    evidence: dict[str, Any] = {
        "format": "riverhog-minimal-core-fixture-setup/v1",
        "audited_riverhog_source": AUDITED_SOURCE,
        "fixture_utility_sha256": _sha256(Path(__file__).read_bytes()),
        "status": "started",
        "measurement_role": "input construction outside the timed direct-core operation",
        "temporary_fixture_crypto": "current qualification fixture age-scrypt KDF1",
        "parameters": {
            "members_count": members_count,
            "payload_bytes_per_member": payload_bytes,
            "shared": shared,
            "imported": imported,
            "inherited_extent": inherited_extent,
            "journal_segment_bytes": journal_segment_bytes,
        },
    }
    try:
        # The qualification factory is source-only test support. A script launched
        # by path does not otherwise place the repository root on sys.path.
        repository = str(Path(__file__).resolve().parents[2])
        if repository not in sys.path:
            sys.path.insert(0, repository)
        from tests.support.qualification.recovery_archive import write_archive

        members = {
            f"{index + 1:064x}": hashlib.shake_256(
                f"riverhog-minimal-core-payload-v1:{index}".encode("ascii")
            ).digest(payload_bytes)
            for index in range(members_count)
        }
        hints = {
            identity: ("research-fixture", f"member-{index + 1:04d}.bin")
            for index, identity in enumerate(members)
        }
        description = "Minimal archive core research: exact payloads and canonical source history."
        tags = sorted(
            ["minimal-core"]
            + (["shared-history"] if shared else [])
            + (["imported-history"] if imported else [])
        )
        construction_start = time.perf_counter()
        with TemporaryDirectory(prefix="fixture-encrypted-scaffolding-", dir=directory) as scratch:
            scratch_path = Path(scratch)
            inherited = None
            if imported:
                first_id = next(iter(members))
                inherited = write_archive(
                    scratch_path / "parent",
                    members={first_id: members[first_id]},
                    hints={first_id: hints[first_id]},
                    description="Selected imported predecessor fixture",
                    tags=("predecessor",),
                    late_shared_history=True,
                    late_shared_scope="retained",
                    unselected_journal_tail=True,
                    journal_segment_bytes=journal_segment_bytes,
                )
            fixture = write_archive(
                scratch_path / "current",
                members=members,
                hints=hints,
                description=description,
                tags=tags,
                late_shared_history=shared,
                late_shared_scope="bound",
                inherited_history=inherited,
                inherited_extent=inherited_extent,
                journal_segment_bytes=journal_segment_bytes,
            )
            evidence["canonical_fixture_construction_seconds"] = (
                time.perf_counter() - construction_start
            )

            extraction_start = time.perf_counter()
            root = json.loads(fixture.provenance_root)
            collection = {
                "format": "riverhog-minimal-core-collection/v1",
                "artifact_set_sha256": root["artifact_set_sha256"],
                "binding_tree_sha256": root["binding_tree_sha256"],
                "delivery_context_id": root["delivery_context_id"],
                "member_count": members_count,
                "description": description,
                "tags": tags,
                "description_revision": 1,
                "tags_revision": 1,
            }
            inventory: list[dict[str, Any]] = []
            seen_names: set[str] = set()

            def add(name: str, kind: str, raw: bytes, **identity: str) -> None:
                if name in seen_names:
                    raise ValueError(f"duplicate logical fixture object: {name}")
                seen_names.add(name)
                digest = _sha256(raw)
                source = f"objects/{digest[:2]}/{digest}.bin"
                _write_once(directory / source, raw)
                inventory.append(
                    {
                        "name": name,
                        "source": source,
                        "kind": kind,
                        "bytes": len(raw),
                        "sha256": digest,
                        **identity,
                    }
                )

            add("collection.json", "collection", _canonical(collection))
            for artifact_id, raw in sorted(fixture.members.items()):
                add(f"payload/{artifact_id}", "payload", raw, artifact_id=artifact_id)
            for binding in sorted(fixture.history_bindings, key=lambda item: item.artifact_id):
                add(
                    f"bindings/{binding.artifact_id}.json",
                    "binding",
                    _canonical(binding.to_mapping()),
                    artifact_id=binding.artifact_id,
                )
            for journal_id, raw in sorted(fixture.journals.items()):
                add(
                    f"journals/{journal_id.removeprefix('urn:uuid:')}.jsonseq",
                    "journal",
                    raw,
                    journal_id=journal_id,
                )
            for structure_path, raw in sorted(fixture.history_objects.items()):
                add(structure_path, "structure", raw, structure_path=structure_path)

            # These roots describe the temporary old encrypted archive layout.
            # They are diagnostic references, never new candidate authority.
            references = {}
            for name, raw in (
                ("archive-root.json", fixture.archive_root),
                ("provenance-root.json", fixture.provenance_root),
            ):
                source = f"fixture-reference/{name}"
                _write_once(directory / source, raw)
                references[name] = {"source": source, "bytes": len(raw), "sha256": _sha256(raw)}
            evidence["old_layout_diagnostic_roots"] = references
            if inherited is not None:
                imported_ids = set(fixture.journals).intersection(inherited.journals)
                evidence["inherited_selection"] = {
                    "extent": inherited_extent,
                    "source_journals": len(inherited.journals),
                    "selected_journals": len(imported_ids),
                    "unselected_source_journals": len(set(inherited.journals) - imported_ids),
                    "source_selected_journal_bytes": sum(
                        len(inherited.journals[key]) for key in imported_ids
                    ),
                    "selected_prefix_bytes": sum(
                        len(fixture.journals[key]) for key in imported_ids
                    ),
                    "meaning": (
                        "Complete retained history includes the retained-only supplemental "
                        "journal; the later unselected tail remains outside its exact "
                        "anchored prefix."
                        if inherited_extent == "complete-retained-history"
                        else "Bound history excludes the retained-only supplemental journal; "
                        "the later unselected tail remains outside its exact anchored prefix."
                    ),
                }

            logical, details = _logical_counts(
                fixture.journals, fixture.history_objects, members_count
            )
            payload_total = sum(item["bytes"] for item in inventory if item["kind"] == "payload")
            metadata_total = sum(item["bytes"] for item in inventory if item["kind"] != "payload")
            inventory_raw = b"".join(_canonical(item) + b"\n" for item in inventory)
            _write_once(directory / "inventory.jsonl", inventory_raw)
            spec: dict[str, Any] = {
                "format": "riverhog-minimal-core-source/v1",
                "inventory": "inventory.jsonl",
                "inventory_sha256": _sha256(inventory_raw),
                "collection_object": "collection.json",
                "object_count": len(inventory),
                "workload": {
                    "C": 0,
                    "K": 1,
                    "N": members_count,
                    "V": logical["V"],
                    "E": logical["E"],
                    "P": payload_total,
                    "M": metadata_total,
                },
                "workload_definition": {
                    "status": (
                        "Fixed research input definition, not an independently adopted "
                        "canonical budget binding."
                    ),
                    "N": (
                        "Current logical preserved members; imported predecessor payload "
                        "is not another preserved member."
                    ),
                    "V": (
                        "Distinct original assertion records plus current/inherited history "
                        "descriptors and binding-proof records; shared journals/structures once. "
                        "Frame containers and structural pages are not extra vertices."
                    ),
                    "E": (
                        "Explicit assertion reference occurrences, journal attribution/previous "
                        "links, membership, selected history binding, history primary/additional "
                        "roots, imports and two source-proof authority/binding relations. "
                        "Duplicate primary-root encoding is excluded."
                    ),
                    "P": "Logical bytes of current member payloads, once per member.",
                    "M": (
                        "Bytes of the fixed original canonical journal/history/binding corpus "
                        "plus collection.json, each distinct logical object once. Excludes "
                        "inventory/spec, diagnostic old-layout roots, temporary ciphertext "
                        "and candidate-created framing/state."
                    ),
                    "C_K": (
                        "Warm direct-core request and one required protected root. Fresh-process "
                        "comparisons use C=1; process count and repeated KDF calls do not "
                        "increase C or K."
                    ),
                },
                "logical_count_details": details,
                "fixture": {
                    **evidence["parameters"],
                    "audited_riverhog_source": AUDITED_SOURCE,
                    "canonical_factory": (
                        "tests.support.qualification.recovery_archive.write_archive"
                    ),
                    "payload_generation": (
                        "SHAKE256 of riverhog-minimal-core-payload-v1:<zero-based member index>"
                    ),
                    "provenance_identity_generation": (
                        "Fresh current canonical UUIDs/timestamps, frozen once and reused; "
                        "not a claim of native-source observation or production input preparation."
                    ),
                    "direct_core_starts_at": (
                        "Existing original payload input files and already prepared complete "
                        "canonical source provenance."
                    ),
                    "source_construction_account": "setup-evidence.json",
                },
            }
            evidence["input_extraction_seconds"] = time.perf_counter() - extraction_start
        evidence["temporary_fixture_archives_removed"] = True
        evidence["status"] = "completed"
        evidence["wall_seconds"] = time.perf_counter() - wall_start
        evidence["process_cpu_seconds"] = time.process_time() - cpu_start
        evidence["inventory_objects"] = len(inventory)
        evidence["logical_payload_bytes"] = payload_total
        evidence["logical_metadata_bytes"] = metadata_total
        _write_once(directory / "source_spec.json", _canonical(spec) + b"\n")
        _write_once(directory / "setup-evidence.json", _canonical(evidence) + b"\n")
        return spec
    except BaseException as exc:
        evidence["status"] = "failed"
        evidence["wall_seconds"] = time.perf_counter() - wall_start
        evidence["process_cpu_seconds"] = time.process_time() - cpu_start
        evidence["error_type"] = type(exc).__name__
        evidence["error"] = str(exc)
        evidence["traceback"] = traceback.format_exc()
        evidence["temporary_fixture_archives_removed"] = not any(
            path.is_dir() for path in directory.glob("fixture-encrypted-scaffolding-*")
        )
        (directory / "setup-evidence.json").write_bytes(_canonical(evidence) + b"\n")
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--members", type=int, default=1)
    parser.add_argument("--payload-bytes", type=int, default=65_536)
    parser.add_argument("--no-shared", action="store_true")
    parser.add_argument("--no-imported", action="store_true")
    parser.add_argument("--journal-segment-bytes", type=int, default=65_536)
    parser.add_argument(
        "--inherited-extent",
        choices=("bound-and-required-history", "complete-retained-history"),
        default="complete-retained-history",
    )
    args = parser.parse_args()
    result = prepare_fixture(
        args.directory,
        args.members,
        args.payload_bytes,
        shared=not args.no_shared,
        imported=not args.no_imported,
        journal_segment_bytes=args.journal_segment_bytes,
        inherited_extent=args.inherited_extent,
    )
    print(
        json.dumps(
            {
                "source_spec": str(args.directory / "source_spec.json"),
                "workload": result["workload"],
                "objects": result["object_count"],
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
