"""Original producer commitments and archive-only checks for publication fixtures."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, Literal

from riverhog_client import ApiClient
from riverhog_protocol.collection_upload_transport import (
    CollectionUploadProvenanceJournalStatusDocument,
)
from riverhog_protocol.paths import CollectionId
from riverhog_protocol.provenance_transport import (
    CollectionArtifactProvenanceBindingBatchDocument,
)
from riverhog_provenance import parse_journal
from riverhog_provenance_contracts import ProvenanceJournalId


class WitnessApiClient(ApiClient):
    """Observe original public calls, delegating every operation to the real client.

    The witness stores commitments rather than journal bytes. Its stream digest
    follows the same consumption as the real upload, inside the operation.
    An exception or uncertain response cannot manufacture a received witness.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.journals: dict[str, dict[str, Any]] = {}
        self.primaries: dict[str, dict[str, Any]] = {}
        self.nonterminal_statuses = 0
        self.progress_fields = 0

    def upload_collection_upload_session_provenance_journal(
        self,
        collection_id: CollectionId,
        journal_id: ProvenanceJournalId,
        *,
        content: Iterable[bytes],
        byte_count: int,
        sha256: str,
        selection_role: Literal["completion", "history-dependency"] | None = None,
    ) -> CollectionUploadProvenanceJournalStatusDocument:
        intended = {"bytes": byte_count, "sha256": sha256}
        key = str(journal_id)
        previous = self.journals.get(key)
        if previous is not None and previous["intended"] != intended:
            raise ValueError("producer journal intention changed")
        row: dict[str, Any] = previous or {"intended": intended, "anchor": None}
        self.journals[key] = row
        digest, received = hashlib.sha256(), 0

        def observed() -> Iterable[bytes]:
            nonlocal received
            for chunk in content:
                received += len(chunk)
                digest.update(chunk)
                yield chunk

        status = super().upload_collection_upload_session_provenance_journal(
            collection_id,
            journal_id,
            content=observed(),
            byte_count=byte_count,
            sha256=sha256,
            selection_role=selection_role,
        )
        if received != byte_count or digest.hexdigest() != sha256:
            raise ValueError("producer journal stream differs from its intention")
        anchor = status.anchor
        if (
            status.state != "sealed"
            or int(status.bytes) != byte_count
            or int(status.accepted_bytes) != byte_count
            or status.sha256 != sha256
            or anchor is None
            or str(anchor.journal_id) != key
            or int(anchor.prefix_bytes) != byte_count
            or anchor.prefix_sha256 != sha256
        ):
            raise ValueError("producer journal acknowledgement differs from its intention")
        row["anchor"] = anchor.model_dump(mode="json")
        return status

    def bind_collection_upload_session_artifact_provenance(
        self,
        collection_id: CollectionId,
        batch: CollectionArtifactProvenanceBindingBatchDocument | Mapping[str, Any],
    ) -> CollectionArtifactProvenanceBindingBatchDocument:
        document = CollectionArtifactProvenanceBindingBatchDocument.model_validate(batch)
        for primary in document.bindings:
            key = str(primary.artifact_id)
            intended = primary.model_dump(mode="json")
            previous = self.primaries.get(key)
            if previous is not None and previous["intended"] != intended:
                raise ValueError("producer primary intention changed")
            self.primaries[key] = previous or {"intended": intended, "received": False}
        response = super().bind_collection_upload_session_artifact_provenance(
            collection_id, document
        )
        if response != document:
            raise ValueError("producer primary acknowledgement differs from its intention")
        for primary in document.bindings:
            self.primaries[str(primary.artifact_id)]["received"] = True
        return response

    def get_collection_upload_session(self, collection_id: CollectionId) -> dict[str, Any]:
        result = super().get_collection_upload_session(collection_id)
        if result["state"] != "finalized":
            self.nonterminal_statuses += 1
            self.progress_fields += sum(
                result[key] is not None
                for key in (
                    "archive_uploaded_bytes",
                    "archive_uploaded_units",
                    "archive_total_units",
                )
            )
        return dict(result)

    def witness(self) -> dict[str, Any]:
        """Copy facts before deleting original source and upload scratch."""
        return dict(
            json.loads(json.dumps({"journals": self.journals, "primaries": self.primaries}))
        )


def _regular(root: Path, components: list[str]) -> Path:
    if not components or any(part in {"", ".", ".."} or "/" in part for part in components):
        raise ValueError("recovered witness path is invalid")
    path = root
    for part in components:
        path = path / part
        if path.is_symlink():
            raise ValueError("recovered witness path contains a symlink")
    if not path.resolve().is_relative_to(root.resolve()) or not path.is_file():
        raise ValueError("recovered witness path is absent or outside recovery")
    return path


def verify_history(
    recovered: Path,
    witness: dict[str, Any],
    members: Mapping[str, tuple[int, str]],
) -> dict[str, int]:
    """Compare recovered history to independent producer-side original facts.

    Independent recovery owns archive closure verification. This additionally
    checks exact intended producer prefixes, primary associations and membership;
    it does not claim an independent oracle for every server-authored statement.
    """
    primaries, expected = witness["primaries"], witness["journals"]
    if not members or set(primaries) != set(members) or not expected:
        raise ValueError("producer witness has incomplete membership")
    if any(row["received"] is not True for row in primaries.values()):
        raise ValueError("producer primary acknowledgement is absent")
    if any(row["anchor"] is None for row in expected.values()):
        raise ValueError("producer journal acknowledgement is absent")
    for row in primaries.values():
        anchor = row["intended"]["journal"]
        if anchor != expected.get(anchor["journal_id"], {}).get("anchor"):
            raise ValueError("producer primary lacks its exact received journal intention")
    journals = {}
    for path in (recovered / "provenance" / "journals").glob("*.jsonseq"):
        raw = _regular(recovered, list(path.relative_to(recovered).parts)).read_bytes()
        if path.name != hashlib.sha256(raw).hexdigest() + ".jsonseq":
            raise ValueError("recovered journal content address differs")
        frames = parse_journal(raw)
        key = frames[0].document["journal_id"]
        if key in journals:
            raise ValueError("recovered journal identity is duplicated")
        journals[key] = raw
    checked = 0
    for key, row in expected.items():
        size = row["intended"]["bytes"]
        raw = journals.get(key, b"")[:size]
        if len(raw) != size or hashlib.sha256(raw).hexdigest() != row["intended"]["sha256"]:
            raise ValueError("intended producer journal prefix is missing or changed")
        frames = parse_journal(raw)
        if frames[-1].reference != row["anchor"]["through"]:
            raise ValueError("intended producer journal terminal reference differs")
        checked += size
    seen = set()
    mapping = _regular(recovered, ["recovery-members.jsonseq"])
    with mapping.open() as stream:
        for line in stream:
            row = json.loads(line)
            key = row["artifact_id"]
            if key in seen or key not in members:
                raise ValueError("recovered membership differs")
            seen.add(key)
            if (int(row["bytes"]), row["sha256"]) != members[key]:
                raise ValueError("recovered member identity differs")
            descriptor = json.loads(_regular(recovered, row["history"]).read_bytes())
            intended = primaries[key]["intended"]
            if (
                descriptor["artifact_id"] != key
                or (int(descriptor["bytes"]), descriptor["sha256"]) != members[key]
                or descriptor["primary"]
                != {k: v for k, v in intended.items() if k != "artifact_id"}
            ):
                raise ValueError("intended producer primary history differs")
    if seen != set(members):
        raise ValueError("recovered membership is incomplete")
    return {
        "producer_journals": len(expected),
        "producer_prefix_bytes": checked,
        "members": len(seen),
    }
