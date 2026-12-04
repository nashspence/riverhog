from __future__ import annotations

import hashlib
import json

import pytest
from riverhog_client import ApiClient
from riverhog_client.canonical_production import ProducerAttribution, build_member_journal
from riverhog_protocol import ArtifactMemberIdentityDocument
from riverhog_protocol.collection_upload_transport import (
    CollectionUploadProvenanceJournalStatusDocument,
)
from riverhog_protocol.provenance_transport import CollectionArtifactProvenanceBindingBatchDocument
from riverhog_provenance import BoundedSourceObserver, BytesSource

from scripts.publication_history_witness import WitnessApiClient, verify_history


@pytest.fixture
def original():
    content = b"producer payload"
    member = ArtifactMemberIdentityDocument(
        artifact_id="a" * 64,
        bytes=str(len(content)),
        sha256=hashlib.sha256(content).hexdigest(),
    )
    produced = build_member_journal(
        member=member,
        observation=BoundedSourceObserver().observe(BytesSource(content)),
        delivery_context_id="urn:uuid:22222222-2222-4222-8222-222222222222",
        attribution=ProducerAttribution(
            "fixture", "fixture/v1", "1", "event", "fixture", {}, "f" * 64
        ),
        materialization_hint=("member.bin",),
    )
    return member, produced


def _ack(produced):
    return CollectionUploadProvenanceJournalStatusDocument(
        journal_id=produced.journal_id,
        state="sealed",
        bytes=str(len(produced.content)),
        accepted_bytes=str(len(produced.content)),
        sha256=hashlib.sha256(produced.content).hexdigest(),
        anchor=produced.binding.journal,
    )


def _exercise(monkeypatch, original):
    member, produced = original
    streamed = []

    def upload(self, collection_id, journal_id, *, content, **kwargs):
        streamed.append(b"".join(content))
        return _ack(produced)

    def bind(self, collection_id, batch):
        return batch

    monkeypatch.setattr(ApiClient, "upload_collection_upload_session_provenance_journal", upload)
    monkeypatch.setattr(ApiClient, "bind_collection_upload_session_artifact_provenance", bind)
    api = WitnessApiClient("https://fixture.invalid", "fixture-token")
    api.upload_collection_upload_session_provenance_journal(
        1,
        produced.journal_id,
        content=(produced.content[:12], produced.content[12:]),
        byte_count=len(produced.content),
        sha256=hashlib.sha256(produced.content).hexdigest(),
    )
    api.bind_collection_upload_session_artifact_provenance(
        1, CollectionArtifactProvenanceBindingBatchDocument(bindings=[produced.binding])
    )
    assert streamed == [produced.content]
    return api


def _recovery(tmp_path, original):
    member, produced = original
    journals = tmp_path / "provenance" / "journals"
    journals.mkdir(parents=True)
    journal_path = journals / (hashlib.sha256(produced.content).hexdigest() + ".jsonseq")
    journal_path.write_bytes(produced.content)
    primary = produced.binding.model_dump(mode="json")
    descriptor = {k: v for k, v in primary.items() if k != "artifact_id"}
    descriptor = {**member.model_dump(mode="json"), "primary": descriptor}
    (tmp_path / "history.json").write_text(json.dumps(descriptor))
    row = {**member.model_dump(mode="json"), "history": ["history.json"]}
    (tmp_path / "recovery-members.jsonseq").write_text(json.dumps(row) + "\n")
    return {str(member.artifact_id): (int(member.bytes), member.sha256)}


def test_original_public_calls_are_observed_without_replacing_their_result(
    monkeypatch, tmp_path, original
):
    api = _exercise(monkeypatch, original)
    members = _recovery(tmp_path, original)
    result = verify_history(tmp_path, api.witness(), members)
    assert result == {
        "producer_journals": 1,
        "producer_prefix_bytes": len(original[1].content),
        "members": 1,
    }
    snapshot = api.witness()
    snapshot["journals"].clear()
    assert api.witness()["journals"]
    api.close()


@pytest.mark.parametrize(
    "failure", ("unknown", "wrong-stream", "incomplete-consumption", "wrong-anchor", "wrong-status")
)
def test_a_failed_or_uncertain_upload_cannot_receive_a_witness(monkeypatch, original, failure):
    member, produced = original

    def upload(self, collection_id, journal_id, *, content, **kwargs):
        if failure != "incomplete-consumption":
            b"".join(content)
        if failure == "unknown":
            raise OSError("original upload response unavailable")
        status = _ack(produced)
        if failure == "wrong-anchor":
            status = status.model_copy(
                update={"anchor": status.anchor.model_copy(update={"prefix_sha256": "0" * 64})}
            )
        if failure == "wrong-status":
            status = status.model_copy(update={"sha256": "0" * 64})
        return status

    monkeypatch.setattr(ApiClient, "upload_collection_upload_session_provenance_journal", upload)
    api = WitnessApiClient("https://fixture.invalid", "fixture-token")
    supplied = produced.content + (b"x" if failure == "wrong-stream" else b"")
    with pytest.raises((OSError, ValueError)):
        api.upload_collection_upload_session_provenance_journal(
            1,
            produced.journal_id,
            content=(supplied,),
            byte_count=len(produced.content),
            sha256=hashlib.sha256(produced.content).hexdigest(),
        )
    assert api.witness()["journals"][produced.journal_id]["anchor"] is None
    api.close()


@pytest.mark.parametrize("failure", ("unknown", "wrong-binding"))
def test_unreceived_primary_cannot_qualify(monkeypatch, original, failure):
    member, produced = original

    def bind(self, collection_id, batch):
        if failure == "unknown":
            raise OSError("original binding response unavailable")
        return batch.model_copy(update={"bindings": []})

    monkeypatch.setattr(ApiClient, "bind_collection_upload_session_artifact_provenance", bind)
    api = WitnessApiClient("https://fixture.invalid", "fixture-token")
    with pytest.raises((OSError, ValueError)):
        api.bind_collection_upload_session_artifact_provenance(
            1, CollectionArtifactProvenanceBindingBatchDocument(bindings=[produced.binding])
        )
    assert not api.witness()["primaries"][str(member.artifact_id)]["received"]
    api.close()


@pytest.mark.parametrize(
    "change",
    (
        "missing-journal",
        "changed-journal",
        "missing-member",
        "duplicate-member",
        "extra-member",
        "changed-primary",
        "changed-identity",
        "missing-ack",
        "escaping-history",
        "symlink-history",
    ),
)
def test_independent_recovered_output_must_match_original_intentions(
    monkeypatch, tmp_path, original, change
):
    api = _exercise(monkeypatch, original)
    members = _recovery(tmp_path, original)
    witness = api.witness()
    mapping = tmp_path / "recovery-members.jsonseq"
    row = json.loads(mapping.read_text())
    if change == "missing-journal":
        next((tmp_path / "provenance" / "journals").iterdir()).unlink()
    elif change == "changed-journal":
        next((tmp_path / "provenance" / "journals").iterdir()).write_bytes(b"changed")
    elif change == "missing-member":
        mapping.write_text("")
    elif change == "duplicate-member":
        mapping.write_text(mapping.read_text() * 2)
    elif change == "extra-member":
        row["artifact_id"] = "b" * 64
        mapping.write_text(json.dumps(row) + "\n")
    elif change == "changed-primary":
        descriptor = json.loads((tmp_path / "history.json").read_text())
        descriptor["primary"]["delivery_association_id"] = (
            "urn:uuid:33333333-3333-4333-8333-333333333333"
        )
        (tmp_path / "history.json").write_text(json.dumps(descriptor))
    elif change == "changed-identity":
        row["bytes"] = "0"
        mapping.write_text(json.dumps(row) + "\n")
    elif change == "missing-ack":
        witness["primaries"][str(original[0].artifact_id)]["received"] = False
    elif change == "escaping-history":
        row["history"] = ["..", "outside.json"]
        mapping.write_text(json.dumps(row) + "\n")
    elif change == "symlink-history":
        (tmp_path / "history.json").rename(tmp_path / "original.json")
        (tmp_path / "history.json").symlink_to(tmp_path / "original.json")
    with pytest.raises(ValueError):
        verify_history(tmp_path, witness, members)
    api.close()


def test_confirmed_original_acknowledgements_survive_a_later_uncertain_replay(
    monkeypatch, original
):
    api = _exercise(monkeypatch, original)
    member, produced = original
    before = api.witness()

    def unknown(*args, **kwargs):
        raise OSError("original reply unavailable")

    monkeypatch.setattr(ApiClient, "upload_collection_upload_session_provenance_journal", unknown)
    monkeypatch.setattr(ApiClient, "bind_collection_upload_session_artifact_provenance", unknown)
    with pytest.raises(OSError):
        api.upload_collection_upload_session_provenance_journal(
            1,
            produced.journal_id,
            content=(produced.content,),
            byte_count=len(produced.content),
            sha256=hashlib.sha256(produced.content).hexdigest(),
        )
    with pytest.raises(OSError):
        api.bind_collection_upload_session_artifact_provenance(
            1, CollectionArtifactProvenanceBindingBatchDocument(bindings=[produced.binding])
        )
    assert api.witness() == before
    api.close()


def test_changed_intentions_cannot_replace_confirmed_originals(monkeypatch, original):
    api = _exercise(monkeypatch, original)
    member, produced = original
    before = api.witness()
    with pytest.raises(ValueError, match="intention changed"):
        api.upload_collection_upload_session_provenance_journal(
            1,
            produced.journal_id,
            content=(b"replacement",),
            byte_count=11,
            sha256=hashlib.sha256(b"replacement").hexdigest(),
        )
    changed = produced.binding.model_copy(update={"delivery_association_id": "changed"})
    with pytest.raises(ValueError, match="intention changed"):
        api.bind_collection_upload_session_artifact_provenance(
            1, CollectionArtifactProvenanceBindingBatchDocument(bindings=[changed])
        )
    assert api.witness() == before
    api.close()


def test_a_primary_cannot_select_an_unwitnessed_prefix(monkeypatch, tmp_path, original):
    api = _exercise(monkeypatch, original)
    members = _recovery(tmp_path, original)
    witness = api.witness()
    primary = witness["primaries"][str(original[0].artifact_id)]["intended"]
    primary["journal"]["prefix_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="exact received journal intention"):
        verify_history(tmp_path, witness, members)
    api.close()
