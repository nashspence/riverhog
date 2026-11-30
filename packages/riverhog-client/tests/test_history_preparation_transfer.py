from __future__ import annotations

import hashlib

import pytest
from riverhog_archive_contracts import (
    BOUND_HISTORY_EXTENT,
    ArchiveProvenanceIdentity,
    CollectionArchiveManifest,
    CollectionArtifactSetIdentity,
    HistoryJournalAnchor,
    MemberHistoryBuilder,
    MemberHistoryRoot,
    ProvenanceRootDocument,
    ProvenanceRootIdentity,
    SourceMemberHistoryBindingProof,
    binding_tree_commitment,
    provenance_structure_identity,
)
from riverhog_client.processing import ClaimedArtifact, ClaimedCollectionReader
from riverhog_client.processing.history_transfer import CanonicalHistoryTransfer
from riverhog_client.producer import ProducerArtifactIdentity
from riverhog_protocol.collection_workflows import CollectionRootIdentity
from riverhog_protocol.errors import NotFound
from riverhog_protocol.history_preparation import (
    HISTORY_PREPARATION_FORMAT,
    history_preparation_bytes,
)
from riverhog_provenance import (
    append_checkpoint,
    assertion,
    create_journal,
    new_id,
    validate_journal,
)
from test_transform import InputHistoryApi, UploadApi, _derived_stream, _incremental_writer

from tests.support.history_preparation import FixturePreparationStream, HistoryJournalReceiverApi


class SharedHistoryApi:
    def __init__(self, depth, members, *, prefixes=False):
        self.streams, self.source_bytes, self.guards = 0, 0, 0
        self.revoked = False
        self.scope = "7" * 64
        self.objects, self.journals, self.bindings = {}, {}, []
        self.artifacts = []
        parent = None
        who = new_id()
        for _ in range(depth):
            raw = create_journal(
                {"agents": [assertion("agent", who, id=who, kind="software")]},
                recorded_by_agent_id=who,
                forked_from=None if parent is None else parent.to_mapping(),
            )
            with validate_journal(raw, require_profiles=False) as summary:
                parent = HistoryJournalAnchor.from_mapping(summary.anchor)
            self.journals[parent.journal_id] = raw
        early = parent
        if prefixes:
            raw = append_checkpoint(raw, purpose="urn:test:later-prefix", recorded_by_agent_id=who)
            with validate_journal(raw, require_profiles=False) as summary:
                parent = HistoryJournalAnchor.from_mapping(summary.anchor)
            self.journals[parent.journal_id] = raw
        for index in range(members):
            member = InputHistoryApi(1, f"{500 + index:064x}", f"input-{index}".encode())
            try:
                primary = member.history.primary
                self.journals[primary.journal.journal_id] = member.journals[
                    primary.journal.journal_id
                ]
                leaf = create_journal(
                    {"agents": [assertion("agent", who, id=who, kind="software")]},
                    recorded_by_agent_id=who,
                    forked_from=(early if prefixes and index == 0 else parent).to_mapping(),
                )
                with validate_journal(leaf, require_profiles=False) as summary:
                    anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
                self.journals[anchor.journal_id] = leaf
                with MemberHistoryBuilder(
                    artifact_id=member.member.artifact_id,
                    bytes=int(member.member.bytes),
                    sha256=member.member.sha256,
                    primary=primary,
                ) as builder:
                    builder.add_root(MemberHistoryRoot(anchor, "bound"))
                    binding, _ = builder.seal()
                    self.bindings.append(binding)
                    for content in builder.objects():
                        self.objects[provenance_structure_identity(content).relative_path] = content
            finally:
                member.summary.close()
        tree = binding_tree_commitment(self.bindings)
        provenance = ProvenanceRootDocument(
            archive_generation="1" * 64,
            artifact_set_sha256="2" * 64,
            delivery_context_id="urn:uuid:22222222-2222-4222-8222-222222222222",
            binding_count=members,
            binding_tree_sha256=tree.root_sha256,
            journal_count=len(self.journals),
            ordered_volume_sha256="3" * 64,
        )
        archive = CollectionArchiveManifest(
            archive_generation=provenance.archive_generation,
            artifact_set=CollectionArtifactSetIdentity(
                members, sum(b.bytes for b in self.bindings), "2" * 64
            ),
            ordered_volume_sha256="4" * 64,
            provenance=ArchiveProvenanceIdentity(
                provenance.identity,
                ProvenanceRootIdentity(
                    id="provenance-root",
                    kind="provenance-root",
                    path="provenance/root.json.age",
                    plaintext_bytes=len(provenance.to_json_bytes()),
                    sha256=provenance.identity,
                    stored_bytes=1,
                    stored_sha256="5" * 64,
                ),
            ),
        )
        self.root = CollectionRootIdentity(
            1, hashlib.sha256(archive.to_json_bytes()).hexdigest(), "2" * 64
        )
        self.proofs = []
        for binding in self.bindings:
            proof = binding_tree_commitment(self.bindings, target_artifact_id=binding.artifact_id)
            self.proofs.append(
                SourceMemberHistoryBindingProof(
                    "6" * 64,
                    1,
                    archive.to_json_bytes(),
                    provenance.to_json_bytes(),
                    binding,
                    proof.target_index,
                    proof.target_siblings,
                )
            )
            self.artifacts.append(
                ClaimedArtifact(self.root, binding.artifact_id, binding.bytes, binding.sha256)
            )

    def get_collection(self, collection_id):
        assert collection_id == 1
        return {
            "id": "1",
            "archive_root_sha256": self.root.archive_root_sha256,
            "artifact_set_identity": self.root.artifact_set_identity,
        }

    def require_collection_history_preparation(
        self, collection_id, *, archive_root_sha256, artifact_id
    ):
        self.guards += 1
        if self.revoked:
            raise PermissionError("fresh source member admission revoked")
        assert collection_id == 1 and archive_root_sha256 == self.root.archive_root_sha256
        assert artifact_id in {binding.artifact_id for binding in self.bindings}
        return self.scope

    def stream_collection_history_preparation(self, collection_id, *, archive_root_sha256):
        self.streams += 1

        def records():
            yield {
                "kind": "root",
                "format": HISTORY_PREPARATION_FORMAT,
                "source_identity": "6" * 64,
                "collection_id": "1",
                "archive_root_sha256": archive_root_sha256,
                "artifact_set_identity": self.root.artifact_set_identity,
                "scope_identity": self.scope,
            }
            for proof in self.proofs:
                yield {"kind": "member", "proof": history_preparation_bytes(proof.to_json_bytes())}
            for path, raw in sorted(self.objects.items()):
                yield {"kind": "structure", "path": path, "content": history_preparation_bytes(raw)}
            for identity, raw in sorted(self.journals.items()):
                with validate_journal(raw, require_profiles=False) as summary:
                    assert summary.journal_id == identity
                    yield {"kind": "journal", "anchor": summary.anchor}
                self.source_bytes += len(raw)
                yield {"kind": "chunk", "content": history_preparation_bytes(raw)}
                yield {"kind": "journal-end"}

        return FixturePreparationStream(records)


class Receiver(HistoryJournalReceiverApi):
    def __init__(self):
        self.journals, self.objects, self.states = {}, {}, {}
        self.stage_calls = self.append_calls = self.append_bytes = self.seal_calls = 0
        self.generation = "a" * 64
        self.lose = None

    def get_collection_upload_session(self, collection_id):
        return {
            "state": "open",
            "construction_identity_sha256": "b" * 64,
            "archive_generation": self.generation,
            "delivery_context_id": "delivery",
        }

    def stage_collection_upload_session_history_structure(self, collection_id, content):
        self.stage_calls += 1
        self.objects[provenance_structure_identity(content).relative_path] = content
        if self.lose == "structure":
            self.lose = None
            raise ConnectionError("original structure acknowledgement lost")

    def get_collection_upload_session_provenance_journal(self, collection_id, journal_id):
        if journal_id not in self.journals:
            raise NotFound("not transferred")
        return self._history_status(journal_id, self.states[journal_id])

    def create_collection_upload_session_provenance_journal(
        self, collection_id, journal_id, **kwargs
    ):
        self.states[journal_id] = "accepting"
        return super().create_collection_upload_session_provenance_journal(
            collection_id, journal_id, **kwargs
        )

    def append_collection_upload_session_provenance_journal(
        self, collection_id, journal_id, **kwargs
    ):
        result = super().append_collection_upload_session_provenance_journal(
            collection_id, journal_id, **kwargs
        )
        self.append_calls += 1
        self.append_bytes += len(kwargs["content"])
        if self.lose == "append":
            self.lose = None
            raise ConnectionError("original append acknowledgement lost")
        return result

    def seal_collection_upload_session_provenance_journal(self, collection_id, journal_id):
        result = super().seal_collection_upload_session_provenance_journal(
            collection_id, journal_id
        )
        self.states[journal_id] = "sealed"
        self.seal_calls += 1
        if self.lose == "seal":
            self.lose = None
            raise ConnectionError("original seal acknowledgement lost")
        return result


def reader(api):
    return ClaimedCollectionReader(
        api, inputs=(api.root,), work_id="f" * 64, claim_id="claim", fence=1
    )


@pytest.mark.parametrize(("depth", "members"), ((2, 2), (4, 2), (2, 4)))
def test_source_preparation_and_transfer_grow_with_direct_depth_plus_members(
    depth, members, record_property
):
    api, destination = SharedHistoryApi(depth, members), Receiver()
    owner, transfer = reader(api), CanonicalHistoryTransfer(destination, 7)
    facts, after, deltas = 0, 0, []
    try:
        for artifact in api.artifacts:
            view = owner.provenance(artifact)
            transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
            program = view.preparation.source.corpus.history_facts()
            current = 0
            while page := program.fact_page(after=after):
                current += len(page)
                after = page[-1].ordinal
            facts += current
            deltas.append(current)
        before = (
            destination.stage_calls,
            destination.append_calls,
            destination.append_bytes,
            facts,
        )
        transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        assert not program.fact_page(after=after)
        assert before[:3] == (
            destination.stage_calls,
            destination.append_calls,
            destination.append_bytes,
        )
        assert api.streams == 1
        assert len(destination.journals) == depth + 2 * members
        assert destination.journals == api.journals
        assert destination.append_bytes == api.source_bytes == sum(map(len, api.journals.values()))
        assert destination.stage_calls == len(destination.objects)
        assert len(set(deltas[1:])) <= 1
        record_property(
            "source_transfer_growth",
            {
                "depth": depth,
                "members": members,
                "preparations": api.streams,
                "source_bytes": api.source_bytes,
                "direct_facts": facts,
                "fact_deltas": deltas,
                "structure_calls": destination.stage_calls,
                "journal_append_calls": destination.append_calls,
                "journal_append_bytes": destination.append_bytes,
                "failure_receipts": 0,
            },
        )
    finally:
        transfer.close()
        owner.close()


@pytest.mark.parametrize("lost", ("structure", "append", "seal"))
def test_transfer_receives_original_acknowledgement_without_replaying_accepted_bytes(lost):
    api, destination = SharedHistoryApi(1, 1), Receiver()
    owner, transfer = reader(api), CanonicalHistoryTransfer(destination, 7)
    try:
        view = owner.provenance(api.artifacts[0])
        destination.lose = lost
        with pytest.raises(ConnectionError, match="original"):
            transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        imported = transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        assert imported.source_artifact_id == api.artifacts[0].artifact_id
        assert destination.journals == api.journals
        assert destination.append_bytes == sum(map(len, api.journals.values()))
        assert api.streams == 1
    finally:
        transfer.close()
        owner.close()


def test_transfer_retains_different_exact_prefixes_and_fresh_source_generation_guards():
    api, destination = SharedHistoryApi(1, 2, prefixes=True), Receiver()
    owner, transfer = reader(api), CanonicalHistoryTransfer(destination, 7)
    try:
        for artifact in api.artifacts:
            view = owner.provenance(artifact)
            transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        assert destination.journals == api.journals
        assert destination.append_bytes == sum(map(len, api.journals.values()))
        before = destination.stage_calls, destination.append_bytes
        api.revoked = True
        with pytest.raises(PermissionError, match="revoked"):
            transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        api.revoked = False
        api.scope = "8" * 64
        with pytest.raises(PermissionError, match="scope or principal changed"):
            transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        api.scope = "7" * 64
        destination.generation = "c" * 64
        with pytest.raises(ValueError, match="generation changed"):
            transfer.accept(view, extent=BOUND_HISTORY_EXTENT)
        assert before == (destination.stage_calls, destination.append_bytes)
    finally:
        transfer.close()
        owner.close()


def test_transfer_requires_original_pending_selection_before_admitting_another():
    api, destination = SharedHistoryApi(1, 2), Receiver()
    owner, transfer = reader(api), CanonicalHistoryTransfer(destination, 7)
    try:
        first, second = (owner.provenance(artifact) for artifact in api.artifacts)
        destination.lose = "structure"
        with pytest.raises(ConnectionError, match="original"):
            transfer.accept(first, extent=BOUND_HISTORY_EXTENT)
        before = destination.stage_calls, destination.append_bytes
        with pytest.raises(RuntimeError, match="original pending selection"):
            transfer.accept(second, extent=BOUND_HISTORY_EXTENT)
        assert before == (destination.stage_calls, destination.append_bytes)
        transfer.accept(first, extent=BOUND_HISTORY_EXTENT)
        transfer.accept(second, extent=BOUND_HISTORY_EXTENT)
        assert destination.journals == api.journals
    finally:
        transfer.close()
        owner.close()


def test_existing_incremental_writer_reuses_one_transfer_across_outputs(primary_store):
    api = SharedHistoryApi(2, 2)
    owner, destination = reader(api), UploadApi()
    writer = _incremental_writer(destination, (api,), primary_store=primary_store)
    transfer = writer._history_transfer
    try:
        for index, artifact in enumerate(api.artifacts):
            output = _derived_stream(index, f"derived-{index}".encode())
            writer.append(
                output,
                identity=ProducerArtifactIdentity(output.artifact_id, output.bytes, output.sha256),
                output_id=output.output_id,
                source_histories=(owner.provenance(artifact),),
                history_extent=BOUND_HISTORY_EXTENT,
            )
            assert writer._history_transfer is transfer
        assert api.streams == 1
        assert len(destination.registered) == 2
        assert all(destination.journals[identity] == raw for identity, raw in api.journals.items())
    finally:
        writer.stop()
        owner.close()
    assert transfer._closed


def test_preparation_retains_original_unconfirmed_response_close():
    api = SharedHistoryApi(1, 1)
    make = api.stream_collection_history_preparation
    originals = []

    def stream(*args, **kwargs):
        original = make(*args, **kwargs)
        close = original.close

        def receive():
            close()
            if original.closes == 1:
                raise OSError("original preparation response close unconfirmed")

        original.close = receive
        originals.append(original)
        return original

    api.stream_collection_history_preparation = stream
    owner = reader(api)
    with pytest.raises(OSError, match="unconfirmed"):
        owner.provenance(api.artifacts[0])
    with pytest.raises(RuntimeError, match="receiving"):
        owner.provenance(api.artifacts[0])
    assert len(originals) == api.streams == 1 and originals[0].closes == 1
    owner.close()
    assert originals[0].closes == 2


def test_capability_refresh_retains_receivable_original_until_close_succeeds():
    from riverhog_client.processing import CapabilityApiClient

    class Original:
        closes = 0

        def __enter__(self):
            return iter((b"original",))

        def close(self):
            self.closes += 1
            if self.closes == 1:
                raise OSError("response receiving unconfirmed")

        def __exit__(self, *_exc):
            self.close()

    class Client:
        closed = False

        def stream(self):
            return original

        def close(self):
            self.closed = True

    original, first, second = Original(), Client(), Client()
    api = CapabilityApiClient(first, owns_client=True)
    stream = api.stream()
    assert tuple(stream.__enter__()) == (b"original",)
    api.replace(second, owns_client=True)
    with pytest.raises(OSError, match="receiving"):
        stream.close()
    assert not first.closed
    stream.close()
    assert first.closed and original.closes == 2
    api.close()
    assert second.closed
