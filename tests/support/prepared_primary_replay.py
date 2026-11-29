"""Shared-store replay and terminal-control witnesses over an owned storage factory."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from pathlib import Path

from riverhog_client import PrimaryScope, PrimaryStateBusy, PrimaryStore, PrimaryStoreLimits
from riverhog_client._prepared_primary_documents import (
    PrimaryAllocation,
    PrimarySession,
    primary_control_bytes,
)
from riverhog_client._prepared_primary_storage import PrimaryStorage, PrimaryStorageFactory
from riverhog_client._prepared_primary_store import PrimaryPreparation
from riverhog_protocol import (
    ArtifactMemberIdentityDocument,
    CollectionArtifactProvenanceBindingDocument,
)

from tests.support.prepared_primary import custody_receipt

SCOPE = PrimaryScope(service="fixture-storage-service", account="fixture-storage-account")
LIMITS = PrimaryStoreLimits(
    pending_bytes=1024 * 1024,
    total_bytes=4 * 1024 * 1024,
    preparation_bytes=256 * 1024,
    control_bytes=8192,
)
ALLOCATION = PrimaryAllocation.model_validate(
    {
        "allocation_id": "shared-store-replay",
        "scope": SCOPE,
        "control_record_bytes": str(LIMITS.control_bytes),
    }
)
DESCRIPTOR = primary_control_bytes(ALLOCATION)


def witness(
    path: Path,
    factory: PrimaryStorageFactory,
    *,
    prepare_storage: Callable[[PrimaryStorage], bool] | None = None,
) -> None:
    """Use original sealed controls with synthetic octets, without claiming Native authorship."""
    create, request, decision = b"exact creation", b"exact member retry", b"exact decision"
    journal = b"original retained journal\x00" * 800
    member = ArtifactMemberIdentityDocument.model_validate(
        {
            "artifact_id": "9" * 64,
            "bytes": "7",
            "sha256": hashlib.sha256(b"payload").hexdigest(),
        }
    )
    primary = CollectionArtifactProvenanceBindingDocument.model_validate(
        {
            "artifact_id": member.artifact_id,
            "journal": {
                "journal_id": "urn:uuid:aaaabbbb-1234-4234-8234-123456789abc",
                "through": {
                    "entry_id": "urn:uuid:aaaabbbb-4321-4321-8321-123456789abc",
                    "sequence": "0",
                    "json_sha256": "a" * 64,
                },
                "prefix_bytes": str(len(journal)),
                "prefix_sha256": hashlib.sha256(journal).hexdigest(),
            },
            "delivery_association_id": "urn:uuid:bbbbaaaa-1234-4234-8234-123456789abc",
        }
    )

    def opened(*, initialize: bool = False) -> PrimaryStore:
        return PrimaryStore(
            path,
            allocation_id=ALLOCATION.allocation_id,
            scope=SCOPE,
            limits=LIMITS,
            initialize=initialize,
            storage_factory=factory,
        )

    def prepare_root(store: PrimaryStore) -> None:
        if prepare_storage is not None:
            for _ in range(512):
                if store.prepare_storage_step(prepare_storage):
                    return
            raise AssertionError("shared replay fixture root preparation did not finish")

    with opened(initialize=True) as store:
        prepare_root(store)
        assert store.allocation == ALLOCATION
        assert store.session_for(create) is None
        store.bind_session(
            PrimarySession(
                allocation_sha256=hashlib.sha256(DESCRIPTOR).hexdigest(),
                create_request={
                    "bytes": str(len(create)),
                    "sha256": hashlib.sha256(create).hexdigest(),
                },
                collection_id="42",
                delivery_context_id="urn:uuid:ccccaaaa-1234-4234-8234-123456789abc",
                server_construction_identity_sha256="a" * 64,
                archive_generation="a" * 64,
                attribution_construction_identity_sha256="b" * 64,
                completion_requirement_sha256=None,
            )
        )
        author_calls = 0
        preparation_result: list[bool] = []

        def prepare(storage: PrimaryStorage) -> bool:
            assert prepare_storage is not None
            done = prepare_storage(storage)
            preparation_result.append(done)
            return done

        def author(_grant: int) -> PrimaryPreparation:
            nonlocal author_calls
            author_calls += 1
            return PrimaryPreparation(
                b"original observation", b"original graph", journal, decision, primary, None
            )

        pristine = store.usage
        for _ in range(512):
            preparation_result.clear()
            try:
                original = store.prepare_or_load(
                    member,
                    request,
                    author,
                    storage_preparation=None if prepare_storage is None else prepare,
                )
            except PrimaryStateBusy:
                assert preparation_result == [False] and author_calls == 0
                assert store.usage == pristine
            else:
                break
        else:
            raise AssertionError("shared replay fixture member preparation did not finish")
        assert author_calls == 1
        before = store.usage

    def no_author(_grant):
        raise AssertionError("cold replay authored a replacement primary")

    with opened() as store:
        prepare_root(store)
        assert store.session_for(create) == store.session

        def no_preparation(_storage: PrimaryStorage) -> bool:
            raise AssertionError("cold sealed replay performed member preparation")

        assert (
            store.prepare_or_load(member, request, no_author, storage_preparation=no_preparation)
            == original
        )
        assert store.usage == before
        with store.byte_reader(original, "journal") as stream:
            assert stream.read() == journal
        acknowledged = store.accept_decision(original, decision)
        store.accept_custody(
            acknowledged, custody_receipt(42, member.model_dump(mode="json"), primary)
        )
        complete = store.reclaim(member)
        if not complete:
            assert store._usage == before
        assert store.session_for(create) == store.session

    with opened() as store:
        prepare_root(store)
        for _ in range(64):
            if store.recover_step():
                break
            assert store._usage == before
        else:
            raise AssertionError("bounded shared-store fixture reclaim did not finish")
        assert store.reclaim(member)
        assert store.load_controls(member).compact
        assert store.usage.pending_bytes == 0
        assert store.usage.sequence == before.sequence + 1
        assert store.usage.control_bytes == before.control_bytes
        after = store.usage

    with opened() as store:
        prepare_root(store)
        assert store.load_controls(member).compact
        assert store.reclaim(member)
        assert store.usage == after
