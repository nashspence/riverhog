"""Recovery advice reuses exact validation without trusting stale source bytes."""

from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing, contextmanager
from unittest.mock import patch

import a_riverhog_recovery_tool.recovery as recovery
import pytest
from riverhog_archive_contracts import HistoryJournalAnchor, MemberHistoryStore
from riverhog_client.canonical_production import ProducerAttribution, build_member_journal
from riverhog_materialization import primary_sidecar_components
from riverhog_protocol import ArtifactMemberIdentityDocument
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_provenance import (
    BoundedSourceObserver,
    BytesSource,
    MemberHistoryClosure,
    ProvenanceValidationError,
    history,
)


@pytest.fixture(scope="module")
def produced():
    payload = b"exact independently recovered member"
    member = ArtifactMemberIdentityDocument.model_validate(
        {
            "artifact_id": "a3" * 32,
            "bytes": str(len(payload)),
            "sha256": hashlib.sha256(payload).hexdigest(),
        }
    )
    result = build_member_journal(
        member=member,
        observation=BoundedSourceObserver().observe(BytesSource(payload)),
        delivery_context_id="urn:uuid:ba123103-fd14-4813-b2d9-b83859e36f31",
        attribution=ProducerAttribution(
            "fixture", "fixture", "v1", "event", "fixture", {}, "f2" * 32
        ),
        materialization_hint=("notes", "member.txt"),
    )
    return member, result


@contextmanager
def advice_inputs(tmp_path, produced, *, read=None):
    member, result = produced
    source = tmp_path / "journal.jsonseq"
    source.write_bytes(result.content)
    anchor = HistoryJournalAnchor.from_mapping(result.binding.journal.model_dump(mode="json"))
    with (
        closing(sqlite3.connect(":memory:")) as journals,
        MemberHistoryClosure(
            MemberHistoryStore(lambda _path: ()),
            read or (lambda _identity, end: recovery._prefix_chunks(source, end)),
            member_role=COLLECTION_MEMBER_ROLE,
        ) as closure,
    ):
        journals.execute("CREATE TABLE journals (journal_id TEXT, bytes INTEGER, path TEXT)")
        journals.execute(
            "INSERT INTO journals VALUES (?, ?, ?)",
            (result.journal_id, len(result.content), str(source)),
        )
        yield (
            closure,
            source,
            anchor,
            {
                "binding": result.binding,
                "byte_count": int(member.bytes),
                "sha256": member.sha256,
                "journals": journals,
                "staging": tmp_path / "output",
                "closure": closure,
            },
        )


@pytest.mark.parametrize("warm", [False, True])
def test_selected_advice_shares_exact_validation_and_preserves_sidecar(tmp_path, produced, warm):
    member, result = produced
    with (
        advice_inputs(tmp_path, produced) as (closure, _source, anchor, arguments),
        patch.object(
            history, "validate_journal_chunks", wraps=history.validate_journal_chunks
        ) as parse,
    ):
        if warm:
            with closure.summary_at(anchor):
                pass
        hint, support = recovery._selected_advice(**arguments)
        assert hint == {"components": ["notes", "member.txt"]}
        assert support["journal"] == result.binding.journal.model_dump(mode="json")
        assert support["delivery_association_id"] == result.binding.delivery_association_id
        assert (
            arguments["staging"]
            .joinpath(*primary_sidecar_components(member.artifact_id))
            .read_bytes()
            == result.content
        )
        with closure.summary_at(anchor) as later:
            assert later.anchor == anchor.to_mapping()
        assert parse.call_count == 1


@pytest.mark.parametrize("change", ["bytes", "short", "fence", "sidecar"])
def test_selected_advice_rechecks_current_bytes_and_copy_before_success(tmp_path, produced, change):
    changed = False
    source = tmp_path / "journal.jsonseq"

    def read(_identity, end):
        try:
            yield from recovery._prefix_chunks(source, end)
        finally:
            if changed and change == "fence":
                raise PermissionError("current prefix read revoked")
            if changed and change == "sidecar":
                raw = source.read_bytes()
                source.write_bytes(b"!" + raw[1:])

    with advice_inputs(tmp_path, produced, read=read) as (closure, _source, anchor, arguments):
        with closure.summary_at(anchor):
            pass
        changed = True
        if change == "bytes":
            raw = source.read_bytes()
            source.write_bytes(b"!" + raw[1:])
        if change == "short":
            source.write_bytes(source.read_bytes()[:-1])
        error = {
            "bytes": ProvenanceValidationError,
            "short": recovery.RecoveryError,
            "fence": PermissionError,
            "sidecar": recovery.RecoveryError,
        }[change]
        with pytest.raises(error):
            recovery._selected_advice(**arguments)


@pytest.mark.parametrize("change", ["fixity", "association"])
def test_selected_advice_keeps_member_and_delivery_checks_on_reuse(tmp_path, produced, change):
    with advice_inputs(tmp_path, produced) as (closure, _source, anchor, arguments):
        with closure.summary_at(anchor):
            pass
        if change == "fixity":
            arguments["sha256"] = "0" * 64
        else:
            arguments["binding"] = arguments["binding"].model_copy(
                update={"delivery_association_id": "urn:uuid:00000000-0000-4000-8000-000000000001"}
            )
        with pytest.raises(ProvenanceValidationError):
            recovery._selected_advice(**arguments)
