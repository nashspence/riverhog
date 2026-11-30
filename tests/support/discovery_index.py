"""Small accepted direct-fact catalog fixtures, using the public Native owner."""

from __future__ import annotations

from riverhog_archive_contracts import RETAINED_HISTORY_EXTENT, HistoryJournalAnchor
from riverhog_core.canonical_discovery_build import stage_compact_program_page
from riverhog_core.canonical_discovery_index import stage_compact_member, stage_history_fact_page
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_provenance.history_facts import HistoryFact, history_entry_key, history_prefix_key
from riverhog_provenance.history_source import PreparedHistorySource


def prefix_fact(summary):
    anchor = HistoryJournalAnchor.from_mapping(summary.anchor)
    return HistoryFact(1, "prefix", history_prefix_key(anchor), {"anchor": summary.anchor})


def entry_fact(summary, sequence=0):
    return HistoryFact(
        2 + sequence,
        "entry",
        history_entry_key(summary.journal_id, sequence),
        {
            "journal_id": summary.journal_id,
            "anchor": summary.anchor_at(sequence),
            "kind": summary.frames[sequence].document["entry_kind"],
        },
    )


def stage_fixture_program(session, *, build_id, corpus, objects=None, selections=(), anchors=()):
    objects = objects or {}
    provider = PreparedHistorySource(
        read_structure=lambda path: iter((objects[path],)),
        read_journal=lambda journal: (frame.encoded for frame in corpus[journal].frames),
        require_current=lambda: None,
        member_role=COLLECTION_MEMBER_ROLE,
    )
    try:
        program = provider.corpus.history_facts()
        for anchor in anchors:
            program.admit_snapshot(anchor, provider)
        for selected, context in selections:
            node = program.admit_history(selected, RETAINED_HISTORY_EXTENT, provider)
            value = program.history_selection(node).payload
            primary = value["descriptor"]["primary"]
            stage_compact_member(
                session,
                build_id=build_id,
                artifact_id=selected.artifact_id,
                bytes=selected.bytes,
                sha256=selected.sha256,
                journal_id=primary["journal"]["journal_id"],
                prefix_sha256=primary["journal"]["prefix_sha256"],
                delivery_association_id=primary["delivery_association_id"],
                history_node=node,
                selected_state=value["selected_state"],
                delivery_context_id=context,
            )
        program.validate_complete_selections(provider)
        program.export_source_facts(provider)
        after, count = 0, 0
        while True:
            after, written = stage_compact_program_page(
                session, build_id=build_id, program=program, after=after
            )
            count += written
            if not written:
                break
        return count
    finally:
        provider.close()


def stage_incomplete_fixture_member(
    session, *, build_id, artifact_id, bytes, sha256, summary, delivery_association_id
):
    """Only teardown tests use an intentionally unsealed pending member row."""
    stage_compact_member(
        session,
        build_id=build_id,
        artifact_id=artifact_id,
        bytes=bytes,
        sha256=sha256,
        journal_id=summary.journal_id,
        prefix_sha256=summary.journal_sha256,
        delivery_association_id=delivery_association_id,
        history_node="0" * 64,
        selected_state={},
        delivery_context_id=delivery_association_id,
    )


def stage_fixture_prefix(session, *, build_id, summary):
    stage_history_fact_page(session, build_id=build_id, facts=(prefix_fact(summary),))


def stage_fixture_entries(session, *, build_id, summary):
    for sequence in range(len(summary.frames)):
        stage_history_fact_page(session, build_id=build_id, facts=(entry_fact(summary, sequence),))
