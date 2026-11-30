"""Resume a root-fenced direct discovery generation using only archive custody."""

from __future__ import annotations

from collections.abc import Callable

from riverhog_archive_contracts import RETAINED_HISTORY_EXTENT, MemberHistoryBinding
from riverhog_provenance.history_source import PreparedHistorySource
from riverhog_provenance_contracts import core_contract

from riverhog_core.canonical_discovery_build import stage_compact_program_page
from riverhog_core.canonical_discovery_index import (
    EXTRACTION_CONTRACT_SHA256,
    StaleIndexBuild,
    begin_index_build,
    complete_index_build,
    publish_index_build,
    stage_compact_member,
)
from riverhog_core.canonical_history_preparation import prepare_archive_history
from riverhog_core.canonical_provenance_archive import PublishedCanonicalProvenance
from riverhog_core.catalog_db import SessionFactory, session_scope
from riverhog_core.catalog_models import CollectionDeletionRecord, CollectionRecord
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexGenerationRecord as Generation,
)
from riverhog_core.catalog_provenance_index_models import (
    CollectionProvenanceIndexStateRecord as State,
)


def rebuild_canonical_index(
    factory: SessionFactory,
    archives: PublishedCanonicalProvenance,
    collection_id: int,
    *,
    retain_history_source: Callable[[PreparedHistorySource], None],
    receive_history_source: Callable[[PreparedHistorySource], None],
) -> str:
    """Prepare each original source and typed history fact once per archive turn.

    Catalog pages can resume idempotently; a cold retry explicitly reconstructs
    its one Native program from archive custody. No upload workspace, expanded
    relevance relation, or old discovery generation supplies source authority.
    """
    with session_scope(factory) as session:
        collection = session.get(CollectionRecord, collection_id, with_for_update=True)
        if (
            collection is None
            or not collection.is_published
            or session.get(CollectionDeletionRecord, collection_id) is not None
        ):
            raise StaleIndexBuild("collection is not eligible for archive discovery rebuild")
        count = collection.artifact_count
        state = session.get(State, collection_id, with_for_update=True)
        pending = (
            session.get(Generation, state.pending_build_id)
            if state is not None and state.pending_build_id is not None
            else None
        )
        if (
            state is not None
            and pending is not None
            and pending.expected_epoch == state.epoch
            and pending.archive_root_sha256 == collection.archive_root_sha256
            and pending.provenance_identity == collection.provenance_identity
            and pending.core_contract_sha256 == core_contract().contract_sha256
            and pending.extraction_contract_sha256 == EXTRACTION_CONTRACT_SHA256
        ):
            build_id = pending.build_id
            if pending.complete:
                return publish_index_build(session, build_id=build_id)
            state.phase, state.failure = "indexing", None
        else:
            build_id = begin_index_build(session, collection_id=collection_id)
        expected_root = collection.archive_root_sha256
        expected_provenance = collection.provenance_identity

    def current() -> None:
        with session_scope(factory) as session:
            collection = session.get(CollectionRecord, collection_id)
            state = session.get(State, collection_id)
            if (
                collection is None
                or not collection.is_published
                or session.get(CollectionDeletionRecord, collection_id) is not None
                or collection.archive_root_sha256 != expected_root
                or collection.provenance_identity != expected_provenance
                or state is None
                or state.pending_build_id != build_id
            ):
                raise StaleIndexBuild("archive discovery preparation lost its current root")

    try:
        with archives.reader(collection_id, attribution=None).cached() as reader, reader.prepared():
            root = reader.scan().root
            if root.binding_count != count:
                raise StaleIndexBuild("archive member count differs from publication")
            provider = prepare_archive_history(
                reader, require_current=current, on_storage_open=retain_history_source
            )
            try:
                program = provider.corpus.history_facts()
                for row in reader.iter_bindings():
                    selected = MemberHistoryBinding.from_mapping(row)
                    node = program.admit_history(selected, RETAINED_HISTORY_EXTENT, provider)
                    selection = program.history_selection(node)
                    value = dict(selection.payload)
                    primary = value["descriptor"]["primary"]
                    with session_scope(factory) as session:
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
                            delivery_context_id=root.delivery_context_id,
                        )
                program.validate_complete_selections(provider)
                program.export_source_facts(provider)
                after, facts = 0, 0
                while True:
                    current()
                    with session_scope(factory) as session:
                        after, written = stage_compact_program_page(
                            session,
                            build_id=build_id,
                            program=program,
                            after=after,
                        )
                    if not written:
                        break
                    facts += written
            finally:
                # The service retains this exact original if receiving fails.
                # Publication occurs only after all owned read resources close.
                receive_history_source(provider)
        with session_scope(factory) as session:
            complete_index_build(
                session, build_id=build_id, expected_facts=facts, expected_members=count
            )
            return publish_index_build(session, build_id=build_id)
    except BaseException as exc:
        with session_scope(factory) as session:
            state = session.get(State, collection_id, with_for_update=True)
            if state is not None and state.pending_build_id == build_id:
                state.phase = "failed"
                state.failure = str(exc)[:4000]
        raise


__all__ = ["rebuild_canonical_index"]
