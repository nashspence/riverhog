"""One original archive-reader operation feeding Native's shared direct facts."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

from riverhog_archive_contracts import provenance_structure_object_id
from riverhog_protocol.collection_production_provenance import COLLECTION_MEMBER_ROLE
from riverhog_provenance.history_source import PreparedHistorySource

from riverhog_core.provenance_archive_read import CanonicalProvenanceArchiveReader


def prepare_archive_history(
    reader: CanonicalProvenanceArchiveReader,
    *,
    require_current: Callable[[], None],
    **storage_ports: Any,
) -> PreparedHistorySource:
    """Return the explicitly owned provider; caller retains and closes its original.

    ``reader`` must remain in its exact prepared/cached operation lifetime. This
    adapter grants no source permission, accepts no union or hidden job key, and
    shares the same Native program used by upload custody and compact discovery.
    """

    def structure(path: str) -> Iterator[bytes]:
        yield reader.structure_object(provenance_structure_object_id(path))

    return PreparedHistorySource(
        read_structure=structure,
        read_journal=lambda journal_id: reader.iter_journal_range(journal_id),
        require_current=require_current,
        member_role=COLLECTION_MEMBER_ROLE,
        **storage_ports,
    )
