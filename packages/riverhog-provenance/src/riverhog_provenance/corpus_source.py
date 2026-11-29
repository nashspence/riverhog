"""Detached output facts from an exact, completely indexed Native source.

These views borrow their original corpus owner's lifetime. They do not admit
application custody, select effective semantic roots, or accept a whole corpus.
Every page receives its SQLite cursors before returning detached records.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_growth_contracts import (
    COUNT,
    OCTETS,
    SCALAR,
    Bound,
    Declaration,
    Dimension,
    Expression,
    declare_growth,
)
from riverhog_provenance_contracts import require_canonical_uuid_urn

from .constants import PROVENANCE_JOURNAL_ENTRY_BYTES_MAX
from .errors import JournalValidationCapacity, ProvenanceValidationError

if TYPE_CHECKING:
    from .corpus import CanonicalCorpusValidator, HistoricalAssertion


@dataclass(frozen=True, slots=True)
class CorpusEntryFact:
    """Original entry identity and checked header fields, without its body."""

    entry: dict[str, str]
    entry_kind: str
    recorded_at: str


@dataclass(frozen=True, slots=True)
class CorpusAssertionFact:
    """An original assertion and its state at the explicitly selected prefix."""

    row: dict[str, Any]
    entry: dict[str, str]
    effective: bool
    canonical_json: bytes
    retired_sequence: str | None


@dataclass(frozen=True, slots=True)
class CorpusDocumentaryReference:
    """One original reference incidence, including assertions later retired."""

    entry: dict[str, str]
    position: int
    reference: dict[str, Any]


@dataclass(frozen=True, slots=True)
class CorpusSourcePage[Row, Cursor]:
    """Detached bounded records; continuation carries no source authority."""

    rows: tuple[Row, ...]
    after: Cursor | None
    complete: bool
    admitted_octets: int


def _budget(row_budget: int, byte_budget: int) -> None:
    if type(row_budget) is not int or row_budget < 1:
        raise ValueError("source fact row budget must be positive")
    if type(byte_budget) is not int or byte_budget < 1:
        raise ValueError("source fact byte budget must be positive")


def _sequence(value: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or not value.isascii()
        or not value.isdecimal()
        or (len(value) > 1 and value[0] == "0")
    ):
        raise ValueError("source fact cursor requires a canonical sequence")
    return value


def _page_declaration(operation: str) -> Declaration:
    return Declaration(
        id=f"riverhog-provenance.completed-source-{operation.replace('_', '-')}.growth/v1",
        authority="riverhog-provenance",
        subjects=(f"riverhog_provenance.corpus_source.CorpusSnapshotView.{operation}",),
        scope="exact-completed-source-output-fact-page",
        starts_at="receive an exact source view and an explicit detached page admission",
        ends_at="return detached records after original query cursors have received",
        dimensions=(
            Dimension("row_budget", COUNT, "Maximum records admitted for this page."),
            Dimension("byte_budget", OCTETS, "Admitted original output field octets."),
        ),
        bounds=(
            Bound(
                "returned_rows",
                COUNT,
                "upper",
                Expression("dimension", name="row_budget"),
                "A page emits at most its explicitly admitted row count.",
            ),
            Bound(
                "admitted_output_octets",
                OCTETS,
                "upper",
                Expression("dimension", name="byte_budget"),
                "Metadata sizes admit each output before its payload query.",
            ),
            Bound(
                "sql_statements",
                COUNT,
                "upper",
                Expression(
                    "sum",
                    terms=(
                        Expression("constant", value=6, unit=COUNT),
                        Expression(
                            "product",
                            terms=(
                                Expression("constant", value=2, unit=SCALAR),
                                Expression("dimension", name="row_budget"),
                            ),
                        ),
                    ),
                ),
                "Six source/snapshot fence queries and at most two queries per row slot.",
            ),
            Bound(
                "source_frame_reads",
                COUNT,
                "equal",
                Expression("constant", value=0, unit=COUNT),
                "Entry bodies and non-output documentary bytes are not fetched.",
            ),
        ),
        conditions=(
            "The original corpus contains the exact complete independently admitted Native source.",
            "Original assertion and reference-origin range indexes retain their source ordering.",
            "The caller owns current custody and the original corpus lifetime.",
        ),
        invariants=(
            "Original assertions and references survive retraction at their original positions.",
            "A failed byte admission never fetches an oversized payload or omits it as complete.",
            "Source extension, original owner close or changed source revision invalidates views.",
            "Source facts do not register semantic roots or accept global corpus obligations.",
        ),
        limitations=(
            "Whole iterator fences, required output across distinct prefixes and source ingest "
            "are separately charged.",
            "Database seeks, physical I/O, metadata widths and decoding require composition.",
        ),
    )


class CorpusSourceView:
    """Complete source-index facts under a caller's independent current admission.

    The complete endpoint, the corpus source revision and original owner must
    remain unchanged. A selected prefix cannot replace the caller's independently
    admitted complete endpoint. Closing the view receives no parent resource;
    only its original corpus closes the
    underlying storage. Retaining this object never retains a Session or lease.
    """

    def __init__(
        self, corpus: CanonicalCorpusValidator, source_anchor: HistoryJournalAnchor
    ) -> None:
        self._corpus = corpus
        self._source_anchor = source_anchor
        self._revision = corpus._source_revision
        self._closed = False
        self.require_current()

    @property
    def source_anchor(self) -> HistoryJournalAnchor:
        return self._source_anchor

    def _require_alive(self) -> None:
        if self._closed:
            raise RuntimeError("completed source view is closed")
        self._corpus._require_open()
        if self._revision != self._corpus._source_revision:
            raise ProvenanceValidationError("completed source view changed its source revision")

    def require_current(self) -> None:
        self._require_alive()
        self._corpus.require_source_endpoint(self.source_anchor)
        if self._corpus._source_read(
            "SELECT 1 FROM source_entry_facts WHERE journal=? AND sequence=?",
            (self.source_anchor.journal_id, str(self.source_anchor.through_sequence)),
        ) != (1,):
            raise ProvenanceValidationError("completed source output facts are incomplete")

    def __enter__(self) -> CorpusSourceView:
        self.require_current()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._closed = True

    def snapshot(self, anchor: HistoryJournalAnchor) -> CorpusSnapshotView:
        self.require_current()
        return CorpusSnapshotView(self, anchor)

    def reference_anchor(self, reference: Mapping[str, Any]) -> HistoryJournalAnchor:
        self.require_current()
        if reference.get("journal_id") != self.source_anchor.journal_id:
            raise ProvenanceValidationError("documentary point names another completed source")
        result = self._corpus.reference_anchor(reference)
        self.require_current()
        return result

    def documentary_references(
        self,
        *,
        after_sequence: int = -1,
        row_budget: int = 64,
        byte_budget: int = PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
    ) -> Iterator[CorpusDocumentaryReference]:
        """Stream original incidence once, with its introducing entry position."""
        yield from self.snapshot(self.source_anchor).documentary_references(
            after_sequence=after_sequence, row_budget=row_budget, byte_budget=byte_budget
        )

    def fork_anchor(self) -> HistoryJournalAnchor | None:
        self.require_current()
        found = self._corpus._source_read(
            "SELECT anchor FROM source_forks WHERE journal=?", (self.source_anchor.journal_id,)
        )
        result = None if found is None else HistoryJournalAnchor.from_mapping(json.loads(found[0]))
        self.require_current()
        return result


class CorpusSnapshotView:
    """Exact historical output facts, distinct from selected-corpus acceptance.

    Native admitted every indexed source frame before publishing its header.
    Original rows use their half-open birth/retirement interval for the selected
    effective bit. No source frame or non-output documentary body is replayed.
    A caller must separately register its intended semantic roots and complete
    corpus validation; documentary dependencies never select those roots here.
    """

    def __init__(self, source: CorpusSourceView, anchor: HistoryJournalAnchor) -> None:
        if not isinstance(anchor, HistoryJournalAnchor):
            raise TypeError("snapshot facts require an exact history journal anchor")
        if anchor.journal_id != source.source_anchor.journal_id:
            raise ProvenanceValidationError("snapshot facts name another completed source")
        self._source, self._anchor = source, anchor
        self._closed = False
        self.require_current()

    @property
    def source(self) -> CorpusSourceView:
        return self._source

    @property
    def anchor(self) -> HistoryJournalAnchor:
        return self._anchor

    def _require_alive(self) -> None:
        if self._closed:
            raise RuntimeError("snapshot fact view is closed")
        self.source._require_alive()

    def require_current(self) -> None:
        self._require_alive()
        self.source.require_current()
        self.source._corpus._check_source_anchor(self.anchor)

    def __enter__(self) -> CorpusSnapshotView:
        self.require_current()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._closed = True

    @property
    def entry_count(self) -> int:
        self.require_current()
        return self.anchor.through_sequence + 1

    @property
    def assertion_count(self) -> int:
        self.require_current()
        found = self.source._corpus._source_read(
            "SELECT assertion_count FROM source_entry_facts WHERE journal=? AND sequence=?",
            (self.anchor.journal_id, str(self.anchor.through_sequence)),
        )
        if found is None:
            raise ProvenanceValidationError("snapshot original assertion count is absent")
        result = int(_sequence(found[0]))
        self.require_current()
        return result

    def entries(self, *, start: int = 0, limit: int = 128) -> tuple[CorpusEntryFact, ...]:
        """Return one existing catalog-sized range of exact entry header facts."""
        self.require_current()
        if type(start) is not int or start < 0 or type(limit) is not int or not 1 <= limit <= 128:
            raise ValueError("snapshot entry page bounds are invalid")
        rows = []
        for ordinal in range(start, min(start + limit, self.anchor.through_sequence + 1)):
            found = self.source._corpus._source_read(
                "SELECT e.reference,f.kind,f.recorded_at FROM entries e "
                "JOIN source_entry_facts f ON f.journal=e.journal AND f.sequence=e.sequence "
                "WHERE e.journal=? AND e.sequence=?",
                (self.anchor.journal_id, str(ordinal)),
            )
            if found is None:
                raise ProvenanceValidationError("snapshot entry facts are incomplete")
            entry = json.loads(found[0])
            if entry["sequence"] != str(ordinal):
                raise ProvenanceValidationError("snapshot entry facts changed their position")
            rows.append(CorpusEntryFact(entry, found[1], found[2]))
        self.require_current()
        return tuple(rows)

    @declare_growth(_page_declaration("assertion_page"))
    def assertion_page(
        self,
        *,
        after: tuple[str, str] | None = None,
        row_budget: int = 64,
        byte_budget: int = PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
    ) -> CorpusSourcePage[CorpusAssertionFact, tuple[str, str]]:
        """Read original assertion output, admitting its bytes before fetching."""
        _budget(row_budget, byte_budget)
        self.require_current()
        if after is not None:
            if not isinstance(after, tuple) or len(after) != 2:
                raise ValueError("snapshot assertion cursor is invalid")
            _sequence(after[0])
            require_canonical_uuid_urn(after[1])
        rows: list[CorpusAssertionFact] = []
        admitted, complete, cursor = 0, False, after
        through = str(self.anchor.through_sequence)
        corpus = self.source._corpus
        for _ in range(row_budget):
            lower = (0, "", "") if cursor is None else (len(cursor[0]), *cursor)
            found = corpus._source_read(
                "SELECT a.sequence,a.assertion,a.object,a.type,a.retired,"
                "length(a.entry),length(p.value) FROM assertions a "
                "INDEXED BY original_source_assertions "
                "JOIN assertion_payloads p ON p.journal=a.journal AND p.assertion=a.assertion "
                "WHERE a.journal=? AND (a.sequence_width,a.sequence)<=(?,?) "
                "AND (a.sequence_width,a.sequence,a.assertion)>(?,?,?) "
                "ORDER BY a.sequence_width,a.sequence,a.assertion LIMIT 1",
                (self.anchor.journal_id, len(through), through, *lower),
            )
            if found is None:
                complete = True
                break
            born, identity, object_id, kind, retired, entry_size, value_size = found
            size = entry_size + value_size + (0 if retired is None else len(retired))
            if size > byte_budget - admitted:
                if not rows:
                    raise JournalValidationCapacity(
                        "next original assertion exceeds admitted source fact byte budget"
                    )
                break
            encoded = corpus._source_read(
                "SELECT substr(a.entry,1,?),substr(p.value,1,?) FROM assertions a "
                "JOIN assertion_payloads p ON p.journal=a.journal AND p.assertion=a.assertion "
                "WHERE a.journal=? AND a.assertion=? AND length(a.entry)=? AND length(p.value)=?",
                (
                    entry_size,
                    value_size,
                    self.anchor.journal_id,
                    identity,
                    entry_size,
                    value_size,
                ),
            )
            if encoded is None:
                raise ProvenanceValidationError("original assertion changed its source facts")
            entry, value = json.loads(encoded[0]), json.loads(encoded[1])
            if (
                entry["sequence"] != born
                or value["assertion_id"] != identity
                or value["id"] != object_id
                or value["type"] != kind
            ):
                raise ProvenanceValidationError("original assertion differs from source metadata")
            effective = retired is None or (len(retired), retired) > (len(through), through)
            rows.append(CorpusAssertionFact(value, entry, effective, encoded[1], retired))
            admitted += size
            cursor = born, identity
        self.require_current()
        return CorpusSourcePage(tuple(rows), cursor, complete, admitted)

    def assertions(
        self,
        *,
        row_budget: int = 64,
        byte_budget: int = PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
    ) -> Iterator[CorpusAssertionFact]:
        after = None
        while True:
            page = self.assertion_page(after=after, row_budget=row_budget, byte_budget=byte_budget)
            for row in page.rows:
                self._require_alive()
                yield row
            if page.complete:
                self.require_current()
                return
            after = page.after

    def historical_assertion(
        self, object_id: str, *, byte_budget: int
    ) -> HistoricalAssertion | None:
        self.require_current()
        result = self.source._corpus.historical_assertion(
            self.anchor, object_id, byte_budget=byte_budget
        )
        self.require_current()
        return result

    @declare_growth(_page_declaration("documentary_page"))
    def documentary_page(
        self,
        *,
        after: tuple[str, int] | None = None,
        after_sequence: int = -1,
        row_budget: int = 64,
        byte_budget: int = PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
    ) -> CorpusSourcePage[CorpusDocumentaryReference, tuple[str, int]]:
        """Return original incidences introduced no later than this exact prefix."""
        _budget(row_budget, byte_budget)
        self.require_current()
        if type(after_sequence) is not int or after_sequence < -1:
            raise ValueError("documentary sequence boundary is invalid")
        if after is not None:
            if (
                not isinstance(after, tuple)
                or len(after) != 2
                or type(after[1]) is not int
                or after[1] < 0
            ):
                raise ValueError("documentary reference cursor is invalid")
            _sequence(after[0])
        rows: list[CorpusDocumentaryReference] = []
        admitted, complete, cursor = 0, False, after
        through = str(self.anchor.through_sequence)
        since = (0, "") if after_sequence == -1 else (len(str(after_sequence)), str(after_sequence))
        corpus = self.source._corpus
        lower: tuple[int | str, ...]
        for _ in range(row_budget):
            if cursor is None or (len(cursor[0]), cursor[0]) <= since:
                predicate, lower = "(r.width,r.sequence)>(?,?)", since
            else:
                predicate = "(r.width,r.sequence,r.position)>(?,?,?)"
                lower = len(cursor[0]), *cursor
            found = corpus._source_read(
                "SELECT r.sequence,r.position,length(r.value),length(e.reference) "
                "FROM source_reference_origins r JOIN entries e "
                "ON e.journal=r.journal AND e.sequence=r.sequence "
                "WHERE r.journal=? AND (r.width,r.sequence)<=(?,?) "
                "AND " + predicate + " "
                "ORDER BY r.width,r.sequence,r.position LIMIT 1",
                (self.anchor.journal_id, len(through), through, *lower),
            )
            if found is None:
                complete = True
                break
            born, position, value_size, entry_size = found
            size = value_size + entry_size
            if size > byte_budget - admitted:
                if not rows:
                    raise JournalValidationCapacity(
                        "next documentary reference exceeds admitted source fact byte budget"
                    )
                break
            encoded = corpus._source_read(
                "SELECT substr(r.value,1,?),substr(e.reference,1,?) "
                "FROM source_reference_origins r JOIN entries e "
                "ON e.journal=r.journal AND e.sequence=r.sequence "
                "WHERE r.journal=? AND r.width=? AND r.sequence=? AND r.position=? "
                "AND length(r.value)=? AND length(e.reference)=?",
                (
                    value_size,
                    entry_size,
                    self.anchor.journal_id,
                    len(born),
                    born,
                    position,
                    value_size,
                    entry_size,
                ),
            )
            if encoded is None:
                raise ProvenanceValidationError("documentary reference changed its source facts")
            reference, entry = json.loads(encoded[0]), json.loads(encoded[1])
            if entry["sequence"] != born:
                raise ProvenanceValidationError("documentary reference origin changed")
            rows.append(CorpusDocumentaryReference(entry, position, reference))
            admitted += size
            cursor = born, position
        self.require_current()
        return CorpusSourcePage(tuple(rows), cursor, complete, admitted)

    def documentary_references(
        self,
        *,
        after_sequence: int = -1,
        row_budget: int = 64,
        byte_budget: int = PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
    ) -> Iterator[CorpusDocumentaryReference]:
        after = None
        while True:
            page = self.documentary_page(
                after=after,
                after_sequence=after_sequence,
                row_budget=row_budget,
                byte_budget=byte_budget,
            )
            for row in page.rows:
                self._require_alive()
                yield row
            if page.complete:
                self.require_current()
                return
            after = page.after

    def documentary_incidence(
        self,
        *,
        after_sequence: int = -1,
        row_budget: int = 64,
        byte_budget: int = PROVENANCE_JOURNAL_ENTRY_BYTES_MAX,
    ) -> Iterator[tuple[int, dict[str, Any]]]:
        """Stream an original entry interval for shared dependency construction."""
        for fact in self.documentary_references(
            after_sequence=after_sequence, row_budget=row_budget, byte_budget=byte_budget
        ):
            yield int(fact.entry["sequence"]), fact.reference

    def dependency_anchors(self) -> Iterator[HistoryJournalAnchor]:
        """Resolve original addresses; foreign current custody remains caller-owned."""
        for incidence in self.documentary_references():
            yield self.source._corpus.reference_anchor(incidence.reference)
        parent = self.fork_anchor()
        if parent is not None:
            yield parent

    def fork_anchor(self) -> HistoryJournalAnchor | None:
        self.require_current()
        return self.source.fork_anchor()


__all__ = [
    "CorpusAssertionFact",
    "CorpusDocumentaryReference",
    "CorpusEntryFact",
    "CorpusSnapshotView",
    "CorpusSourcePage",
    "CorpusSourceView",
]
