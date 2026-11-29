"""Select documentary reference anchors within one current terminal corpus attempt."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from riverhog_archive_contracts import HistoryJournalAnchor
from riverhog_growth_contracts import (
    COUNT,
    OCTETS,
    Bound,
    Declaration,
    Dimension,
    Expression,
    declare_growth,
    growth_binding,
)
from riverhog_protocol.errors import Conflict
from riverhog_provenance import CanonicalCorpusValidator
from riverhog_provenance_contracts import ContractCatalog, ExternalReference
from sqlalchemy.orm import Session

from riverhog_core.services.upload_journal_result import (
    SealedJournalResultAdmission,
    prepare_upload_journal_result,
)


def _declaration() -> Declaration:
    dimensions: list[Dimension] = []
    bounds: list[Bound] = []
    for name, operation in (
        ("admission", prepare_upload_journal_result),
        ("current", SealedJournalResultAdmission.verify_current),
        ("endpoint", CanonicalCorpusValidator.require_source_endpoint),
        ("reference", CanonicalCorpusValidator.reference_anchor),
    ):
        declaration = growth_binding(operation).declaration
        dimensions.extend(
            Dimension(name + "_" + item.name, item.unit, item.meaning)
            for item in declaration.dimensions
        )
        bounds.extend(
            Bound(
                name + "_" + bound.metric,
                bound.unit,
                bound.relation,
                Expression(
                    "delegate",
                    name=name,
                    metric=bound.metric,
                    terms=(Expression("constant", value=1, unit=COUNT),),
                    arguments=tuple(
                        (item.name, Expression("dimension", name=name + "_" + item.name))
                        for item in declaration.dimensions
                    ),
                ),
                "One current complete source endpoint and one original documentary address.",
            )
            for bound in declaration.bounds
        )
    return Declaration(
        id="riverhog.upload-terminal-reference-anchor.growth/v1",
        authority="riverhog",
        subjects=(
            "riverhog_core.services.upload_terminal_reference.selected_upload_terminal_reference_anchor",
        ),
        scope="current-terminal-corpus-documentary-reference-prefix",
        starts_at="receive one required external reference in the current terminal transaction",
        ends_at="return its exact prefix after fresh sealed source and job checks",
        dimensions=tuple(dimensions),
        bounds=(
            *bounds,
            Bound(
                "catalog_statements",
                COUNT,
                "equal",
                Expression("constant", value=3, unit=COUNT),
                "Two current locked admission rows and one final source/job identity check.",
            ),
            Bound(
                "source_payload_octets",
                OCTETS,
                "equal",
                Expression("constant", value=0, unit=OCTETS),
                "Reuse the transaction's independently validated corpus source facts.",
            ),
            Bound(
                "native_result_openings",
                COUNT,
                "equal",
                Expression("constant", value=0, unit=COUNT),
                "No Native result, worker or workspace lease is acquired.",
            ),
        ),
        conditions=(
            "The finalizer retains its upload/control claim and current catalog transaction.",
            "That transaction populated the corpus from complete current sealed raw bytes.",
            "Supported source writers obey the upload/source locks and sealed-byte immutability.",
            "The callback and disposable corpus never outlive that transaction.",
        ),
        invariants=(
            "The complete current endpoint must equal the corpus's independently admitted source.",
            "Exact documentary address and source/job checks run on every callback.",
            "Cold raw validation, full history traversal and final corpus validation "
            "remain required.",
            "Failures discard this attempt; they do not create a cached success or resumed proof.",
        ),
        limitations=(
            "This is a point-selection bound, not complete publication or arbitrary "
            "history growth.",
            "Admission metadata does not detect arbitrary out-of-band payload mutation after the "
            "initial raw pass; immutability relies on the supported owner protocol.",
            "Catalog admission retains its existing indexed seeks and metadata-width costs; "
            "physical I/O, scheduling and elapsed time remain observations.",
        ),
    )


@declare_growth(
    _declaration(),
    delegates=(
        ("admission", prepare_upload_journal_result),
        ("current", SealedJournalResultAdmission.verify_current),
        ("endpoint", CanonicalCorpusValidator.require_source_endpoint),
        ("reference", CanonicalCorpusValidator.reference_anchor),
    ),
)
def selected_upload_terminal_reference_anchor(
    session: Session,
    collection_id: int,
    reference: Mapping[str, Any],
    *,
    catalog: ContractCatalog,
    corpus: CanonicalCorpusValidator,
) -> HistoryJournalAnchor:
    """Use only this transaction's exact raw-admitted documentary source facts.

    The owner keeps its source/job locks and complete raw barrier. Every call
    freshly checks current metadata and the complete indexed endpoint before
    reading the original address; global corpus validation still follows closure.
    """
    selected = ExternalReference.model_validate(reference).model_dump(mode="json")
    admission = prepare_upload_journal_result(
        session, collection_id, selected["journal_id"], catalog=catalog
    )
    corpus.require_source_endpoint(HistoryJournalAnchor.from_mapping(admission.anchor))
    anchor = corpus.reference_anchor(selected)
    if not admission.verify_current(session):
        raise Conflict("terminal reference source or validation job changed")
    return anchor
