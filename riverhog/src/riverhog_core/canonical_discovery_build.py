"""Bounded catalog export from the operation's shared accepted history program."""

from __future__ import annotations

from riverhog_provenance.history_facts import HistoryFactProgram
from sqlalchemy.orm import Session

from riverhog_core.canonical_discovery_index import stage_history_fact_page


def stage_compact_program_page(
    session: Session, *, build_id: str, program: HistoryFactProgram, after: int = 0
) -> tuple[int, int]:
    """Export one latest-fact page after source facts have completely sealed.

    The sparse source ordinal is a position, never a count or an authority. The
    caller retains the original program and its current source borrower.
    """
    facts = program.completed_fact_page(after=after, limit=32)
    if not facts:
        return after, 0
    # Each original fact is admitted separately so one wide valid assertion
    # does not cause a page-size guess to reject unrelated neighboring facts.
    for fact in facts:
        stage_history_fact_page(session, build_id=build_id, facts=(fact,))
    return facts[-1].ordinal, len(facts)


__all__ = ["stage_compact_program_page"]
