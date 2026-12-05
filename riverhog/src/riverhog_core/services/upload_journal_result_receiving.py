"""Original application receiving through partial admission and final Native readers."""

from __future__ import annotations

from collections.abc import Callable

from riverhog_provenance import JournalConstruction

from riverhog_core.services.upload_journal_result import UploadJournalResultOpening


class UploadJournalResultResources:
    """Three retained openings beneath the original bounded catalog actor.

    Warm journals, retired borrowers and a new opening share the same three
    grants. Receiving precedes removal; a retired borrower retains its exact
    opening until final storage, construction and namespace closure confirm.
    A returned handle whose storage already closed can return its grant before
    the next opening; unconfirmed final readers remain charged.
    """

    def __init__(self, construction_factory: Callable[[], JournalConstruction]) -> None:
        self._construction_factory = construction_factory
        self._openings: list[UploadJournalResultOpening] = []

    @property
    def pending(self) -> bool:
        return bool(self._openings)

    @property
    def capacity_available(self) -> bool:
        return len(self._openings) < 3

    def retain(self) -> UploadJournalResultOpening:
        self.receive_retired()
        if not self.capacity_available:
            raise BlockingIOError("original sealed result openings still occupy this catalog turn")
        original = UploadJournalResultOpening(self._construction_factory())
        self._openings.append(original)
        return original

    def receive(self, original: UploadJournalResultOpening) -> None:
        if original not in self._openings:
            raise ValueError("sealed result belongs to another original catalog turn")
        original.close()
        self._openings.remove(original)

    def retire(self, original: UploadJournalResultOpening) -> None:
        """Release a cache facade while retaining its independent reader custody."""
        if original not in self._openings:
            raise ValueError("sealed result belongs to another original catalog turn")
        if original.close_step():
            self._openings.remove(original)
        else:
            original._retired = True

    def receive_retired(self) -> None:
        for original in tuple(self._openings):
            received = original.result is not None and original.result.storage_received
            if (original._retired or received) and original.close_step():
                self._openings.remove(original)

    def close(self) -> None:
        while self._openings:
            original = self._openings[-1]
            original.close()
            self._openings.pop()
