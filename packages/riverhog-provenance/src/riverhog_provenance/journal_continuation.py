"""Owner-authorized reuse of an exactly accepted finite journal prefix."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from .graph_certificates import JournalGraphCertificateBinding
from .replay_binding import JournalReplayBinding


@dataclass(frozen=True, slots=True)
class JournalValidationPredecessor:
    """Exact accepted lineage, distinct from the next source's fresh authority.

    This is a trusted owner port, not a caller-supplied checkpoint. The owner
    retains the old source and certificate bindings from its successful native
    outcome. ``verify_current`` must establish that this accepted prefix is an
    immutable prefix of the newly authorized finite source in the same owned
    directory. It must also establish receipt of every original Session,
    borrowed reader, construction and workspace lease before rebinding, and
    current claim, worker and directory-construction fences for the new attempt.
    The old attempt need not and must not be presented as current authority.

    Native independently matches these pins to its completed private state.
    The port grants no restart or recovery promise and cannot adopt an
    unfinished, missing, foreign or merely client-asserted prefix.
    """

    attempt_id: str
    worker_epoch: int
    source: JournalReplayBinding
    certificates: JournalGraphCertificateBinding | None
    verify_current: Callable[[], bool]

    def __post_init__(self) -> None:
        if type(self.source) is not JournalReplayBinding:
            raise TypeError("continuation requires an exact previous source binding")
        if self.certificates is not None and self.certificates.source != self.source:
            raise ValueError("previous graph certificate belongs to another finite source")
        if type(self.worker_epoch) is not int or self.worker_epoch < 0:
            raise ValueError("continuation requires the previous nonnegative worker epoch")
        if not callable(self.verify_current):
            raise TypeError("continuation requires its current owner verification port")
