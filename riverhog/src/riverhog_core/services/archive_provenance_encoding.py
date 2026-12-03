"""One bounded metadata encoding original in the existing execution owners."""

from __future__ import annotations

import hashlib

from riverhog_age import encrypt_age_scrypt
from riverhog_protocol.errors import Conflict

from riverhog_core.archive_provenance import ArchiveProvenancePublication
from riverhog_core.services.archive_construction_retention import (
    ArchiveConstructionReservation,
    ArchiveConstructionRetention,
)
from riverhog_core.services.physical_execution import (
    PhysicalExecutionCompletion,
    PhysicalExecutionKey,
    PhysicalExecutionOccupied,
    PhysicalExecutionOwner,
)
from riverhog_core.throughput import TransferConcurrencyGate


class OriginalProvenanceEncoding:
    """Pure encoding grants no permission to publish or advance an archive.

    The containing finalizer installs this original before try_start. Its extra
    retained-object and physical charges use the service's existing owners.
    Actual joins and returned outcomes precede retiring either original charge.
    """

    def __init__(
        self,
        *,
        collection_id: int,
        construction_sha256: str,
        target_incarnation: str,
        publication: ArchiveProvenancePublication,
        passphrase: str,
        scrypt_log_n: int,
        execution: PhysicalExecutionOwner,
        retention: ArchiveConstructionRetention,
        derivation_gate: TransferConcurrencyGate,
    ) -> None:
        self._publication = publication
        self._passphrase = passphrase
        self._scrypt_log_n = scrypt_log_n
        self._execution = execution
        self._retention = retention
        self._gate = derivation_gate
        self._target = target_incarnation
        self._owner = object()
        scope = "\0".join(
            (
                "provenance-encoding",
                construction_sha256,
                publication.object_id,
                publication.plaintext_sha256,
            )
        )
        self._key = PhysicalExecutionKey(collection_id, hashlib.sha256(scope.encode()).hexdigest())
        self._reservation: ArchiveConstructionReservation | None = None
        self._attempted = False
        self._completion: PhysicalExecutionCompletion | None = None
        self._received = False
        self._discarded = False

    def try_start(self) -> bool:
        """Return a positive start or a definite refusal before encoding work."""
        if self._discarded or self._attempted or self._reservation is not None:
            raise Conflict("original provenance encoding submission was already attempted")
        if self._gate.capacity < 2:
            return False
        reservation = self._retention.try_retain(
            self._key, target_incarnation=self._target, owner=self._owner
        )
        if isinstance(reservation, str):
            return False
        self._reservation = reservation
        # A raised start acknowledgement keeps this exact original and its charge.
        self._attempted = True
        status = self._execution.try_submit(
            self._key,
            target_incarnation=self._target,
            terminal=False,
            owner=self._owner,
            identity=self._publication,
            work=self._encode,
        )
        if status in {"submitted", "retained"}:
            return True
        self._attempted = False
        if not self._retention.retire(reservation, owner=self._owner, wait=True):
            raise Conflict("original provenance encoding refusal is not retired")
        self._reservation = None
        return False

    def _encode(self) -> bytes:
        with self._gate.reserve(measure_timing=False):
            return encrypt_age_scrypt(
                self._publication.plaintext, self._passphrase, log_n=self._scrypt_log_n
            )

    def _receive(self, *, wait: bool) -> bool:
        if self._received:
            return True
        if not self._attempted:
            return False
        if self._completion is None:
            if not wait and self._execution.status(self._key) != "awaiting-join":
                return False
            try:
                self._completion = self._execution.join(
                    self._key, owner=self._owner, identity=self._publication, wait=wait
                )
                if self._completion is None:
                    return False
            except PhysicalExecutionOccupied:
                if not wait:
                    return False
                raise
        received = self._execution.collect(limit=1, owner=self._owner, wait=wait)
        if received:
            original = received[0]
            if (
                original.key != self._key
                or original.target_incarnation != self._target
                or original.identity is not self._publication
            ):
                raise Conflict("provenance encoding received another original")
        elif self._execution.status(self._key) != "untracked":
            return False
        # A previously retained actual join/outcome permits retry after a lost
        # collect reply. Absence alone never manufactures an original result.
        self._received = True
        return True

    def content(self) -> bytes:
        if self._discarded:
            raise Conflict("original provenance encoding was discarded")
        if not self._receive(wait=True):
            raise Conflict("original provenance encoding outcome is not received")
        assert self._completion is not None
        content = self._completion.result()
        if not isinstance(content, bytes):
            raise Conflict("original provenance encoding returned invalid content")
        return content

    def discard(self, *, wait: bool) -> bool:
        """The caller has consumed, or fenced and abandoned, this pure preparation."""
        if self._discarded:
            return True
        if self._reservation is None:
            return not self._attempted
        if not self._receive(wait=wait):
            return False
        if not self._retention.retire(self._reservation, owner=self._owner, wait=wait):
            return False
        self._reservation = None
        if self._completion is not None:
            self._completion.release_exception_frames()
        self._completion = None
        self._discarded = True
        return True
