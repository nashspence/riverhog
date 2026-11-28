"""Bounded standard-age streams and local immutable publication for the experiment.

Uses the audited Riverhog age implementation without exporting resumable state.
The filesystem helper assumes an application-owned local POSIX directory; it is
not a remote provider protocol or a power-loss qualification of the host.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import stat
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import BinaryIO

from riverhog_age import (
    CHUNK_SIZE,
    AgeFormatError,
    ResumableAgeScryptSession,
    iter_decrypt_age_scrypt,
)


class AgeEncryptWriter:
    """A forward-only sink retaining at most one 64 KiB plaintext chunk.

    Call finish exactly once after all plaintext has been supplied. A full last
    chunk must be retained until another byte arrives, since age does not permit
    an extra empty final chunk for a nonempty payload. flush does not finalize.
    This object never closes its caller-owned sink or emits resumable state.
    """

    def __init__(
        self,
        sink: BinaryIO,
        passphrase: str | bytes,
        *,
        log_n: int = 18,
        allow_test_kdf: bool = False,
    ):
        if type(log_n) is not int or not 1 <= log_n <= 22:
            raise ValueError("unsupported scrypt work factor")
        if log_n != 18 and not allow_test_kdf:
            raise ValueError("nonproduction KDF requires explicit test opt-in")
        self.sink = sink
        self.session = ResumableAgeScryptSession.create(passphrase, log_n=log_n)
        self._buffer = bytearray()
        self._hash = hashlib.sha256()
        self._finished = False
        self._failed = False
        self.plaintext_bytes = 0
        self.ciphertext_bytes = 0
        self.chunks = 0
        self.max_buffer_bytes = 0
        self._emit(self.session.age_prefix)

    @property
    def ciphertext_sha256(self) -> str:
        return self._hash.hexdigest()

    def _require_writable(self) -> None:
        if self._failed or self._finished:
            raise ValueError("age stream is already finalized or failed")

    def _emit(self, data: bytes) -> None:
        view = memoryview(data)
        try:
            while view:
                written = self.sink.write(view)
                if type(written) is not int or written <= 0 or written > len(view):
                    raise OSError("ciphertext sink made no valid write progress")
                self._hash.update(view[:written])
                self.ciphertext_bytes += written
                view = view[written:]
        except BaseException:
            self._failed = True
            raise

    def _emit_chunk(self, *, final: bool) -> None:
        try:
            self._emit(self.session.encrypt_chunk(self.chunks, bytes(self._buffer), final=final))
            self.chunks += 1
            self._buffer.clear()
        except BaseException:
            self._failed = True
            raise

    def write(self, data: bytes | bytearray | memoryview) -> int:
        self._require_writable()
        view = memoryview(data).cast("B")
        size = len(view)
        while view:
            if len(self._buffer) == CHUNK_SIZE:
                self._emit_chunk(final=False)
            take = min(CHUNK_SIZE - len(self._buffer), len(view))
            self._buffer.extend(view[:take])
            self.plaintext_bytes += take
            self.max_buffer_bytes = max(self.max_buffer_bytes, len(self._buffer))
            view = view[take:]
        return size

    def tell(self) -> int:
        return self.plaintext_bytes

    def flush(self) -> None:
        self.sink.flush()

    def finish(self) -> None:
        self._require_writable()
        self._emit_chunk(final=True)
        self._finished = True
        try:
            self.sink.flush()
        except BaseException:
            self._failed = True
            raise


_SCRYPT_HEADER = re.compile(
    rb"age-encryption\.org/v1\n"
    rb"-> scrypt [A-Za-z0-9+/]{22} ([1-9][0-9]?)\n"
    rb"[A-Za-z0-9+/]{43}\n"
    rb"--- [A-Za-z0-9+/]{43}\n"
)


def iter_decrypt_bounded(
    source: BinaryIO,
    passphrase: str | bytes,
    *,
    expected_log_n: int = 18,
    allow_test_kdf: bool = False,
    read_size: int = CHUNK_SIZE,
) -> Iterator[bytes]:
    """Admit the experiment's bounded single-scrypt header, then decrypt to EOF.

    The bounded header and exact expected KDF setting are resource admission.
    The existing decoder still authenticates header and every payload chunk.
    A consumer MUST exhaust this iterator: an early stop does not establish a
    valid final age tag and therefore cannot establish complete recovery.
    """
    if type(expected_log_n) is not int or not 1 <= expected_log_n <= 22:
        raise ValueError("unsupported expected work factor")
    if expected_log_n != 18 and not allow_test_kdf:
        raise ValueError("nonproduction KDF requires explicit test opt-in")
    if type(read_size) is not int or not 1 <= read_size <= CHUNK_SIZE:
        raise ValueError("read size must be between 1 and 65536 bytes")
    prefix = bytearray()
    while True:
        marker = prefix.find(b"\n--- ")
        end = prefix.find(b"\n", marker + 1) if marker >= 0 else -1
        if end >= 0:
            header = bytes(prefix[: end + 1])
            matched = _SCRYPT_HEADER.fullmatch(header)
            if matched is None or int(matched.group(1)) != expected_log_n:
                raise AgeFormatError("unsupported header or unexpected scrypt work factor")
            break
        if len(prefix) >= 512:
            raise AgeFormatError("age header exceeds the experiment's admitted size")
        part = source.read(min(read_size, 64, 512 - len(prefix)))
        if part is None:
            raise OSError("ciphertext source did not produce a blocking read result")
        if not part:
            raise AgeFormatError("age header is incomplete")
        prefix.extend(part)

    def ciphertext() -> Iterator[bytes]:
        yield bytes(prefix)
        while True:
            part = source.read(read_size)
            if part is None:
                raise OSError("ciphertext source did not produce a blocking read result")
            if not part:
                return
            yield part

    yield from iter_decrypt_age_scrypt(ciphertext(), passphrase)


class IteratorReader(io.RawIOBase):
    """Read bounded plaintext chunks, with explicit authenticated EOF receiving.

    read(-1) is intentionally rejected. Call drain after a container parser stops
    so the age decoder authenticates its final chunk. drain only validates the
    encryption stream; the caller must separately validate its archive grammar.
    """

    def __init__(self, chunks: Iterable[bytes], *, max_read: int = 1 << 20):
        super().__init__()
        if type(max_read) is not int or max_read <= 0:
            raise ValueError("max_read must be a positive integer")
        self._chunks = iter(chunks)
        self._pending = memoryview(b"")
        self._max_read = max_read
        self.exhausted = False
        self.bytes_received = 0
        self.max_pending_bytes = 0

    def readable(self) -> bool:
        return True

    def _advance(self) -> None:
        while not self._pending and not self.exhausted:
            try:
                chunk = next(self._chunks)
            except StopIteration:
                self.exhausted = True
                return
            if len(chunk) > CHUNK_SIZE:
                raise ValueError("plaintext generator violated the bounded chunk contract")
            self._pending = memoryview(chunk)
            self.max_pending_bytes = max(self.max_pending_bytes, len(chunk))

    def readinto(self, buffer: bytearray | memoryview) -> int:
        self._checkClosed()
        target = memoryview(buffer).cast("B")
        if len(target) > self._max_read:
            raise ValueError("read request exceeds the configured bounded buffer")
        total = 0
        while total < len(target):
            self._advance()
            if self.exhausted:
                break
            take = min(len(target) - total, len(self._pending))
            target[total : total + take] = self._pending[:take]
            self._pending = self._pending[take:]
            total += take
        self.bytes_received += total
        return total

    def read(self, size: int = -1) -> bytes:
        if type(size) is not int or size < 0 or size > self._max_read:
            raise ValueError("read requires an explicit bounded byte count")
        out = bytearray(size)
        used = self.readinto(out)
        return bytes(out[:used])

    def drain(self) -> int:
        drained = 0
        while True:
            data = self.read(min(CHUNK_SIZE, self._max_read))
            if not data:
                return drained
            drained += len(data)


class PublicationUncertain(OSError):
    """Publication became visible, but completion was not durably acknowledged.

    The caller must retain the final name and any input custody. It must not
    report either success or definite absence, nor remove a possibly published
    archive as failure cleanup. Independent inspection can reconcile it later;
    this does not promise continuation of an unpublished upload.
    """


def fsync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable_publish(staged_file: Path, final_file: Path) -> dict[str, int]:
    """Seal a completed local file and publish one immutable no-replace name.

    Both paths must be in the same application-owned directory on a local POSIX
    filesystem. All ciphertext writers must already be closed. fsync the sealed
    file, atomically hard-link its final name without replacing existing data,
    remove staging, then fsync the directory before success. No directory entry
    is overwritten. After link succeeds, any error is explicitly uncertain.
    """
    staged_file, final_file = Path(staged_file), Path(final_file)
    if staged_file == final_file or staged_file.parent != final_file.parent:
        raise ValueError("publication requires distinct names in the same directory")
    descriptor = os.open(staged_file, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise ValueError("staged archive must be a regular file")
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    # A pre-existing immutable publication is never replaced, even on a retry.
    # An error after issuing a mutation is not proof that its effect is absent.
    try:
        os.link(staged_file, final_file, follow_symlinks=False)
    except FileExistsError:
        raise
    except BaseException as exc:
        raise PublicationUncertain(
            "link outcome is uncertain; retain possible final and original-source custody"
        ) from exc
    try:
        staged_file.unlink()
        fsync_directory(final_file.parent)
    except BaseException as exc:
        raise PublicationUncertain(
            "archive may be published; retain final name and original-source custody"
        ) from exc
    return {"file_fsync": 1, "directory_fsync": 1, "links": 1, "unlinks": 1}
