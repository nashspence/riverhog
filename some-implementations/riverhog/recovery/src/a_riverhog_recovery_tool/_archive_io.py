"""Bounded encrypted-object reads for independent offline recovery."""

from __future__ import annotations

import hashlib
import os
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path, PurePosixPath


def archive_file(root: Path, relative: str) -> Path:
    parts = PurePosixPath(relative).parts
    if (
        not relative
        or relative.startswith("/")
        or "\\" in relative
        or any(part in {"", ".", ".."} for part in parts)
        or str(PurePosixPath(relative)) != relative
    ):
        raise ValueError("archive object has an unsafe relative path")
    current = root
    for part in parts:
        current = current / part
        if current.is_symlink():
            raise ValueError(f"archive object traverses a symbolic link: {relative}")
    if not current.is_file():
        raise ValueError(f"archive object is missing: {relative}")
    return current


def sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    byte_count = 0
    with path.open("rb") as source:
        while chunk := source.read(8 * 1024 * 1024):
            byte_count += len(chunk)
            digest.update(chunk)
    return byte_count, digest.hexdigest()


def age_decrypt(source: Path, destination: Path, *, passphrase: str, command: str) -> None:
    """Use the official batchpass plugin without a command-line secret."""

    environment = os.environ.copy()
    environment.pop("AGE_PASSPHRASE", None)
    environment.pop("AGE_PASSPHRASE_FD", None)
    read_fd: int | None = None
    if os.name == "nt":
        environment["AGE_PASSPHRASE"] = passphrase
    else:
        read_fd, write_fd = os.pipe()
        try:
            os.write(write_fd, passphrase.encode("utf-8"))
        finally:
            os.close(write_fd)
        environment["AGE_PASSPHRASE_FD"] = str(read_fd)
    try:
        arguments = [command, "--decrypt", "-j", "batchpass", "-o", str(destination), str(source)]
        if read_fd is None:
            completed = subprocess.run(
                arguments, check=False, capture_output=True, text=True, env=environment
            )
        else:
            completed = subprocess.run(
                arguments,
                check=False,
                capture_output=True,
                text=True,
                env=environment,
                pass_fds=(read_fd,),
            )
    finally:
        if read_fd is not None:
            os.close(read_fd)
    if completed.returncode != 0 or not destination.is_file():
        raise ValueError(f"age decryption failed for {source.name}")


class EncryptedArchive:
    def __init__(self, root: Path, *, passphrase: str, age_command: str, scratch: Path) -> None:
        self.root = root
        self.passphrase = passphrase
        self.age_command = age_command
        self.scratch = scratch
        self.scratch.mkdir(parents=True, exist_ok=True)
        self._retained_binding: tuple[Path, str, str] | None = None
        self._retained_root: Path | None = None

    def decrypt_to(self, relative: str, destination: Path) -> Path:
        source = archive_file(self.root, relative)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            dir=destination.parent, prefix=".decrypt-", delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
        try:
            age_decrypt(
                source,
                temporary_path,
                passphrase=self.passphrase,
                command=self.age_command,
            )
            os.replace(temporary_path, destination)
        finally:
            temporary_path.unlink(missing_ok=True)
        return destination

    def read_bounded(self, relative: str, maximum: int) -> bytes:
        if maximum < 0:
            raise ValueError("archive read bound is invalid")
        with tempfile.TemporaryDirectory(dir=self.scratch, prefix=".read-") as directory:
            path = self.decrypt_to(relative, Path(directory) / "plaintext")
            if path.stat().st_size > maximum:
                raise ValueError(f"archive object exceeds its bound: {relative}")
            return path.read_bytes()

    def iter_retained_plaintext(self, relative: str, *, maximum: int) -> Iterator[bytes]:
        """Reuse authenticated bytes only while the complete ciphertext stays current.

        Retention belongs to this scratch attempt and never replaces the caller's
        format checks. Each read receives its current source and final fence;
        only the repeated age invocation is avoided. Memory holds one bounded
        object, while retained files grow with the distinct encrypted objects read.
        """
        if type(maximum) is not int or maximum < 0:
            raise ValueError("retained archive read bound is invalid")
        binding = self.root, self.passphrase, self.age_command
        if self._retained_binding != binding:
            self._retained_binding = binding
            self._retained_root = None
        before = sha256_file(archive_file(self.root, relative))
        if self._retained_root is None:
            self._retained_root = Path(tempfile.mkdtemp(prefix=".retained-", dir=self.scratch))
        if self._retained_root.is_symlink():
            raise ValueError("retained archive workspace is a symbolic link")
        retained = self._retained_root / before[1]
        if retained.exists() or retained.is_symlink():
            with archive_file(self._retained_root, before[1]).open("rb") as source:
                expected = source.read(32)
                raw = source.read(maximum + 1)
            if (
                len(expected) != 32
                or len(raw) > maximum
                or hashlib.sha256(raw).digest() != expected
            ):
                raise ValueError("retained authenticated archive bytes changed or exceed the bound")
        else:
            content = bytearray()
            chunks = self.iter_plaintext(relative)
            try:
                for chunk in chunks:
                    if type(chunk) is not bytes or len(content) + len(chunk) > maximum:
                        raise ValueError("archive object exceeds its retained read bound")
                    content.extend(chunk)
            finally:
                close = getattr(chunks, "close", None)
                if close is not None:
                    close()
            raw = bytes(content)
            if sha256_file(archive_file(self.root, relative)) != before:
                raise ValueError("encrypted archive object changed during authenticated reading")
            # A disposable checksum is not archive authority. It detects damaged
            # retained bytes before the format owner repeats its original checks.
            with retained.open("xb") as output:
                output.write(hashlib.sha256(raw).digest())
                output.write(raw)
        try:
            yield raw
        finally:
            if sha256_file(archive_file(self.root, relative)) != before:
                raise ValueError("encrypted archive object changed during retained reading")

    def iter_plaintext(self, relative: str) -> Iterator[bytes]:
        with tempfile.TemporaryDirectory(dir=self.scratch, prefix=".stream-") as directory:
            path = self.decrypt_to(relative, Path(directory) / "plaintext")
            with path.open("rb") as source:
                while chunk := source.read(8 * 1024 * 1024):
                    yield chunk


__all__ = ["EncryptedArchive", "age_decrypt", "archive_file", "sha256_file"]
