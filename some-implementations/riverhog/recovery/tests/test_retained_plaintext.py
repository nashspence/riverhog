"""Reuse authenticated bytes without skipping current input or receiving checks."""

from __future__ import annotations

import shutil

import a_riverhog_recovery_tool._archive_io as archive_io
import pytest
from riverhog_age import encrypt_age_scrypt

pytestmark = pytest.mark.skipif(
    shutil.which("age") is None or shutil.which("age-plugin-batchpass") is None,
    reason="official age and age-plugin-batchpass are required",
)

_PASSPHRASE = "retained-plaintext-test-passphrase"
_CONTENT = b"authenticated history bytes"


@pytest.fixture
def source(tmp_path, monkeypatch):
    root = tmp_path / "archive"
    root.mkdir()
    (root / "object.age").write_bytes(encrypt_age_scrypt(_CONTENT, _PASSPHRASE, log_n=1))
    encrypted = archive_io.EncryptedArchive(
        root, passphrase=_PASSPHRASE, age_command="age", scratch=tmp_path / "scratch"
    )
    calls = []
    decrypt = archive_io.age_decrypt

    def observed(path, *args, **kwargs):
        calls.append(path.name)
        return decrypt(path, *args, **kwargs)

    monkeypatch.setattr(archive_io, "age_decrypt", observed)
    return encrypted, root, calls


def read(encrypted, path="object.age", maximum=None):
    maximum = len(_CONTENT) if maximum is None else maximum
    return b"".join(encrypted.iter_retained_plaintext(path, maximum=maximum))


def test_repeated_current_reads_decrypt_once(source):
    encrypted, _root, calls = source
    assert read(encrypted) == read(encrypted) == _CONTENT
    assert calls == ["object.age"]


@pytest.mark.parametrize("change", ["missing", "symlink", "ciphertext"])
def test_retained_bytes_do_not_substitute_for_current_archive_input(source, change):
    encrypted, root, calls = source
    assert read(encrypted) == _CONTENT
    path = root / "object.age"
    if change == "ciphertext":
        path.write_bytes(b"not authenticated age ciphertext")
    else:
        path.unlink()
        if change == "symlink":
            target = root / "replacement.age"
            target.write_bytes(encrypt_age_scrypt(_CONTENT, _PASSPHRASE, log_n=1))
            try:
                path.symlink_to(target)
            except OSError:
                pytest.skip("creating symbolic links is unavailable on this host")
    with pytest.raises(ValueError):
        read(encrypted)
    assert len(calls) == (2 if change == "ciphertext" else 1)


def test_new_authenticated_ciphertext_is_not_replaced_by_old_plaintext(source):
    encrypted, root, calls = source
    assert read(encrypted) == _CONTENT
    replacement = b"new exact history bytes"
    (root / "object.age").write_bytes(encrypt_age_scrypt(replacement, _PASSPHRASE, log_n=1))
    assert read(encrypted, maximum=64) == replacement
    assert calls == ["object.age", "object.age"]


@pytest.mark.parametrize("point", ["initial", "retained"])
def test_source_change_after_yield_is_a_failed_final_fence(source, point):
    encrypted, root, _calls = source
    if point == "retained":
        assert read(encrypted) == _CONTENT
    chunks = encrypted.iter_retained_plaintext("object.age", maximum=64)
    assert next(chunks) == _CONTENT
    (root / "object.age").write_bytes(encrypt_age_scrypt(b"changed", _PASSPHRASE, log_n=1))
    with pytest.raises(ValueError, match="changed during retained reading"):
        next(chunks)


def test_changed_original_stream_cannot_install_retained_bytes(source, monkeypatch):
    encrypted, root, calls = source
    path = root / "object.age"
    ciphertext = path.read_bytes()
    original = encrypted.iter_plaintext

    def changed(path_name):
        yield from original(path_name)
        path.write_bytes(encrypt_age_scrypt(b"changed", _PASSPHRASE, log_n=1))

    with monkeypatch.context() as patch:
        patch.setattr(encrypted, "iter_plaintext", changed)
        with pytest.raises(ValueError, match="changed during authenticated reading"):
            read(encrypted)
    path.write_bytes(ciphertext)
    assert read(encrypted) == _CONTENT
    assert calls == ["object.age", "object.age"]


@pytest.mark.parametrize("fault", ["body", "close"])
def test_failed_original_stream_does_not_install_retained_bytes(source, monkeypatch, fault):
    encrypted, _root, calls = source
    original = encrypted.iter_plaintext
    closed = []

    def interrupted(path):
        try:
            yield from original(path)
            if fault == "body":
                raise PermissionError("original read fence failed")
        finally:
            closed.append(path)
            if fault == "close":
                raise PermissionError("original read close failed")

    with monkeypatch.context() as patch:
        patch.setattr(encrypted, "iter_plaintext", interrupted)
        with pytest.raises(PermissionError, match="original read"):
            read(encrypted)
    assert closed == ["object.age"]
    assert read(encrypted) == _CONTENT
    assert calls == ["object.age", "object.age"]


@pytest.mark.parametrize("kind", ["bytes", "symlink"])
def test_retained_projection_cannot_replace_its_original_bytes(source, kind):
    encrypted, root, _calls = source
    assert read(encrypted) == _CONTENT
    retained = encrypted._retained_root / archive_io.sha256_file(root / "object.age")[1]
    if kind == "bytes":
        retained.write_bytes(retained.read_bytes()[:-1] + b"!")
    else:
        raw = retained.read_bytes()
        retained.unlink()
        target = root / "retained-copy"
        target.write_bytes(raw)
        try:
            retained.symlink_to(target)
        except OSError:
            pytest.skip("creating symbolic links is unavailable on this host")
    with pytest.raises(ValueError):
        read(encrypted)


@pytest.mark.parametrize("point", ["initial", "retained"])
def test_read_bound_is_not_bypassed_by_retention(source, point):
    encrypted, _root, calls = source
    if point == "retained":
        assert read(encrypted) == _CONTENT
    with pytest.raises(ValueError, match="bound"):
        read(encrypted, maximum=len(_CONTENT) - 1)
    assert len(calls) == 1


def test_retention_does_not_grant_another_key_access(source):
    encrypted, root, calls = source
    assert read(encrypted) == _CONTENT
    encrypted.passphrase = "different-test-key"
    with pytest.raises(ValueError, match="age decryption failed"):
        read(encrypted)
    other = archive_io.EncryptedArchive(
        root, passphrase="different-test-key", age_command="age", scratch=encrypted.scratch
    )
    with pytest.raises(ValueError, match="age decryption failed"):
        read(other)
    assert calls == ["object.age"] * 3


@pytest.mark.parametrize("count", [1, 17, 129])
def test_distinct_object_work_does_not_repeat_decryption_or_scan_the_retained_set(
    source, monkeypatch, count
):
    encrypted, root, calls = source
    source_octets = requested_octets = 0
    digest = archive_io.sha256_file

    def observed(path):
        nonlocal source_octets
        size, identity = digest(path)
        source_octets += size
        return size, identity

    monkeypatch.setattr(archive_io, "sha256_file", observed)
    for index in range(count):
        raw = _CONTENT + str(index).encode("ascii")
        path = root / f"object-{index}.age"
        ciphertext = encrypt_age_scrypt(raw, _PASSPHRASE, log_n=1)
        path.write_bytes(ciphertext)
        requested_octets += 2 * len(ciphertext)
        assert read(encrypted, path.name, maximum=64) == raw
        assert read(encrypted, path.name, maximum=64) == raw
    assert len(calls) == count
    # Entry and final fences, plus the first-decrypt capture check, visit only
    # the selected source. Retained population cannot multiply source-byte work.
    assert source_octets <= 3 * requested_octets
