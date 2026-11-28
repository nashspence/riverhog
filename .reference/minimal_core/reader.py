"""Independent direct reader: archive + secret + selected ciphertext identity.

Does not import the writer, server, client, upload journal, or catalog. It writes
only the caller-requested recovery output and disposable validation indexes.
No source directory, upload workspace, or database is accepted as an input.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import os
import shutil
import tempfile
import time
from pathlib import Path

from dataset import CHUNK, HEADER_MAX, Dataset, checked_header, safe_name
from riverhog_canonical_json import canonical_json_bytes
from stream_io import IteratorReader, PublicationUncertain, fsync_directory, iter_decrypt_bounded
from validation import validate_dataset

MAGIC = b"riverhog-minimal-core/1\n"


class HashingReader:
    def __init__(self, source):
        self.source = source
        self.digest = hashlib.sha256()
        self.bytes = 0

    def read(self, size):
        raw = self.source.read(size)
        self.digest.update(raw)
        self.bytes += len(raw)
        return raw


def _exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise ValueError("archive ended before the declared record completed")
    return data


def _publish_directory(staging, destination):
    """Linux no-replace rename; this research does not claim all-platform parity."""
    libc = ctypes.CDLL(None, use_errno=True)
    rename = getattr(libc, "renameat2", None)
    if rename is None:
        raise RuntimeError("this research reader requires Linux renameat2")
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    result = rename(-100, os.fsencode(staging), -100, os.fsencode(destination), 1)
    if result != 0:
        error = ctypes.get_errno()
        if error == errno.EEXIST:
            raise FileExistsError(error, "recovery destination already exists", str(destination))
        raise PublicationUncertain("recovery directory rename outcome is uncertain")
    try:
        fsync_directory(destination.parent)
    except BaseException as exc:
        raise PublicationUncertain(
            "recovered output is visible but durability is unconfirmed"
        ) from exc


def recover(
    archive_path,
    destination,
    passphrase,
    *,
    expected_ciphertext_sha256=None,
    expected_artifact_set_sha256=None,
    log_n=18,
    allow_test_kdf=False,
):
    started = time.perf_counter()
    cpu_started = time.process_time()
    if expected_ciphertext_sha256 is not None and (
        not isinstance(expected_ciphertext_sha256, str)
        or len(expected_ciphertext_sha256) != 64
        or any(c not in "0123456789abcdef" for c in expected_ciphertext_sha256)
    ):
        raise ValueError("selected ciphertext SHA-256 must be canonical if supplied")
    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError("recovery destination must be absent")
    parent_fd = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    os.close(parent_fd)
    staging = Path(tempfile.mkdtemp(prefix=".unverified-recovery-", dir=destination.parent))
    uncertain = False
    timings = {}
    counts = {"output_file_fsync": 0, "output_directory_fsync": 0, "output_bytes": 0}
    try:
        with Dataset(staging) as dataset:
            dataset.db.execute("CREATE TABLE output_dirs (name TEXT PRIMARY KEY, depth INTEGER)")
            dataset.db.execute("INSERT INTO output_dirs VALUES ('',0)")
            descriptor = os.open(archive_path, os.O_RDONLY | os.O_NOFOLLOW)
            tick = time.perf_counter()
            with os.fdopen(descriptor, "rb", buffering=0) as raw:
                source = HashingReader(raw)
                decoded = IteratorReader(
                    iter_decrypt_bounded(
                        source, passphrase, expected_log_n=log_n, allow_test_kdf=allow_test_kdf
                    )
                )
                if _exact(decoded, len(MAGIC)) != MAGIC:
                    raise ValueError("unsupported experimental archive format")
                timings["open_key_and_first_chunk_seconds"] = time.perf_counter() - tick
                tick = time.perf_counter()
                header_hash = hashlib.sha256()
                records = 0
                object_bytes = 0
                while True:
                    prefix = _exact(decoded, 4)
                    length = int.from_bytes(prefix, "big")
                    if not 1 <= length <= HEADER_MAX:
                        raise ValueError("archive header exceeds admitted size")
                    encoded = _exact(decoded, length)
                    header = json.loads(encoded)
                    if canonical_json_bytes(header) != encoded:
                        raise ValueError("archive header is not canonical JSON")
                    if header.get("kind") == "terminal":
                        if (
                            type(header.get("records")) is not int
                            or header["records"] < 0
                            or type(header.get("object_bytes")) is not int
                            or header["object_bytes"] < 0
                        ):
                            raise ValueError("archive terminal counts must be nonnegative integers")
                        expected = {
                            "kind": "terminal",
                            "records": records,
                            "header_sha256": header_hash.hexdigest(),
                            "object_bytes": object_bytes,
                        }
                        if header != expected:
                            raise ValueError(
                                "archive terminal does not commit the exact object sequence"
                            )
                        # A terminal record is not enough: receive/authenticate final age EOF.
                        if decoded.read(1) or not decoded.exhausted:
                            raise ValueError("archive has trailing plaintext after its terminal")
                        break
                    checked_header(header)
                    if records == 0 and (
                        header["kind"] != "collection" or header["name"] != "collection.json"
                    ):
                        raise ValueError("first archive record must be its collection authority")
                    dataset.add(header)
                    parts = safe_name(header["name"])
                    for depth in range(1, len(parts)):
                        relative = "/".join(parts[:depth])
                        (staging / relative).mkdir(mode=0o700, exist_ok=True)
                        dataset.db.execute(
                            "INSERT OR IGNORE INTO output_dirs VALUES (?,?)", (relative, depth)
                        )
                    remaining = header["bytes"]
                    digest = hashlib.sha256()
                    path = staging.joinpath(*parts)
                    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
                    with os.fdopen(fd, "wb", buffering=0) as output:
                        while remaining:
                            chunk = _exact(decoded, min(CHUNK, remaining))
                            digest.update(chunk)
                            remaining -= len(chunk)
                            view = memoryview(chunk)
                            while view:
                                wrote = output.write(view)
                                if not isinstance(wrote, int) or wrote <= 0:
                                    raise OSError("recovery output made no write progress")
                                view = view[wrote:]
                            counts["output_bytes"] += len(chunk)
                        if digest.hexdigest() != header["sha256"]:
                            raise ValueError("archive object fixity mismatch")
                        os.fsync(output.fileno())
                        counts["output_file_fsync"] += 1
                    records += 1
                    object_bytes += header["bytes"]
                    header_hash.update(prefix + encoded)
                if (
                    expected_ciphertext_sha256 is not None
                    and source.digest.hexdigest() != expected_ciphertext_sha256
                ):
                    raise ValueError("archive differs from selected ciphertext identity")
                timings["decrypt_hash_extract_sync_seconds"] = time.perf_counter() - tick
            dataset.db.commit()
            collection = dataset.collection
            if (
                expected_artifact_set_sha256 is not None
                and collection["artifact_set_sha256"] != expected_artifact_set_sha256
            ):
                raise ValueError("recovered collection differs from selected artifact set")
            tick = time.perf_counter()
            validation = validate_dataset(dataset)
            timings["semantic_validation_seconds"] = time.perf_counter() - tick
            tick = time.perf_counter()
            for (relative,) in dataset.db.execute(
                "SELECT name FROM output_dirs ORDER BY depth DESC,name"
            ):
                fsync_directory(staging / relative)
                counts["output_directory_fsync"] += 1
            timings["output_directory_sync_seconds"] = time.perf_counter() - tick
            input_reads = dict(dataset.counts)
            tick = time.perf_counter()
        timings["index_receiving_seconds"] = time.perf_counter() - tick
        tick = time.perf_counter()
        try:
            _publish_directory(staging, destination)
        except PublicationUncertain:
            uncertain = True
            raise
        timings["output_publication_seconds"] = time.perf_counter() - tick
        staging = None
        return {
            "status": "recovered",
            "artifact_set_sha256": collection["artifact_set_sha256"],
            "ciphertext_sha256": source.digest.hexdigest(),
            "selection": (
                "explicit-ciphertext-sha256"
                if expected_ciphertext_sha256 is not None
                else "selected-archive-authenticated-internal-authority"
            ),
            "ciphertext_bytes": source.bytes,
            "records": records,
            "logical_object_bytes": object_bytes,
            "scrypt_log_n": log_n,
            "scrypt_calls_source_derived": 1,
            "max_crypto_buffer_bytes": decoded.max_pending_bytes,
            "validation": validation,
            "validation_reads": input_reads,
            "durability_calls": {**counts, "output_parent_fsync": 1, "no_replace_renames": 1},
            "phases": timings,
            "operation_seconds": time.perf_counter() - started,
            "process_cpu_seconds": time.process_time() - cpu_started,
        }
    finally:
        if staging is not None and not uncertain:
            shutil.rmtree(staging)
