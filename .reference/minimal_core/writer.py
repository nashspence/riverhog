"""Direct, all-off experimental publisher; no server/client execution dependency."""

from __future__ import annotations

import hashlib
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from dataset import Dataset, safe_name
from riverhog_canonical_json import canonical_json_bytes
from stream_io import AgeEncryptWriter, PublicationUncertain, durable_publish
from validation import validate_dataset

MAGIC = b"riverhog-minimal-core/1\n"


@dataclass(frozen=True)
class Options:
    upload_resume: bool = False
    progress: bool = False
    logging: bool = False

    def admit(self):
        values = (self.upload_resume, self.progress, self.logging)
        if any(type(value) is not bool for value in values):
            raise TypeError("optional-layer controls must be booleans")
        if any(values):
            raise NotImplementedError("this feasibility candidate implements only the all-off core")


ALL_OFF = Options()


def publish(
    source_root,
    inventory_path,
    expected_inventory_sha256,
    store,
    final_name,
    passphrase,
    *,
    options=ALL_OFF,
    log_n=18,
    allow_test_kdf=False,
):
    """Publish exact selected payload/provenance under local-operator authority.

    The caller retains original sources until this call returns success. An
    interrupted unpublished stream cannot be resumed. The existing destination
    directory must be prepared and operator-owned. Its final names never replace
    prior publications. This local authority is not Riverhog application-key
    authorization, and the new archive representation requires explicit review.
    """
    started = time.perf_counter()
    cpu_started = time.process_time()
    options.admit()
    if len(safe_name(final_name)) != 1:
        raise ValueError("publication final name must be one path component")
    store = Path(store)
    store_fd = os.open(store, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    os.close(store_fd)
    staged = None
    uncertain = False
    timings = {}
    try:
        with Dataset(source_root) as dataset:
            tick = time.perf_counter()
            dataset.load_inventory(inventory_path, expected_sha256=expected_inventory_sha256)
            timings["input_index_seconds"] = time.perf_counter() - tick
            collection = dataset.collection
            tick = time.perf_counter()
            validation = validate_dataset(dataset)
            timings["semantic_validation_seconds"] = time.perf_counter() - tick
            descriptor, staged_name = tempfile.mkstemp(prefix=".unpublished-", dir=store)
            staged = Path(staged_name)
            with os.fdopen(descriptor, "wb", buffering=0) as sink:
                tick = time.perf_counter()
                encrypted = AgeEncryptWriter(
                    sink, passphrase, log_n=log_n, allow_test_kdf=allow_test_kdf
                )
                timings["key_setup_seconds"] = time.perf_counter() - tick
                tick = time.perf_counter()
                encrypted.write(MAGIC)
                header_hash = hashlib.sha256()
                records = 0
                object_bytes = 0
                for header in dataset.iter_headers():
                    raw = canonical_json_bytes(header)
                    framed = len(raw).to_bytes(4, "big") + raw
                    encrypted.write(framed)
                    header_hash.update(framed)
                    for chunk in dataset.read_chunks(header["name"]):
                        encrypted.write(chunk)
                    records += 1
                    object_bytes += header["bytes"]
                terminal = canonical_json_bytes(
                    {
                        "kind": "terminal",
                        "records": records,
                        "header_sha256": header_hash.hexdigest(),
                        "object_bytes": object_bytes,
                    }
                )
                encrypted.write(len(terminal).to_bytes(4, "big") + terminal)
                encrypted.finish()
                timings["stream_hash_encrypt_write_seconds"] = time.perf_counter() - tick
            actual_source_reads = dict(dataset.counts)
            tick = time.perf_counter()
        timings["input_index_receiving_seconds"] = time.perf_counter() - tick
        tick = time.perf_counter()
        try:
            sync = durable_publish(staged, store / final_name)
        except PublicationUncertain:
            uncertain = True
            raise
        timings["durable_publication_seconds"] = time.perf_counter() - tick
        staged = None
        result = {
            "status": "published",
            "format": "riverhog-minimal-core/1",
            "final_name": final_name,
            "ciphertext_sha256": encrypted.ciphertext_sha256,
            "ciphertext_bytes": encrypted.ciphertext_bytes,
            "plaintext_stream_bytes": encrypted.plaintext_bytes,
            "logical_object_bytes": object_bytes,
            "records": records,
            "artifact_set_sha256": collection["artifact_set_sha256"],
            "input_inventory_sha256": expected_inventory_sha256,
            "scrypt_log_n": log_n,
            "scrypt_calls_source_derived": 1,
            "age_chunks": encrypted.chunks,
            "max_crypto_buffer_bytes": encrypted.max_buffer_bytes,
            "source_reads": actual_source_reads,
            "validation": validation,
            "durability_calls": sync,
            "phases": timings,
            "options": {"upload_resume": False, "progress": False, "logging": False},
            "optional_layer_implementations": (
                "not constructed; enablement rejected by this candidate"
            ),
        }
        result["operation_seconds"] = time.perf_counter() - started
        result["process_cpu_seconds"] = time.process_time() - cpu_started
        return result
    finally:
        if staged is not None and not uncertain:
            staged.unlink(missing_ok=True)
