from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from riverhog_age import decrypt_age_scrypt
from riverhog_core.archive_execution_tuning import ArchiveExecutionTuning
from riverhog_core.services import archive_provenance_encoding as encoding
from riverhog_core.services import physical_execution as physical
from riverhog_core.services.archive_construction_retention import ArchiveConstructionRetention
from riverhog_core.services.archive_provenance_encoding import OriginalProvenanceEncoding
from riverhog_core.services.physical_execution import PhysicalExecutionKey, PhysicalExecutionOwner
from riverhog_core.throughput import TransferConcurrencyGate
from riverhog_protocol.errors import Conflict

from tests.unit.test_archive_provenance_publication import _case


@contextmanager
def _encoding(monkeypatch, *, gate_capacity=2, **tuning_values):
    tuning = ArchiveExecutionTuning(**tuning_values)
    execution = PhysicalExecutionOwner(tuning)
    retention = ArchiveConstructionRetention(tuning)
    publication = _case("history")[0]
    calls = []
    encrypt = encoding.encrypt_age_scrypt

    def observed(content, passphrase, *, log_n):
        calls.append((content, log_n))
        return encrypt(content, passphrase, log_n=log_n)

    monkeypatch.setattr(encoding, "encrypt_age_scrypt", observed)
    original = OriginalProvenanceEncoding(
        collection_id=7,
        construction_sha256="a" * 64,
        target_incarnation="synthetic-target",
        publication=publication,
        passphrase="fixture",
        scrypt_log_n=1,
        execution=execution,
        retention=retention,
        derivation_gate=TransferConcurrencyGate(gate_capacity),
    )
    try:
        yield SimpleNamespace(
            original=original,
            execution=execution,
            retention=retention,
            publication=publication,
            calls=calls,
        )
    finally:
        execution.close()


def _probe(f):
    return f.retention.try_retain(
        PhysicalExecutionKey(8, "b" * 64), target_incarnation="synthetic-target", owner=f
    )


def test_encoding_retains_its_object_charge_after_actual_join_and_result_receiving(monkeypatch):
    with _encoding(monkeypatch, retained_constructions_per_target=1) as f:
        assert f.original.try_start()
        ciphertext = f.original.content()
        assert decrypt_age_scrypt(ciphertext, "fixture") == f.publication.plaintext
        assert f.calls == [(f.publication.plaintext, 1)]
        assert _probe(f) == "target-retention-capacity"
        assert not f.execution.has_unreceived_work()
        assert f.original.discard(wait=True) and f.original.discard(wait=False)
        reservation = _probe(f)
        assert not isinstance(reservation, str)
        assert f.retention.retire(reservation, owner=f)
        with pytest.raises(Conflict, match="discarded"):
            f.original.content()
        with pytest.raises(Conflict, match="already attempted"):
            f.original.try_start()


@pytest.mark.parametrize("capacity", ("gate", "retention", "physical"))
def test_capacity_refusal_performs_no_encoding_and_leaks_no_new_charge(monkeypatch, capacity):
    values = {"retained_constructions_per_target": 1, "forward_workers": 1}
    with _encoding(monkeypatch, gate_capacity=1 if capacity == "gate" else 2, **values) as f:
        reserved = _probe(f) if capacity == "retention" else None
        receiver = object()
        if capacity == "physical":
            assert (
                f.execution.try_submit(
                    PhysicalExecutionKey(8, "c" * 64),
                    target_incarnation="other-target",
                    terminal=False,
                    owner=receiver,
                    work=lambda: 42,
                )
                == "submitted"
            )
        assert not f.original.try_start()
        assert f.calls == [] and f.original.discard(wait=False)
        if reserved is not None:
            assert not isinstance(reserved, str)
            assert f.retention.retire(reserved, owner=f)
        reservation = _probe(f)
        assert not isinstance(reservation, str)
        assert f.retention.retire(reservation, owner=f)
        if capacity == "physical":
            f.execution.close()
            (completion,) = f.execution.collect(limit=1, owner=receiver)
            assert completion.result() == 42


@pytest.mark.parametrize("phase", ("join", "collect"))
def test_lost_physical_receiving_reply_reuses_the_original_encryption(monkeypatch, phase):
    with _encoding(monkeypatch) as f:
        assert f.original.try_start()
        method = getattr(f.execution, phase)
        fired = False

        def lost(*args, **kwargs):
            nonlocal fired
            result = method(*args, **kwargs)
            if not fired:
                fired = True
                raise OSError("injected original receiving reply loss")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(f.execution, phase, lost)
            with pytest.raises(OSError, match="reply loss"):
                f.original.content()
            content = f.original.content()
        assert fired and decrypt_age_scrypt(content, "fixture") == f.publication.plaintext
        assert f.calls == [(f.publication.plaintext, 1)]
        assert f.original.discard(wait=True)


def test_returned_future_never_permits_discard_before_actual_worker_exit(monkeypatch):
    published, release, joining = threading.Event(), threading.Event(), threading.Event()
    actual_thread = threading.Thread

    class RetainedThread(actual_thread):
        def run(self):
            super().run()
            published.set()
            assert release.wait(10), "fixture failed to release actual encoding exit"

    monkeypatch.setattr(physical, "Thread", RetainedThread)
    try:
        with _encoding(monkeypatch) as f:
            assert f.original.try_start() and published.wait(5)
            assert not f.original.discard(wait=False)

            def receive():
                joining.set()
                return f.original.content()

            with ThreadPoolExecutor(max_workers=1) as worker:
                result = worker.submit(receive)
                try:
                    assert joining.wait(5) and not result.done()
                finally:
                    release.set()
                content = result.result(timeout=5)
            assert decrypt_age_scrypt(content, "fixture") == f.publication.plaintext
            assert f.original.discard(wait=False)
    finally:
        release.set()


def test_failed_encoding_is_received_once_without_repeating_or_losing_the_error(monkeypatch):
    with _encoding(monkeypatch) as f:
        calls = []

        def fail(*args, **kwargs):
            calls.append(1)
            raise OSError("injected original encryption failure")

        monkeypatch.setattr(encoding, "encrypt_age_scrypt", fail)
        assert f.original.try_start()
        for _ in range(2):
            with pytest.raises(OSError, match="encryption failure"):
                f.original.content()
        assert calls == [1]
        assert f.original.discard(wait=True)


@pytest.mark.parametrize("started", (False, True))
def test_uncertain_thread_start_keeps_the_exact_original_and_its_charge(monkeypatch, started):
    actual_start = threading.Thread.start

    def lost(worker):
        if started:
            actual_start(worker)
        raise OSError("injected encoding startup acknowledgement loss")

    with _encoding(monkeypatch, retained_constructions_per_target=1) as f:
        monkeypatch.setattr(physical.Thread, "start", lost)
        with pytest.raises(OSError, match="startup acknowledgement"):
            f.original.try_start()
        assert _probe(f) == "target-retention-capacity"
        if started:
            content = f.original.content()
            assert decrypt_age_scrypt(content, "fixture") == f.publication.plaintext
            assert f.calls == [(f.publication.plaintext, 1)]
            assert f.original.discard(wait=True)
        else:
            assert not f.original.discard(wait=False)
            assert f.calls == []
