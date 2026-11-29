from __future__ import annotations

from types import SimpleNamespace

import pytest
from riverhog_core import pack_upload, raw_upload, streaming_age, throughput

from tests.unit import test_pack_upload as pack_fixture
from tests.unit import test_raw_upload as raw_fixture


@pytest.mark.parametrize("kind", ["pack", "raw"])
@pytest.mark.parametrize("enabled", [False, True])
def test_upload_logging_selection_reaches_timing_producers(
    monkeypatch: pytest.MonkeyPatch, kind: str, enabled: bool
) -> None:
    timings = []
    clock_calls = 0

    def clock() -> float:
        nonlocal clock_calls
        assert enabled, "disabled logging still sampled an upload timing clock"
        clock_calls += 1
        return clock_calls / 1000

    def forbidden_record(*_args, **_kwargs):
        raise AssertionError("disabled logging still constructed a transfer timing record")

    owner = pack_upload if kind == "pack" else raw_upload
    for module in (owner, streaming_age, throughput):
        monkeypatch.setattr(module, "time", SimpleNamespace(perf_counter=clock))
    if not enabled:
        monkeypatch.setattr(owner, "TransferTiming", forbidden_record)

    content = b"exact source" * 8192
    if kind == "pack":
        plan = pack_fixture.plan_pack_volume(
            [pack_fixture._artifact("a" * 64, content)], sequence=0
        )
        store = pack_fixture.MemoryResumableStore()
        uploader = pack_upload.PackVolumeUploader(
            object_store=store,
            checkpoint_store=pack_fixture.MemoryCheckpointStore(),
            passphrase="archive passphrase",
            scrypt_log_n=1,
            timing_observer=timings.append if enabled else None,
        )
        relative_path = f"volumes/{plan.volume_id}.tar.age"
        state = uploader.prepare(plan=plan)
        checkpoint = uploader.open(
            collection_id=1,
            plan=plan,
            object_path="archives/" + relative_path,
            relative_path=relative_path,
            prepared_state=state,
        )
        checkpoint = uploader.upload_next_unit(
            plan=plan, checkpoint=checkpoint, payload_chunks=(content,)
        )
        receipt = uploader.sealed_receipt(plan=plan, checkpoint=checkpoint)
    else:
        plan = raw_fixture._plan(content)
        store = raw_fixture.MemoryResumableStore()
        uploader = raw_upload.RawVolumeUploader(
            object_store=store,
            checkpoint_store=raw_fixture.MemoryRawCheckpointStore(),
            passphrase="archive passphrase",
            scrypt_log_n=1,
            timing_observer=timings.append if enabled else None,
        )
        relative_path = f"volumes/{plan.volume_id}.bin.age"
        state = uploader.prepare(plan=plan)
        checkpoint = uploader.open(
            collection_id=1,
            plan=plan,
            object_path="archives/" + relative_path,
            relative_path=relative_path,
            prepared_state=state,
            target_part_plaintext_bytes=raw_fixture.ARCHIVE_UNIT_BYTES,
        )
        checkpoint = uploader.upload_next_unit(plan=plan, checkpoint=checkpoint, plaintext=content)
        receipt = uploader.sealed_receipt(checkpoint, plan=plan)

    assert checkpoint.completed is not None
    assert receipt.parts[0].plaintext_bytes == plan.plaintext_bytes
    assert store.objects["archives/" + relative_path][0]
    assert bool(timings) is enabled
    assert bool(clock_calls) is enabled
    if enabled:
        assert {item.operation for item in timings} == {
            kind + "_upload_prepare",
            kind + "_upload_open",
            kind + "_write_segment",
        }
