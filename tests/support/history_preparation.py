"""Exact bounded preparation transport for small in-process API fixtures."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace

from riverhog_archive_contracts import provenance_structure_identity
from riverhog_protocol.history_preparation import (
    HISTORY_PREPARATION_CHUNK_BYTES,
    HISTORY_PREPARATION_FORMAT,
    encode_history_preparation,
    history_preparation_bytes,
)
from riverhog_provenance import validate_journal


class FixturePreparationStream:
    def __init__(self, records):
        self.records = records
        self.closes = 0

    def __enter__(self):
        return encode_history_preparation(self.records())

    def close(self):
        self.closes += 1

    def __exit__(self, *_exc):
        self.close()


class HistoryPreparationApi:
    def require_collection_history_preparation(
        self, collection_id, *, archive_root_sha256, artifact_id
    ):
        assert collection_id == self.root.collection_id
        assert archive_root_sha256 == self.root.archive_root_sha256
        member = self.artifact if hasattr(self, "artifact") else self.member
        assert artifact_id == member.artifact_id
        return "7" * 64

    def stream_collection_history_preparation(self, collection_id, *, archive_root_sha256):
        member = self.artifact if hasattr(self, "artifact") else self.member

        def records():
            proof = self.get_collection_artifact_history_binding_proof(
                collection_id, member.artifact_id, archive_root_sha256=archive_root_sha256
            )
            yield {
                "kind": "root",
                "format": HISTORY_PREPARATION_FORMAT,
                "source_identity": proof.source_identity,
                "collection_id": str(collection_id),
                "archive_root_sha256": archive_root_sha256,
                "artifact_set_identity": self.root.artifact_set_identity,
                "scope_identity": "7" * 64,
            }
            yield {"kind": "member", "proof": history_preparation_bytes(proof.to_json_bytes())}
            for object_id in sorted(self.objects):
                raw = self.get_collection_provenance_structure(
                    collection_id, object_id, archive_root_sha256=archive_root_sha256
                )
                yield {
                    "kind": "structure",
                    "path": provenance_structure_identity(raw).relative_path,
                    "content": history_preparation_bytes(raw),
                }
            for _journal_id, raw in sorted(self.journals.items()):
                with validate_journal(raw, require_profiles=False) as summary:
                    yield {"kind": "journal", "anchor": summary.anchor}
                for offset in range(0, len(raw), HISTORY_PREPARATION_CHUNK_BYTES):
                    yield {
                        "kind": "chunk",
                        "content": history_preparation_bytes(
                            raw[offset : offset + HISTORY_PREPARATION_CHUNK_BYTES]
                        ),
                    }
                yield {"kind": "journal-end"}

        return FixturePreparationStream(records)


class HistoryJournalReceiverApi:
    def create_collection_upload_session_provenance_journal(
        self, collection_id, journal_id, *, byte_count, sha256, selection_role
    ):
        assert selection_role == "history-dependency"
        if not hasattr(self, "_history_specs"):
            self._history_specs = {}
        self._history_specs[journal_id] = byte_count, sha256
        self.journals.setdefault(journal_id, b"")
        return self._history_status(journal_id, "accepting")

    def _history_status(self, journal_id, state):
        count, digest = self._history_specs[journal_id]
        return SimpleNamespace(
            state=state, bytes=count, sha256=digest, accepted_bytes=len(self.journals[journal_id])
        )

    def append_collection_upload_session_provenance_journal(
        self, collection_id, journal_id, *, offset, content
    ):
        assert len(self.journals[journal_id]) == offset
        self.journals[journal_id] += content
        return self._history_status(journal_id, "accepting")

    def seal_collection_upload_session_provenance_journal(self, collection_id, journal_id):
        raw = self.journals[journal_id]
        assert (len(raw), hashlib.sha256(raw).hexdigest()) == self._history_specs[journal_id]
        return self._history_status(journal_id, "sealed")
