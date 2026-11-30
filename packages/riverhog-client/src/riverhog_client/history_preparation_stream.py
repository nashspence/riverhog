"""Original HTTP response ownership for one canonical source preparation."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING

from http_api_contracts import quote_sha256_identity
from riverhog_protocol.errors import InvalidState

if TYPE_CHECKING:
    import httpx

    from riverhog_client.client import ApiClient


class HistoryPreparationStream:
    """Retain the actual response until its close is acknowledged, including retries."""

    def __init__(self, api: ApiClient, path: str, root: str) -> None:
        self.api, self.path, self.root = api, path, root
        self.response: httpx.Response | None = None
        self._entered = False
        self._closed = False

    def __enter__(self) -> Iterator[bytes]:
        if self._entered or self._closed:
            raise RuntimeError("history preparation response cannot be replaced or reopened")
        self._entered = True
        client = self.api._persistent_download_client()
        request = client.build_request(
            "GET",
            self.path,
            headers={
                "If-Match": quote_sha256_identity(self.root),
                "Accept": "application/json-seq",
                "Accept-Encoding": "identity",
            },
        )
        self.response = client.send(request, stream=True)
        response = self.response
        if not response.is_success:
            response.read()
            self.api._raise_for_error("stream_collection_history_preparation", response)
        if (
            response.status_code != 200
            or response.headers.get("ETag") != quote_sha256_identity(self.root)
            or response.headers.get("Content-Type", "").split(";", 1)[0] != "application/json-seq"
        ):
            raise InvalidState("history preparation response changed its exact root or framing")
        return response.iter_bytes(chunk_size=128 * 1024)

    def close(self) -> None:
        if not self._closed:
            if self.response is not None:
                self.response.close()
            self._closed = True

    def __exit__(self, *_exc: object) -> None:
        self.close()


__all__ = ["HistoryPreparationStream"]
