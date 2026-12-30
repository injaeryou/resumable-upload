"""Lazy httpx import + request/error mapping for the async client."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

from resumable_upload.exceptions import TusCommunicationError


def import_httpx() -> Any:
    try:
        import httpx
    except ImportError as e:  # pragma: no cover - exercised via subprocess
        raise ImportError(
            "The async client requires httpx. Install it with: pip install resumable-upload[async]"
        ) from e
    return httpx


class Stopped(Exception):
    """Internal: ``stop_event`` was set while a request was in flight.

    Not a ``TusCommunicationError``, so no retry loop catches it; the uploader
    or client turns it into ``TusUploadCancelled`` with the right URL.
    """


async def request(
    client: Any,
    method: str,
    url: str,
    *,
    headers: Mapping[str, str],
    content: bytes = b"",
    timeout: float | None = None,
    stop_event: asyncio.Event | None = None,
) -> Any:
    """Issue a request; map transport errors to TusCommunicationError.

    Does NOT raise for HTTP status codes — the caller inspects status_code so
    it can implement TUS-specific handling (404 tolerated on DELETE, 409 → resync).
    With ``stop_event``, setting it aborts the request in flight and raises
    ``Stopped``; a response that already arrived wins.
    """
    if stop_event is None:
        return await _send(client, method, url, headers, content, timeout)
    if stop_event.is_set():
        raise Stopped(f"{method} {url} not sent: stop_event already set")
    sending = asyncio.ensure_future(_send(client, method, url, headers, content, timeout))
    stopping = asyncio.ensure_future(stop_event.wait())
    try:
        await asyncio.wait({sending, stopping}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        stopping.cancel()
        if not sending.done():
            sending.cancel()
            # Let the cancelled request unwind (httpx closes its connection).
            await asyncio.gather(sending, return_exceptions=True)
    if sending.cancelled():
        raise Stopped(f"{method} {url} aborted via stop_event")
    error = sending.exception()
    if error is not None and stop_event.is_set():
        # The transport may surface the abort as its own error (ReadError).
        raise Stopped(f"{method} {url} aborted via stop_event") from error
    return sending.result()


async def _send(
    client: Any,
    method: str,
    url: str,
    headers: Mapping[str, str],
    content: bytes,
    timeout: float | None,
) -> Any:
    httpx = import_httpx()
    try:
        return await client.request(method, url, headers=headers, content=content, timeout=timeout)
    except httpx.HTTPError as e:
        raise TusCommunicationError(f"{method} {url} failed: {e}") from e
