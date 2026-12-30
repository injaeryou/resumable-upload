"""Shared attribute declarations for ``TusClient`` mixins.

Each mixin (``ProtocolMixin``, ``ConcatenationMixin``, ``ParallelUploadMixin``)
inherits from :class:`_ClientAttrs` so ``self.X`` references inside the mixin
methods resolve to declared types under ``ty``. The actual values come from
the concrete ``TusClient.__init__``; this module only declares the shape.
"""

import ssl
import threading
import time
from collections.abc import Callable
from http.client import HTTPException
from typing import IO, Any, TypeVar
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from resumable_upload.client import _protocol
from resumable_upload.client.stats import UploadStats
from resumable_upload.exceptions import TusCommunicationError, TusUploadCancelled
from resumable_upload.fingerprint import Fingerprint
from resumable_upload.url_storage import URLStorage

_T = TypeVar("_T")

# What a dropped or stalled connection raises out of ``urlopen`` once the
# request is sent: it wraps only failures while sending in ``URLError``.
_TRANSPORT_ERRORS = (HTTPException, ConnectionError, TimeoutError)


def open_url(req: Request, context: ssl.SSLContext | None, timeout: float) -> Any:
    """``urlopen`` that reports every transport failure as ``URLError``.

    ``urlopen`` wraps only failures while sending; a connection dropped or
    stalled while the response is read escapes as a bare ``OSError`` or
    ``HTTPException``, which callers would neither wrap nor retry.
    """
    try:
        return urlopen(req, context=context, timeout=timeout)
    except URLError:
        raise
    except _TRANSPORT_ERRORS as e:
        raise URLError(e) from e


def drain_http_error(e: URLError) -> bytes | None:
    """Read and close the response an ``HTTPError`` carries.

    urllib keeps the error response (and its socket) open until garbage
    collection. Callers wrap the error in ``TusCommunicationError``, so the
    body moves to ``response_content`` and the response is closed here.
    ``None`` for a transport error, which has no response, and when the body
    cannot be read: the status the caller reports is the error, the body only
    detail, and a failed read must not replace ``TusCommunicationError``.
    """
    if not isinstance(e, HTTPError):
        return None
    try:
        return e.read()
    except (OSError, HTTPException):  # e.g. a reset, or IncompleteRead on a short body
        return None
    finally:
        e.close()


class _ClientAttrs:
    """Type-only stubs of attributes/methods provided by ``TusClient``.

    Mixins inherit from this class so type-checkers see ``self.X`` resolved.
    The bodies raise ``NotImplementedError`` because the concrete subclass
    (``TusClient``) overrides every method; this base class is never used
    standalone.
    """

    TUS_VERSION: str = ""

    url: str
    chunk_size: int
    checksum: bool | str
    verify_tls_cert: bool
    metadata_encoding: str
    store_url: bool
    url_storage: URLStorage | None
    fingerprinter: Fingerprint
    headers: dict[str, str]
    max_retries: int
    retry_delay: float
    timeout: float
    before_request: Callable[[str, str, dict[str, str]], None] | None
    after_response: Callable[[str, str, int], None] | None
    on_should_retry: Callable[[Exception, int], bool] | None
    override_patch_method: bool
    add_request_id: bool
    on_upload_url_available: Callable[[str], None] | None
    ssl_context: ssl.SSLContext | None

    def upload_file(
        self,
        file_path: str | None = None,
        file_stream: IO | None = None,
        metadata: dict[str, str] | None = None,
        progress_callback: Callable[[UploadStats], None] | None = None,
        stop_at: int | None = None,
        parallel_uploads: int = 1,
        metadata_for_partial_uploads: dict[str, str] | None = None,
        stop_event: threading.Event | None = None,
    ) -> str:
        raise NotImplementedError

    def get_file_size(self, file_source: str | IO) -> int:
        raise NotImplementedError

    def _open(
        self, method: str, url: str, headers: dict[str, str], data: bytes | None = None
    ) -> Any:
        """``urlopen`` with the observability hooks around it.

        ``before_request`` sees the mutable header dict before the request is
        built, so it can add or rewrite headers; ``after_response`` sees the
        status of a successful response. Errors propagate exactly as from
        ``urlopen``. Every request the client makes goes through here.
        """
        if self.before_request is not None:
            self.before_request(method, url, headers)
        req = Request(url, data=data, headers=headers, method=method)
        response = open_url(req, self.ssl_context, self.timeout)
        if self.after_response is not None:
            try:
                self.after_response(method, url, response.status)
            except BaseException:
                response.close()  # the caller never gets it to close
                raise
        return response

    def _retrying(self, attempt: Callable[[], _T], stop_event: threading.Event | None = None) -> _T:
        """Run one request, retrying it with the chunk policy and backoff.

        For the creation and final ``POST``: a network error, 5xx, 408, 423
        or 429 gets up to ``max_retries`` more attempts (``on_should_retry``
        replaces that policy); any other ``TusCommunicationError`` is raised.
        A set ``stop_event`` ends the wait with ``TusUploadCancelled``.
        """
        n = 0
        while True:
            if stop_event is not None and stop_event.is_set():
                raise TusUploadCancelled()
            try:
                return attempt()
            except TusCommunicationError as e:
                if not _protocol.should_retry(e, n, self.max_retries, self.on_should_retry):
                    raise
                delay = _protocol.retry_delay(self.retry_delay, n)
                if stop_event is None:
                    time.sleep(delay)
                elif stop_event.wait(timeout=delay):
                    raise TusUploadCancelled() from e
                n += 1

    def get_upload_info(self, upload_url: str) -> dict[str, Any]:
        raise NotImplementedError

    def _create_upload(
        self,
        file_size: int,
        metadata: dict[str, str],
        initial_data: bytes | None = None,
        extra_headers: dict[str, str] | None = None,
        defer_length: bool = False,
        stop_event: threading.Event | None = None,
    ) -> str:
        raise NotImplementedError

    def encode_metadata(self, metadata: dict[str, str]) -> list:
        raise NotImplementedError

    def create_final_upload(
        self,
        partial_urls: list[str],
        metadata: dict[str, str] | None = None,
    ) -> str:
        raise NotImplementedError
