"""TUS protocol uploader for fine-grained upload control."""

import io
import os
import ssl
import sys
import threading
from collections.abc import Callable
from http.client import BadStatusLine, HTTPConnection, HTTPException, HTTPSConnection
from threading import Lock
from typing import IO
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, getproxies, proxy_bypass, urlopen

from resumable_upload.client import _protocol
from resumable_upload.client._mixin_base import _TRANSPORT_ERRORS, drain_http_error
from resumable_upload.client.stats import UploadStats
from resumable_upload.exceptions import TusCommunicationError, TusUploadCancelled, TusUploadFailed

# What urlopen's default opener sends; HEAD/PATCH bypass the opener, and a
# request with no User-Agent at all trips common WAF rules.
_USER_AGENT = "Python-urllib/{}.{}".format(*sys.version_info[:2])

# Errors a kept-alive socket the server already closed produces on reuse.
# A timeout or any other failure is not retried: the server may still be
# working on the request.
_STALE_SOCKET_ERRORS = (
    BadStatusLine,
    ConnectionResetError,
    BrokenPipeError,
    ConnectionAbortedError,
    ssl.SSLEOFError,  # the same, under TLS
)


class _OffsetMismatch(Exception):
    """Internal: server returned 409 — caller must re-sync offset before retrying."""


class Uploader:
    """TUS protocol uploader for fine-grained upload control.

    This class provides a standalone uploader that can be used independently
    when the upload URL is already known. It allows for manual chunk-by-chunk
    upload control.

    Example:
        >>> # Standalone usage
        >>> uploader = Uploader(
        ...     file_path="file.bin",
        ...     url="http://localhost:8080/files/abc123",
        ...     chunk_size=1024 * 1024,
        ...     headers={"Authorization": "Bearer token"},
        ... )
        >>> uploader.upload_chunk()  # Upload single chunk
        >>> uploader.upload()  # Upload entire file

        >>> # Created from client
        >>> client = TusClient("http://localhost:8080/files")
        >>> uploader = client.create_uploader("file.bin")
        >>> uploader.upload_chunk()
    """

    TUS_VERSION = "1.0.0"

    def __init__(
        self,
        url: str,
        file_path: str | None = None,
        file_stream: IO | None = None,
        chunk_size: int | float = 1024 * 1024,
        checksum: bool | str = True,
        metadata_encoding: str = "utf-8",
        headers: dict[str, str] | None = None,
        max_retries: int = 0,
        retry_delay: float = 1.0,
        ssl_context: ssl.SSLContext | None = None,
        timeout: float = 30.0,
        stop_event: threading.Event | None = None,
        before_request: Callable[[str, str, dict[str, str]], None] | None = None,
        after_response: Callable[[str, str, int], None] | None = None,
        on_should_retry: Callable[[Exception, int], bool] | None = None,
        override_patch_method: bool = False,
        add_request_id: bool = False,
    ):
        """Initialize TUS uploader.

        Args:
            url: Upload URL (must already exist on server)
            file_path: Path to file to upload (required if file_stream not provided)
            file_stream: File stream to upload (alternative to file_path)
            chunk_size: Size of upload chunks in bytes (default: 1MB)
            checksum: Enable checksum verification (default: True)
            metadata_encoding: Encoding for metadata values (default: utf-8)
            headers: Optional custom headers to include in all requests
            max_retries: Maximum retry attempts for failed chunks (default: 0, disabled)
            retry_delay: Base delay between retry attempts in seconds (default: 1.0)
            ssl_context: Optional SSL context for TLS connections
            timeout: Request timeout in seconds (default: 30.0)
            stop_event: Optional threading.Event; when set, the upload stops before
                the next chunk and any retry wait ends, raising ``TusUploadCancelled``
            override_patch_method: Send PATCH as POST + ``X-HTTP-Method-Override``
            add_request_id: Unique ``X-Request-ID`` per request (user header wins)

        Raises:
            ValueError: If neither file_path nor file_stream provided, or chunk_size < 1
        """
        if not file_path and not file_stream:
            raise ValueError("Either file_path or file_stream must be provided")

        if file_path and not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")

        if chunk_size < 1:
            raise ValueError(f"chunk_size must be at least 1 byte, got {chunk_size}")

        self.url = url
        self.file_path = file_path
        self.file_stream = file_stream
        self.chunk_size = int(chunk_size)
        self.checksum = checksum
        self.metadata_encoding = metadata_encoding
        self.headers = headers or {}
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.ssl_context = ssl_context
        self.timeout = timeout
        self._stop_event = stop_event or threading.Event()
        self._before_request = before_request
        self._after_response = after_response
        self._on_should_retry = on_should_retry
        self.override_patch_method = override_patch_method
        self.add_request_id = add_request_id

        # Initialize file stream and get file size
        if file_stream:
            self._file_handle = file_stream
            self._owns_file = False
            file_stream.seek(0, os.SEEK_END)
            self.file_size = file_stream.tell()
            file_stream.seek(0)
        else:
            assert file_path is not None
            self._file_handle = open(file_path, "rb")  # noqa: SIM115
            self._owns_file = True
            self.file_size = os.path.getsize(file_path)

        # Statistics tracking (must be after file_size is set)
        self._stats = UploadStats(total_bytes=self.file_size)
        self.stats_lock = Lock()

        # Set when the server upload was created with Upload-Defer-Length; the
        # committing PATCH must then carry Upload-Length (set in _get_offset).
        self._length_deferred = False

        # 409 re-syncs since the last accepted PATCH; capped in _resync_offset.
        self._mismatches = 0

        # One persistent connection for the HEAD + PATCH sequence. A server
        # that answers HTTP/1.0 or ``Connection: close`` simply makes every
        # request reconnect, so nothing here assumes keep-alive. Proxies from
        # the environment keep going through urlopen, which knows how to use
        # them.
        parts = urlsplit(url)
        # An explicit port: HTTPConnection re-parses a bare "::1" as host ":" port 1.
        default_port = 443 if parts.scheme == "https" else 80
        self._conn_target = (parts.scheme, parts.hostname or "", parts.port or default_port)
        self._conn_path = urlunsplit(("", "", parts.path or "/", parts.query, ""))
        self._via_proxy = parts.scheme in getproxies() and not proxy_bypass(parts.hostname or "")
        self._conn: HTTPConnection | None = None

        # Get current offset from server; close file handle on failure
        try:
            self.offset = self._get_offset()
        except Exception:
            if self._owns_file:
                self._file_handle.close()
            self._drop_conn()
            raise
        self._file_handle.seek(self.offset)

        # Initialize stats with current offset (for already started uploads)
        self._update_stats_after_chunk()

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit - close file if we own it."""
        self.close()

    def close(self) -> None:
        """Close the file handle if we own it, and the server connection."""
        if self._owns_file and self._file_handle and not self._file_handle.closed:
            self._file_handle.close()
        self._drop_conn()

    def _drop_conn(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _connect(self) -> HTTPConnection:
        scheme, host, port = self._conn_target
        if scheme == "https":
            # context=None gives the stdlib default (verifying) context, the
            # same one urlopen would build.
            self._conn = HTTPSConnection(host, port, timeout=self.timeout, context=self.ssl_context)
        else:
            self._conn = HTTPConnection(host, port, timeout=self.timeout)
        return self._conn

    def _roundtrip(self, req: Request):
        conn = self._conn or self._connect()
        headers = dict(req.headers)
        if not req.has_header("User-agent"):
            headers["User-Agent"] = _USER_AGENT
        conn.request(req.get_method(), self._conn_path, body=req.data, headers=headers)
        resp = conn.getresponse()
        # Drain now: TUS responses carry no body beyond an error message, and
        # the connection cannot be reused until the body is consumed.
        body = resp.read()
        if resp.will_close:  # HTTP/1.0 peer or Connection: close
            self._drop_conn()
        # Anything but 2xx is an error here: this transport never follows
        # redirects (urlopen refused to redirect PATCH too), and treating a
        # 3xx as success would advance the offset for bytes the server never
        # applied. A followed HEAD would also read the offset from one URL
        # while PATCH keeps writing to another.
        if not 200 <= resp.status < 300:
            raise HTTPError(self.url, resp.status, resp.reason, resp.headers, io.BytesIO(body))
        return resp

    def _send(self, req: Request):
        """Issue ``req``; returns a response with ``.status`` / ``.headers``.

        Same contract as ``urlopen`` on a non-redirected request: ``HTTPError``
        for any non-2xx status, ``URLError`` for transport failures — callers
        don't care which path ran.
        """
        if self._via_proxy:
            try:
                return urlopen(req, context=self.ssl_context, timeout=self.timeout)
            except URLError:
                raise
            except _TRANSPORT_ERRORS as e:  # dropped while reading the response
                raise URLError(e) from e
        reused = self._conn is not None
        try:
            return self._roundtrip(req)
        except HTTPError:
            raise
        except (OSError, HTTPException) as e:
            self._drop_conn()
            if not reused or not isinstance(e, _STALE_SOCKET_ERRORS):
                raise URLError(e) from e
        # The kept-alive socket was already closed on the server side (idle
        # timeout, restart), so one fresh attempt is safe; a PATCH the server
        # did apply before the socket died surfaces as 409 and goes through
        # the offset re-sync like any other mismatch.
        try:
            return self._roundtrip(req)
        except HTTPError:
            raise
        except (OSError, HTTPException) as e:
            self._drop_conn()
            raise URLError(e) from e

    def _get_offset(self) -> int:
        """Get the current upload offset from server, retrying like a chunk.

        Network errors, 5xx, 408, 423 and 429 get up to ``max_retries`` more
        attempts with the same backoff (``on_should_retry`` replaces that
        policy); any other status, such as 404 or 410, is raised at once.
        """
        attempt = 0
        while True:
            if self._stop_event.is_set():
                raise TusUploadCancelled(upload_url=self.url)
            try:
                return self._get_offset_once()
            except TusCommunicationError as e:
                if not _protocol.should_retry(e, attempt, self.max_retries, self._on_should_retry):
                    raise
                delay = _protocol.retry_delay(self.retry_delay, attempt)
                if self._stop_event.wait(timeout=delay):
                    raise TusUploadCancelled(upload_url=self.url) from e
                attempt += 1

    def _get_offset_once(self) -> int:
        """One ``HEAD``: the server's current upload offset."""
        headers = {
            "Tus-Resumable": self.TUS_VERSION,
            **self.headers,
        }
        _protocol.maybe_add_request_id(headers, self.add_request_id)

        if self._before_request is not None:
            self._before_request("HEAD", self.url, headers)
        try:
            req = Request(self.url, headers=headers, method="HEAD")
            with self._send(req) as response:
                if self._after_response is not None:
                    self._after_response("HEAD", self.url, response.status)
                offset = response.headers.get("Upload-Offset")
                if offset is None:
                    raise TusCommunicationError("Server did not return Upload-Offset header")
                # A deferred upload advertises Upload-Defer-Length until its
                # length is committed; remember so the next PATCH carries it.
                self._length_deferred = response.headers.get("Upload-Defer-Length") == "1"
                return int(offset)
        except (HTTPError, URLError) as e:
            raise TusCommunicationError(
                f"Failed to get offset: {str(e)}",
                status_code=e.code if isinstance(e, HTTPError) else None,
                response_content=drain_http_error(e),
            ) from e

    def _upload_chunk(self, data: bytes) -> None:
        """Upload a chunk of data with optional retry logic.

        After successful upload, self.offset will be updated.
        Stats are automatically updated after successful upload.
        """
        if self.max_retries > 0:
            self._upload_chunk_with_retry(data)
        else:
            self._upload_chunk_once(data)
            # Update stats after successful upload
            self._update_stats_after_chunk()

    def _resolve_checksum_algorithm(self) -> str | None:
        """Normalize ``self.checksum`` to a hashlib algorithm name or None."""
        return _protocol.resolve_checksum_algorithm(self.checksum)

    def _upload_chunk_once(self, data: bytes) -> None:
        """Upload a chunk of data (single attempt)."""
        headers = {
            "Tus-Resumable": self.TUS_VERSION,
            "Upload-Offset": str(self.offset),
            "Content-Type": "application/offset+octet-stream",
            "Content-Length": str(len(data)),
            **self.headers,
        }

        # Commit the length of a deferred upload on its first PATCH, as the
        # spec requires. Cleared once the server accepts it.
        if self._length_deferred:
            headers["Upload-Length"] = str(self.file_size)

        # Add checksum if enabled. Accepts True (→ sha1) or a hashlib-supported
        # algorithm name (e.g. "sha256", "md5", "sha512").
        algo = self._resolve_checksum_algorithm()
        if algo is not None:
            headers["Upload-Checksum"] = _protocol.checksum_header(algo, data)

        _protocol.maybe_add_request_id(headers, self.add_request_id)

        # X-HTTP-Method-Override: tunnel PATCH through POST for environments
        # whose proxies/firewalls reject PATCH. The server rewrites it back.
        method = "PATCH"
        if self.override_patch_method:
            method = "POST"
            headers["X-HTTP-Method-Override"] = "PATCH"

        if self._before_request is not None:
            self._before_request(method, self.url, headers)
        try:
            req = Request(self.url, data=data, headers=headers, method=method)
            with self._send(req) as response:
                if self._after_response is not None:
                    self._after_response(method, self.url, response.status)
                # Update offset from server response
                new_offset = response.headers.get("Upload-Offset")
                if new_offset:
                    self.offset = int(new_offset)
                else:
                    self.offset += len(data)
                # Length is now committed server-side; don't resend it.
                self._length_deferred = False
                self._mismatches = 0
        except HTTPError as e:
            content = drain_http_error(e)
            if e.code == 409:
                raise _OffsetMismatch(
                    f"Server offset mismatch at local offset {self.offset}: {e}"
                ) from e
            raise TusUploadFailed(
                f"Failed to upload chunk at offset {self.offset}: {e}",
                status_code=e.code,
                response_content=content,
            ) from e
        except URLError as e:
            raise TusUploadFailed(
                f"Failed to upload chunk at offset {self.offset}: {e}",
            ) from e

    def _update_stats_after_chunk(self) -> None:
        """Update statistics after a chunk is successfully uploaded.

        This method should be called after self.offset has been updated
        to reflect the new upload position.
        """
        with self.stats_lock:
            # uploaded_bytes should always match offset
            self._stats.uploaded_bytes = self.offset

            # Calculate chunks_completed based on current offset
            # Use ceiling division to count partial last chunks correctly
            # E.g. 15 bytes with 10-byte chunks: ceil(15/10) = 2 chunks
            if self.offset > 0:
                self._stats.chunks_completed = -(-self.offset // self.chunk_size)
            else:
                self._stats.chunks_completed = 0

    def _upload_chunk_with_retry(self, data: bytes) -> None:
        """Upload a chunk of data with retry logic."""
        last_error: Exception | None = None

        for attempt in range(self.max_retries + 1):  # +1 for initial attempt
            try:
                self._upload_chunk_once(data)
                # Track retry if this was a retry attempt
                if attempt > 0:
                    with self.stats_lock:
                        self._stats.chunks_retried += 1
                # Update stats after successful upload
                self._update_stats_after_chunk()
                return  # Success
            except _OffsetMismatch:
                raise  # Don't retry 409; caller must re-sync offset via HEAD
            except (TusUploadFailed, OSError) as e:
                last_error = e
                # User-defined veto: skip the remaining retry budget entirely.
                if self._on_should_retry is not None:
                    if not self._on_should_retry(e, attempt + 1):
                        with self.stats_lock:
                            self._stats.chunks_failed += 1
                        raise TusUploadFailed(
                            f"Retry vetoed by on_should_retry at offset {self.offset}: {e}",
                            status_code=getattr(e, "status_code", None),
                            response_content=getattr(e, "response_content", None),
                        ) from e
                elif not _protocol.is_retriable_status(getattr(e, "status_code", None)):
                    with self.stats_lock:
                        self._stats.chunks_failed += 1
                    raise
                if attempt < self.max_retries:
                    # Exponential backoff capped at 60 seconds; interruptible via stop_event
                    delay = _protocol.retry_delay(self.retry_delay, attempt)
                    if self._stop_event.wait(timeout=delay):
                        raise TusUploadCancelled(upload_url=self.url) from e
                else:
                    # All retries failed
                    with self.stats_lock:
                        self._stats.chunks_failed += 1
                    raise TusUploadFailed(
                        f"Failed to upload chunk at offset {self.offset} "
                        f"after {self.max_retries + 1} attempts: {str(e)}",
                        status_code=getattr(e, "status_code", None),
                        response_content=getattr(e, "response_content", None),
                    ) from e

        # Should not reach here, but just in case
        error_msg = str(last_error) if last_error else "Unknown error"
        raise TusUploadFailed(f"Failed to upload chunk at offset {self.offset}: {error_msg}")

    def _resync_offset(self, mismatch: _OffsetMismatch) -> None:
        """Adopt the server's offset after a 409.

        A server that answers 409 again and again without accepting a PATCH
        in between would loop forever, so after ``max_retries + 1`` re-syncs
        in a row the upload fails with status 409.
        """
        self._mismatches += 1
        if self._mismatches > self.max_retries + 1:
            with self.stats_lock:
                self._stats.chunks_failed += 1
            raise TusUploadFailed(
                f"Offset mismatch (409) {self._mismatches} times in a row at offset {self.offset}",
                status_code=409,
            ) from mismatch
        self.offset = self._get_offset()
        self._file_handle.seek(self.offset)
        self._update_stats_after_chunk()

    def upload_chunk(self) -> bool:
        """Upload a single chunk.

        Returns:
            True if more chunks remain, False if upload is complete

        Raises:
            TusUploadFailed: If upload fails
        """
        if self._stop_event.is_set():
            raise TusUploadCancelled(upload_url=self.url)

        if self.offset >= self.file_size:
            return False

        # Read chunk
        chunk_size = min(self.chunk_size, self.file_size - self.offset)
        self._file_handle.seek(self.offset)
        chunk = self._file_handle.read(chunk_size)

        if not chunk:
            raise OSError(
                f"Unexpected end of file at offset {self.offset} "
                f"(file size reported as {self.file_size} bytes)"
            )

        try:
            # Upload chunk (stats are automatically updated inside _upload_chunk)
            self._upload_chunk(chunk)
        except _OffsetMismatch as e:
            # Server offset diverged (409); re-sync via HEAD
            self._resync_offset(e)

        return self.offset < self.file_size

    def upload(
        self,
        progress_callback: Callable[[UploadStats], None] | None = None,
        stop_at: int | None = None,
    ) -> str:
        """Upload the entire file or remaining chunks.

        Args:
            progress_callback: Optional callback function that receives UploadStats
            stop_at: Stop upload at this byte offset (for partial uploads)

        Returns:
            Upload URL

        Raises:
            TusUploadFailed: If upload fails
        """
        max_offset = min(stop_at, self.file_size) if stop_at is not None else self.file_size

        while self.offset < max_offset:
            # Checked between chunks only: a request already on the wire is
            # finished, since a blocking socket cannot be aborted safely.
            if self._stop_event.is_set():
                raise TusUploadCancelled(upload_url=self.url)

            chunk_size = min(self.chunk_size, max_offset - self.offset)
            self._file_handle.seek(self.offset)
            chunk = self._file_handle.read(chunk_size)

            if not chunk:
                raise OSError(
                    f"Unexpected end of file at offset {self.offset} "
                    f"(file size reported as {self.file_size} bytes)"
                )

            try:
                # Upload chunk (stats are automatically updated inside _upload_chunk)
                self._upload_chunk(chunk)
            except _OffsetMismatch as e:
                # Server offset diverged (409); re-sync via HEAD and retry chunk
                self._resync_offset(e)
                continue

            if progress_callback:
                progress_callback(self.stats)

        # A deferred-length upload of an empty file runs zero loop iterations,
        # so Upload-Length is never committed and the upload stays incomplete
        # forever. Send one final empty PATCH to commit the length.
        if self._length_deferred and self.offset >= self.file_size:
            self._upload_chunk(b"")

        return self.url

    @property
    def stats(self) -> UploadStats:
        """Get upload statistics.

        Returns:
            UploadStats object with current upload statistics (read-only copy)
        """
        with self.stats_lock:
            # Return a copy to prevent external modification
            return UploadStats(
                total_bytes=self._stats.total_bytes,
                uploaded_bytes=self._stats.uploaded_bytes,
                chunks_completed=self._stats.chunks_completed,
                chunks_failed=self._stats.chunks_failed,
                chunks_retried=self._stats.chunks_retried,
                start_time=self._stats.start_time,
            )

    @property
    def is_complete(self) -> bool:
        """Check if upload is complete.

        Returns:
            True if upload is complete, False otherwise
        """
        return self.offset >= self.file_size
