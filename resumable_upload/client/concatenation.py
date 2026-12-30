"""Client-side TUS concatenation extension helpers.

Mixed into :class:`TusClient`. Holds the partial-upload + final-creation
helpers that implement the concatenation extension on the client side.
"""

import threading
from collections.abc import Callable
from typing import IO
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin

from resumable_upload.client import _protocol
from resumable_upload.client._mixin_base import _ClientAttrs, drain_http_error
from resumable_upload.client.stats import UploadStats
from resumable_upload.client.uploader import Uploader
from resumable_upload.exceptions import TusCommunicationError


class ConcatenationMixin(_ClientAttrs):
    """Implements partial / final upload helpers for concatenation."""

    def create_partial_upload(
        self,
        file_path: str | None = None,
        file_stream: IO | None = None,
        metadata: dict[str, str] | None = None,
        progress_callback: Callable[[UploadStats], None] | None = None,
        stop_event: threading.Event | None = None,
    ) -> str:
        """Create and fully upload a partial upload (TUS concatenation extension).

        Partial uploads are the building blocks of a concatenated final upload.
        Pair this with :meth:`create_final_upload` to merge them server-side.

        Args:
            file_path: Path to file to upload (required if file_stream not provided).
            file_stream: File stream to upload (alternative to file_path).
            metadata: Optional metadata dictionary sent on creation.
            progress_callback: Optional callback that receives UploadStats.
            stop_event: Stops the upload like ``upload_file``'s ``stop_event``.

        Returns:
            URL of the completed partial upload.
        """
        if not file_path and not file_stream:
            raise ValueError("Either file_path or file_stream must be provided")

        file_size = self.get_file_size(file_path or file_stream)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]

        upload_url = self._create_upload(
            file_size,
            metadata or {},
            extra_headers={"Upload-Concat": "partial"},
            stop_event=stop_event,
        )

        uploader = Uploader(
            url=upload_url,
            file_path=file_path,
            file_stream=file_stream,
            chunk_size=self.chunk_size,
            checksum=self.checksum,
            metadata_encoding=self.metadata_encoding,
            headers=self.headers.copy(),
            max_retries=self.max_retries,
            retry_delay=self.retry_delay,
            ssl_context=self.ssl_context,
            timeout=self.timeout,
            before_request=self.before_request,
            after_response=self.after_response,
            on_should_retry=self.on_should_retry,
            override_patch_method=self.override_patch_method,
            add_request_id=self.add_request_id,
            stop_event=stop_event,
        )
        try:
            uploader.upload(progress_callback=progress_callback)
            return uploader.url
        finally:
            uploader.close()

    def create_final_upload(
        self,
        partial_urls: list[str],
        metadata: dict[str, str] | None = None,
    ) -> str:
        """Create a final upload that concatenates the given partial upload URLs.

        The server merges the listed partials (in order) into a single upload.
        If any partial is still incomplete, a server that supports the
        ``concatenation-unfinished`` extension accepts the request and the final
        upload stays pending until they complete; other servers return 400.

        Args:
            partial_urls: Ordered list of partial upload URLs.
            metadata: Metadata to attach to the final upload.

        Returns:
            URL of the new final upload.

        Raises:
            ValueError: If partial_urls is empty.
            TusCommunicationError: If the server rejects the final-creation.
        """
        if not partial_urls:
            raise ValueError("partial_urls must contain at least one URL")

        concat_header = "final;" + " ".join(partial_urls)
        encoded_metadata = self.encode_metadata(metadata or {})

        headers = {
            "Tus-Resumable": self.TUS_VERSION,
            "Upload-Concat": concat_header,
            **self.headers,
        }
        _protocol.maybe_add_request_id(headers, self.add_request_id)
        if encoded_metadata:
            headers["Upload-Metadata"] = ",".join(encoded_metadata)

        def attempt() -> str | None:
            try:
                with self._open("POST", self.url, headers) as response:
                    return response.headers.get("Location")
            except (HTTPError, URLError) as e:
                raise TusCommunicationError(
                    f"Failed to create final upload: {e}",
                    status_code=e.code if isinstance(e, HTTPError) else None,
                    response_content=drain_http_error(e),
                ) from e

        # Checked after the retries: posting again would only create more finals.
        location = self._retrying(attempt)
        if not location:
            raise TusCommunicationError("Server did not return Location header")
        if not location.startswith("http"):
            location = urljoin(self.url, location)
        return location
