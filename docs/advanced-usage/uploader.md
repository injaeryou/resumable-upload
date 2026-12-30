---
description: "Chunk-by-chunk control over TUS uploads with the low-level Uploader class."
---

# Low-Level Uploader

`Uploader` gives you chunk-by-chunk control over the upload process.
Obtain one via `TusClient.create_uploader()` or instantiate directly.

## Chunk-by-Chunk Upload

```python
uploader = client.create_uploader("large_file.bin")

while uploader.upload_chunk():
    stats = uploader.stats
    print(f"Uploaded {stats.uploaded_bytes} / {stats.total_bytes} bytes")

uploader.close()
```

`upload_chunk()` returns `True` while there are more chunks to send, `False` when the upload is complete.

## Cancellation via `stop_event`

The counterpart of tus-js-client's `abort()`. Pass a `threading.Event` (an `asyncio.Event` for `AsyncTusClient`) to `upload_file()`, `resume_upload()`, `create_uploader()` or `create_partial_upload()`, or to an `Uploader` directly, and set it from another thread or task:

```python
import threading
from resumable_upload import TusClient, TusUploadCancelled

client = TusClient("http://localhost:8080/files")
stop = threading.Event()

try:
    url = client.upload_file("large_file.bin", stop_event=stop)  # stop.set() elsewhere
except TusUploadCancelled as e:
    if e.upload_url:  # continue later; the server keeps the bytes it has
        client.resume_upload("large_file.bin", e.upload_url)
```

- Setting the event stops the upload before its next chunk and ends any retry wait (chunk `PATCH`, offset `HEAD`, creation `POST`). Set before the call, nothing is sent.
- The async client aborting a creation `POST` in flight may leave an empty upload on the server, as tus-js-client does; a server with the expiration extension removes it once it expires.
- The sync client finishes a request already on the wire (at most one `chunk_size`, bounded by `timeout`): a blocking socket cannot be aborted safely from another thread. The async client aborts the request in flight; cancelling its task works too.
- It raises `TusUploadCancelled`, a `TusUploadFailed`, so existing handlers still catch it. `upload_url` is the upload to pass to `resume_upload()`; it is `None` when no upload was created yet, and for a `parallel_uploads=N` upload, whose partials resume with `store_url=True`.
- A stored URL (`store_url=True`) is kept, so the next `upload_file()` resumes. To discard the upload on the server too, as tus-js-client's `abort(true)` does, call `client.delete_upload(e.upload_url)`.

## Connection Reuse

An `Uploader` keeps one HTTP connection for its `HEAD` and every `PATCH`, so a chunked upload pays the TCP (and TLS) handshake once instead of per chunk. This needs nothing from you and degrades safely:

- an HTTP/1.0 server, or one answering `Connection: close`, simply makes every request reconnect;
- a kept-alive socket the server has since dropped (idle timeout, restart) is reopened once, transparently; a chunk the server had already applied surfaces as `409` and goes through the offset re-sync below; a timeout is not resent that way — it fails the attempt and goes through `max_retries` like any other error;
- an environment proxy (`HTTP_PROXY` / `HTTPS_PROXY`, honouring `NO_PROXY`) keeps going through `urllib`, which knows how to use it;
- a `3xx` is an error (`TusCommunicationError` on the offset `HEAD`, `TusUploadFailed` on `PATCH`), never a silent success — the uploader does not follow redirects, so pass the final URL;
- requests carry `urllib`'s default `User-Agent` (`Python-urllib/3.x`) unless `headers` sets one.

`close()` releases the connection along with the file handle.

## 409 Conflict Auto-Recovery

When the server returns `409 Conflict` (offset mismatch), the uploader automatically:

1. Sends a HEAD request to fetch the current server offset
2. Seeks the local file to that offset
3. Retries the chunk from the correct position

This handles cases where a previous chunk was partially accepted by the server. A server that answers `409` again and again without accepting a chunk would loop forever, so after `max_retries + 1` re-syncs in a row the upload fails with `TusUploadFailed` (`status_code` 409); an accepted chunk resets the count.
