---
description: "Automatic chunk retry with exponential backoff, progress tracking and exception handling for the Python TUS client."
---

# Retry & Error Handling

## Automatic Retry

`TusClient` retries failed requests automatically with exponential backoff, as tus-js-client does: every chunk `PATCH`, the `HEAD` that reads the offset (on start and after a `409`), the creation `POST` (also of each partial), the final `POST` of a concatenation and the `DELETE` of `delete_upload()` (a `404` there means already deleted). The info requests are not retried.

```python
from resumable_upload import TusClient

client = TusClient(
    "http://localhost:8080/files",
    max_retries=3,  # Retry each request up to 3 times (default: 3)
    retry_delay=1.0,  # Base delay; doubles each attempt, capped at 60s
)
```

Backoff schedule for `retry_delay=1.0`: 1s → 2s → 4s → … (max 60s)

To disable retry entirely, set `max_retries=0`.

What gets retried: network errors, `5xx` and `423 Locked` (as in tus-js-client), plus `408` and `429`, which tus-js-client does not retry but are transient by definition. Any other `4xx` is deterministic (bad checksum algorithm, oversized chunk, …) and fails on the first attempt with `TusUploadFailed.status_code` set — that includes `460` checksum mismatch; retry it through `on_should_retry` if your network corrupts bodies in transit. A `409` is not a retry: the client re-syncs the offset with `HEAD` and continues. A server that keeps answering `409` without accepting a `PATCH` in between fails the upload with `TusUploadFailed.status_code == 409` after `max_retries + 1` re-syncs in a row; an accepted `PATCH` resets the count. Passing `on_should_retry` replaces this default policy entirely, for every retried request.

A creation `POST` whose response is lost (connection drop, timeout) is sent again, so the server may keep one orphaned upload, as with tus-js-client; it expires like any unfinished upload. A `2xx` response without `Location` is not retried.

## Progress Tracking

Pass a callback to `upload_file()` to receive `UploadStats` after each chunk:

```python
from resumable_upload import TusClient, UploadStats


def progress_callback(stats: UploadStats):
    print(
        f"Progress: {stats.progress_percent:.1f}% | "
        f"Speed: {stats.upload_speed / 1024 / 1024:.2f} MB/s | "
        f"ETA: {stats.eta_seconds:.0f}s | "
        f"Chunks: {stats.chunks_completed}/{stats.total_chunks} | "
        f"Retried: {stats.chunks_retried}"
    )


client = TusClient(
    "http://localhost:8080/files",
    chunk_size=1.5 * 1024 * 1024,
    checksum=True,
)
upload_url = client.upload_file(
    "large_file.bin",
    metadata={"filename": "large_file.bin"},
    progress_callback=progress_callback,
)
```

## Exception Handling

```python
from resumable_upload.exceptions import TusCommunicationError, TusUploadFailed

try:
    upload_url = client.upload_file("file.bin")
except TusUploadFailed as e:
    # Chunk failed after all retry attempts, or TusUploadCancelled via stop_event
    print(f"Upload failed: {e.message}, status: {e.status_code}")
except TusCommunicationError as e:
    # Network/HTTP error during create, HEAD, DELETE, or server info
    print(f"Communication error: {e.message}, status: {e.status_code}")
```

See [Exceptions](../api-reference/exceptions.md) for the full exception reference.
