---
description: "API reference for TUS exceptions (TusCommunicationError, TusUploadFailed, TusUploadCancelled, TusHookError) and file fingerprinting."
---

# Exceptions & Utilities

## Exceptions

```python
from resumable_upload.exceptions import (
    TusCommunicationError,
    TusHookError,
    TusUploadCancelled,
    TusUploadFailed,
)
```

### Client Exceptions

| Exception | Raised when |
|-----------|-------------|
| `TusCommunicationError` | HTTP/network error during create, HEAD, DELETE, or server info requests (create, HEAD and DELETE after their retries run out) |
| `TusUploadFailed` | Chunk upload fails after all retry attempts, the server keeps answering `409` (`status_code` 409), or `on_should_retry=False` on a chunk (a vetoed `HEAD` or `POST` raises its `TusCommunicationError`) |
| `TusUploadCancelled` | The upload's `stop_event` was set. Subclass of `TusUploadFailed`; `upload_url` is the upload to resume (`None` if none was created yet, or for a parallel upload) |

`TusUploadFailed` is a subclass of `TusCommunicationError`.

Both exceptions expose:

- `message` (str): Human-readable error description
- `status_code` (int | None): HTTP status code of the server's error response; `None` for a network error or a client-side failure. For a failed chunk this is the status of the `PATCH` (of the last attempt, once retries run out or `on_should_retry` vetoes one); a `4xx` other than `408`/`423`/`429` is raised on the first attempt without retrying (see [Retry & Error Handling](../advanced-usage/retry.md))
- `response_content` (bytes | None): Raw body of the server's error response, if available (`b""` for a `HEAD`, which has none). `None` for a network error or a client-side failure. The sync client reads the body here and closes the response, so read it from `response_content`, not from the chained `__cause__`

### Server Exceptions

| Exception | Raised when |
|-----------|-------------|
| `TusHookError` | Raised in server hooks to reject a request with a specific status code and body |

```python
from resumable_upload.exceptions import TusHookError

raise TusHookError("Upload not allowed", status_code=400)  # status_code defaults to 403
```

- `status_code` (int): HTTP status code to return to the client (default: 403)
- `body` (str): Response body to return to the client (default: `"Forbidden"`)

---

## Fingerprint

File fingerprinting for identifying uploads across sessions. Three strategies ship; all subclass `Fingerprint`.

```python
from resumable_upload import Fingerprint, PartialMD5Fingerprint, CallableFingerprint
```

### `Fingerprint` (default)

```python
fp = Fingerprint()
key = fp.get_fingerprint("large_file.bin")
# e.g. "size:1048576--sha256:a3f5..."
```

SHA-256 of the full file content combined with file size — `size:{bytes}--sha256:{hex}`. Two files with identical first bytes but different content always produce different fingerprints. Slowest but collision-resistant.

### `PartialMD5Fingerprint`

```python
fp = PartialMD5Fingerprint(probe_bytes=64 * 1024)
key = fp.get_fingerprint("large_file.bin")
# e.g. "size:1048576--md5:..."
```

Cheap strategy — MD5 of the first `probe_bytes` bytes plus the file size. Matches tus-py-client's default fingerprint format (`size:<n>--md5:<hex>`), so URL-storage entries can interoperate with that client if you share the same storage file. Higher collision rate than the SHA-256 default; a false match falls back to a server-side `404` at worst.

### `CallableFingerprint`

```python
def my_fp(file_source) -> str:
    return f"user-42:{file_source}"


client = TusClient("...", fingerprinter=CallableFingerprint(my_fp))
```

Adapter that forwards to a user-supplied function. Lets you plug in domain-specific identity schemes (e.g., user id + filename, a CDN URL, a database primary key) without subclassing.

> **Note**: This fingerprint is an internal client-side feature for resumability and is **not part of the TUS protocol**. The TUS `Upload-Checksum` extension separately uses one of `sha1` / `sha256` / `sha512` / `md5` for per-chunk integrity, configured server-side via `checksum_algorithms=`.
