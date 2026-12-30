---
description: "Storage backends for the Python TUS server: SQLite (default), Amazon S3, Google Cloud Storage, Azure Blob, and client URL storage."
---

# Storage

## SQLiteStorage

SQLite + filesystem storage backend.

```python
from resumable_upload import SQLiteStorage
```

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `db_path` | str | `"uploads.db"` | SQLite database file path |
| `upload_dir` | str | `"uploads"` | Directory for uploaded file chunks |

### Concurrency

`write_chunk()` is safe under concurrent access:

- **In-process (threads)**: Per-upload `threading.Lock` ensures only one thread writes to a given upload at a time.
- **Cross-process (multi-worker)**: `fcntl.flock(LOCK_EX)` on the file provides POSIX advisory locking. Falls back gracefully on non-POSIX systems (e.g., Windows).

`update_offset_atomic()` uses `UPDATE ... WHERE offset = expected` — if another request already advanced the offset, it returns `False` and the server responds with `409`.

### Concatenation Support

`SQLiteStorage` implements `concatenate_uploads(final_id, partial_ids, metadata, *, expires_at=None)` — the SQL backend stitches partial uploads into a single file on disk, records the final upload row, and propagates `expires_at` (so concatenated uploads still honor the expiration extension).

The cloud backends (`S3Storage`, `GCSStorage`, `AzureBlobStorage`) implement the same contract using the appropriate native primitive (multipart upload-part-copy, GCS `compose`, Azure block list). Partial uploads created by the client carry an `is_partial` flag; the server never fires `on_upload_complete` for partials individually — only for the final merged upload.

All four backends also support `concatenation-unfinished`: with `allow_unfinished=True`, `concatenate_uploads()` accepts incomplete partials and returns `None` until the final is assembled. See [Concatenation & Parallel Uploads](../advanced-usage/concatenation.md#unfinished-concatenation-concatenation-unfinished).

### Deferred Length

The default implementation of `set_upload_length(upload_id, upload_length)` raises `NotImplementedError`. `SQLiteStorage` (and the cloud backends) override it to commit the final length when the client sends `Upload-Defer-Length: 1` at creation and later sends `Upload-Length: N` on a PATCH — the first one, or a later one after data PATCHes that carried no length.

### Custom Storage Backends

Subclass `Storage` to implement a custom backend:

```python
from resumable_upload.storage import Storage


class MyStorage(Storage):
    def create_upload(
        self, upload_id, upload_length, metadata, expires_at=None, is_partial=False
    ): ...
    def get_upload(self, upload_id): ...
    def update_offset(self, upload_id, offset): ...
    def delete_upload(self, upload_id): ...
    def write_chunk(self, upload_id, offset, data): ...
    def read_file(self, upload_id): ...
    def get_file_path(self, upload_id): ...
    def get_expired_uploads(self): ...
    def cleanup_expired_uploads(self): ...
    # Optional overrides:
    def update_offset_atomic(self, upload_id, expected_offset, new_offset) -> bool: ...
    def set_upload_length(self, upload_id, upload_length) -> None: ...
    def concatenate_uploads(self, final_id, partial_ids, metadata, *, expires_at=None) -> int: ...
    def complete_upload(self, upload_id) -> bool: ...  # cloud-only finalize
    # Record kept so HEAD may retry a failed complete_upload, set for every upload (default: none, no retry):
    def mark_completion_started(self, upload_id) -> None: ...
    def completion_started(self, upload_id) -> bool: ...
```

### Async-native backends

Every I/O method on `Storage` has a matching `*_async` sibling — `create_upload_async`, `write_chunk_async`, `update_offset_atomic_async`, and so on. The default implementation just wraps the sync method via `asyncio.to_thread`, so subclasses inherit working async behavior with no extra code. `TusASGIApp` always awaits the async surface, and `TusServer.handle_request_async` is the public entry point.

To deliver true non-blocking I/O — e.g. wrapping `aioboto3` or `gcloud-aio-storage` — override only the methods you have native async implementations for and leave the rest at the inherited default:

```python
class S3AsyncStorage(S3Storage):
    async def write_chunk_async(self, upload_id, offset, data):
        # native non-blocking upload-part call
        ...

    async def complete_upload_async(self, upload_id): ...

    # everything else inherits the to_thread default
```

The sync methods stay the canonical surface, so any code path that calls `storage.write_chunk(...)` directly (the stdlib `TusHTTPRequestHandler`, CLI, Flask/Django integrations) keeps working unchanged.

A complete, runnable native-async backend lives in `examples/server/async_storage.py` (`AsyncDictStorage`): sync and async methods share private `_do_*` helpers so the protocol logic is written once, and only the `*_async` methods `await`. `tests/test_storage_async_native.py` proves the dispatch never falls back to `to_thread` by monkeypatching it to raise while completing a full upload — copy that pattern to verify your own backend stays non-blocking.

---

## S3Storage

AWS S3 backend using multipart uploads. Requires `pip install resumable-upload[s3]`.

The cloud backends live under `resumable_upload.storage`; the old `resumable_upload.storage_s3` / `storage_gcs` / `storage_azure` paths (deprecated since 0.0.6) have been removed.

```python
from resumable_upload.storage.s3_storage import S3Storage

storage = S3Storage(
    bucket="my-uploads",
    prefix="tus",  # optional key prefix
    part_size=8 * 1024 * 1024,  # 8MB (default), min 5MB enforced
)
```

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `bucket` | str | *required* | S3 bucket name |
| `s3_client` | Any | `None` | Pre-configured boto3 S3 client (created from env if None) |
| `prefix` | str | `""` | Key prefix for all objects |
| `part_size` | int | `8MB` | Target part size for multipart uploads (min 5MB enforced) |

### How it Works

Each upload maps to an S3 multipart upload. Chunks are buffered until `part_size` is reached, then flushed as S3 parts. Call `complete_upload(upload_id)` after the upload finishes to assemble the final object.

For small files (all data fits in the buffer), a single `PutObject` is used instead.

Concatenation is implemented via `UploadPartCopy` so partial-to-final merge happens entirely on the S3 side. Every partial except the last must be at least 5 MiB, and no partial may be larger than 5 GiB; otherwise `concatenate_uploads()` raises `ValueError` (`400`).

While a final upload waits for unfinished partials, each partial has an empty marker object at `{prefix}/{partial_id}.pending/{final_id}`. Finding them requires the `s3:ListBucket` permission.

`update_offset_atomic()` writes the offset back under an `If-Match` on the info object's ETag, so a concurrent writer on another node loses with `412` and gets `False` instead of silently overwriting the winner. Note that `write_chunk()` rewrites the same info object unconditionally, so the CAS only serializes the offset write itself — two PATCHes racing across processes still need a [lock backend](../operations/locks.md).

```python
storage.complete_upload(upload_id)  # Assembles the final S3 object
data = storage.read_file(upload_id)  # Read the completed file
info = storage.get_file_info(upload_id)
# {"upload_id": "...", "bucket": "my-uploads", "key": "tus/abc123"}
```

---

## GCSStorage

Google Cloud Storage backend using compose API. Requires `pip install resumable-upload[gcs]`.

```python
from resumable_upload.storage.gcs_storage import GCSStorage

storage = GCSStorage(
    bucket="my-uploads",
    prefix="tus",
    part_size=8 * 1024 * 1024,
)
```

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `bucket` | str | *required* | GCS bucket name |
| `gcs_client` | Any | `None` | Pre-configured `google.cloud.storage.Client` (created from env if None) |
| `prefix` | str | `""` | Key prefix for all objects |
| `part_size` | int | `8MB` | Target part size (min 5MB enforced to limit compose objects) |

### How it Works

Chunks are buffered and flushed as individual part blobs. On `complete_upload()`, parts are assembled using GCS `compose()` (handles the 32-object limit via hierarchical composition). For small files, a direct upload is used. Concatenation also uses `compose()`.

While a final upload waits for unfinished partials, each partial has an empty marker object at `{prefix}/{partial_id}.pending/{final_id}`. Finding them requires the `storage.objects.list` permission.

`update_offset_atomic()` writes the offset back with `if_generation_match`, so a concurrent writer on another node loses with `412` and gets `False` instead of silently overwriting the winner. Note that `write_chunk()` rewrites the same info object unconditionally, so the CAS only serializes the offset write itself — two PATCHes racing across processes still need a [lock backend](../operations/locks.md).

```python
storage.complete_upload(upload_id)
info = storage.get_file_info(upload_id)
# {"upload_id": "...", "bucket": "my-uploads", "key": "tus/abc123"}
```

---

## AzureBlobStorage

Azure Blob Storage backend using staged blocks. Requires `pip install resumable-upload[azure]`.

```python
from resumable_upload.storage.azure_storage import AzureBlobStorage

storage = AzureBlobStorage(
    container="my-uploads",
    connection_string="DefaultEndpointsProtocol=https;...",
    prefix="tus",
    part_size=8 * 1024 * 1024,
)
```

### Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `container` | str | *required* | Azure Blob container name |
| `connection_string` | str | `None` | Azure Storage connection string (falls back to `AZURE_STORAGE_CONNECTION_STRING` env var) |
| `container_client` | Any | `None` | Pre-configured `ContainerClient` (takes precedence) |
| `prefix` | str | `""` | Key prefix for all blobs |
| `part_size` | int | `8MB` | Target block size (min 5MB enforced) |

### How it Works

Chunks are buffered and staged as Azure blocks via `stage_block()`. On `complete_upload()`, all blocks are committed via `commit_block_list()` to form the final blob. For small files, a direct `upload_blob()` is used. Concatenation downloads each partial, stages it as one block of the final blob, and commits the block list, so the data passes through the server and each partial is held in memory whole. No partial may be larger than 4,000 MiB; otherwise `concatenate_uploads()` raises `ValueError` (`400`).

While a final upload waits for unfinished partials, each partial has an empty marker blob at `{prefix}/{partial_id}.pending/{final_id}`. Finding them requires permission to list blobs in the container (List, `l`, on a SAS).

`update_offset_atomic()` writes the offset back under `MatchConditions.IfNotModified` on the info blob's ETag, so a concurrent writer on another node loses and gets `False` instead of silently overwriting the winner. Note that `write_chunk()` rewrites the same info object unconditionally, so the CAS only serializes the offset write itself — two PATCHes racing across processes still need a [lock backend](../operations/locks.md).

```python
storage.complete_upload(upload_id)
info = storage.get_file_info(upload_id)
# {"upload_id": "...", "container": "my-uploads", "key": "tus/abc123"}
```

---

## URL Storage Backends

All three implement the `URLStorage` ABC (`get_url(fingerprint)`, `set_url(fingerprint, url)`, `remove_url(fingerprint)`).

### FileURLStorage

JSON file-based URL storage for cross-session resumability.

```python
from resumable_upload import FileURLStorage

storage = FileURLStorage(".tus_urls.json")
```

| Parameter | Type | Default |
|-----------|------|---------|
| `storage_path` | str | `".tus_urls.json"` |

- **In-process (threads)**: `threading.Lock` serializes all reads and writes.
- **Cross-process (multi-worker)**: `fcntl.flock(LOCK_SH/LOCK_EX)` provides shared/exclusive POSIX file locks on a companion `.lock` file. Falls back gracefully on non-POSIX systems.
- Writes use `os.replace()` (atomic rename) to prevent torn reads.

### SQLiteURLStorage

SQLite-backed URL storage. Preferred over `FileURLStorage` for multi-process clients on the same host — SQLite's own locks serialize writes without an extra `.lock` file.

```python
from resumable_upload import SQLiteURLStorage

storage = SQLiteURLStorage("tus_urls.db")
```

| Parameter | Type | Default |
|-----------|------|---------|
| `db_path` | str | `"tus_urls.db"` |
| `timeout` | float | `5.0` |

### InMemoryURLStorage

Fast, process-local URL storage. Everything is forgotten when the process exits — useful for tests and short-lived upload sessions.

```python
from resumable_upload import InMemoryURLStorage

storage = InMemoryURLStorage()
```

### Custom URL Storage Backends

```python
from resumable_upload.url_storage import URLStorage


class MyURLStorage(URLStorage):
    def get_url(self, fingerprint: str) -> str | None: ...
    def set_url(self, fingerprint: str, url: str) -> None: ...
    def remove_url(self, fingerprint: str) -> None: ...
```
