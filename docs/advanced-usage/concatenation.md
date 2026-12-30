---
description: "Split large files into partial uploads, send them in parallel and merge them server-side with the TUS concatenation extension in Python."
---

# Concatenation & Parallel Uploads

The TUS [`concatenation` extension](https://tus.io/protocols/resumable-upload.html#concatenation) lets a single logical file be split into N partial uploads that the server merges into one final upload. The library implements both the server side (SQLite, S3, GCS, Azure) and the client side.

## Parallel Upload (high-level)

For large files over high-bandwidth links, ask the client to split the file into `N` byte ranges, create the `N` partial uploads up front, upload them concurrently, and merge them server-side:

```python
from resumable_upload import TusClient

client = TusClient("http://localhost:8080/files", chunk_size=1 * 1024 * 1024)
url = client.upload_file("large.bin", parallel_uploads=4)
```

Constraints:

- Requires `file_path` (streams cannot be split deterministically).
- Incompatible with `stop_at`.
- The server must advertise the `concatenation` extension (this library does).

The wire interaction is identical to [`tus-js-client`'s](https://github.com/tus/tus-js-client) `parallelUploads` option, so the same servers work for both clients.

With `store_url=True` the partial URLs are remembered (like tus-js-client's `parallelUploadUrls`), so an interrupted parallel upload resumes each slice from its server offset on the next `upload_file(..., parallel_uploads=N)` call. The list is dropped once the final upload is created, or when `N` changes, or when the server no longer knows a partial (that slice is recreated).

## Manual partial / final control

For workflows that span devices or sessions — e.g., "upload these two halves separately, merge them tonight" — drive the primitives directly:

```python
url1 = client.create_partial_upload("part1.bin")
url2 = client.create_partial_upload("part2.bin")

final_url = client.create_final_upload(
    partial_urls=[url1, url2],
    metadata={"filename": "merged.bin"},
)
```

`create_partial_upload()` performs a complete upload of the given file and tags it `Upload-Concat: partial`. `create_final_upload()` issues a POST with `Upload-Concat: final;<url1> <url2> ...`; the server merges the partials in order. If some are still incomplete, any bundled backend answers `201` and the final stays pending until they complete (see [below](#unfinished-concatenation-concatenation-unfinished)); a backend without that extension answers `400`.

## Server-side semantics

- Partials carry an `is_partial` flag in storage and are never delivered to `on_upload_complete` individually — only the merged final upload fires the hook.
- `Upload-Expires` is applied to the final concatenated upload too, so the expiration extension covers merged objects just like ordinary uploads.
- If the `PATCH` that stores a partial's last bytes then fails to complete it, the next `HEAD` on that partial, or on a pending final over it, retries the completion and assembles the finals waiting on it. It retries only when the `PATCH` recorded that `on_chunk_received` had passed the last chunk, so this retry never completes a vetoed chunk. The cloud backends keep that record. SQLite keeps none and has no retry, since it assembles a final from fully written partials without waiting for completion. If the retry fails again, that `HEAD` answers with an error, and so does each later `HEAD` until the storage fault is fixed. The retry runs only under the server's upload lock, which is on by default: with `lock_backend=None`, or while another request holds the lock, the `HEAD` leaves the partial as it is. The default in-memory lock covers one process only: with several processes or instances, use a shared lock backend such as Redis, as for `PATCH`. A chunk hook that runs longer than the lock TTL can overlap the retry, as it can overlap another `PATCH`.
- All four bundled storage backends (SQLite, S3, GCS, Azure) implement `concatenate_uploads(...)` using their native primitives:
    - SQLite: streamed file-system stitch
    - S3: `UploadPartCopy`
    - GCS: `compose()`
    - Azure: each partial is downloaded and re-staged as one block, then `commit_block_list()`

## Unfinished concatenation (`concatenation-unfinished`)

A final upload may be POSTed **while its partials are still uploading**:

- `POST` with `Upload-Concat: final;<urls>` over incomplete partials returns
  `201` with a `Location` but **no** `Upload-Offset` / `Upload-Length` — the
  final is *pending*.
- `HEAD` on a pending final echoes `Upload-Concat: final;…` and omits both
  length headers until assembly completes (per spec).
- The `PATCH` that completes the **last** partial assembles the final
  atomically (concurrent completions assemble exactly once) and fires
  `on_upload_complete` for the final at that moment.
- An expired pending final is never assembled, even once its partials are
  complete: `HEAD` answers `410` and `on_upload_complete` does not fire.
- `PATCH` directly on a pending final returns `403`; `DELETE` works and leaves
  the partials untouched.
- `Tus-Max-Size` is enforced both at final creation (declared lengths) and at
  assembly time (covers deferred-length partials).

The extension token `concatenation-unfinished` is advertised in
`Tus-Extension` only when the storage backend sets
`supports_unfinished_concat = True`. All four bundled backends do; a third-party
backend that does not opt in answers `400` on incomplete partials.

### S3 requirements

- Every partial except the last must declare a length of at least 5 MiB, because
  S3 refuses to merge smaller parts. A final over a smaller or deferred-length
  non-last partial is rejected with `400`, whether or not the partials are
  complete.
- No partial, the last one included, may be larger than 5 GiB, the most S3 can
  copy into one part. A final over a partial with a larger declared length is
  rejected with `400`. A deferred-length last partial is accepted, but if it
  grows past 5 GiB the final can never be assembled and stays pending.
- The credentials need `s3:ListBucket` on the bucket for partial uploads. The
  server lists the finals waiting on a partial when that partial completes or is
  deleted; without the permission, those requests fail. This also applies to
  strict concatenation and the client's `parallel_uploads`, which worked without
  the permission in earlier versions.

### GCS requirements

- The credentials need `storage.objects.list` on the bucket for partial uploads,
  for the same reason as `s3:ListBucket` above. This also applies to strict
  concatenation and the client's `parallel_uploads`, which worked without the
  permission in earlier versions. The S3 size limits do not apply.

### Azure requirements

- The credentials need permission to list blobs in the container for partial
  uploads, for the same reason as `s3:ListBucket` above. With a SAS, that is the
  List (`l`) permission on the container; with Microsoft Entra ID, the
  `Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read` action.
  Strict concatenation and the client's `parallel_uploads` need the permission
  too; in earlier versions they worked without it.
- No partial may be larger than 4,000 MiB, the most Azure accepts in one block. A
  final over a partial with a larger declared length is rejected with `400`. A
  deferred-length partial is accepted, but if it grows past 4,000 MiB the final
  can never be assembled and stays pending.
- The server reads each partial into memory whole while merging.

## Examples

- `examples/client/parallel_upload.py` — `parallel_uploads=N` end-to-end.
