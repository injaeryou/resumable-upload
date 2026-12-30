"""HEAD handler — return current upload offset and metadata."""

from __future__ import annotations

import base64
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from resumable_upload.server.headers import format_expiry

if TYPE_CHECKING:
    from resumable_upload.server.core import TusServerCore

logger = logging.getLogger(__name__)


def _is_pending_final(upload: dict | None) -> bool:
    return bool(upload and upload.get("concat_partial_ids") and not upload.get("completed"))


def _is_expired(upload: dict) -> bool:
    expires_at = upload.get("expires_at")
    return bool(expires_at and expires_at < datetime.now(UTC))


def _is_stalled_partial(upload: dict | None) -> bool:
    """A partial whose last PATCH committed the full offset but failed to complete.

    The client's resume HEAD reads such a partial as fully uploaded, so no
    further PATCH comes to finish it, and any pending final waits on it.
    An expired one is left to answer 410.
    """
    return bool(
        upload
        and upload.get("is_partial")
        and not upload.get("completed")
        and upload["upload_length"] is not None
        and upload["offset"] == upload["upload_length"]
        and not _is_expired(upload)
    )


def _heal_stalled_partial(server: TusServerCore, upload_id: str) -> None:
    """Retry the failed completion, then assemble the finals waiting on it.

    Only after the PATCH recorded that its chunk hook passed the last chunk
    (``Storage.completion_started``): offset alone does not say the hook
    approved, since it may still be running past the lock TTL, or it vetoed
    and the delete that follows failed.

    Only under the upload's lock: without it, a PATCH that has committed the
    offset may still be running its ``on_chunk_received`` hook or its own
    ``complete_upload``. So nothing happens with no lock backend, or when
    another request holds the lock. Errors are not caught: a failed retry
    answers the HEAD with an error.
    """
    from resumable_upload.server.handlers.patch import _assemble_pending_finals

    locks = server._locks
    if locks is None:
        return
    token = locks.acquire(upload_id, ttl_seconds=server._lock_ttl)
    if token is None:
        return
    try:
        upload = server.storage.get_upload(upload_id)
        if not _is_stalled_partial(upload):
            return
        if not server.storage.completion_started(upload_id):
            logger.warning(
                "Partial upload %s has all its bytes but no completion record; not retrying",
                upload_id,
            )
            return
        if server.storage.complete_upload(upload_id):
            logger.info("Completed stalled partial upload %s on HEAD", upload_id)
            if server._metrics is not None:
                server._metrics.inc("tusd_uploads_finished_total")
            _assemble_pending_finals(server, upload_id)
    finally:
        locks.release(upload_id, token)


async def _heal_stalled_partial_async(server: TusServerCore, upload_id: str) -> None:
    """Async sibling of :func:`_heal_stalled_partial`."""
    from resumable_upload.server.handlers.patch import _assemble_pending_finals_async

    locks = server._locks
    if locks is None:
        return
    token = await locks.acquire_async(upload_id, ttl_seconds=server._lock_ttl)
    if token is None:
        return
    try:
        upload = await server.storage.get_upload_async(upload_id)
        if not _is_stalled_partial(upload):
            return
        if not await server.storage.completion_started_async(upload_id):
            logger.warning(
                "Partial upload %s has all its bytes but no completion record; not retrying",
                upload_id,
            )
            return
        if await server.storage.complete_upload_async(upload_id):
            logger.info("Completed stalled partial upload %s on HEAD", upload_id)
            if server._metrics is not None:
                server._metrics.inc("tusd_uploads_finished_total")
            await _assemble_pending_finals_async(server, upload_id)
    finally:
        await locks.release_async(upload_id, token)


def handle_head(
    server: TusServerCore, upload_id: str, headers: dict[str, str]
) -> tuple[int, dict[str, str], bytes]:
    upload = server.storage.get_upload(upload_id)
    if _is_stalled_partial(upload):
        _heal_stalled_partial(server, upload_id)
        upload = server.storage.get_upload(upload_id)
    if _is_pending_final(upload):
        # Retry a possibly-stranded assembly (e.g. a transient I/O failure
        # rolled the claim back); HEAD polling is the natural retry path.
        # A client may poll only the final, so stalled partials heal here too.
        from resumable_upload.server.handlers.patch import try_assemble_one

        if upload is not None and not _is_expired(upload):
            for partial_id in upload["concat_partial_ids"]:
                if _is_stalled_partial(server.storage.get_upload(partial_id)):
                    _heal_stalled_partial(server, partial_id)
        try_assemble_one(server, upload_id)
        # Re-read: assembled, or deleted if assembly was refused (e.g.
        # exceeded Tus-Max-Size).
        upload = server.storage.get_upload(upload_id)
    return _build_head_response(server, upload_id, upload)


async def handle_head_async(
    server: TusServerCore, upload_id: str, headers: dict[str, str]
) -> tuple[int, dict[str, str], bytes]:
    upload = await server.storage.get_upload_async(upload_id)
    if _is_stalled_partial(upload):
        await _heal_stalled_partial_async(server, upload_id)
        upload = await server.storage.get_upload_async(upload_id)
    if _is_pending_final(upload):
        from resumable_upload.server.handlers.patch import try_assemble_one_async

        if upload is not None and not _is_expired(upload):
            for partial_id in upload["concat_partial_ids"]:
                if _is_stalled_partial(await server.storage.get_upload_async(partial_id)):
                    await _heal_stalled_partial_async(server, partial_id)
        await try_assemble_one_async(server, upload_id)
        upload = await server.storage.get_upload_async(upload_id)
    return _build_head_response(server, upload_id, upload)


def _build_head_response(
    server: TusServerCore, upload_id: str, upload: dict | None
) -> tuple[int, dict[str, str], bytes]:
    if not upload:
        logger.warning("Upload not found: %s", upload_id)
        return server._error_response(404, "Upload not found")

    expires_at = upload.get("expires_at")
    if _is_expired(upload):
        logger.warning("Upload expired: %s", upload_id)
        return server._error_response(410, "Upload has expired")

    logger.debug(
        "HEAD request for upload %s: offset=%s, length=%s",
        upload_id,
        upload["offset"],
        upload["upload_length"],
    )
    response_headers = {
        "Tus-Resumable": server.TUS_VERSION,
        "Cache-Control": "no-store",
    }
    # A pending (unassembled) final has no meaningful offset; the spec
    # forbids Upload-Offset on a final's HEAD until concatenation finished.
    if not _is_pending_final(upload):
        response_headers["Upload-Offset"] = str(upload["offset"])
    if upload["upload_length"] is None:
        if not upload.get("concat_partial_ids"):
            # Upload-Defer-Length extension: length not yet committed.
            # (A *pending* final upload — concatenation-unfinished — also has
            # no length yet, but it is not a defer-length upload; both length
            # headers are simply omitted until assembly.)
            response_headers["Upload-Defer-Length"] = "1"
    else:
        response_headers["Upload-Length"] = str(upload["upload_length"])

    if expires_at:
        response_headers["Upload-Expires"] = format_expiry(expires_at)

    metadata = upload.get("metadata", {})
    if metadata:
        encoded_metadata = []
        for key, value in metadata.items():
            value_bytes = value.encode("utf-8")
            encoded_value = base64.b64encode(value_bytes).decode("ascii")
            encoded_metadata.append(f"{key} {encoded_value}")
        response_headers["Upload-Metadata"] = ",".join(encoded_metadata)

    # Concatenation extension: HEAD must advertise Upload-Concat so a
    # spec-conformant client can tell partials and finals apart from normal
    # uploads. Finals echo the (relative) URLs of their source partials.
    if upload.get("is_partial"):
        response_headers["Upload-Concat"] = "partial"
    elif upload.get("concat_partial_ids"):
        urls = " ".join(f"{server.base_path}/{pid}" for pid in upload["concat_partial_ids"])
        response_headers["Upload-Concat"] = f"final;{urls}"

    return (200, response_headers, b"")
