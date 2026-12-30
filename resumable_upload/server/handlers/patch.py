"""PATCH handler — append a chunk to an in-progress upload."""

from __future__ import annotations

import base64
import binascii
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from resumable_upload.exceptions import TusHookError
from resumable_upload.server.handlers.head import _is_expired
from resumable_upload.server.headers import format_expiry

if TYPE_CHECKING:
    from resumable_upload.server.core import TusServerCore

logger = logging.getLogger(__name__)


@dataclass
class _PatchPlan:
    """Validated decision for a PATCH, produced without touching storage I/O.

    The sync and async handlers run :func:`_plan_patch` to apply every TUS
    protocol rule (offset, checksum, defer-length, size limits) in one place,
    then perform their respective sync/async I/O against this plan.
    """

    expected_offset: int
    new_offset: int
    effective_length: int | None  # None: deferred length not committed yet
    commit_length: int | None
    expires_at: datetime | None


def _plan_patch(
    server: TusServerCore,
    upload_id: str,
    upload: dict,
    headers: dict[str, str],
    body: bytes,
) -> _PatchPlan | tuple[int, dict[str, str], bytes]:
    """Validate a PATCH request against the TUS protocol rules (no I/O).

    Returns a :class:`_PatchPlan` describing the writes to perform, or an
    error response tuple if any rule is violated.
    """
    expires_at = upload.get("expires_at")
    if expires_at and expires_at < datetime.now(UTC):
        logger.warning("Upload expired: %s", upload_id)
        return server._error_response(410, "Upload has expired")

    if upload.get("completed"):
        logger.warning("Upload already completed: %s", upload_id)
        return server._error_response(403, "Upload already completed")

    if upload.get("concat_partial_ids"):
        # A final (concatenated) upload never accepts data directly — this
        # catches *pending* finals (concatenation-unfinished); completed
        # finals are already rejected above.
        logger.warning("PATCH on final upload rejected: %s", upload_id)
        return server._error_response(403, "Cannot PATCH a final (concatenated) upload")

    content_type = headers.get("content-type", "")
    if content_type != "application/offset+octet-stream":
        logger.error("Invalid Content-Type: %s", content_type)
        return server._error_response(415, "Invalid Content-Type")

    # Upload-Defer-Length: the client sends Upload-Length on whichever PATCH
    # comes once it knows the length (tus-js-client: the last one); until
    # then data PATCHes carry no length.
    commit_length: int | None = None
    effective_length: int | None = upload["upload_length"]
    patch_upload_length = headers.get("upload-length")
    if effective_length is None and patch_upload_length is not None:
        try:
            commit_length = int(patch_upload_length)
        except ValueError:
            return server._error_response(400, "Invalid Upload-Length header")
        if commit_length < 0:
            return server._error_response(400, "Upload-Length must not be negative")
        if server.max_size > 0 and commit_length > server.max_size:
            return server._error_response(413, "Upload exceeds maximum size")
        if commit_length < upload["offset"]:
            return server._error_response(400, "Upload-Length smaller than current offset")
        effective_length = commit_length
    elif patch_upload_length is not None:
        # Length already committed: reject attempts to change it.
        try:
            resent_length = int(patch_upload_length)
        except ValueError:
            return server._error_response(400, "Invalid Upload-Length header")
        if resent_length != effective_length:
            return server._error_response(
                400, "Upload-Length already committed and cannot be changed"
            )

    upload_offset_str = headers.get("upload-offset")
    if not upload_offset_str:
        logger.error("Missing Upload-Offset header")
        return server._error_response(400, "Missing Upload-Offset header")

    try:
        upload_offset = int(upload_offset_str)
    except ValueError:
        logger.error("Invalid Upload-Offset header: %s", upload_offset_str)
        return server._error_response(400, "Invalid Upload-Offset header")

    if upload_offset < 0:
        logger.error("Negative Upload-Offset: %s", upload_offset)
        return server._error_response(400, "Upload-Offset must not be negative")

    if upload_offset != upload["offset"]:
        logger.error(
            "Upload-Offset mismatch: expected %s, got %s",
            upload["offset"],
            upload_offset,
        )
        return server._error_response(409, "Upload-Offset mismatch")

    upload_checksum = headers.get("upload-checksum")
    if upload_checksum:
        try:
            algo, checksum = upload_checksum.split(" ", 1)
        except ValueError:
            return server._error_response(400, "Invalid Upload-Checksum header")
        if not server._checksums.is_supported(algo):
            logger.error("Unsupported checksum algorithm: %s", algo)
            return server._error_response(400, f"Unsupported checksum algorithm: {algo}")
        try:
            provided = base64.b64decode(checksum).hex()
        except (binascii.Error, ValueError) as e:
            logger.error("Invalid Upload-Checksum header: %s", e)
            return server._error_response(400, "Invalid Upload-Checksum header")
        computed = server._checksums.compute(algo, body)
        if computed != provided:
            logger.error("Checksum mismatch for upload %s", upload_id)
            return server._error_response(460, "Checksum mismatch")

    new_offset = upload_offset + len(body)
    if effective_length is None:
        # Length still unknown: Tus-Max-Size caps the bytes received so far.
        if server.max_size > 0 and new_offset > server.max_size:
            return server._error_response(413, "Upload exceeds maximum size")
    elif new_offset > effective_length:
        logger.error(
            "Chunk exceeds upload length: %s > %s",
            new_offset,
            effective_length,
        )
        return server._error_response(400, "Chunk would exceed declared upload length")

    if server.max_chunk_size > 0 and len(body) > server.max_chunk_size:
        logger.warning(
            "Chunk size %s exceeds max_chunk_size %s",
            len(body),
            server.max_chunk_size,
        )
        return server._error_response(413, "Chunk exceeds maximum chunk size")

    return _PatchPlan(
        expected_offset=upload_offset,
        new_offset=new_offset,
        effective_length=effective_length,
        commit_length=commit_length,
        expires_at=expires_at,
    )


def _run_chunk_hook(
    server: TusServerCore, upload_id: str, new_offset: int, chunk_size: int
) -> TusHookError | None:
    """Invoke on_chunk_received; return the TusHookError when it wants a stop."""
    if not server._on_chunk_received:
        return None
    try:
        server._on_chunk_received(upload_id, new_offset, chunk_size)
    except TusHookError as e:
        logger.warning("on_chunk_received stopped upload %s: %s", upload_id, e.body)
        return e
    except Exception:
        logger.exception("Error in on_chunk_received hook")
    return None


def _fire_chunk_hook(
    server: TusServerCore, upload_id: str, new_offset: int, chunk_size: int
) -> tuple[int, dict[str, str], bytes] | None:
    """post-receive: fire on_chunk_received; TusHookError stops the upload.

    Returns an error response when the hook stopped the upload (the upload is
    deleted first, mirroring tusd's StopUpload), else None.
    """
    e = _run_chunk_hook(server, upload_id, new_offset, chunk_size)
    if e is None:
        return None
    server.storage.delete_upload(upload_id)
    return (e.status_code, {"Tus-Resumable": server.TUS_VERSION}, e.body.encode())


async def _fire_chunk_hook_async(
    server: TusServerCore, upload_id: str, new_offset: int, chunk_size: int
) -> tuple[int, dict[str, str], bytes] | None:
    """Async sibling of :func:`_fire_chunk_hook` (async storage delete)."""
    e = _run_chunk_hook(server, upload_id, new_offset, chunk_size)
    if e is None:
        return None
    await server.storage.delete_upload_async(upload_id)
    return (e.status_code, {"Tus-Resumable": server.TUS_VERSION}, e.body.encode())


def _fire_final_complete(server: TusServerCore, final_id: str) -> None:
    """Metrics + on_upload_complete for a just-assembled pending final."""
    if server._metrics is not None:
        server._metrics.inc("tusd_uploads_finished_total")
    if server._on_upload_complete:
        final = server.storage.get_upload(final_id)
        file_info = server.storage.get_file_info(final_id)
        server._invoke_post_hook(
            server._on_upload_complete,
            final_id,
            (final or {}).get("metadata", {}),
            file_info,
        )


async def _fire_final_complete_async(server: TusServerCore, final_id: str) -> None:
    """Async sibling of :func:`_fire_final_complete` (no event-loop blocking)."""
    if server._metrics is not None:
        server._metrics.inc("tusd_uploads_finished_total")
    if server._on_upload_complete:
        final = await server.storage.get_upload_async(final_id)
        file_info = await server.storage.get_file_info_async(final_id)
        server._invoke_post_hook(
            server._on_upload_complete,
            final_id,
            (final or {}).get("metadata", {}),
            file_info,
        )


def _assembly_max_total(server: TusServerCore) -> int | None:
    return server.max_size if server.max_size > 0 else None


def try_assemble_one(server: TusServerCore, final_id: str) -> int | None:
    """Assemble one pending final (honoring Tus-Max-Size) and fire completion.

    Shared by the PATCH trigger and by HEAD's retry of a stranded assembly.
    An expired final is left alone: it answers 410 and never fires the hook.
    """
    final = server.storage.get_upload(final_id)
    if final is None:
        return None
    if _is_expired(final):
        logger.info("Pending final %s has expired; not assembling", final_id)
        return None
    try:
        total = server.storage.try_assemble_final(final_id, max_total=_assembly_max_total(server))
    except NotImplementedError:
        return None
    if total is not None:
        logger.info("Assembled pending final upload %s", final_id)
        _fire_final_complete(server, final_id)
    return total


async def try_assemble_one_async(server: TusServerCore, final_id: str) -> int | None:
    """Async sibling of :func:`try_assemble_one`."""
    final = await server.storage.get_upload_async(final_id)
    if final is None:
        return None
    if _is_expired(final):
        logger.info("Pending final %s has expired; not assembling", final_id)
        return None
    try:
        total = await server.storage.try_assemble_final_async(
            final_id, max_total=_assembly_max_total(server)
        )
    except NotImplementedError:
        return None
    if total is not None:
        logger.info("Assembled pending final upload %s", final_id)
        await _fire_final_complete_async(server, final_id)
    return total


def _assemble_pending_finals(server: TusServerCore, partial_id: str) -> None:
    """concatenation-unfinished: assemble any pending finals waiting on this partial."""
    try:
        pending = server.storage.find_pending_finals_for_partial(partial_id)
    except NotImplementedError:
        return
    for final_id in pending:
        try_assemble_one(server, final_id)


async def _assemble_pending_finals_async(server: TusServerCore, partial_id: str) -> None:
    """Async sibling of :func:`_assemble_pending_finals`."""
    try:
        pending = await server.storage.find_pending_finals_for_partial_async(partial_id)
    except NotImplementedError:
        return
    for final_id in pending:
        await try_assemble_one_async(server, final_id)


def _patch_response(plan: _PatchPlan, server: TusServerCore) -> tuple[int, dict[str, str], bytes]:
    response_headers = {
        "Tus-Resumable": server.TUS_VERSION,
        "Upload-Offset": str(plan.new_offset),
    }
    if plan.expires_at:
        response_headers["Upload-Expires"] = format_expiry(plan.expires_at)
    return (204, response_headers, b"")


def handle_patch(
    server: TusServerCore,
    upload_id: str,
    headers: dict[str, str],
    body: bytes,
) -> tuple[int, dict[str, str], bytes]:
    upload = server.storage.get_upload(upload_id)
    if not upload:
        logger.warning("Upload not found: %s", upload_id)
        return server._error_response(404, "Upload not found")

    plan = _plan_patch(server, upload_id, upload, headers, body)
    if not isinstance(plan, _PatchPlan):
        return plan

    # Write chunk then atomically advance offset. If another concurrent request
    # already advanced the offset, return 409.
    server.storage.write_chunk(upload_id, plan.expected_offset, body)
    if not server.storage.update_offset_atomic(upload_id, plan.expected_offset, plan.new_offset):
        return server._error_response(409, "Concurrent write conflict; use HEAD to re-sync")
    # Commit a deferred length only after winning the offset swap: a losing
    # PATCH must not leave its length behind for the winner's bytes.
    if plan.commit_length is not None:
        server.storage.set_upload_length(upload_id, plan.commit_length)

    if server._metrics is not None:
        server._metrics.inc("tusd_bytes_received_total", value=len(body))

    stopped = _fire_chunk_hook(server, upload_id, plan.new_offset, len(body))
    if stopped is not None:
        return stopped

    logger.info(
        "PATCH upload %s: wrote %s bytes, new offset: %s/%s",
        upload_id,
        len(body),
        plan.new_offset,
        plan.effective_length,
    )

    completion_result = None
    reached_end = plan.effective_length is not None and plan.new_offset >= plan.effective_length
    if reached_end and upload.get("is_partial"):
        # The chunk hook passed the last chunk: from here a HEAD may retry a
        # failed completion (handlers/head.py).
        server.storage.mark_completion_started(upload_id)
    if reached_end and server.storage.complete_upload(upload_id):
        if server._metrics is not None:
            server._metrics.inc("tusd_uploads_finished_total")
        # Concatenation partials never fire on_upload_complete individually;
        # only the final (concatenated) upload does.
        if server._on_upload_complete and not upload.get("is_partial"):
            file_info = server.storage.get_file_info(upload_id)
            completion_result = server._invoke_post_hook(
                server._on_upload_complete,
                upload_id,
                upload.get("metadata", {}),
                file_info,
            )
        if upload.get("is_partial"):
            _assemble_pending_finals(server, upload_id)

    return server._apply_completion_response(completion_result, _patch_response(plan, server))


async def handle_patch_async(
    server: TusServerCore,
    upload_id: str,
    headers: dict[str, str],
    body: bytes,
) -> tuple[int, dict[str, str], bytes]:
    """Async sibling of :func:`handle_patch`.

    Shares :func:`_plan_patch` for all protocol validation; only the storage
    I/O is awaited so true-async backends never block the event loop.
    """
    upload = await server.storage.get_upload_async(upload_id)
    if not upload:
        logger.warning("Upload not found: %s", upload_id)
        return server._error_response(404, "Upload not found")

    plan = _plan_patch(server, upload_id, upload, headers, body)
    if not isinstance(plan, _PatchPlan):
        return plan

    await server.storage.write_chunk_async(upload_id, plan.expected_offset, body)
    if not await server.storage.update_offset_atomic_async(
        upload_id, plan.expected_offset, plan.new_offset
    ):
        return server._error_response(409, "Concurrent write conflict; use HEAD to re-sync")
    if plan.commit_length is not None:
        await server.storage.set_upload_length_async(upload_id, plan.commit_length)

    if server._metrics is not None:
        server._metrics.inc("tusd_bytes_received_total", value=len(body))

    stopped = await _fire_chunk_hook_async(server, upload_id, plan.new_offset, len(body))
    if stopped is not None:
        return stopped

    logger.info(
        "PATCH upload %s: wrote %s bytes, new offset: %s/%s",
        upload_id,
        len(body),
        plan.new_offset,
        plan.effective_length,
    )

    completion_result = None
    reached_end = plan.effective_length is not None and plan.new_offset >= plan.effective_length
    if reached_end and upload.get("is_partial"):
        # The chunk hook passed the last chunk: from here a HEAD may retry a
        # failed completion (handlers/head.py).
        await server.storage.mark_completion_started_async(upload_id)
    if reached_end and await server.storage.complete_upload_async(upload_id):
        if server._metrics is not None:
            server._metrics.inc("tusd_uploads_finished_total")
        if server._on_upload_complete and not upload.get("is_partial"):
            file_info = await server.storage.get_file_info_async(upload_id)
            completion_result = server._invoke_post_hook(
                server._on_upload_complete,
                upload_id,
                upload.get("metadata", {}),
                file_info,
            )
        if upload.get("is_partial"):
            await _assemble_pending_finals_async(server, upload_id)

    return server._apply_completion_response(completion_result, _patch_response(plan, server))
