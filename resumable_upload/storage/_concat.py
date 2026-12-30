"""Shared ``concatenation-unfinished`` logic for object-store backends.

SQLite can ask "which finals wait on this partial?" with a query; an object
store cannot. Each pending final therefore leaves an empty marker object per
partial at ``{prefix}/{partial_id}.pending/{final_id}``. Markers are only
hints: the final's own info object is the source of truth, so a marker left
behind by a crash is ignored.
"""

import logging
import threading
import uuid
from abc import abstractmethod
from datetime import UTC, datetime
from typing import Any

from resumable_upload.storage.base import Storage

logger = logging.getLogger(__name__)


class UnfinishedConcatMixin(Storage):
    """Concatenation (strict and unfinished) on top of a few object primitives."""

    supports_unfinished_concat = True

    def _init_unfinished_concat(self) -> None:
        """Set up the per-instance state. Called by each backend's constructor."""
        # Finals this instance is merging right now.
        self._assembling: set[str] = set()
        self._assembling_lock = threading.Lock()

    # -- Supplied by each backend --------------------------------------------

    @abstractmethod
    def _object_key(self, upload_id: str) -> str:
        """Key of the assembled object."""

    @abstractmethod
    def _read_info(self, upload_id: str) -> dict | None:
        """Read the info object, or None if it does not exist."""

    @abstractmethod
    def _write_info(self, upload_id: str, info: dict) -> None:
        """Write the info object unconditionally."""

    @abstractmethod
    def _read_info_versioned(self, upload_id: str) -> tuple[dict, Any] | None:
        """Read the info object together with its version (ETag / generation)."""

    @abstractmethod
    def _write_info_if_unchanged(self, upload_id: str, info: dict, version: Any) -> bool:
        """Write info only if ``version`` is still current; False if it is not."""

    @abstractmethod
    def _pending_prefix(self, partial_id: str) -> str:
        """Key prefix of the markers for ``partial_id``, trailing slash included."""

    @abstractmethod
    def _put_marker(self, key: str) -> None:
        """Create an empty object."""

    @abstractmethod
    def _list_keys(self, prefix: str) -> list[str]:
        """List every key under ``prefix``, across all result pages."""

    @abstractmethod
    def _delete_key(self, key: str) -> None:
        """Delete an object. A missing key is not an error."""

    @abstractmethod
    def _merge_partials(self, final_id: str, partials: list[dict]) -> None:
        """Write the final object from the partials' objects, in order.

        Must not touch the final's info, and must replace the object as a
        whole: concurrent assemblers may both get here.
        """

    @abstractmethod
    def _final_info_extra(self) -> dict:
        """Backend-specific fields for a final upload's info."""

    def _check_mergeable(self, partials: list[dict]) -> None:  # noqa: B027
        """Raise ValueError if the backend could never merge these partials."""

    # -- Storage API ---------------------------------------------------------

    def mark_completion_started(self, upload_id: str) -> None:
        found = self._read_info_versioned(upload_id)
        if found is None:
            return
        info, version = found
        info["completion_started"] = True
        # Conditional, so a DELETE in between (no lock backend) is not undone.
        if not self._write_info_if_unchanged(upload_id, info, version):
            logger.debug("Upload %s changed while recording its completion; skipped", upload_id)

    def completion_started(self, upload_id: str) -> bool:
        info = self._read_info(upload_id)
        return bool(info and info.get("completion_started"))

    def concatenate_uploads(
        self,
        final_id: str,
        partial_ids: list[str],
        metadata: dict[str, str],
        *,
        expires_at: datetime | None = None,
        allow_unfinished: bool = False,
    ) -> int | None:
        """Merge partial uploads into a final one, or leave it pending.

        With ``allow_unfinished=True``, incomplete partials produce a pending
        final and a ``None`` result instead of an error; assembly then happens
        in :meth:`try_assemble_final`.
        """
        partials = []
        for pid in partial_ids:
            p = self.get_upload(pid)
            if p is None:
                raise ValueError(f"partial upload not found: {pid}")
            if not p.get("is_partial"):
                raise ValueError(f"upload {pid} is not a partial upload")
            # Not offset == upload_length: PATCH commits the offset before
            # complete_upload() creates the object the merge copies from.
            if not p["completed"] and not allow_unfinished:
                raise ValueError(f"partial upload {pid} is not complete")
            # creation-with-upload can complete a partial with more bytes than
            # it declared; the total below would then understate the merge.
            if p["completed"] and p["offset"] != p["upload_length"]:
                raise ValueError(f"partial upload {pid} does not match its declared length")
            partials.append(p)
        self._check_mergeable(partials)

        info = {
            "upload_id": final_id,
            "upload_length": None,
            "offset": 0,
            "metadata": metadata,
            "created_at": datetime.now(UTC).isoformat(),
            "expires_at": expires_at.isoformat() if expires_at else None,
            "completed": False,
            "is_partial": False,
            "concat_partial_ids": partial_ids,
            **self._final_info_extra(),
        }

        if all(p["completed"] for p in partials):
            self._merge_partials(final_id, partials)
            total = sum(p["upload_length"] for p in partials)
            info.update(upload_length=total, offset=total, completed=True)
            self._write_info(final_id, info)
            logger.info("Merged %s partials into %s (%s bytes)", len(partials), final_id, total)
            return total

        # Info first, then markers, then a re-check: a partial completing
        # meanwhile either finds the marker or is seen by the re-check.
        self._write_info(final_id, info)
        try:
            for pid in dict.fromkeys(partial_ids):
                self._put_marker(self._pending_prefix(pid) + final_id)
        except Exception:
            # The client never learns this id, so it could not delete the
            # final that would keep blocking DELETE of its partials. One that
            # another process assembled meanwhile blocks nothing: keep it.
            current = self._read_info(final_id)
            if current is not None and not current["completed"]:
                self.delete_upload(final_id)
            raise
        try:
            return self.try_assemble_final(final_id)
        except Exception:
            # The final is durable by now, so report it as pending: failing the
            # request would hide its id from the client. Do not delete it, as
            # another process may already have assembled it.
            logger.exception("Re-check of new final %s failed; it stays pending", final_id)
            return None

    def find_pending_finals_for_partial(self, partial_id: str) -> list[str]:
        pending = []
        for key in self._list_keys(self._pending_prefix(partial_id)):
            final_id = key.rsplit("/", 1)[1]
            info = self._read_info(final_id)
            if info is not None and not info["completed"]:
                pending.append(final_id)
        return pending

    def try_assemble_final(self, final_id: str, *, max_total: int | None = None) -> int | None:
        found = self._read_info_versioned(final_id)
        if found is None or found[0]["completed"] or not found[0].get("concat_partial_ids"):
            return None
        info, version = found

        partials = []
        for pid in info["concat_partial_ids"]:
            p = self.get_upload(pid)
            if p is None or not p["completed"] or p["offset"] != p["upload_length"]:
                return None  # still pending (or a partial vanished or has the wrong size)
            partials.append(p)

        total = sum(p["upload_length"] for p in partials)
        if max_total is not None and total > max_total:
            # No client request is left to answer with a 413.
            logger.warning(
                "Pending final %s would be %s bytes (> max %s); deleting",
                final_id,
                total,
                max_total,
            )
            self.delete_upload(final_id)
            return None

        # Every HEAD on a pending final gets here, so do not start a second merge
        # while one is running. Taken only now that all partials are complete: a
        # caller that saw an incomplete one must not turn the last PATCH away.
        with self._assembling_lock:
            if final_id in self._assembling:
                return None
            self._assembling.add(final_id)
        try:
            if not self._merge_and_commit(final_id, info, version, partials, total):
                return None
        finally:
            with self._assembling_lock:
                self._assembling.discard(final_id)
        self._drop_pending_markers(final_id, info)
        return total

    def _merge_and_commit(
        self, final_id: str, info: dict, version: Any, partials: list[dict], total: int
    ) -> bool:
        """Merge the partials and mark the final completed; False if we did not."""
        # Merge before committing: a crash in between leaves the final pending
        # with nothing to roll back. Concurrent assemblers write identical
        # objects, and the conditional write below picks the one that reports.
        try:
            # Again, as a deferred length was not known at creation.
            self._check_mergeable(partials)
            self._merge_partials(final_id, partials)
        except Exception:
            logger.exception("Assembly of final %s failed; it stays pending", final_id)
            return False

        # The token tells our own commit from a rival's: when the response to an
        # applied write is lost, the SDK's retry fails the version check.
        token = uuid.uuid4().hex
        info.update(upload_length=total, offset=total, completed=True, assembly_token=token)
        if not self._write_info_if_unchanged(final_id, info, version):
            current = self._read_info(final_id)
            if current is None:
                # Lost to a DELETE: remove the object we just wrote.
                self._delete_key(self._object_key(final_id))
                return False
            if current.get("assembly_token") != token:
                return False  # another assembler won; the object is its too
        return True

    def _drop_pending_markers(self, final_id: str, info: dict | None) -> None:
        """Remove the markers of a final that is no longer pending.

        Failures are logged, not raised: a leftover marker is harmless, while
        raising after the final was committed would lose on_upload_complete.
        """
        for pid in dict.fromkeys((info or {}).get("concat_partial_ids") or []):
            key = self._pending_prefix(pid) + final_id
            try:
                self._delete_key(key)
            except Exception:
                logger.warning("Could not delete pending marker %s", key, exc_info=True)
