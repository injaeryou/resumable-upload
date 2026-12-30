"""Regression tests for concatenation-unfinished data-loss fixes:

- a partial referenced by a pending final must not be deletable (409);
- a crash between the assembly claim and completion must be recoverable.
"""

import asyncio
import os
import shutil
import sqlite3
import tempfile
import threading

import pytest

from resumable_upload.exceptions import TusHookError
from resumable_upload.server import TusServer
from resumable_upload.storage import SQLiteStorage


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def storage():
    temp_dir = tempfile.mkdtemp()
    try:
        yield SQLiteStorage(
            db_path=os.path.join(temp_dir, "u.db"),
            upload_dir=os.path.join(temp_dir, "files"),
        )
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _h(**extra):
    base = {"Tus-Resumable": "1.0.0"}
    base.update(extra)
    return base


def _create_partial(server, length: int) -> str:
    _, headers, _ = server.handle_request(
        "POST",
        "/files",
        _h(**{"Upload-Length": str(length), "Upload-Concat": "partial"}),
        b"",
    )
    return headers["Location"]


def _patch(server, location: str, data: bytes, offset: int = 0) -> int:
    status, _, _ = server.handle_request(
        "PATCH",
        location,
        _h(
            **{
                "Upload-Offset": str(offset),
                "Content-Type": "application/offset+octet-stream",
            }
        ),
        data,
    )
    return status


class TestDeletePartialGuard:
    """A partial referenced by a pending final must not be deletable."""

    def test_delete_referenced_partial_409(self, storage):
        server = TusServer(storage=storage, base_path="/files")
        a = _create_partial(server, 3)  # stays incomplete
        b = _create_partial(server, 3)
        assert _patch(server, b, b"bbb") == 204

        status, _, _ = server.handle_request(
            "POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b""
        )
        assert status == 201

        # B is complete but still needed by the pending final.
        status, _, body = server.handle_request("DELETE", b, _h(), b"")
        assert status == 409
        assert b"unfinished concatenation" in body
        assert storage.get_upload(b.rsplit("/", 1)[1]) is not None

    def test_delete_allowed_after_assembly(self, storage):
        server = TusServer(storage=storage, base_path="/files")
        a = _create_partial(server, 3)
        b = _create_partial(server, 3)
        assert _patch(server, b, b"bbb") == 204
        server.handle_request("POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b"")
        assert _patch(server, a, b"aaa") == 204  # completes → final assembles

        status, _, _ = server.handle_request("DELETE", b, _h(), b"")
        assert status == 204

    def test_delete_unreferenced_partial_allowed(self, storage):
        server = TusServer(storage=storage, base_path="/files")
        a = _create_partial(server, 3)
        assert _patch(server, a, b"aaa") == 204
        status, _, _ = server.handle_request("DELETE", a, _h(), b"")
        assert status == 204

    @pytest.mark.anyio
    async def test_delete_referenced_partial_409_async(self, storage):
        server = TusServer(storage=storage, base_path="/files")
        a = _create_partial(server, 3)
        b = _create_partial(server, 3)
        assert _patch(server, b, b"bbb") == 204
        server.handle_request("POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b"")

        status, _, _ = await server.handle_request_async("DELETE", b, _h(), b"")
        assert status == 409


class TestCrashSafeAssembly:
    def test_head_reclaims_a_crashed_assembly_claim(self, storage):
        """A crash between the claim UPDATE and complete_upload must be
        recoverable: the next HEAD re-claims and finishes assembly."""
        server = TusServer(storage=storage, base_path="/files")
        a = _create_partial(server, 3)
        b = _create_partial(server, 3)
        server.handle_request("POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b"")

        # Find the final's id (the only non-partial row).
        conn = sqlite3.connect(storage.db_path)
        (final_id,) = conn.execute("SELECT upload_id FROM uploads WHERE is_partial = 0").fetchone()

        # Complete both partials without triggering assembly (simulates the
        # window where assembly ran on another code path).
        orig = storage.find_pending_finals_for_partial
        storage.find_pending_finals_for_partial = lambda pid: []
        try:
            assert _patch(server, a, b"aaa") == 204
            assert _patch(server, b, b"bbb") == 204
        finally:
            storage.find_pending_finals_for_partial = orig

        # Simulate the crash: claim committed (upload_length = total), file
        # never copied, completed still 0.
        conn.execute("UPDATE uploads SET upload_length = 6 WHERE upload_id = ?", (final_id,))
        conn.commit()
        conn.close()

        status, headers, _ = server.handle_request("HEAD", f"/files/{final_id}", _h(), b"")
        assert status == 200
        assert headers["Upload-Offset"] == "6"
        assert headers["Upload-Length"] == "6"
        assert storage.read_file(final_id) == b"aaabbb"


class _HookGate:
    """A last-chunk ``on_chunk_received`` that parks, then vetoes.

    ``in_hook`` is set once the PATCH has committed its offset and entered the
    hook; the hook then waits on ``go`` (bounded, so a bug cannot hang the
    suite) and raises ``TusHookError`` to veto the upload.
    """

    def __init__(self):
        self.in_hook = threading.Event()
        self.go = threading.Event()

    def __call__(self, upload_id, offset, chunk_size):
        self.in_hook.set()
        self.go.wait(timeout=5)
        raise TusHookError("vetoed", status_code=403)


def _run_patch_in_thread(target):
    result = {}

    def run():
        result["value"] = target()

    thread = threading.Thread(target=run)
    thread.start()
    return thread, result


class TestOnlyCompletedPartialsAssemble:
    """A partial counts as finished once ``completed``, not at ``offset == length``.

    PATCH commits the offset, then runs ``on_chunk_received`` (which may veto
    and delete), then ``complete_upload``. Assembling in that window would
    publish bytes the hook is about to reject.
    """

    def _setup(self, storage, completes):
        gate = _HookGate()
        server = TusServer(
            storage=storage,
            base_path="/files",
            on_chunk_received=gate,
            on_upload_complete=lambda uid, md, fi: completes.append(uid),
        )
        a = _create_partial(server, 3)
        b = _create_partial(server, 3)
        return server, gate, a, b

    def test_head_on_pending_final_during_hook_does_not_assemble(self, storage):
        completes = []
        server, gate, a, b = self._setup(storage, completes)
        # A completes without the veto gate: bypass the hook by writing through storage.
        a_id = a.rsplit("/", 1)[1]
        storage.write_chunk(a_id, 0, b"aaa")
        storage.update_offset(a_id, 3)
        storage.complete_upload(a_id)

        status, headers, _ = server.handle_request(
            "POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b""
        )
        assert status == 201
        final = headers["Location"]

        thread, result = _run_patch_in_thread(lambda: _patch(server, b, b"bbb"))
        try:
            assert gate.in_hook.wait(timeout=5)
            status, headers, _ = server.handle_request("HEAD", final, _h(), b"")
            assert status == 200
            assert "Upload-Offset" not in headers
            assert storage.get_upload(final.rsplit("/", 1)[1])["completed"] is False
        finally:
            gate.go.set()
            thread.join(timeout=10)

        assert result["value"] == 403
        assert completes == []
        assert storage.get_upload(final.rsplit("/", 1)[1])["completed"] is False

    def test_async_head_on_pending_final_during_hook_does_not_assemble(self, storage):
        completes = []
        server, gate, a, b = self._setup(storage, completes)
        a_id = a.rsplit("/", 1)[1]
        storage.write_chunk(a_id, 0, b"aaa")
        storage.update_offset(a_id, 3)
        storage.complete_upload(a_id)

        status, headers, _ = server.handle_request(
            "POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b""
        )
        assert status == 201
        final = headers["Location"]

        def patch_async():
            return asyncio.run(
                server.handle_request_async(
                    "PATCH",
                    b,
                    _h(
                        **{
                            "Upload-Offset": "0",
                            "Content-Type": "application/offset+octet-stream",
                        }
                    ),
                    b"bbb",
                )
            )

        thread, result = _run_patch_in_thread(patch_async)
        try:
            assert gate.in_hook.wait(timeout=5)
            status, headers, _ = asyncio.run(server.handle_request_async("HEAD", final, _h(), b""))
            assert status == 200
            assert "Upload-Offset" not in headers
        finally:
            gate.go.set()
            thread.join(timeout=10)

        assert result["value"][0] == 403
        assert completes == []
        assert storage.get_upload(final.rsplit("/", 1)[1])["completed"] is False

    def test_strict_final_during_hook_is_rejected(self, storage):
        completes = []
        server, gate, a, b = self._setup(storage, completes)
        a_id = a.rsplit("/", 1)[1]
        storage.write_chunk(a_id, 0, b"aaa")
        storage.update_offset(a_id, 3)
        storage.complete_upload(a_id)

        thread, _ = _run_patch_in_thread(lambda: _patch(server, b, b"bbb"))
        try:
            assert gate.in_hook.wait(timeout=5)
            # SQLite advertises unfinished concat, so a plain POST would make a
            # pending final; the storage-level strict call is what must refuse.
            with pytest.raises(ValueError, match="is not complete"):
                storage.concatenate_uploads(
                    "strict-final", [a_id, b.rsplit("/", 1)[1]], {}, allow_unfinished=False
                )
        finally:
            gate.go.set()
            thread.join(timeout=10)
        assert storage.get_upload("strict-final") is None
        assert completes == []

    def test_failed_completion_is_healed_by_head_on_final(self, storage, monkeypatch):
        completes = []
        server = TusServer(
            storage=storage,
            base_path="/files",
            on_upload_complete=lambda uid, md, fi: completes.append(uid),
        )
        a = _create_partial(server, 3)
        b = _create_partial(server, 3)
        assert _patch(server, a, b"aaa") == 204
        status, headers, _ = server.handle_request(
            "POST", "/files", _h(**{"Upload-Concat": f"final;{a} {b}"}), b""
        )
        final = headers["Location"]

        real = storage.complete_upload
        state = {"n": 0}

        def flaky(upload_id):
            state["n"] += 1
            if state["n"] == 1:
                raise RuntimeError("simulated storage outage")
            return real(upload_id)

        monkeypatch.setattr(storage, "complete_upload", flaky)
        with pytest.raises(RuntimeError):
            _patch(server, b, b"bbb")  # offset commits, completion fails
        final_id = final.rsplit("/", 1)[1]
        assert storage.get_upload(b.rsplit("/", 1)[1])["completed"] is False
        assert storage.get_upload(final_id)["completed"] is False

        status, headers, _ = server.handle_request("HEAD", final, _h(), b"")
        assert status == 200
        assert headers["Upload-Offset"] == "6"
        assert storage.read_file(final_id) == b"aaabbb"
        assert completes == [final_id]
