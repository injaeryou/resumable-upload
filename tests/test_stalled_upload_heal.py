"""HEAD finishes a plain upload whose last PATCH failed in ``complete_upload``.

The offset is committed before ``complete_upload`` runs, so tus-js-client's
resume HEAD reads the upload as done and sends no more PATCHes. HEAD is the
only place the server can retry the completion, and it must fire
``on_upload_complete`` exactly once, as PATCH would have.
"""

from __future__ import annotations

import logging
import sqlite3

import pytest

from resumable_upload.exceptions import TusHookError
from resumable_upload.metrics import MetricsRegistry
from resumable_upload.server import TusServer
from resumable_upload.storage import SQLiteStorage

U = "44444444-4444-4444-4444-444444444444"
DATA = b"abcdef"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def storage(tmp_path):
    return SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "f"))


@pytest.fixture
def calls():
    return []


@pytest.fixture
def server(storage, calls):
    def on_complete(upload_id, metadata, file_info):
        calls.append((upload_id, metadata))

    return TusServer(
        storage=storage,
        base_path="/files",
        metrics_registry=MetricsRegistry(),
        on_upload_complete=on_complete,
    )


def _h(**extra):
    return {"Tus-Resumable": "1.0.0", **extra}


async def _req(server, method, location, headers, body, use_async):
    if use_async:
        return await server.handle_request_async(method, location, headers, body)
    return server.handle_request(method, location, headers, body)


async def _create(server, use_async, metadata="name bmFtZQ=="):
    status, headers, _ = await _req(
        server,
        "POST",
        "/files",
        _h(**{"Upload-Length": str(len(DATA)), "Upload-Metadata": metadata}),
        b"",
        use_async,
    )
    assert status == 201
    return headers["Location"]


async def _patch(server, location, use_async, data=DATA):
    headers = _h(**{"Upload-Offset": "0", "Content-Type": "application/offset+octet-stream"})
    return await _req(server, "PATCH", location, headers, data, use_async)


async def _head(server, location, use_async):
    status, headers, body = await _req(server, "HEAD", location, _h(), b"", use_async)
    return status, headers, body


def _finished(server) -> int:
    for line in server._metrics.render().splitlines():
        if line.startswith("tusd_uploads_finished_total "):
            return int(line.split()[1])
    return 0


def _fail_complete_once(storage, monkeypatch):
    real = storage.complete_upload
    state = {"n": 0}

    def flaky(upload_id):
        state["n"] += 1
        if state["n"] == 1:
            raise RuntimeError("simulated storage outage")
        return real(upload_id)

    monkeypatch.setattr(storage, "complete_upload", flaky)


def _id(location):
    return location.rsplit("/", 1)[1]


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_head_completes_plain_upload_and_fires_hook_once(
    server, storage, calls, monkeypatch, use_async
):
    loc = await _create(server, use_async)
    uid = _id(loc)
    _fail_complete_once(storage, monkeypatch)
    with pytest.raises(RuntimeError):
        await _patch(server, loc, use_async)
    assert storage.get_upload(uid)["offset"] == len(DATA)
    assert not storage.get_upload(uid)["completed"]

    status, headers, _ = await _head(server, loc, use_async)

    assert status == 200
    assert headers["Upload-Offset"] == headers["Upload-Length"] == str(len(DATA))
    assert storage.get_upload(uid)["completed"]
    assert calls == [(uid, {"name": "name"})]
    assert _finished(server) == 1

    await _head(server, loc, use_async)
    assert calls == [(uid, {"name": "name"})]
    assert _finished(server) == 1


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_custom_response_from_hook_is_dropped_on_head(
    storage, monkeypatch, caplog, use_async
):
    server = TusServer(
        storage=storage,
        base_path="/files",
        on_upload_complete=lambda *a: {"status_code": 299, "headers": {"X-Custom": "1"}},
    )
    loc = await _create(server, use_async)
    _fail_complete_once(storage, monkeypatch)
    with pytest.raises(RuntimeError):
        await _patch(server, loc, use_async)

    with caplog.at_level(logging.INFO):
        status, headers, body = await _head(server, loc, use_async)

    assert status == 200
    assert "X-Custom" not in headers
    assert headers["Upload-Offset"] == str(len(DATA))
    assert body == b""
    assert "custom response" in caplog.text


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_vetoed_last_chunk_is_never_completed(storage, calls, use_async):
    def veto(upload_id, offset, size):
        raise TusHookError("no", status_code=413)

    server = TusServer(
        storage=storage,
        base_path="/files",
        on_chunk_received=veto,
        on_upload_complete=lambda *a: calls.append(a),
    )
    loc = await _create(server, use_async)

    status, _, _ = await _patch(server, loc, use_async)
    assert status == 413
    status, _, _ = await _head(server, loc, use_async)

    assert status == 404
    assert calls == []


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_no_record_no_retry_and_warning(server, storage, calls, caplog, use_async):
    uid = U
    storage.create_upload(uid, len(DATA), {})
    storage.write_chunk(uid, 0, DATA)
    assert storage.update_offset_atomic(uid, 0, len(DATA))

    with caplog.at_level(logging.WARNING):
        status, headers, _ = await _head(server, f"/files/{uid}", use_async)

    assert status == 200
    assert headers["Upload-Offset"] == str(len(DATA))
    assert not storage.get_upload(uid)["completed"]
    assert calls == []
    assert "no completion record" not in caplog.text


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_backend_without_completion_state_is_head_quietly(
    server, storage, calls, caplog, monkeypatch, use_async
):
    """A minimal backend keeps no `completed` flag and no completion record.

    Every finished upload then looks stalled; HEAD must not lock or warn.
    """
    monkeypatch.setattr(storage, "complete_upload", lambda upload_id: True)
    monkeypatch.setattr(storage, "mark_completion_started", lambda upload_id: None)
    monkeypatch.setattr(storage, "completion_started", lambda upload_id: False)
    acquired = []
    real_acquire = server._locks.acquire
    real_acquire_async = server._locks.acquire_async
    monkeypatch.setattr(
        server._locks, "acquire", lambda *a, **k: acquired.append(a) or real_acquire(*a, **k)
    )

    async def spy_async(*a, **k):
        acquired.append(a)
        return await real_acquire_async(*a, **k)

    monkeypatch.setattr(server._locks, "acquire_async", spy_async)
    loc = await _create(server, use_async)
    status, _, _ = await _patch(server, loc, use_async)
    assert status == 204
    assert not storage.get_upload(_id(loc))["completed"]
    acquired.clear()
    calls.clear()

    with caplog.at_level(logging.DEBUG):
        status, headers, _ = await _head(server, loc, use_async)

    assert status == 200
    assert headers["Upload-Offset"] == str(len(DATA))
    assert acquired == []
    assert calls == []
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_no_retry_without_a_lock_backend(storage, calls, monkeypatch, use_async):
    server = TusServer(
        storage=storage,
        base_path="/files",
        lock_backend=None,
        on_upload_complete=lambda *a: calls.append(a),
    )
    loc = await _create(server, use_async)
    _fail_complete_once(storage, monkeypatch)
    with pytest.raises(RuntimeError):
        await _patch(server, loc, use_async)

    status, _, _ = await _head(server, loc, use_async)

    assert status == 200
    assert not storage.get_upload(_id(loc))["completed"]
    assert calls == []


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_no_retry_while_another_holder_has_the_lock(
    server, storage, calls, monkeypatch, use_async
):
    loc = await _create(server, use_async)
    uid = _id(loc)
    _fail_complete_once(storage, monkeypatch)
    with pytest.raises(RuntimeError):
        await _patch(server, loc, use_async)
    token = server._locks.acquire(uid, ttl_seconds=30)
    assert token is not None

    status, _, _ = await _head(server, loc, use_async)

    assert status == 200
    assert not storage.get_upload(uid)["completed"]
    assert calls == []
    server._locks.release(uid, token)


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.anyio
async def test_expired_upload_is_not_retried(server, storage, calls, monkeypatch, use_async):
    loc = await _create(server, use_async)
    uid = _id(loc)
    _fail_complete_once(storage, monkeypatch)
    with pytest.raises(RuntimeError):
        await _patch(server, loc, use_async)
    conn = sqlite3.connect(storage.db_path)
    conn.execute(
        "UPDATE uploads SET expires_at = '2000-01-01T00:00:00+00:00' WHERE upload_id = ?", (uid,)
    )
    conn.commit()
    conn.close()

    status, _, _ = await _head(server, loc, use_async)

    assert status == 410
    assert calls == []


def test_old_schema_database_is_migrated(tmp_path):
    db = tmp_path / "old.db"
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE uploads (upload_id TEXT PRIMARY KEY, upload_length INTEGER NOT NULL,"
        " offset INTEGER DEFAULT 0, metadata TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,"
        " completed BOOLEAN DEFAULT 0, is_partial BOOLEAN DEFAULT 0)"
    )
    conn.execute(
        "INSERT INTO uploads (upload_id, upload_length, metadata) VALUES (?, 3, '{}')", (U,)
    )
    conn.commit()
    conn.close()

    storage = SQLiteStorage(db_path=str(db), upload_dir=str(tmp_path / "f"))

    assert storage.get_upload(U) is not None
    assert storage.completion_started(U) is False
    storage.mark_completion_started(U)
    assert storage.completion_started(U) is True
    assert storage.completion_started("00000000-0000-0000-0000-000000000000") is False
