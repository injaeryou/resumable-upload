# tests/test_async_client.py
from __future__ import annotations

import pytest

from resumable_upload import SQLiteStorage, TusServer
from resumable_upload.asgi import TusASGIApp

httpx = pytest.importorskip("httpx")


def test_async_symbols_lazily_exported():
    import resumable_upload

    assert "AsyncTusClient" in resumable_upload.__all__
    from resumable_upload import AsyncTusClient, AsyncUploader  # noqa: F401


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def asgi_base(tmp_path):
    """A TusASGIApp + an httpx AsyncClient wired to it via ASGITransport.

    No sockets: requests are dispatched in-process straight into
    handle_request_async, so this also exercises the real async server path.
    """
    tus = TusServer(
        storage=SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "files")),
        base_path="/files",
    )
    app = TusASGIApp(tus)
    transport = httpx.ASGITransport(app=app)
    return transport, "http://testserver/files"


@pytest.mark.anyio
async def test_http_request_helper_returns_response(asgi_base):
    from resumable_upload.client.aio import _http

    transport, base = asgi_base
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        resp = await _http.request(c, "OPTIONS", base, headers={})
        assert resp.status_code == 204


@pytest.mark.anyio
async def test_async_uploader_uploads_in_chunks(asgi_base):
    import io
    import os

    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base = asgi_base
    payload = os.urandom(50_000)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        # create an upload via raw POST
        r = await c.request(
            "POST", base, headers={"Tus-Resumable": "1.0.0", "Upload-Length": str(len(payload))}
        )
        url = r.headers["Location"]
        up = await AsyncUploader.open(c, url, file_stream=io.BytesIO(payload), chunk_size=16_384)
        await up.upload()
        assert up.is_complete
        # verify server offset == length
        head = await c.request("HEAD", url, headers={"Tus-Resumable": "1.0.0"})
        assert head.headers["Upload-Offset"] == str(len(payload))


@pytest.mark.anyio
async def test_async_uploader_stop_event_cancels_without_retries(asgi_base):
    """stop_event must cancel even when chunks succeed and retries are off."""
    import asyncio
    import io
    import os

    from resumable_upload.client.aio.uploader import AsyncUploader
    from resumable_upload.exceptions import TusUploadFailed

    transport, base = asgi_base
    payload = os.urandom(50_000)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.request(
            "POST", base, headers={"Tus-Resumable": "1.0.0", "Upload-Length": str(len(payload))}
        )
        url = r.headers["Location"]
        stop = asyncio.Event()
        stop.set()
        # The opening HEAD is aborted too, so the cancel can surface from open().
        with pytest.raises(TusUploadFailed, match="cancelled via stop_event"):
            up = await AsyncUploader.open(
                c, url, file_stream=io.BytesIO(payload), chunk_size=16_384, stop_event=stop
            )
            await up.upload()


@pytest.mark.anyio
async def test_async_uploader_chunk_stop_event(asgi_base):
    """upload_chunk() honors stop_event before sending a chunk."""
    import asyncio
    import io
    import os

    from resumable_upload.client.aio.uploader import AsyncUploader
    from resumable_upload.exceptions import TusUploadFailed

    transport, base = asgi_base
    payload = os.urandom(20_000)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.request(
            "POST", base, headers={"Tus-Resumable": "1.0.0", "Upload-Length": str(len(payload))}
        )
        url = r.headers["Location"]
        stop = asyncio.Event()
        up = await AsyncUploader.open(
            c, url, file_stream=io.BytesIO(payload), chunk_size=8192, stop_event=stop
        )
        # First chunk succeeds; then cancel and the next upload_chunk must refuse.
        assert await up.upload_chunk() is True
        stop.set()
        with pytest.raises(TusUploadFailed, match="cancelled via stop_event"):
            await up.upload_chunk()
        # Offset did not advance past the one successful chunk (append-only preserved).
        head = await c.request("HEAD", url, headers={"Tus-Resumable": "1.0.0"})
        assert head.headers["Upload-Offset"] == "8192"


@pytest.mark.anyio
async def test_async_client_store_url_resumes(asgi_base, tmp_path):
    """store_url path computes the fingerprint and reuses the stored URL."""
    import os

    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.url_storage import FileURLStorage

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(os.urandom(40_000))
    async with AsyncTusClient(
        base,
        _transport=transport,
        chunk_size=8192,
        store_url=True,
        url_storage=FileURLStorage(str(tmp_path / "urls.json")),
    ) as client:
        url1 = await client.upload_file(str(f))
        # Second call for the same file returns the same stored URL (fingerprint hit).
        url2 = await client.upload_file(str(f))
        assert url1 == url2


@pytest.mark.anyio
async def test_async_uploader_checksum_roundtrip(asgi_base):
    import io

    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base = asgi_base
    data = b"hello async world"
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.request(
            "POST",
            base,
            headers={"Tus-Resumable": "1.0.0", "Upload-Length": str(len(data))},
        )
        url = r.headers["Location"]
        up = await AsyncUploader.open(
            c, url, file_stream=io.BytesIO(data), checksum="sha1", chunk_size=4
        )
        await up.upload()
        assert up.is_complete


@pytest.mark.anyio
async def test_async_client_upload_file_roundtrip(asgi_base, tmp_path):
    import os

    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    payload = os.urandom(40_000)
    f.write_bytes(payload)
    async with AsyncTusClient(base, _transport=transport, chunk_size=8192) as client:
        url = await client.upload_file(str(f))
        info = await client.get_upload_info(url)
        assert info["complete"] is True
        assert info["offset"] == len(payload)
        await client.delete_upload(url)
        # second delete tolerated (404)
        await client.delete_upload(url)


@pytest.mark.anyio
async def test_async_client_server_info_and_metadata(asgi_base, tmp_path):
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "m.bin"
    f.write_bytes(b"xyz")
    async with AsyncTusClient(base, _transport=transport) as client:
        info = await client.get_server_info()
        assert info["version"] == "1.0.0"
        assert "creation" in info["extensions"]
        url = await client.upload_file(str(f), metadata={"filename": "m.bin"})
        md = await client.get_metadata(url)
        assert md["filename"] == "m.bin"


@pytest.mark.anyio
async def test_async_concatenation_merges_partials(asgi_base, tmp_path):
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    a = tmp_path / "a"
    a.write_bytes(b"hello")
    b = tmp_path / "b"
    b.write_bytes(b"-world")
    async with AsyncTusClient(base, _transport=transport) as client:
        p1 = await client.create_partial_upload(str(a))
        p2 = await client.create_partial_upload(str(b))
        final = await client.create_final_upload([p1, p2], metadata={"filename": "hw.bin"})
        info = await client.get_upload_info(final)
        assert info["length"] == 11


@pytest.mark.anyio
async def test_create_partial_upload_requires_source(asgi_base):
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    async with AsyncTusClient(base, _transport=transport) as client:
        with pytest.raises(ValueError, match="file_path or file_stream"):
            await client.create_partial_upload()


@pytest.mark.anyio
async def test_create_final_upload_requires_urls(asgi_base):
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    async with AsyncTusClient(base, _transport=transport) as client:
        with pytest.raises(ValueError, match="at least one"):
            await client.create_final_upload([])


@pytest.mark.anyio
async def test_async_parallel_upload_merges(asgi_base, tmp_path):
    import os

    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "big.bin"
    payload = os.urandom(100_000)
    f.write_bytes(payload)
    async with AsyncTusClient(base, _transport=transport, chunk_size=8192) as client:
        url = await client.upload_file(str(f), parallel_uploads=4)
        info = await client.get_upload_info(url)
        assert info["length"] == len(payload)
        assert info["complete"] is True


@pytest.mark.anyio
async def test_async_empty_file_completes(asgi_base, tmp_path):
    """Regression: a 0-byte upload must report complete (not length > 0 gated)."""
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "empty.bin"
    f.write_bytes(b"")
    requests = []
    async with AsyncTusClient(
        base,
        _transport=transport,
        chunk_size=4096,
        before_request=lambda m, u, h: requests.append(m),
    ) as client:
        url = await client.upload_file(str(f))
        assert requests == ["POST"]  # like tus-js-client: complete once created
        info = await client.get_upload_info(url)
        assert info["length"] == 0
        assert info["complete"] is True


@pytest.mark.anyio
async def test_async_deferred_length_commits(asgi_base):
    """Regression: the async uploader must send Upload-Length on a deferred
    upload's first PATCH, otherwise the server rejects the chunk with 400."""
    import io

    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base = asgi_base
    data = b"Q" * 2500
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        r = await c.request(
            "POST", base, headers={"Tus-Resumable": "1.0.0", "Upload-Defer-Length": "1"}
        )
        url = r.headers["Location"]
        # Tiny chunk so the length is committed on the first of many PATCHes.
        up = await AsyncUploader.open(c, url, file_stream=io.BytesIO(data), chunk_size=256)
        await up.upload()
        assert up.is_complete
        head = await c.request("HEAD", url, headers={"Tus-Resumable": "1.0.0"})
        assert head.headers["Upload-Offset"] == str(len(data))
        assert head.headers["Upload-Length"] == str(len(data))


@pytest.mark.anyio
async def test_standalone_call_keeps_uploader_client_alive(asgi_base, tmp_path):
    """create_uploader hands out the httpx client; auto-close must not reclaim it.

    Outside `async with`, every @_managed method closes the client on its way
    out. An AsyncUploader borrowed from create_uploader holds that same client,
    so a plain get_upload_info between the two calls used to close it under the
    uploader's feet.
    """
    import os

    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    payload = os.urandom(20_000)
    f.write_bytes(payload)

    client = AsyncTusClient(base, _transport=transport, chunk_size=4096)
    uploader = await client.create_uploader(str(f))
    assert (await client.get_upload_info(uploader.url))["offset"] == 0
    await uploader.upload()
    assert (await client.get_upload_info(uploader.url))["offset"] == len(payload)
    await uploader.aclose()
    await client.aclose()


@pytest.mark.anyio
async def test_async_client_store_url_stale_entry_is_replaced(asgi_base, tmp_path):
    """A stored URL the server no longer knows is dropped and the upload recreated."""
    import os

    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.url_storage import FileURLStorage

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(os.urandom(40_000))
    async with AsyncTusClient(
        base,
        _transport=transport,
        chunk_size=8192,
        store_url=True,
        url_storage=FileURLStorage(str(tmp_path / "urls.json")),
    ) as client:
        first = await client.upload_file(str(f))
        await client.delete_upload(first)
        second = await client.upload_file(str(f))
        assert second != first
        assert client.url_storage.get_url(client.fingerprinter.get_fingerprint(str(f))) == second


@pytest.mark.anyio
async def test_async_uploader_does_not_retry_client_errors(asgi_base, tmp_path, monkeypatch):
    """A 4xx (other than 409/423/429) is deterministic; retrying only burns the backoff."""
    from resumable_upload.client.aio import uploader as uploader_mod
    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.exceptions import TusUploadFailed

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(b"x" * 4096)
    async with AsyncTusClient(
        base, _transport=transport, chunk_size=1024, max_retries=3, retry_delay=0.0
    ) as client:
        up = await client.create_uploader(str(f))
        calls = 0

        async def bad_request(*args, **kwargs):
            nonlocal calls
            calls += 1
            return httpx.Response(400)

        monkeypatch.setattr(uploader_mod._http, "request", bad_request)
        with pytest.raises(TusUploadFailed) as ei:
            await up.upload_chunk()
        await up.aclose()
        assert calls == 1
        assert ei.value.status_code == 400


@pytest.mark.anyio
async def test_async_interrupted_parallel_upload_resumes(asgi_base, tmp_path):
    """store_url=True remembers the partial URLs across an interrupted parallel upload."""
    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.url_storage import FileURLStorage

    transport, base = asgi_base
    payload = bytes((i * 7 + 3) % 256 for i in range(4000))
    f = tmp_path / "big.bin"
    f.write_bytes(payload)
    patches = 0

    def trip(method, url, headers):
        nonlocal patches
        if method == "PATCH":
            patches += 1
            if patches == 3:
                raise OSError("simulated network drop")

    def make(hook):
        return AsyncTusClient(
            base,
            _transport=transport,
            chunk_size=256,
            store_url=True,
            url_storage=FileURLStorage(str(tmp_path / "urls.json")),
            max_retries=0,
            before_request=hook,
        )

    async with make(trip) as client:
        with pytest.raises(OSError):
            await client.upload_file(str(f), parallel_uploads=4)

    calls: list[str] = []

    def record(method, url, headers):
        if method == "POST":
            calls.append(headers.get("Upload-Concat", ""))
        elif method == "PATCH":
            calls.append("PATCH")

    async with make(record) as client:
        final = await client.upload_file(str(f), parallel_uploads=4)
        assert "partial" not in calls, calls  # every partial was reused
        assert 0 < calls.count("PATCH") < 16  # some chunks were already on the server
        info = await client.get_upload_info(final)
        assert info["complete"] is True and info["length"] == len(payload)
        calls.clear()
        assert await client.upload_file(str(f), parallel_uploads=4) == final
        assert calls == []


@pytest.mark.anyio
async def test_async_hooks_fire_on_every_request(asgi_base, tmp_path):
    """Async twin of TestHooksCoverEveryRequest: every request goes through the hooks."""
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    befores: list[str] = []
    afters: list[str] = []
    f = tmp_path / "x.bin"
    f.write_bytes(b"x" * 3000)
    async with AsyncTusClient(
        base,
        _transport=transport,
        chunk_size=1024,
        before_request=lambda m, u, h: befores.append(m),
        after_response=lambda m, u, s: afters.append(m),
    ) as client:
        url = await client.upload_file(str(f), parallel_uploads=2)
        await client.get_upload_info(url)
        await client.get_metadata(url)
        await client.get_server_info()
        await client.delete_upload(url)

    assert befores.count("POST") == 3
    assert befores.count("HEAD") == 4
    assert befores.count("PATCH") == 4
    assert befores.count("OPTIONS") == 1
    assert befores.count("DELETE") == 1
    assert sorted(afters) == sorted(befores)


@pytest.mark.anyio
async def test_async_error_body_lands_in_response_content(asgi_base):
    """Same contract as the sync client: the server's error body is kept."""
    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.exceptions import TusCommunicationError

    transport, base = asgi_base
    async with AsyncTusClient(base, _transport=transport) as client:
        with pytest.raises(TusCommunicationError) as ei:
            await client.delete_upload(f"{base}/nope")
    assert ei.value.response_content == b"Invalid upload ID format"


@pytest.mark.anyio
async def test_async_rejected_chunk_carries_body(asgi_base, tmp_path):
    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.exceptions import TusUploadFailed

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(b"x" * 4096)
    async with AsyncTusClient(base, _transport=transport, chunk_size=1024) as client:
        up = await client.create_uploader(str(f))
        await client.delete_upload(up.url)
        with pytest.raises(TusUploadFailed) as ei:
            await up.upload_chunk()
        await up.aclose()
    assert ei.value.status_code == 404
    assert ei.value.response_content


@pytest.mark.anyio
async def test_async_uploader_async_with_closes_file(asgi_base, tmp_path):
    """`async with` closes the uploader's file handle, as `with` does for Uploader."""
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(b"x" * 4096)
    async with AsyncTusClient(base, _transport=transport, chunk_size=1024) as client:
        async with await client.create_uploader(str(f)) as up:
            await up.upload()
            assert not up._file_handle.closed
        assert up._file_handle.closed
        assert (await client.get_upload_info(up.url))["offset"] == 4096


@pytest.mark.anyio
async def test_async_uploader_async_with_closes_file_on_error(asgi_base, tmp_path):
    from resumable_upload.client.aio.client import AsyncTusClient

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(b"x" * 16)
    async with AsyncTusClient(base, _transport=transport) as client:
        with pytest.raises(RuntimeError, match="boom"):
            async with await client.create_uploader(str(f)) as up:
                raise RuntimeError("boom")
        assert up._file_handle.closed


@pytest.mark.anyio
async def test_async_rejected_create_carries_status_and_body(tmp_path):
    from resumable_upload.asgi import TusASGIApp
    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.exceptions import TusCommunicationError, TusHookError

    def reject(upload_id, metadata, upload_length):
        raise TusHookError("quota exceeded", status_code=403)

    tus = TusServer(
        storage=SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "files")),
        base_path="/files",
        on_upload_create=reject,
    )
    transport = httpx.ASGITransport(app=TusASGIApp(tus))
    f = tmp_path / "a.bin"
    f.write_bytes(b"abc")
    async with AsyncTusClient("http://testserver/files", _transport=transport) as client:
        with pytest.raises(TusCommunicationError) as ei:
            await client.upload_file(str(f))
    assert ei.value.status_code == 403
    assert ei.value.response_content == b"quota exceeded"


@pytest.mark.anyio
async def test_async_exhausted_retries_keep_status_and_body(asgi_base, tmp_path, monkeypatch):
    from resumable_upload.client.aio import uploader as uploader_mod
    from resumable_upload.client.aio.client import AsyncTusClient
    from resumable_upload.exceptions import TusUploadFailed

    transport, base = asgi_base
    f = tmp_path / "data.bin"
    f.write_bytes(b"x" * 2048)
    async with AsyncTusClient(
        base, _transport=transport, chunk_size=1024, max_retries=1, retry_delay=0.0
    ) as client:
        up = await client.create_uploader(str(f))

        async def busy(*args, **kwargs):
            return httpx.Response(503, content=b"busy")

        monkeypatch.setattr(uploader_mod._http, "request", busy)
        with pytest.raises(TusUploadFailed, match="after 2 attempts") as ei:
            await up.upload_chunk()
        await up.aclose()
    assert ei.value.status_code == 503
    assert ei.value.response_content == b"busy"
