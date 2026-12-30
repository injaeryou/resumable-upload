"""Cancelling an ``AsyncTusClient`` upload with ``stop_event``: the async half of
``test_client_cancel``, plus aborting the request in flight."""

from __future__ import annotations

import asyncio
import time

import pytest

from resumable_upload import SQLiteStorage, TusServer, TusUploadCancelled, TusUploadFailed
from resumable_upload.url_storage import InMemoryURLStorage

httpx = pytest.importorskip("httpx")

CHUNK = 1024
PAYLOAD = bytes(range(256)) * 16  # 4 chunks


def _id(url: str) -> str:
    return url.rstrip("/").rsplit("/", 1)[-1]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def app(tmp_path):
    """``(transport, base, storage, hold)``: requests whose method is in ``hold``
    hang for 30 s before reaching the server, to be aborted in flight."""
    from resumable_upload.asgi import TusASGIApp

    storage = SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "f"))
    inner = httpx.ASGITransport(app=TusASGIApp(TusServer(storage=storage, base_path="/files")))
    hold: set[str] = set()

    class Slow(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            if request.method in hold:
                await asyncio.sleep(30)
            return await inner.handle_async_request(request)

    return Slow(), "http://testserver/files", storage, hold


@pytest.fixture
def src(tmp_path):
    f = tmp_path / "src.bin"
    f.write_bytes(PAYLOAD)
    return str(f)


def _client(transport, base, **kw):
    from resumable_upload.client.aio.client import AsyncTusClient

    return AsyncTusClient(base, _transport=transport, chunk_size=CHUNK, retry_delay=0.0, **kw)


@pytest.mark.anyio
async def test_set_before_start_sends_nothing(app, src):
    transport, base, _, _ = app
    requests: list[str] = []
    stop = asyncio.Event()
    stop.set()

    async with _client(
        transport, base, before_request=lambda m, u, h: requests.append(m)
    ) as client:
        with pytest.raises(TusUploadCancelled) as ei:
            await client.upload_file(src, stop_event=stop)

    assert ei.value.upload_url is None
    assert requests == []


@pytest.mark.anyio
async def test_stops_before_the_next_chunk_and_resumes(app, src):
    transport, base, storage, _ = app
    stop = asyncio.Event()

    async with _client(transport, base) as client:
        with pytest.raises(TusUploadCancelled) as ei:
            await client.upload_file(src, stop_event=stop, progress_callback=lambda s: stop.set())
        err = ei.value
        assert isinstance(err, TusUploadFailed)
        assert err.upload_url is not None
        assert storage.get_upload(_id(err.upload_url))["offset"] == CHUNK

        url = await client.resume_upload(src, err.upload_url)
    assert storage.read_file(_id(url)) == PAYLOAD


@pytest.mark.anyio
async def test_in_flight_patch_is_aborted(app, src):
    transport, base, storage, hold = app
    stop = asyncio.Event()

    async with _client(transport, base) as client:
        url = await client._create_upload(len(PAYLOAD), {})
        hold.add("PATCH")
        asyncio.get_running_loop().call_later(0.2, stop.set)
        started = time.monotonic()
        with pytest.raises(TusUploadCancelled) as ei:
            await client.resume_upload(src, url, stop_event=stop)
        assert time.monotonic() - started < 5

    assert ei.value.upload_url == url
    assert storage.get_upload(_id(url))["offset"] == 0


@pytest.mark.anyio
async def test_in_flight_creation_is_aborted(app, src):
    transport, base, _, hold = app
    stop = asyncio.Event()
    hold.add("POST")

    async with _client(transport, base) as client:
        asyncio.get_running_loop().call_later(0.2, stop.set)
        started = time.monotonic()
        with pytest.raises(TusUploadCancelled) as ei:
            await client.upload_file(src, stop_event=stop)
        assert time.monotonic() - started < 5

    assert ei.value.upload_url is None


@pytest.mark.anyio
async def test_stored_url_is_kept_for_the_next_run(app, src):
    transport, base, storage, _ = app
    urls = InMemoryURLStorage()
    stop = asyncio.Event()

    async with _client(transport, base, store_url=True, url_storage=urls) as client:
        with pytest.raises(TusUploadCancelled) as ei:
            await client.upload_file(src, stop_event=stop, progress_callback=lambda s: stop.set())
        requests: list[str] = []
        client.before_request = lambda m, u, h: requests.append(m)
        url = await client.upload_file(src)

    assert url == ei.value.upload_url
    assert "POST" not in requests
    assert storage.read_file(_id(url)) == PAYLOAD


@pytest.mark.anyio
async def test_create_uploader_and_partial_pass_stop_event(app, src):
    transport, base, storage, _ = app
    stop = asyncio.Event()

    async with _client(transport, base) as client:
        up = await client.create_uploader(src, stop_event=stop)
        async with up:
            assert await up.upload_chunk() is True
            stop.set()
            with pytest.raises(TusUploadCancelled) as ei:
                await up.upload_chunk()
        assert ei.value.upload_url == up.url

        partial_stop = asyncio.Event()
        with pytest.raises(TusUploadCancelled) as pi:
            await client.create_partial_upload(
                src, stop_event=partial_stop, progress_callback=lambda s: partial_stop.set()
            )
    assert storage.get_upload(_id(pi.value.upload_url))["offset"] == CHUNK


@pytest.mark.anyio
async def test_parallel_stops_every_partial(app, src):
    transport, base, storage, _ = app
    urls = InMemoryURLStorage()
    stop = asyncio.Event()
    patches = 0

    def trip(method, url, headers):
        nonlocal patches
        if method == "PATCH":
            patches += 1
            if patches == 2:
                stop.set()

    async with _client(
        transport, base, store_url=True, url_storage=urls, before_request=trip
    ) as client:
        client.chunk_size = 256
        with pytest.raises(TusUploadCancelled) as ei:
            await client.upload_file(src, parallel_uploads=2, stop_event=stop)
        assert ei.value.upload_url is None
        assert patches < len(PAYLOAD) // 256

        client.before_request = None
        url = await client.upload_file(src, parallel_uploads=2)
    assert storage.read_file(_id(url)) == PAYLOAD


@pytest.mark.anyio
async def test_every_entry_point_sends_nothing_when_set_before(app, src):
    transport, base, _, _ = app
    requests: list[str] = []
    stop = asyncio.Event()

    async with _client(transport, base) as client:
        url = await client._create_upload(len(PAYLOAD), {})
        stop.set()
        client.before_request = lambda m, u, h: requests.append(m)

        with pytest.raises(TusUploadCancelled) as ei:
            await client.resume_upload(src, url, stop_event=stop)
        assert ei.value.upload_url == url
        with pytest.raises(TusUploadCancelled):
            await client.create_uploader(src, stop_event=stop)
        with pytest.raises(TusUploadCancelled):
            await client.create_partial_upload(src, stop_event=stop)

    assert requests == []


@pytest.mark.anyio
async def test_parallel_stop_while_opening_hides_the_partial_url(app, src):
    transport, base, _, hold = app
    stop = asyncio.Event()
    hold.add("HEAD")
    posts = 0

    def trip(method, url, headers):
        nonlocal posts
        if method == "POST":
            posts += 1
            if posts == 1:  # partial 1's opening HEAD is then held
                asyncio.get_running_loop().call_later(0.2, stop.set)

    async with _client(transport, base, before_request=trip) as client:
        with pytest.raises(TusUploadCancelled) as ei:
            await asyncio.wait_for(
                client.upload_file(src, parallel_uploads=2, stop_event=stop), timeout=5
            )

    assert ei.value.upload_url is None


@pytest.mark.anyio
async def test_task_cancellation_still_works(app, src):
    """Plain asyncio cancellation keeps working without a stop_event."""
    transport, base, _, hold = app
    hold.add("PATCH")

    async with _client(transport, base) as client:
        task = asyncio.ensure_future(client.upload_file(src))
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
