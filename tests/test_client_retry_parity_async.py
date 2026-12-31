"""Async half of ``test_client_retry_parity``: the same retries through
``AsyncTusClient`` / ``AsyncUploader``, plus the async PATCH transport-error fix."""

from __future__ import annotations

import time

import pytest

from resumable_upload import SQLiteStorage, TusServer
from resumable_upload.exceptions import TusCommunicationError, TusUploadFailed

httpx = pytest.importorskip("httpx")

DROP = "drop"
PASS = None


def _id(url: str) -> str:
    return url.rstrip("/").rsplit("/", 1)[-1]


def _methods(log, method):
    return [s for m, s in log if m == method]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def afaulty(tmp_path):
    """The async counterpart: an httpx transport in front of the ASGI app."""
    from resumable_upload.asgi import TusASGIApp

    storage = SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "f"))
    inner = httpx.ASGITransport(app=TusASGIApp(TusServer(storage=storage, base_path="/files")))
    faults: dict[str, list] = {}
    log: list[tuple[str, object]] = []

    class Faulty(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            queue = faults.get(request.method)
            fault = queue.pop(0) if queue else PASS
            log.append((request.method, "real" if fault is PASS else fault))
            if fault is PASS:
                return await inner.handle_async_request(request)
            if fault == DROP:
                raise httpx.ConnectError("simulated drop", request=request)
            return httpx.Response(fault, headers={"Tus-Resumable": "1.0.0"})

    return Faulty(), "http://testserver/files", faults, log, storage


def _aclient(transport, base, **kw):
    from resumable_upload.client.aio.client import AsyncTusClient

    kw.setdefault("max_retries", 3)
    kw.setdefault("retry_delay", 0.0)
    return AsyncTusClient(base, _transport=transport, checksum=False, **kw)


@pytest.mark.anyio
async def test_async_patch_network_error_is_retried(afaulty, tmp_path):
    transport, base, faults, log, storage = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 1000)
    faults["PATCH"] = [DROP]

    async with _aclient(transport, base) as client:
        url = await client.upload_file(str(f))

    assert _methods(log, "PATCH") == [DROP, "real"]
    assert storage.get_upload(_id(url))["completed"]


@pytest.mark.anyio
async def test_async_patch_network_error_without_retries_is_upload_failed(afaulty, tmp_path):
    transport, base, faults, _, _ = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 1000)
    faults["PATCH"] = [DROP]

    async with _aclient(transport, base, max_retries=0) as client:
        with pytest.raises(TusUploadFailed) as ei:
            await client.upload_file(str(f))
    assert ei.value.status_code is None


@pytest.mark.anyio
@pytest.mark.parametrize("fault", [423, 503, DROP])
async def test_async_head_is_retried(afaulty, tmp_path, fault):
    transport, base, faults, log, storage = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 1000)
    faults["HEAD"] = [fault]

    async with _aclient(transport, base) as client:
        url = await client.upload_file(str(f))

    assert _methods(log, "HEAD") == [fault, "real"]
    assert storage.get_upload(_id(url))["completed"]


@pytest.mark.anyio
async def test_async_head_404_is_not_retried(afaulty, tmp_path):
    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base, _, log, _ = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x")

    async with httpx.AsyncClient(transport=transport) as c:
        with pytest.raises(TusCommunicationError) as ei:
            await AsyncUploader.open(
                c,
                f"{base}/00000000-0000-4000-8000-000000000000",
                file_path=str(f),
                max_retries=3,
                retry_delay=0.0,
            )
    assert ei.value.status_code == 404
    assert _methods(log, "HEAD") == ["real"]


@pytest.mark.anyio
async def test_async_head_stop_event_cancels_the_wait(afaulty, tmp_path):
    import asyncio

    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base, faults, _, _ = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x")
    async with _aclient(transport, base) as client:
        url = await client._create_upload(1, {})
    faults["HEAD"] = [503]
    stop = asyncio.Event()
    stop.set()

    started = time.monotonic()
    async with httpx.AsyncClient(transport=transport) as c:
        with pytest.raises(TusUploadFailed, match="stop_event"):
            await AsyncUploader.open(
                c, url, file_path=str(f), max_retries=3, retry_delay=30.0, stop_event=stop
            )
    assert time.monotonic() - started < 5


@pytest.mark.anyio
@pytest.mark.parametrize("fault", [503, DROP])
async def test_async_creation_is_retried(afaulty, tmp_path, fault):
    transport, base, faults, log, storage = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 1000)
    faults["POST"] = [fault]

    async with _aclient(transport, base) as client:
        url = await client.upload_file(str(f))

    assert _methods(log, "POST") == [fault, "real"]
    assert storage.get_upload(_id(url))["completed"]


@pytest.mark.anyio
async def test_async_creation_400_is_not_retried(afaulty):
    transport, base, faults, log, _ = afaulty
    faults["POST"] = [400]

    async with _aclient(transport, base) as client:
        with pytest.raises(TusCommunicationError) as ei:
            await client._create_upload(5, {})
    assert ei.value.status_code == 400
    assert _methods(log, "POST") == [400]


@pytest.mark.anyio
async def test_async_creation_on_should_retry_vetoes(afaulty):
    transport, base, faults, log, _ = afaulty
    faults["POST"] = [503]
    calls = []

    def veto(err, attempt):
        calls.append((err.status_code, attempt))
        return False

    async with _aclient(transport, base, on_should_retry=veto) as client:
        with pytest.raises(TusCommunicationError):
            await client._create_upload(5, {})
    assert calls == [(503, 1)]
    assert _methods(log, "POST") == [503]


@pytest.mark.anyio
async def test_async_final_is_retried(afaulty, tmp_path):
    transport, base, faults, log, storage = afaulty
    async with _aclient(transport, base) as client:
        parts = []
        for name, data in (("p1", b"abc"), ("p2", b"defg")):
            f = tmp_path / name
            f.write_bytes(data)
            parts.append(await client.create_partial_upload(str(f)))
        faults["POST"] = [502]
        final = await client.create_final_upload(parts)

    assert _methods(log, "POST")[-2:] == [502, "real"]
    assert storage.read_file(_id(final)) == b"abcdefg"


@pytest.mark.anyio
async def test_async_endless_409_fails_after_the_budget(afaulty, tmp_path):
    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base, faults, log, _ = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 100)
    async with _aclient(transport, base) as client:
        url = await client._create_upload(100, {})
    faults["PATCH"] = [409] * 50

    async with httpx.AsyncClient(transport=transport) as c:
        up = await AsyncUploader.open(c, url, file_path=str(f), max_retries=2, retry_delay=0.0)
        async with up:
            with pytest.raises(TusUploadFailed) as ei:
                await up.upload()
            assert up.stats.chunks_failed == 1

    assert ei.value.status_code == 409
    assert _methods(log, "PATCH") == [409] * 4
    assert len(_methods(log, "HEAD")) == 1 + 3


@pytest.mark.anyio
async def test_async_accepted_patch_resets_the_count(afaulty, tmp_path):
    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base, faults, log, storage = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 40)
    async with _aclient(transport, base) as client:
        url = await client._create_upload(40, {})
    faults["PATCH"] = [409, PASS, 409, PASS, 409, PASS, 409]

    async with (
        httpx.AsyncClient(transport=transport) as c,
        await AsyncUploader.open(c, url, file_path=str(f), chunk_size=10) as up,
    ):
        await up.upload()

    assert _methods(log, "PATCH").count(409) == 4
    assert storage.get_upload(_id(url))["completed"]


@pytest.mark.anyio
async def test_async_upload_chunk_counts_409_across_calls(afaulty, tmp_path):
    from resumable_upload.client.aio.uploader import AsyncUploader

    transport, base, faults, _, _ = afaulty
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 100)
    async with _aclient(transport, base) as client:
        url = await client._create_upload(100, {})
    faults["PATCH"] = [409] * 50

    async with (
        httpx.AsyncClient(transport=transport) as c,
        await AsyncUploader.open(c, url, file_path=str(f)) as up,
    ):
        assert await up.upload_chunk() is True
        with pytest.raises(TusUploadFailed) as ei:
            await up.upload_chunk()
    assert ei.value.status_code == 409


@pytest.mark.anyio
@pytest.mark.parametrize("fault", [503, DROP])
async def test_async_delete_is_retried(afaulty, fault):
    transport, base, faults, log, storage = afaulty
    async with _aclient(transport, base) as client:
        url = await client._create_upload(5, {})
        faults["DELETE"] = [fault]
        await client.delete_upload(url)

    assert _methods(log, "DELETE") == [fault, "real"]
    assert storage.get_upload(_id(url)) is None


@pytest.mark.anyio
async def test_async_delete_404_is_success_and_not_retried(afaulty):
    transport, base, faults, log, _ = afaulty
    faults["DELETE"] = [404]
    async with _aclient(transport, base) as client:
        await client.delete_upload(f"{base}/00000000-0000-4000-8000-000000000000")

    assert _methods(log, "DELETE") == [404]


@pytest.mark.anyio
async def test_async_delete_400_is_not_retried(afaulty):
    transport, base, faults, log, _ = afaulty
    async with _aclient(transport, base) as client:
        url = await client._create_upload(5, {})
        faults["DELETE"] = [400]
        with pytest.raises(TusCommunicationError) as ei:
            await client.delete_upload(url)

    assert ei.value.status_code == 400
    assert _methods(log, "DELETE") == [400]


@pytest.mark.anyio
async def test_async_delete_budget_runs_out(afaulty):
    transport, base, faults, log, _ = afaulty
    async with _aclient(transport, base, max_retries=3) as client:
        url = await client._create_upload(5, {})
        faults["DELETE"] = [503] * 4
        with pytest.raises(TusCommunicationError) as ei:
            await client.delete_upload(url)

    assert ei.value.status_code == 503
    assert _methods(log, "DELETE") == [503] * 4
