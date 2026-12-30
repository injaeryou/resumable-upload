"""Cancelling a ``TusClient`` upload with ``stop_event`` (tus-js-client's ``abort()``)."""

from __future__ import annotations

import threading
import time
from http.server import BaseHTTPRequestHandler
from threading import Thread

import pytest

from resumable_upload import SQLiteStorage, TusServer, TusUploadCancelled, TusUploadFailed
from resumable_upload.client import TusClient
from resumable_upload.server import TusHTTPRequestHandler
from resumable_upload.url_storage import InMemoryURLStorage

CHUNK = 1024
PAYLOAD = bytes(range(256)) * 16  # 4 chunks


def _id(url: str) -> str:
    return url.rstrip("/").rsplit("/", 1)[-1]


@pytest.fixture
def server(tmp_path):
    from resumable_upload.cli import _ThreadingHTTPServer

    storage = SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "f"))

    class Handler(TusHTTPRequestHandler):
        def log_message(self, *args) -> None:
            pass

    Handler.tus_server = TusServer(storage=storage, base_path="/files")
    httpd = _ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}/files", storage
    finally:
        httpd.shutdown()
        httpd.server_close()


@pytest.fixture
def src(tmp_path):
    f = tmp_path / "src.bin"
    f.write_bytes(PAYLOAD)
    return str(f)


def _client(base, requests=None, **kw):
    def before(method, url, headers):
        if requests is not None:
            requests.append(method)

    return TusClient(base, chunk_size=CHUNK, retry_delay=0.0, before_request=before, **kw)


def test_set_before_start_sends_nothing(server, src):
    base, _ = server
    requests: list[str] = []
    stop = threading.Event()
    stop.set()

    with pytest.raises(TusUploadCancelled) as ei:
        _client(base, requests).upload_file(src, stop_event=stop)

    assert ei.value.upload_url is None
    assert requests == []


def test_stops_before_the_next_chunk_and_resumes(server, src):
    base, storage = server
    stop = threading.Event()

    with pytest.raises(TusUploadCancelled) as ei:
        _client(base).upload_file(src, stop_event=stop, progress_callback=lambda s: stop.set())

    err = ei.value
    assert isinstance(err, TusUploadFailed)  # existing handlers keep working
    assert err.upload_url is not None
    assert storage.get_upload(_id(err.upload_url))["offset"] == CHUNK

    url = _client(base).resume_upload(src, err.upload_url)
    assert storage.read_file(_id(url)) == PAYLOAD


def test_stored_url_is_kept_for_the_next_run(server, src):
    base, storage = server
    urls = InMemoryURLStorage()
    stop = threading.Event()
    with pytest.raises(TusUploadCancelled) as ei:
        _client(base, store_url=True, url_storage=urls).upload_file(
            src, stop_event=stop, progress_callback=lambda s: stop.set()
        )

    requests: list[str] = []
    url = _client(base, requests, store_url=True, url_storage=urls).upload_file(src)

    assert url == ei.value.upload_url
    assert "POST" not in requests
    assert storage.read_file(_id(url)) == PAYLOAD


def test_resume_upload_honours_stop_event(server, src):
    base, storage = server
    url = _client(base)._create_upload(len(PAYLOAD), {})
    stop = threading.Event()

    with pytest.raises(TusUploadCancelled) as ei:
        _client(base).resume_upload(
            src, url, stop_event=stop, progress_callback=lambda s: stop.set()
        )

    assert ei.value.upload_url == url
    assert storage.get_upload(_id(url))["offset"] == CHUNK


def test_create_uploader_passes_stop_event(server, src):
    base, _ = server
    stop = threading.Event()
    uploader = _client(base).create_uploader(src, stop_event=stop)
    with uploader:
        assert uploader.upload_chunk() is True
        stop.set()
        with pytest.raises(TusUploadCancelled) as ei:
            uploader.upload_chunk()
    assert ei.value.upload_url == uploader.url


def test_create_partial_upload_honours_stop_event(server, src):
    base, storage = server
    stop = threading.Event()

    with pytest.raises(TusUploadCancelled) as ei:
        _client(base).create_partial_upload(
            src, stop_event=stop, progress_callback=lambda s: stop.set()
        )

    assert ei.value.upload_url is not None
    assert storage.get_upload(_id(ei.value.upload_url))["offset"] == CHUNK


def test_parallel_stops_every_partial(server, src):
    base, storage = server
    urls = InMemoryURLStorage()
    stop = threading.Event()
    patches = 0

    def trip(method, url, headers):
        nonlocal patches
        if method == "PATCH":
            patches += 1
            if patches == 2:
                stop.set()

    client = TusClient(base, chunk_size=256, store_url=True, url_storage=urls, before_request=trip)
    with pytest.raises(TusUploadCancelled) as ei:
        client.upload_file(src, parallel_uploads=2, stop_event=stop)

    assert ei.value.upload_url is None  # a partial URL would not resume the file
    # no partial ran to its end once the event was set
    assert patches < len(PAYLOAD) // 256

    url = _client(base, store_url=True, url_storage=urls).upload_file(src, parallel_uploads=2)
    assert storage.read_file(_id(url)) == PAYLOAD


def test_every_entry_point_sends_nothing_when_set_before(server, src):
    base, _ = server
    url = _client(base)._create_upload(len(PAYLOAD), {})
    requests: list[str] = []
    stop = threading.Event()
    stop.set()
    client = _client(base, requests)

    with pytest.raises(TusUploadCancelled) as ei:
        client.resume_upload(src, url, stop_event=stop)
    assert ei.value.upload_url == url
    with pytest.raises(TusUploadCancelled):
        client.create_uploader(src, stop_event=stop)
    with pytest.raises(TusUploadCancelled):
        client.create_partial_upload(src, stop_event=stop)

    assert requests == []


def test_parallel_stop_while_opening_hides_the_partial_url(server, src):
    base, _ = server
    stop = threading.Event()
    posts = 0

    def trip(method, url, headers):
        nonlocal posts
        if method == "POST":
            posts += 1
            if posts == 2:
                stop.set()  # partial 2 is created, its HEAD is not sent

    client = TusClient(base, chunk_size=256, before_request=trip)
    with pytest.raises(TusUploadCancelled) as ei:
        client.upload_file(src, parallel_uploads=2, stop_event=stop)

    assert ei.value.upload_url is None


def test_creation_backoff_is_cut_short(src):
    from resumable_upload.cli import _ThreadingHTTPServer

    class Busy(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args) -> None:
            pass

    httpd = _ThreadingHTTPServer(("127.0.0.1", 0), Busy)
    Thread(target=httpd.serve_forever, daemon=True).start()
    stop = threading.Event()
    timer = threading.Timer(0.3, stop.set)
    try:
        timer.start()
        started = time.monotonic()
        client = TusClient(f"http://127.0.0.1:{httpd.server_address[1]}/files", retry_delay=30.0)
        with pytest.raises(TusUploadCancelled) as ei:
            client.upload_file(src, stop_event=stop)
        assert time.monotonic() - started < 10
        assert ei.value.upload_url is None
    finally:
        timer.cancel()
        httpd.shutdown()
        httpd.server_close()
