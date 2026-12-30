"""Client retries beyond PATCH, as tus-js-client does: HEAD, creation POST and
final POST get the chunk retry policy; transport errors on an async PATCH are
retried; and a server that answers 409 forever does not loop the client."""

from __future__ import annotations

import threading
import time
from threading import Thread

import pytest

from resumable_upload import SQLiteStorage, TusServer
from resumable_upload.client import TusClient, Uploader
from resumable_upload.exceptions import TusCommunicationError, TusUploadFailed
from resumable_upload.server import TusHTTPRequestHandler

DROP = "drop"  # close the connection without a response
PASS = None  # let this request through to the real server


def _id(url: str) -> str:
    return url.rstrip("/").rsplit("/", 1)[-1]


@pytest.fixture
def faulty(tmp_path):
    """A real threaded TUS server whose next requests per method can fail.

    Yields ``(base_url, faults, log, storage)``: ``faults[method]`` is a queue
    of ``DROP``, ``PASS`` or a status code consumed one per request; ``log``
    records ``(method, status)`` for every request (``DROP`` for a drop).
    """
    from resumable_upload.cli import _ThreadingHTTPServer

    storage = SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "f"))
    tus = TusServer(storage=storage, base_path="/files")
    faults: dict[str, list] = {}
    log: list[tuple[str, object]] = []

    class Handler(TusHTTPRequestHandler):
        def _handle_request(self, method: str) -> None:
            queue = faults.get(method)
            fault = queue.pop(0) if queue else PASS
            if fault is PASS:
                # Logged before serving: a client error raised the moment the
                # response arrives must not race this entry.
                log.append((method, "real"))
                super()._handle_request(method)
                return
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            log.append((method, fault))
            if fault == DROP:
                self.close_connection = True
                return
            self.send_response(fault)
            self.send_header("Tus-Resumable", "1.0.0")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args) -> None:
            pass

    Handler.tus_server = tus
    httpd = _ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}/files", faults, log, storage
    finally:
        httpd.shutdown()
        httpd.server_close()


def _client(base: str, **kw) -> TusClient:
    kw.setdefault("max_retries", 3)
    kw.setdefault("retry_delay", 0.0)
    return TusClient(base, checksum=False, **kw)


def _methods(log, method):
    return [s for m, s in log if m == method]


class TestSyncHead:
    def test_423_and_503_are_retried(self, faulty, tmp_path):
        base, faults, log, storage = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 1000)
        faults["HEAD"] = [423, 503]

        url = _client(base).upload_file(str(f))

        assert _methods(log, "HEAD") == [423, 503, "real"]
        assert storage.get_upload(_id(url))["completed"]

    def test_network_drop_is_retried(self, faulty, tmp_path):
        base, faults, log, storage = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 1000)
        faults["HEAD"] = [DROP]

        url = _client(base).upload_file(str(f))

        assert _methods(log, "HEAD") == [DROP, "real"]
        assert storage.get_upload(_id(url))["completed"]

    def test_404_is_not_retried(self, faulty, tmp_path):
        base, _, log, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x")

        with pytest.raises(TusCommunicationError) as ei:
            Uploader(
                url=f"{base}/00000000-0000-4000-8000-000000000000",
                file_path=str(f),
                max_retries=3,
                retry_delay=0.0,
            )

        assert ei.value.status_code == 404
        assert _methods(log, "HEAD") == ["real"]

    def test_budget_runs_out(self, faulty, tmp_path):
        base, faults, log, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x")
        url = _client(base)._create_upload(1, {})
        faults["HEAD"] = [503] * 10

        with pytest.raises(TusCommunicationError) as ei:
            Uploader(url=url, file_path=str(f), max_retries=2, retry_delay=0.0)

        assert ei.value.status_code == 503
        assert _methods(log, "HEAD") == [503, 503, 503]

    def test_stop_event_cancels_the_wait(self, faulty, tmp_path):
        base, faults, _, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x")
        url = _client(base)._create_upload(1, {})
        faults["HEAD"] = [503]
        stop = threading.Event()
        stop.set()

        started = time.monotonic()
        with pytest.raises(TusUploadFailed, match="stop_event"):
            Uploader(url=url, file_path=str(f), max_retries=3, retry_delay=30.0, stop_event=stop)
        assert time.monotonic() - started < 5

    def test_on_should_retry_vetoes(self, faulty, tmp_path):
        base, faults, log, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x")
        url = _client(base)._create_upload(1, {})
        faults["HEAD"] = [423]
        calls = []

        def veto(err, attempt):
            calls.append((err.status_code, attempt))
            return False

        with pytest.raises(TusCommunicationError) as ei:
            Uploader(url=url, file_path=str(f), max_retries=3, on_should_retry=veto)

        assert ei.value.status_code == 423
        assert calls == [(423, 1)]
        assert _methods(log, "HEAD") == [423]


class TestSyncTransport:
    def test_proxied_head_drop_is_retried(self, faulty, tmp_path, monkeypatch):
        """Through a proxy, a drop while the response is read escapes urlopen
        as a bare RemoteDisconnected; it must still be retried."""
        from http.client import RemoteDisconnected
        from unittest.mock import patch

        base, _, _, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x")
        url = _client(base)._create_upload(1, {})
        monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
        monkeypatch.delenv("no_proxy", raising=False)
        monkeypatch.delenv("NO_PROXY", raising=False)
        calls = []

        def dropped(req, **kwargs):
            calls.append(req.get_method())
            raise RemoteDisconnected("Remote end closed connection without response")

        with (
            patch("resumable_upload.client.uploader.urlopen", side_effect=dropped),
            pytest.raises(TusCommunicationError) as ei,
        ):
            Uploader(url=url, file_path=str(f), max_retries=2, retry_delay=0.0)

        assert ei.value.status_code is None
        assert calls == ["HEAD"] * 3

    def test_hook_error_is_not_retried(self, faulty):
        """A ConnectionError raised by a user hook is not a transport failure."""
        base, _, log, _ = faulty

        def after(method, url, status):
            raise ConnectionError("metrics sink down")

        with pytest.raises(ConnectionError):
            _client(base, after_response=after)._create_upload(5, {})

        assert _methods(log, "POST") == ["real"]


class TestSyncPost:
    def test_creation_503_is_retried(self, faulty, tmp_path):
        base, faults, log, storage = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 1000)
        faults["POST"] = [503]

        url = _client(base).upload_file(str(f))

        assert _methods(log, "POST") == [503, "real"]
        assert storage.get_upload(_id(url))["completed"]

    def test_creation_drop_is_retried(self, faulty):
        base, faults, log, storage = faulty
        faults["POST"] = [DROP]

        url = _client(base)._create_upload(5, {})

        assert _methods(log, "POST") == [DROP, "real"]
        assert storage.get_upload(_id(url)) is not None

    def test_creation_400_is_not_retried(self, faulty):
        base, faults, log, _ = faulty
        faults["POST"] = [400]

        with pytest.raises(TusCommunicationError) as ei:
            _client(base)._create_upload(5, {})

        assert ei.value.status_code == 400
        assert _methods(log, "POST") == [400]

    def test_creation_without_retries_fails_once(self, faulty):
        base, faults, log, _ = faulty
        faults["POST"] = [503]

        with pytest.raises(TusCommunicationError) as ei:
            _client(base, max_retries=0)._create_upload(5, {})

        assert ei.value.status_code == 503
        assert _methods(log, "POST") == [503]

    def test_creation_on_should_retry_vetoes(self, faulty):
        base, faults, log, _ = faulty
        faults["POST"] = [503]
        calls = []

        def veto(err, attempt):
            calls.append((err.status_code, attempt))
            return False

        with pytest.raises(TusCommunicationError):
            _client(base, on_should_retry=veto)._create_upload(5, {})

        assert calls == [(503, 1)]
        assert _methods(log, "POST") == [503]

    def test_final_502_is_retried(self, faulty, tmp_path):
        base, faults, log, storage = faulty
        client = _client(base)
        parts = []
        for name, data in (("p1", b"abc"), ("p2", b"defg")):
            f = tmp_path / name
            f.write_bytes(data)
            parts.append(client.create_partial_upload(str(f)))
        faults["POST"] = [502]

        final = client.create_final_upload(parts)

        assert _methods(log, "POST")[-2:] == [502, "real"]
        assert storage.read_file(_id(final)) == b"abcdefg"


class TestSyncDelete:
    @pytest.mark.parametrize("fault", [503, DROP])
    def test_failure_is_retried(self, faulty, fault):
        base, faults, log, storage = faulty
        url = _client(base)._create_upload(5, {})
        faults["DELETE"] = [fault]

        _client(base).delete_upload(url)

        assert _methods(log, "DELETE") == [fault, "real"]
        assert storage.get_upload(_id(url)) is None

    def test_404_is_success_and_not_retried(self, faulty):
        base, faults, log, _ = faulty
        faults["DELETE"] = [404]

        _client(base).delete_upload(f"{base}/00000000-0000-4000-8000-000000000000")

        assert _methods(log, "DELETE") == [404]

    def test_400_is_not_retried(self, faulty):
        base, faults, log, _ = faulty
        url = _client(base)._create_upload(5, {})
        faults["DELETE"] = [400]

        with pytest.raises(TusCommunicationError) as ei:
            _client(base).delete_upload(url)

        assert ei.value.status_code == 400
        assert _methods(log, "DELETE") == [400]

    def test_budget_runs_out(self, faulty):
        base, faults, log, _ = faulty
        url = _client(base)._create_upload(5, {})
        faults["DELETE"] = [503] * 4

        with pytest.raises(TusCommunicationError) as ei:
            _client(base, max_retries=3).delete_upload(url)

        assert ei.value.status_code == 503
        assert _methods(log, "DELETE") == [503] * 4


class TestSyncOffsetMismatch:
    def test_endless_409_fails_after_the_budget(self, faulty, tmp_path):
        base, faults, log, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 100)
        url = _client(base)._create_upload(100, {})
        faults["PATCH"] = [409] * 50

        with Uploader(url=url, file_path=str(f), max_retries=2, retry_delay=0.0) as up:
            with pytest.raises(TusUploadFailed) as ei:
                up.upload()
            assert up.stats.chunks_failed == 1

        assert ei.value.status_code == 409
        # one free re-sync plus max_retries more, then the next 409 fails
        assert _methods(log, "PATCH") == [409] * 4
        assert len(_methods(log, "HEAD")) == 1 + 3

    def test_upload_chunk_counts_409_across_calls(self, faulty, tmp_path):
        base, faults, _, _ = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 100)
        url = _client(base)._create_upload(100, {})
        faults["PATCH"] = [409] * 50

        with Uploader(url=url, file_path=str(f)) as up:
            assert up.upload_chunk() is True  # the one free re-sync
            with pytest.raises(TusUploadFailed) as ei:
                up.upload_chunk()
        assert ei.value.status_code == 409

    def test_one_409_still_resumes_without_retries(self, faulty, tmp_path):
        base, faults, _, storage = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 100)
        url = _client(base)._create_upload(100, {})
        faults["PATCH"] = [409]

        with Uploader(url=url, file_path=str(f)) as up:
            up.upload()

        assert storage.get_upload(_id(url))["completed"]

    def test_accepted_patch_resets_the_count(self, faulty, tmp_path):
        base, faults, log, storage = faulty
        f = tmp_path / "a.bin"
        f.write_bytes(b"x" * 40)
        url = _client(base)._create_upload(40, {})
        faults["PATCH"] = [409, PASS, 409, PASS, 409, PASS, 409]

        with Uploader(url=url, file_path=str(f), chunk_size=10) as up:
            up.upload()

        assert _methods(log, "PATCH").count(409) == 4
        assert storage.get_upload(_id(url))["completed"]
