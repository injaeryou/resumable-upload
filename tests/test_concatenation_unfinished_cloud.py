"""concatenation-unfinished on cloud storage backends.

Mirrors tests/test_concatenation_unfinished.py (the SQLite reference) and adds
the races that only exist when several server processes share one bucket.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest

from resumable_upload.exceptions import TusHookError
from resumable_upload.locks import InMemoryLockBackend
from resumable_upload.metrics import MetricsRegistry
from resumable_upload.server import TusServer

boto3 = pytest.importorskip("boto3")
moto = pytest.importorskip("moto")

# S3 refuses to merge a non-last part below 5 MiB.
MIN_PART = 5 * 1024 * 1024
# UploadPartCopy copies at most 5 GiB per part.
MAX_PART = 5 * 1024**3
BIG = b"A" * MIN_PART
TAIL = b"-tail"
TOTAL = MIN_PART + len(TAIL)

P1 = "11111111-1111-1111-1111-111111111111"
P2 = "22222222-2222-2222-2222-222222222222"
FINAL = "ffffffff-ffff-ffff-ffff-ffffffffffff"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def backend():
    from resumable_upload.storage.s3_storage import S3Storage

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="test-bucket")
        yield S3Storage(bucket="test-bucket", s3_client=client, prefix="uploads")


@pytest.fixture
def rival(backend):
    """A second instance on the same bucket, as another server process has."""
    return type(backend)(bucket=backend.bucket, s3_client=backend.s3, prefix=backend.prefix)


@pytest.fixture
def server(backend):
    return TusServer(storage=backend, base_path="/files")


# -- Server-level helpers ----------------------------------------------------


def _h(**extra):
    base = {"Tus-Resumable": "1.0.0"}
    base.update(extra)
    return base


def _patch_headers(offset: int) -> dict[str, str]:
    return _h(
        **{"Upload-Offset": str(offset), "Content-Type": "application/offset+octet-stream"},
    )


def _create_partial(server, length: int) -> str:
    status, headers, _ = server.handle_request(
        "POST",
        "/files",
        _h(**{"Upload-Length": str(length), "Upload-Concat": "partial"}),
        b"",
    )
    assert status == 201
    return headers["Location"]


def _patch(server, location: str, data: bytes) -> int:
    status, _, _ = server.handle_request("PATCH", location, _patch_headers(0), data)
    return status


def _post_final(server, locations: list[str]):
    return server.handle_request(
        "POST", "/files", _h(**{"Upload-Concat": "final;" + " ".join(locations)}), b""
    )


def _head(server, location: str):
    status, headers, _ = server.handle_request("HEAD", location, _h(), b"")
    return status, headers


def _delete(server, location: str) -> int:
    status, _, _ = server.handle_request("DELETE", location, _h(), b"")
    return status


def _id(location: str) -> str:
    return location.rsplit("/", 1)[1]


# -- Storage-level helpers ---------------------------------------------------


def _create(storage, upload_id: str, length: int | None) -> None:
    storage.create_upload(upload_id, length, {}, is_partial=True)


def _write(storage, upload_id: str, data: bytes) -> None:
    """The state a PATCH leaves just before it calls complete_upload()."""
    storage.write_chunk(upload_id, 0, data)
    storage.update_offset(upload_id, len(data))


def _fill(storage, upload_id: str, data: bytes) -> None:
    _write(storage, upload_id, data)
    storage.complete_upload(upload_id)


def _pending_final(storage) -> None:
    """P1 complete, P2 created but empty, FINAL pending over both."""
    _create(storage, P1, len(BIG))
    _create(storage, P2, len(TAIL))
    _fill(storage, P1, BIG)
    assert storage.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True) is None


def _markers(storage) -> list[str]:
    return [k for pid in (P1, P2) for k in storage._list_keys(storage._pending_prefix(pid))]


class TestServer:
    def test_pending_final_has_no_offset_or_length(self, server):
        p1 = _create_partial(server, len(BIG))
        p2 = _create_partial(server, len(TAIL))

        status, headers, _ = _post_final(server, [p1, p2])
        assert status == 201
        assert "Upload-Offset" not in headers
        assert "Upload-Length" not in headers

        status, head = _head(server, headers["Location"])
        assert status == 200
        assert head["Upload-Concat"] == f"final;{p1} {p2}"
        assert "Upload-Offset" not in head
        assert "Upload-Length" not in head

    def test_completing_last_partial_assembles_final(self, backend):
        calls = []
        server = TusServer(
            storage=backend,
            base_path="/files",
            on_upload_complete=lambda upload_id, metadata, file_info: calls.append(upload_id),
        )
        p1 = _create_partial(server, len(BIG))
        p2 = _create_partial(server, len(TAIL))
        _, headers, _ = _post_final(server, [p1, p2])
        final = headers["Location"]

        # Out of order: the merge must follow Upload-Concat, not completion.
        assert _patch(server, p2, TAIL) == 204
        assert calls == []
        assert _patch(server, p1, BIG) == 204

        status, head = _head(server, final)
        assert status == 200
        assert head["Upload-Offset"] == str(TOTAL)
        assert head["Upload-Length"] == str(TOTAL)
        assert backend.read_file(_id(final)) == BIG + TAIL
        assert calls == [_id(final)]

    def test_two_finals_sharing_a_partial_both_assemble(self, server):
        shared = _create_partial(server, len(BIG))
        tail1 = _create_partial(server, 2)
        tail2 = _create_partial(server, 2)
        _patch(server, tail1, b"XX")
        _patch(server, tail2, b"YY")
        _, h1, _ = _post_final(server, [shared, tail1])
        _, h2, _ = _post_final(server, [shared, tail2])

        assert _patch(server, shared, BIG) == 204

        assert server.storage.read_file(_id(h1["Location"])) == BIG + b"XX"
        assert server.storage.read_file(_id(h2["Location"])) == BIG + b"YY"

    def test_delete_of_referenced_partial_is_refused_until_assembly(self, server):
        p = _create_partial(server, len(TAIL))
        _post_final(server, [p])
        assert _delete(server, p) == 409

        assert _patch(server, p, TAIL) == 204
        assert _delete(server, p) == 204

    def test_delete_pending_final_leaves_partials(self, server):
        p = _create_partial(server, len(TAIL))
        _, headers, _ = _post_final(server, [p])
        final = headers["Location"]

        assert _delete(server, final) == 204
        assert _patch(server, p, TAIL) == 204
        assert _head(server, final)[0] == 404

    def test_declared_lengths_over_max_size_rejected(self, backend):
        server = TusServer(storage=backend, base_path="/files", max_size=MIN_PART)
        p1 = _create_partial(server, MIN_PART)
        p2 = _create_partial(server, 1)

        status, headers, _ = _post_final(server, [p1, p2])
        assert status == 413
        assert "Location" not in headers

    def test_partial_longer_than_declared_is_rejected(self, server):
        # Merging it would exceed the total that Tus-Max-Size was checked against.
        # Seeded in storage: servers used to accept such a creation body.
        partial_id = "12345678-1234-5678-1234-123456789abc"
        _create(server.storage, partial_id, 3)
        _write(server.storage, partial_id, b"8 bytes!")
        server.storage.complete_upload(partial_id)

        status, headers, _ = _post_final(server, [f"/files/{partial_id}"])
        assert status == 400
        assert "Location" not in headers
        infos = [k for k in server.storage._list_keys("") if k.endswith(".info")]
        assert infos == [f"uploads/{partial_id}.info"]

    def test_options_advertises_extension(self, server):
        _, headers, _ = server.handle_request("OPTIONS", "/files", {}, b"")
        assert "concatenation-unfinished" in headers["Tus-Extension"].split(",")

    @pytest.mark.anyio
    async def test_async_create_head_and_assembly(self, server):
        p = _create_partial(server, len(TAIL))

        status, headers, _ = await server.handle_request_async(
            "POST", "/files", _h(**{"Upload-Concat": f"final;{p}"}), b""
        )
        assert status == 201
        assert "Upload-Offset" not in headers
        final = headers["Location"]

        status, head, _ = await server.handle_request_async("HEAD", final, _h(), b"")
        assert status == 200
        assert head["Upload-Concat"] == f"final;{p}"
        assert "Upload-Length" not in head

        status, _, _ = await server.handle_request_async("PATCH", p, _patch_headers(0), TAIL)
        assert status == 204

        status, head, _ = await server.handle_request_async("HEAD", final, _h(), b"")
        assert status == 200
        assert head["Upload-Offset"] == str(len(TAIL))
        assert head["Upload-Length"] == str(len(TAIL))


class TestStalledPartialHeal:
    """HEAD finishes a partial whose last PATCH failed in ``complete_upload``.

    The offset is committed before ``complete_upload`` runs, so the client's
    resume HEAD reads the partial as done and sends no more PATCHes. Cloud
    assembly needs the partial completed, so without the heal the final
    would stay pending for good.
    """

    U = "33333333-3333-3333-3333-333333333333"

    @pytest.fixture
    def completed(self):
        return []

    @pytest.fixture
    def server(self, backend, completed):
        return TusServer(
            storage=backend,
            base_path="/files",
            metrics_registry=MetricsRegistry(),
            on_upload_complete=lambda uid, meta, info: completed.append(uid),
        )

    @staticmethod
    def _stall(backend) -> None:
        """P1's last PATCH passed its chunk hook, then complete_upload failed."""
        _create(backend, P1, 3)
        _write(backend, P1, b"abc")
        backend.mark_completion_started(P1)
        assert backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=True) is None

    @staticmethod
    async def _head_either(server, location: str, use_async: bool):
        if use_async:
            status, headers, _ = await server.handle_request_async("HEAD", location, _h(), b"")
            return status, headers
        return _head(server, location)

    @staticmethod
    def _finished(server) -> int:
        for line in server._metrics.render().splitlines():
            if line.startswith("tusd_uploads_finished_total "):
                return int(line.split()[1])
        return 0

    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.anyio
    async def test_head_on_partial_completes_it_and_assembles_final(
        self, server, backend, completed, use_async
    ):
        self._stall(backend)

        status, headers = await self._head_either(server, f"/files/{P1}", use_async)

        assert status == 200
        assert headers["Upload-Offset"] == "3"
        assert backend.get_upload(P1)["completed"]
        final = backend.get_upload(FINAL)
        assert final["completed"]
        assert final["upload_length"] == 3
        assert completed == [FINAL]
        # One for the partial, one for the assembled final; a later HEAD adds none.
        assert self._finished(server) == 2
        await self._head_either(server, f"/files/{P1}", use_async)
        assert self._finished(server) == 2
        assert completed == [FINAL]

    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.anyio
    async def test_head_on_pending_final_heals_its_partial(
        self, server, backend, completed, use_async
    ):
        self._stall(backend)

        status, headers = await self._head_either(server, f"/files/{FINAL}", use_async)

        assert status == 200
        assert headers["Upload-Offset"] == "3"
        assert headers["Upload-Length"] == "3"
        assert backend.get_upload(P1)["completed"]
        assert completed == [FINAL]

    def test_failed_patch_completion_is_healed_by_head(
        self, server, backend, completed, monkeypatch
    ):
        p = _create_partial(server, 3)
        status, headers, _ = _post_final(server, [p])
        assert status == 201
        final_id = _id(headers["Location"])
        real_complete = type(backend).complete_upload
        calls = []

        def complete_once_failing(self, upload_id):
            calls.append(upload_id)
            if len(calls) == 1:
                raise RuntimeError("simulated S3 outage")
            return real_complete(self, upload_id)

        monkeypatch.setattr(type(backend), "complete_upload", complete_once_failing)
        with pytest.raises(RuntimeError):
            _patch(server, p, b"abc")
        assert backend.get_upload(_id(p))["offset"] == 3
        assert not backend.get_upload(final_id)["completed"]

        status, headers = _head(server, p)

        assert status == 200
        assert backend.get_upload(final_id)["completed"]
        assert completed == [final_id]

    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.anyio
    async def test_failed_retry_answers_head_with_error(
        self, server, backend, completed, monkeypatch, use_async
    ):
        self._stall(backend)

        def failing(self, upload_id):
            raise RuntimeError("simulated S3 outage")

        monkeypatch.setattr(type(backend), "complete_upload", failing)

        with pytest.raises(RuntimeError):
            await self._head_either(server, f"/files/{P1}", use_async)
        assert not backend.get_upload(FINAL)["completed"]
        assert completed == []

    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.anyio
    async def test_no_heal_without_a_lock_backend(self, backend, completed, use_async):
        # Without a lock, HEAD cannot tell a failed completion from one still running.
        server = TusServer(storage=backend, base_path="/files", lock_backend=None)
        self._stall(backend)

        for location in (f"/files/{P1}", f"/files/{FINAL}"):
            status, _ = await self._head_either(server, location, use_async)
            assert status == 200

        assert not backend.get_upload(P1)["completed"]
        assert not backend.get_upload(FINAL)["completed"]

    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.anyio
    async def test_locked_partial_is_left_to_a_later_head(self, backend, use_async):
        locks = InMemoryLockBackend()
        server = TusServer(storage=backend, base_path="/files", lock_backend=locks)
        self._stall(backend)
        token = locks.acquire(P1, ttl_seconds=60)
        assert token is not None

        for location in (f"/files/{P1}", f"/files/{FINAL}"):
            status, _ = await self._head_either(server, location, use_async)
            assert status == 200
        assert not backend.get_upload(P1)["completed"]
        assert not backend.get_upload(FINAL)["completed"]

        locks.release(P1, token)
        await self._head_either(server, f"/files/{P1}", use_async)
        assert backend.get_upload(FINAL)["completed"]

    # A TTL shorter than the hook lets the HEAD take the lock mid-hook; only
    # the missing completion record stops the heal then.
    @pytest.mark.parametrize(("lock_ttl", "sleep_past_ttl"), [(60.0, 0.0), (0.05, 0.1)])
    def test_head_during_patch_keeps_chunk_hook_veto(
        self, backend, completed, lock_ttl, sleep_past_ttl
    ):
        """A HEAD while the last PATCH runs its chunk hook must not complete the partial."""
        in_hook = threading.Event()
        release = threading.Event()

        def on_chunk(uid, offset, length):
            in_hook.set()
            assert release.wait(5)
            raise TusHookError("rejected", status_code=422)

        server = TusServer(
            storage=backend,
            base_path="/files",
            lock_ttl_seconds=lock_ttl,
            on_chunk_received=on_chunk,
            on_upload_complete=lambda uid, meta, info: completed.append(uid),
        )
        p = _create_partial(server, 3)
        status, headers, _ = _post_final(server, [p])
        assert status == 201
        final_loc = headers["Location"]
        results = []
        patch = threading.Thread(target=lambda: results.append(_patch(server, p, b"abc")))
        patch.start()
        try:
            assert in_hook.wait(5)
            time.sleep(sleep_past_ttl)
            assert _head(server, p)[0] == 200
            assert _head(server, final_loc)[0] == 200
        finally:
            release.set()
            patch.join(5)

        assert results == [422]
        assert backend.get_upload(_id(p)) is None
        assert not backend.get_upload(_id(final_loc))["completed"]
        assert completed == []

    def test_partial_without_completion_record_is_left_alone(
        self, server, backend, completed, caplog
    ):
        # Full offset, but no PATCH recorded that the chunk hook passed it.
        _create(backend, P1, 3)
        _write(backend, P1, b"abc")
        assert backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=True) is None

        with caplog.at_level("WARNING", logger="resumable_upload.server.handlers.head"):
            assert _head(server, f"/files/{P1}")[0] == 200
            assert _head(server, f"/files/{FINAL}")[0] == 200
        assert not backend.get_upload(P1)["completed"]
        assert not backend.get_upload(FINAL)["completed"]
        assert completed == []
        assert "no completion record" in caplog.text

    def test_vetoed_partial_whose_delete_failed_is_left_alone(
        self, backend, completed, monkeypatch
    ):
        def veto(uid, offset, length):
            raise TusHookError("rejected", status_code=422)

        server = TusServer(
            storage=backend,
            base_path="/files",
            on_chunk_received=veto,
            on_upload_complete=lambda uid, meta, info: completed.append(uid),
        )
        p = _create_partial(server, 3)
        status, headers, _ = _post_final(server, [p])
        assert status == 201
        final_loc = headers["Location"]

        def failing_delete(self, upload_id):
            raise RuntimeError("simulated S3 outage")

        monkeypatch.setattr(type(backend), "delete_upload", failing_delete)
        with pytest.raises(RuntimeError):
            _patch(server, p, b"abc")
        assert backend.get_upload(_id(p))["offset"] == 3

        assert _head(server, p)[0] == 200
        assert _head(server, final_loc)[0] == 200
        assert not backend.get_upload(_id(p))["completed"]
        assert not backend.get_upload(_id(final_loc))["completed"]
        assert completed == []

    def test_completion_record_round_trip(self, backend):
        _create(backend, P1, 3)
        assert backend.completion_started(P1) is False
        backend.mark_completion_started(P1)
        assert backend.completion_started(P1) is True

    def test_expired_partial_is_left_alone(self, server, backend, completed):
        past = datetime.now(UTC) - timedelta(minutes=1)
        backend.create_upload(P1, 3, {}, expires_at=past, is_partial=True)
        _write(backend, P1, b"abc")
        backend.mark_completion_started(P1)
        assert backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=True) is None

        assert _head(server, f"/files/{P1}")[0] == 410
        assert _head(server, f"/files/{FINAL}")[0] == 200
        assert not backend.get_upload(P1)["completed"]
        assert not backend.get_upload(FINAL)["completed"]
        assert completed == []

    def test_plain_upload_is_left_alone(self, server, backend, completed):
        backend.create_upload(self.U, 3, {})
        _write(backend, self.U, b"abc")

        status, headers = _head(server, f"/files/{self.U}")

        assert status == 200
        assert headers["Upload-Offset"] == "3"
        assert not backend.get_upload(self.U)["completed"]
        assert completed == []


class TestRacesAndFailures:
    def test_offset_reached_but_not_completed_is_pending(self, backend, caplog):
        # PATCH commits the offset before complete_upload() creates the object;
        # a merge in that window has nothing to copy.
        _create(backend, P1, len(TAIL))
        _write(backend, P1, TAIL)

        assert backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=True) is None
        assert caplog.records == []  # recognized as pending, not a failed merge

        backend.complete_upload(P1)
        assert backend.try_assemble_final(FINAL) == len(TAIL)
        assert backend.read_file(FINAL) == TAIL

    def test_partial_longer_than_declared_never_assembles(self, backend, monkeypatch):
        _create(backend, P1, 3)
        assert backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=True) is None
        _fill(backend, P1, b"8 bytes!")
        merged = []
        monkeypatch.setattr(backend, "_merge_partials", lambda *args: merged.append(args))

        assert backend.try_assemble_final(FINAL) is None
        assert merged == []
        assert backend.get_upload(FINAL)["completed"] is False

    @pytest.mark.parametrize("allow_unfinished", [True, False])
    def test_completed_partial_with_wrong_size_raises(self, backend, allow_unfinished):
        _create(backend, P1, 3)
        _fill(backend, P1, b"8 bytes!")
        with pytest.raises(ValueError, match="declared length"):
            backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=allow_unfinished)
        assert backend.get_upload(FINAL) is None

    def test_partial_completing_during_final_creation(self, backend, monkeypatch):
        _create(backend, P1, len(TAIL))
        put_marker = backend._put_marker

        def complete_then_put(key):
            _fill(backend, P1, TAIL)
            assert backend.find_pending_finals_for_partial(P1) == []
            put_marker(key)

        monkeypatch.setattr(backend, "_put_marker", complete_then_put)

        total = backend.concatenate_uploads(FINAL, [P1], {}, allow_unfinished=True)
        assert total == len(TAIL)
        assert backend.get_upload(FINAL)["completed"] is True
        assert backend.read_file(FINAL) == TAIL

    def test_losing_assembler_reports_none(self, backend, rival, monkeypatch):
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        merge = backend._merge_partials
        nested = []

        def merge_after_rival(final_id, partials):
            if not nested:
                nested.append("running")
                nested.append(rival.try_assemble_final(final_id))
            merge(final_id, partials)

        monkeypatch.setattr(backend, "_merge_partials", merge_after_rival)

        assert backend.try_assemble_final(FINAL) is None
        assert nested == ["running", TOTAL]
        assert backend.get_upload(FINAL)["completed"] is True
        assert backend.read_file(FINAL) == BIG + TAIL

    def test_concurrent_assemblies_in_one_process_merge_once(self, backend, monkeypatch):
        # Every HEAD on a pending final tries to assemble it.
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        merge = backend._merge_partials
        merges = []
        started, release = threading.Event(), threading.Event()

        def blocked_merge(final_id, partials):
            merges.append(final_id)
            started.set()
            assert release.wait(10)
            merge(final_id, partials)

        monkeypatch.setattr(backend, "_merge_partials", blocked_merge)

        with ThreadPoolExecutor(6) as pool:
            first = pool.submit(backend.try_assemble_final, FINAL)
            try:
                assert started.wait(10)
                others = [pool.submit(backend.try_assemble_final, FINAL) for _ in range(5)]
                assert [f.result(timeout=10) for f in others] == [None] * 5
            finally:
                release.set()
            assert first.result(timeout=10) == TOTAL

        assert merges == [FINAL]
        assert backend.read_file(FINAL) == BIG + TAIL

    @pytest.mark.parametrize("step", ["_merge_partials", "_write_info_if_unchanged"])
    def test_failed_assembly_can_be_retried(self, backend, monkeypatch, step):
        _pending_final(backend)
        _fill(backend, P2, TAIL)

        def fail(*args):
            raise RuntimeError("transient")

        with monkeypatch.context() as m:
            m.setattr(backend, step, fail)
            if step == "_merge_partials":
                assert backend.try_assemble_final(FINAL) is None
            else:
                with pytest.raises(RuntimeError, match="transient"):
                    backend.try_assemble_final(FINAL)

        assert backend.try_assemble_final(FINAL) == TOTAL

    def test_unmergeable_partials_are_not_merged(self, backend, monkeypatch):
        # A deferred-length partial can outgrow the limit after creation.
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        merged = []

        def refuse(partials):
            raise ValueError("too large")

        monkeypatch.setattr(backend, "_check_mergeable", refuse)
        monkeypatch.setattr(backend, "_merge_partials", lambda *args: merged.append(args))

        assert backend.try_assemble_final(FINAL) is None
        assert merged == []
        assert backend.get_upload(FINAL)["completed"] is False

    def test_commit_applied_but_reported_lost_still_wins(self, backend, monkeypatch):
        # The SDK retries a write whose response was lost, and the retry fails
        # its precondition against our own first attempt.
        calls = []
        server = TusServer(
            storage=backend,
            base_path="/files",
            on_upload_complete=lambda upload_id, metadata, file_info: calls.append(upload_id),
        )
        p = _create_partial(server, len(TAIL))
        _, headers, _ = _post_final(server, [p])
        final = headers["Location"]
        write = backend._write_info_if_unchanged
        lost = []

        def apply_but_report_lost(upload_id, info, version):
            applied = write(upload_id, info, version)
            if upload_id != _id(final):
                return applied
            assert applied
            lost.append(upload_id)
            return False

        monkeypatch.setattr(backend, "_write_info_if_unchanged", apply_but_report_lost)

        assert _patch(server, p, TAIL) == 204
        assert lost == [_id(final)]
        assert calls == [_id(final)]

        _, head = _head(server, final)
        assert head["Upload-Offset"] == str(len(TAIL))
        assert calls == [_id(final)]
        assert backend.read_file(_id(final)) == TAIL
        assert backend._list_keys(backend._pending_prefix(_id(p))) == []

    def test_try_assemble_returns_total_when_commit_reported_lost(self, backend, monkeypatch):
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        write = backend._write_info_if_unchanged
        monkeypatch.setattr(
            backend, "_write_info_if_unchanged", lambda *args: write(*args) and False
        )
        assert backend.try_assemble_final(FINAL) == TOTAL
        assert "assembly_token" not in backend.get_upload(FINAL)

    def test_failed_recheck_during_creation_leaves_usable_pending_final(
        self, server, backend, monkeypatch
    ):
        from botocore.exceptions import ClientError

        p = _create_partial(server, len(TAIL))
        put_marker, read = backend._put_marker, backend._read_info_versioned
        state = []

        def put_then_arm(key):
            put_marker(key)
            state.append("armed")

        def fail_once_after_markers(upload_id):
            if state == ["armed"]:
                state.append("failed")
                raise ClientError({"Error": {"Code": "SlowDown", "Message": ""}}, "GetObject")
            return read(upload_id)

        monkeypatch.setattr(backend, "_put_marker", put_then_arm)
        monkeypatch.setattr(backend, "_read_info_versioned", fail_once_after_markers)

        status, headers, _ = _post_final(server, [p])
        assert state == ["armed", "failed"]
        assert status == 201
        final = headers["Location"]
        assert "Upload-Offset" not in headers

        assert _patch(server, p, TAIL) == 204
        assert _head(server, final)[1]["Upload-Offset"] == str(len(TAIL))
        assert backend.read_file(_id(final)) == TAIL

    def test_final_deleted_during_merge_leaves_nothing(self, backend, monkeypatch):
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        merge = backend._merge_partials

        def delete_then_merge(final_id, partials):
            backend.delete_upload(final_id)
            merge(final_id, partials)

        # The delete lands before the object exists, so only the assembler
        # itself can clean the merged object up.
        monkeypatch.setattr(backend, "_merge_partials", delete_then_merge)

        assert backend.try_assemble_final(FINAL) is None
        assert backend.get_upload(FINAL) is None
        with pytest.raises(FileNotFoundError):
            backend.read_file(FINAL)

    def test_final_deleted_after_merge_leaves_nothing(self, backend, monkeypatch):
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        merge = backend._merge_partials

        def merge_then_delete(final_id, partials):
            merge(final_id, partials)
            backend.delete_upload(final_id)

        monkeypatch.setattr(backend, "_merge_partials", merge_then_delete)

        assert backend.try_assemble_final(FINAL) is None
        assert backend.get_upload(FINAL) is None
        with pytest.raises(FileNotFoundError):
            backend.read_file(FINAL)

    def test_merge_failure_keeps_final_pending(self, server, backend, monkeypatch):
        p = _create_partial(server, len(TAIL))
        _, headers, _ = _post_final(server, [p])
        final = headers["Location"]
        merge = backend._merge_partials
        failures = []

        def fail_once(final_id, partials):
            if not failures:
                failures.append(final_id)
                raise RuntimeError("transient")
            merge(final_id, partials)

        monkeypatch.setattr(backend, "_merge_partials", fail_once)

        assert _patch(server, p, TAIL) == 204
        assert failures == [_id(final)]
        assert backend.get_upload(_id(final))["completed"] is False

        status, head = _head(server, final)
        assert status == 200
        assert head["Upload-Offset"] == str(len(TAIL))
        assert backend.read_file(_id(final)) == TAIL

    def test_stale_marker_does_not_block_partial_delete(self, backend):
        _create(backend, P1, len(TAIL))
        backend._put_marker(backend._pending_prefix(P1) + FINAL)
        assert backend.find_pending_finals_for_partial(P1) == []

    def test_marker_failure_leaves_no_final(self, backend, monkeypatch):
        # The client never learns this id, so a leftover pending final would
        # block DELETE of its partials with nobody able to remove it.
        _create(backend, P1, len(BIG))
        _create(backend, P2, len(TAIL))
        put_marker = backend._put_marker
        written = []

        def fail_on_second(key):
            if written:
                raise RuntimeError("transient")
            written.append(key)
            put_marker(key)

        monkeypatch.setattr(backend, "_put_marker", fail_on_second)

        with pytest.raises(RuntimeError, match="transient"):
            backend.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True)
        assert backend.get_upload(FINAL) is None
        assert _markers(backend) == []

    def test_marker_failure_keeps_final_assembled_by_rival(self, backend, rival, monkeypatch):
        _create(backend, P1, len(BIG))
        _create(backend, P2, len(TAIL))
        put_marker = backend._put_marker
        written = []

        def rival_assembles_before_second(key):
            if written:
                _fill(rival, P1, BIG)
                _fill(rival, P2, TAIL)
                assert rival.try_assemble_final(FINAL) == TOTAL
                raise RuntimeError("transient")
            written.append(key)
            put_marker(key)

        monkeypatch.setattr(backend, "_put_marker", rival_assembles_before_second)

        with pytest.raises(RuntimeError, match="transient"):
            backend.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True)
        assert backend.get_upload(FINAL)["completed"] is True
        assert backend.read_file(FINAL) == BIG + TAIL

    def test_marker_cleanup_failure_still_reports_assembly(self, backend, monkeypatch):
        # completed=True is already committed: raising here would lose
        # on_upload_complete for good.
        _pending_final(backend)
        _fill(backend, P2, TAIL)

        def fail(key):
            raise RuntimeError("transient")

        monkeypatch.setattr(backend, "_delete_key", fail)

        assert backend.try_assemble_final(FINAL) == TOTAL
        assert backend.find_pending_finals_for_partial(P1) == []

    def test_markers_removed_after_assembly(self, backend):
        _pending_final(backend)
        assert len(_markers(backend)) == 2
        _fill(backend, P2, TAIL)
        assert backend.try_assemble_final(FINAL) == TOTAL
        assert _markers(backend) == []

    def test_markers_removed_after_final_delete(self, backend):
        _pending_final(backend)
        assert len(_markers(backend)) == 2
        backend.delete_upload(FINAL)
        assert _markers(backend) == []

    def test_assembly_over_max_total_deletes_final(self, backend):
        _pending_final(backend)
        _fill(backend, P2, TAIL)
        assert backend.try_assemble_final(FINAL, max_total=TOTAL - 1) is None
        assert backend.get_upload(FINAL) is None
        assert _markers(backend) == []


class TestS3PartSizeRule:
    @pytest.mark.parametrize("length", [MIN_PART - 1, None])
    def test_unmergeable_non_last_partial_rejected(self, backend, length):
        _create(backend, P1, length)
        _create(backend, P2, len(TAIL))
        with pytest.raises(ValueError, match="5 MiB"):
            backend.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True)
        assert backend.get_upload(FINAL) is None

    def test_small_non_last_partial_rejected_when_complete(self, backend):
        _create(backend, P1, len(TAIL))
        _create(backend, P2, len(TAIL))
        _fill(backend, P1, TAIL)
        _fill(backend, P2, TAIL)
        with pytest.raises(ValueError, match="5 MiB"):
            backend.concatenate_uploads(FINAL, [P1, P2], {})
        assert backend.get_upload(FINAL) is None

    @pytest.mark.parametrize("last_length", [1, None])
    def test_small_or_deferred_last_partial_accepted(self, backend, last_length):
        _create(backend, P1, MIN_PART)
        _create(backend, P2, last_length)
        assert backend.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True) is None
        assert backend.get_upload(FINAL)["completed"] is False

    @pytest.mark.parametrize("lengths", [(MAX_PART + 1, 1), (MIN_PART, MAX_PART + 1)])
    def test_partial_over_copy_limit_rejected(self, backend, lengths):
        _create(backend, P1, lengths[0])
        _create(backend, P2, lengths[1])
        with pytest.raises(ValueError, match="5 GiB"):
            backend.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True)
        assert backend.get_upload(FINAL) is None

    def test_partials_at_copy_limit_accepted(self, backend):
        _create(backend, P1, MAX_PART)
        _create(backend, P2, MAX_PART)
        assert backend.concatenate_uploads(FINAL, [P1, P2], {}, allow_unfinished=True) is None
        assert backend.get_upload(FINAL)["completed"] is False

    def test_marker_listing_spans_pages(self, backend):
        # list_objects_v2 returns at most 1000 keys per page.
        prefix = backend._pending_prefix(P1)
        for i in range(1001):
            backend._put_marker(f"{prefix}{i:04}")
        assert len(backend._list_keys(prefix)) == 1001


def test_base_storage_keeps_no_completion_record(tmp_path):
    """A backend that does not record completions never has them retried."""
    from resumable_upload.storage import SQLiteStorage

    storage = SQLiteStorage(db_path=str(tmp_path / "u.db"), upload_dir=str(tmp_path / "f"))
    storage.create_upload(P1, 3, {}, is_partial=True)
    storage.mark_completion_started(P1)
    assert storage.completion_started(P1) is False
