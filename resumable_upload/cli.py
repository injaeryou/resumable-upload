"""Command-line entry point for resumable-upload."""

from __future__ import annotations

import argparse
import contextlib
import logging
import signal
import socket
import sys
import threading
import urllib.request
from http.server import ThreadingHTTPServer
from typing import Any
from urllib.parse import urlsplit

from resumable_upload import __version__
from resumable_upload.checksum import _DEFAULT_ALGORITHMS
from resumable_upload.exceptions import TusCommunicationError
from resumable_upload.server import TusHTTPRequestHandler, TusServer
from resumable_upload.storage import SQLiteStorage

log = logging.getLogger("resumable_upload.cli")


class _ThreadingHTTPServer(ThreadingHTTPServer):
    """One thread per connection, joined on close so shutdown drains.

    ``daemon_threads = False`` makes ``server_close()`` block on in-flight
    requests instead of killing them at interpreter exit, so SIGTERM finishes
    the chunk being written rather than truncating it. A connection stalled
    mid-request can hold shutdown for up to ``request_timeout`` (30s default),
    which is the socket read timeout that eventually reaps it. Idle keep-alive
    connections (parked between requests) are cut immediately instead.
    """

    daemon_threads = False

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # Both read by TusHTTPRequestHandler: sockets waiting for a request
        # line, and whether they should stop waiting. Set before binding:
        # TCPServer.__init__ calls server_close() when bind() fails (port in
        # use), and that must surface the OSError, not an AttributeError.
        self.idle_connections: set[socket.socket] = set()
        self.closing = False
        super().__init__(*args, **kwargs)

    def server_close(self) -> None:
        # serve_forever() has returned, so nothing new is accepted. Wake the
        # idle handlers (their readline() returns b"" and the thread exits)
        # before the join below; a socket the peer already dropped raises
        # ENOTCONN here, which is the outcome we wanted anyway. The flag goes
        # up first so a request finishing after the sweep doesn't park again.
        self.closing = True
        for sock in list(self.idle_connections):
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
        super().server_close()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="resumable-upload",
        description="TUS resumable upload server and utilities.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="Run a TUS server on the given address.")
    serve.add_argument("--host", default="0.0.0.0", help="Bind host (default: 0.0.0.0)")
    serve.add_argument("--port", type=int, default=8080, help="Bind port (default: 8080)")
    serve.add_argument(
        "--base-path",
        default="/files",
        help="URL base path for uploads (default: /files)",
    )
    serve.add_argument(
        "--upload-dir",
        default="uploads",
        help="Directory for uploaded files (default: ./uploads)",
    )
    serve.add_argument(
        "--db-path",
        default="uploads.db",
        help="SQLite database path (default: ./uploads.db)",
    )
    serve.add_argument(
        "--enable-downloads",
        action="store_true",
        help="Serve completed uploads via GET (tusd-style download endpoint)",
    )
    serve.add_argument(
        "--behind-proxy",
        action="store_true",
        help="Build absolute Location URLs from X-Forwarded-Proto/Host",
    )
    serve.add_argument(
        "--location-base-url",
        default=None,
        help="Fixed absolute prefix for Location URLs (e.g. https://cdn.example)",
    )
    serve.add_argument(
        "--disable-termination",
        action="store_true",
        help="Reject DELETE requests and drop 'termination' from Tus-Extension",
    )
    serve.add_argument(
        "--disable-concatenation",
        action="store_true",
        help="Reject Upload-Concat requests and drop concatenation extensions",
    )
    serve.add_argument(
        "--max-size",
        type=int,
        default=0,
        help="Max upload size in bytes (0 = unlimited, default: 0)",
    )
    serve.add_argument(
        "--max-chunk-size",
        type=int,
        default=0,
        help="Max chunk size in bytes (0 = unlimited, default: 0)",
    )
    serve.add_argument(
        "--request-timeout",
        type=int,
        default=30,
        help=(
            "Socket read timeout in seconds; also caps how long a stalled "
            "connection can delay a graceful shutdown (default: 30)"
        ),
    )
    serve.add_argument(
        "--upload-expiry",
        type=int,
        default=None,
        help="Upload expiry in seconds (unset = no expiry)",
    )
    serve.add_argument(
        "--cors-origin",
        default=None,
        help="Access-Control-Allow-Origin value (unset = no CORS headers)",
    )
    serve.add_argument(
        "--cors-credentials",
        action="store_true",
        help="Send Access-Control-Allow-Credentials; a '*' origin is echoed back per request",
    )
    serve.add_argument(
        "--cors-max-age",
        type=int,
        default=None,
        help="Access-Control-Max-Age (seconds) on preflight responses",
    )
    serve.add_argument(
        "--checksum-algorithms",
        default="sha1",
        help="Comma-separated Upload-Checksum algorithms to accept "
        "(default: sha1; e.g. sha1,sha256,sha512,md5)",
    )
    serve.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Log level (default: INFO)",
    )
    serve.add_argument(
        "--metrics-path",
        default=None,
        help="Enable Prometheus metrics at this path (e.g., /metrics). Disabled if unset.",
    )
    serve.add_argument(
        "--lock-backend",
        choices=("none", "memory", "redis"),
        default="memory",
        help="Distributed lock backend for PATCH/DELETE (default: memory). "
        "'redis' requires --redis-url and the [redis] extra.",
    )
    serve.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (e.g., redis://localhost:6379/0), required when --lock-backend=redis",
    )
    serve.add_argument(
        "--lock-ttl",
        type=float,
        default=60.0,
        help="Lock TTL in seconds; a holder that outruns it can be joined "
        "by a second writer (default: 60). Ignored with --lock-backend=none.",
    )
    serve.add_argument(
        "--lock-wait",
        type=float,
        default=5.0,
        help="How long to wait for a contended lock before returning 423 "
        "(default: 5). Ignored with --lock-backend=none.",
    )
    serve.add_argument(
        "--cleanup-interval",
        type=int,
        default=60,
        help="Minimum seconds between expired-upload cleanup runs (default: 60)",
    )

    # -- client subcommands ------------------------------------------------
    upload = sub.add_parser("upload", help="Upload a file to a TUS server.")
    upload.add_argument("file", help="Path to the file to upload")
    _add_common_client_flags(upload)
    upload.add_argument(
        "--url", required=True, help="TUS creation endpoint, e.g. http://host/files"
    )
    upload.add_argument(
        "--chunk-size", type=int, default=4 * 1024 * 1024, help="Chunk size in bytes (default: 4MB)"
    )
    upload.add_argument(
        "--parallel", type=int, default=1, help="Concurrent partial uploads (default: 1)"
    )
    upload.add_argument(
        "--metadata",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Upload metadata (repeatable); filename is added automatically",
    )
    upload.add_argument(
        "--checksum",
        default="sha1",
        choices=(*sorted(_DEFAULT_ALGORITHMS), "none"),
        help="Checksum algorithm, or 'none' to disable (default: sha1)",
    )
    upload.add_argument(
        "--resume",
        action="store_true",
        help="Remember upload URLs in ./.tus_urls.json so re-running on the same "
        "file resumes where it stopped instead of starting over",
    )
    upload.add_argument(
        "--no-progress",
        action="store_true",
        help="Suppress the progress line (it is already off when stderr is not a terminal)",
    )
    upload.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help=(
            "Retry attempts per request (chunk PATCH, offset HEAD, creation and final POST)"
            " for network errors, 5xx and 408/423/429 (default: 3)"
        ),
    )
    upload.add_argument(
        "--retry-delay",
        type=float,
        default=1.0,
        help="Base delay between retries in seconds, doubling each attempt (default: 1.0)",
    )
    upload.add_argument(
        "--override-patch-method",
        action="store_true",
        help="Send PATCH as POST with X-HTTP-Method-Override, for proxies that block PATCH",
    )
    upload.add_argument(
        "--request-id",
        action="store_true",
        help="Attach a fresh X-Request-ID to every request for log correlation",
    )
    upload.add_argument(
        "--metadata-encoding",
        default="utf-8",
        help="Text encoding applied to metadata values before base64 (default: utf-8)",
    )

    download = sub.add_parser("download", help="Download a completed upload (server GET endpoint).")
    download.add_argument("url", help="Upload URL to download")
    download.add_argument("-o", "--output", required=True, help="Output file path")
    _add_common_client_flags(download)

    info = sub.add_parser("info", help="Print offset/length/metadata for an upload (HEAD).")
    info.add_argument("url", help="Upload URL to inspect")
    _add_common_client_flags(info)

    return parser


def _add_common_client_flags(sub: argparse.ArgumentParser) -> None:
    """Flags every client command takes: headers, timeout, TLS verification."""
    sub.add_argument(
        "--header",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Extra request header (repeatable), e.g. Authorization=Bearer TOKEN",
    )
    sub.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="Per-request socket timeout in seconds (default: 30)",
    )
    sub.add_argument(
        "--insecure",
        action="store_true",
        help="Skip TLS certificate verification (self-signed or internal CAs)",
    )


def _serve(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    storage = SQLiteStorage(db_path=args.db_path, upload_dir=args.upload_dir)

    metrics = None
    if args.metrics_path:
        from resumable_upload.metrics import MetricsRegistry

        metrics = MetricsRegistry()

    lock_backend = None
    if args.lock_backend == "memory":
        from resumable_upload.locks import InMemoryLockBackend

        lock_backend = InMemoryLockBackend()
    elif args.lock_backend == "redis":
        if not args.redis_url:
            raise SystemExit("--redis-url is required when --lock-backend=redis")
        try:
            import redis
        except ImportError:
            raise SystemExit(
                "--lock-backend=redis needs the redis client: "
                "pip install 'resumable-upload[redis]' (or uvx --with redis resumable-upload)"
            ) from None

        from resumable_upload.locks.redis_lock import RedisLockBackend

        lock_backend = RedisLockBackend(client=redis.from_url(args.redis_url))

    tus = TusServer(
        storage=storage,
        base_path=args.base_path,
        max_size=args.max_size,
        max_chunk_size=args.max_chunk_size,
        upload_expiry=args.upload_expiry,
        cleanup_interval=args.cleanup_interval,
        request_timeout=args.request_timeout,
        cors_allow_origins=args.cors_origin,
        cors_allow_credentials=args.cors_credentials,
        cors_max_age=args.cors_max_age,
        checksum_algorithms=tuple(
            a.strip() for a in args.checksum_algorithms.split(",") if a.strip()
        ),
        metrics_registry=metrics,
        metrics_path=args.metrics_path or "/metrics",
        lock_backend=lock_backend,
        lock_ttl_seconds=args.lock_ttl,
        lock_wait_seconds=args.lock_wait,
        # The bundled stdlib transport parses chunked bodies + trailers.
        supports_checksum_trailer=True,
        enable_downloads=args.enable_downloads,
        behind_proxy=args.behind_proxy,
        location_base_url=args.location_base_url,
        disable_termination=args.disable_termination,
        disable_concatenation=args.disable_concatenation,
    )

    class Handler(TusHTTPRequestHandler):
        pass

    Handler.tus_server = tus

    httpd = _ThreadingHTTPServer((args.host, args.port), Handler)

    def _shutdown(_signum: int, _frame: object) -> None:
        log.info("Shutdown signal received; draining.")
        # shutdown() blocks until serve_forever() returns, and serve_forever()
        # runs on the thread this signal handler interrupts — calling it inline
        # deadlocks the process. Hand it to a thread that can outlive us.
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    log.info(
        "TUS server listening on http://%s:%s%s (db=%s, dir=%s)",
        args.host,
        args.port,
        args.base_path,
        args.db_path,
        args.upload_dir,
    )
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
    return 0


def _parse_pairs(flag: str, pairs: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in pairs:
        if "=" not in item:
            raise SystemExit(f"{flag} must be KEY=VALUE, got: {item}")
        key, value = item.split("=", 1)
        out[key] = value
    return out


def _upload(args: argparse.Namespace) -> int:
    import os

    from resumable_upload.client import TusClient
    from resumable_upload.client.stats import UploadStats

    checksum: bool | str = False if args.checksum.lower() == "none" else args.checksum
    metadata = _parse_pairs("--metadata", args.metadata)
    metadata.setdefault("filename", os.path.basename(args.file))

    # Progress is a terminal affordance: keep it off stdout (which carries the
    # URL) and skip it entirely when stderr is a pipe or a log file.
    show_progress = not args.no_progress and sys.stderr.isatty()

    def _progress(stats: UploadStats) -> None:
        pct = (stats.uploaded_bytes / stats.total_bytes * 100) if stats.total_bytes else 100.0
        print(
            f"\r  {pct:5.1f}%  {stats.uploaded_bytes}/{stats.total_bytes} bytes",
            end="",
            file=sys.stderr,
            flush=True,
        )

    client = TusClient(
        args.url,
        chunk_size=args.chunk_size,
        checksum=checksum,
        store_url=args.resume,
        headers=_parse_pairs("--header", args.header),
        timeout=args.timeout,
        verify_tls_cert=not args.insecure,
        max_retries=args.max_retries,
        retry_delay=args.retry_delay,
        override_patch_method=args.override_patch_method,
        add_request_id=args.request_id,
        metadata_encoding=args.metadata_encoding,
    )
    url = client.upload_file(
        args.file,
        metadata=metadata,
        parallel_uploads=args.parallel,
        progress_callback=_progress if show_progress else None,
    )
    if show_progress:
        print(file=sys.stderr)  # end the progress line
    print(url)
    return 0


class _SameHostCredentials(urllib.request.HTTPRedirectHandler):
    """Drop credential headers when a redirect leaves the original origin (as curl
    does): another host, scheme or port — https -> http must not carry a token."""

    _SENSITIVE = ("Authorization", "Cookie", "Proxy-Authorization")

    @staticmethod
    def _origin(url: str) -> tuple[str, str | None, int | None] | None:
        parts = urlsplit(url)
        try:
            port = parts.port
        except ValueError:
            # A Location with a bogus port (server-controlled) is no origin of
            # ours: drop the credentials and let urlopen report the bad URL.
            return None
        return (parts.scheme, parts.hostname, port or {"http": 80, "https": 443}.get(parts.scheme))

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        target = self._origin(newurl)
        if new is not None and (target is None or target != self._origin(req.full_url)):
            for name in self._SENSITIVE:
                # Request stores keys capitalize()d and remove_header() does
                # not normalise, so "Proxy-Authorization" would never match.
                new.remove_header(name.capitalize())
        return new


def _download(args: argparse.Namespace) -> int:
    import shutil

    req = urllib.request.Request(args.url, headers=_parse_pairs("--header", args.header))
    handlers: list[urllib.request.BaseHandler] = [_SameHostCredentials()]
    if args.insecure:
        import ssl

        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        handlers.append(urllib.request.HTTPSHandler(context=ctx))
    opener = urllib.request.build_opener(*handlers)
    with opener.open(req, timeout=args.timeout) as resp, open(args.output, "wb") as out:
        shutil.copyfileobj(resp, out)
    print(f"Saved {args.output}")
    return 0


def _info(args: argparse.Namespace) -> int:
    from resumable_upload.client import TusClient

    client = TusClient(
        args.url,
        headers=_parse_pairs("--header", args.header),
        timeout=args.timeout,
        verify_tls_cert=not args.insecure,
    )
    inf = client.get_upload_info(args.url)
    print(f"offset:   {inf['offset']}")
    print(f"length:   {inf['length']}")
    print(f"complete: {inf['complete']}")
    if inf.get("metadata"):
        print("metadata:")
        for k, v in inf["metadata"].items():
            print(f"  {k}: {v}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    handlers = {"serve": _serve, "upload": _upload, "download": _download, "info": _info}
    try:
        return handlers[args.command](args)
    except (TusCommunicationError, OSError) as e:
        # OSError covers the stdlib failures a user can act on: missing file,
        # port in use, connection refused, urllib's HTTPError on download.
        print(f"error: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
