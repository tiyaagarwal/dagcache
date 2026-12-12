"""Remote cache client against a real server, plus failure modes."""

import hashlib
import socket
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from dagcache.action_cache import Manifest, OutputEntry
from dagcache.remote import RemoteCache, RemoteError
from dagcache.remote_server import RemoteCacheServer


@pytest.fixture
def server(tmp_path: Path) -> Iterator[RemoteCacheServer]:
    srv = RemoteCacheServer(tmp_path / "remote")
    srv.start_background()
    yield srv
    srv.shutdown()
    srv.server_close()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_blob_round_trip(server: RemoteCacheServer) -> None:
    c = RemoteCache(server.url)
    assert not c.has_blob(sha(b"a"))
    assert c.get_blob(sha(b"a")) is None
    assert c.put_blob(b"a") == sha(b"a")
    assert c.has_blob(sha(b"a"))
    assert c.get_blob(sha(b"a")) == b"a"
    c.close()


def test_manifest_round_trip(server: RemoteCacheServer) -> None:
    c = RemoteCache(server.url + "/")
    blob = c.put_blob(b"out")
    empty = c.put_blob(b"")
    m = Manifest(outputs=(OutputEntry("o", blob, True, 3),), stdout_digest=empty,
                 stderr_digest=empty, exit_code=0, duration_s=1.0)
    assert c.get_manifest("a" * 64) is None
    c.put_manifest("a" * 64, m)
    assert c.get_manifest("a" * 64) == m


def test_manifest_with_missing_blob_raises(server: RemoteCacheServer) -> None:
    m = Manifest(outputs=(), stdout_digest=sha(b"x"), stderr_digest=sha(b"x"),
                 exit_code=0, duration_s=0.0)
    with pytest.raises(RemoteError, match="409"):
        RemoteCache(server.url).put_manifest("b" * 64, m)


def test_token_is_sent(tmp_path: Path) -> None:
    srv = RemoteCacheServer(tmp_path / "r", token="t0k")
    srv.start_background()
    try:
        with pytest.raises(RemoteError, match="401"):
            RemoteCache(srv.url).put_blob(b"x")
        assert RemoteCache(srv.url, token="t0k").put_blob(b"x") == sha(b"x")
    finally:
        srv.shutdown()
        srv.server_close()


def test_unreachable_server_raises_remote_error() -> None:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    c = RemoteCache(f"http://127.0.0.1:{port}", timeout=1)
    with pytest.raises(RemoteError):
        c.has_blob(sha(b""))


def test_invalid_urls_are_rejected() -> None:
    for url in ("ftp://x", "localhost:8000", "http://"):
        with pytest.raises(ValueError):
            RemoteCache(url)


class _Liar(BaseHTTPRequestHandler):
    """Serves wrong bytes for every blob and garbage for every manifest."""

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass

    def do_GET(self) -> None:  # noqa: N802
        body = b"tampered" if self.path.startswith("/cas/") else b"{not json"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self) -> None:  # noqa: N802
        self.send_response(500)
        self.send_header("Content-Length", "0")
        self.end_headers()


@pytest.fixture
def liar() -> Iterator[str]:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Liar)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


def test_tampered_blob_is_rejected(liar: str) -> None:
    with pytest.raises(RemoteError, match="does not match"):
        RemoteCache(liar).get_blob(sha(b"real"))


def test_garbage_manifest_is_rejected(liar: str) -> None:
    with pytest.raises(RemoteError, match="bad manifest"):
        RemoteCache(liar).get_manifest("c" * 64)


def test_server_error_status_raises(liar: str) -> None:
    with pytest.raises(RemoteError, match="HTTP 500"):
        RemoteCache(liar).has_blob(sha(b""))


def test_concurrent_uploads_from_threads(server: RemoteCacheServer) -> None:
    c = RemoteCache(server.url)
    blobs = [f"blob-{i}".encode() for i in range(40)]
    threads = [threading.Thread(target=c.put_blob, args=(b,)) for b in blobs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(server.cas.has(sha(b)) for b in blobs)
