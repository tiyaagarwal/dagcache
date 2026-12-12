"""Remote cache server: protocol, validation and auth, exercised over real HTTP."""

import hashlib
import http.client
import json
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from dagcache.action_cache import Manifest, OutputEntry
from dagcache.remote_server import RemoteCacheServer


@pytest.fixture
def server(tmp_path: Path) -> Iterator[RemoteCacheServer]:
    srv = RemoteCacheServer(tmp_path / "remote", max_body=1024)
    srv.start_background()
    yield srv
    srv.shutdown()
    srv.server_close()


def request(
    srv: RemoteCacheServer,
    method: str,
    path: str,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, bytes]:
    u = urlsplit(srv.url)
    conn = http.client.HTTPConnection(u.hostname or "", u.port, timeout=5)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def manifest_for(*blobs: bytes) -> Manifest:
    out = tuple(
        OutputEntry(path=f"out/{i}", digest=sha(b), executable=False, size=len(b))
        for i, b in enumerate(blobs)
    )
    return Manifest(outputs=out, stdout_digest=sha(b""), stderr_digest=sha(b""),
                    exit_code=0, duration_s=0.5)


def test_blob_round_trip(server: RemoteCacheServer) -> None:
    d = sha(b"hello")
    assert request(server, "HEAD", f"/cas/{d}")[0] == 404
    assert request(server, "PUT", f"/cas/{d}", b"hello")[0] == 201
    assert request(server, "PUT", f"/cas/{d}", b"hello")[0] == 200  # idempotent
    assert request(server, "HEAD", f"/cas/{d}")[0] == 200
    assert request(server, "GET", f"/cas/{d}") == (200, b"hello")


def test_put_with_wrong_digest_is_rejected(server: RemoteCacheServer) -> None:
    status, _ = request(server, "PUT", f"/cas/{sha(b'a')}", b"b")
    assert status == 400
    assert not server.cas.has(sha(b"a")) and not server.cas.has(sha(b"b"))


def test_oversized_body_is_rejected(server: RemoteCacheServer) -> None:
    big = b"x" * 2048
    assert request(server, "PUT", f"/cas/{sha(big)}", big)[0] == 413


def test_unknown_routes_404(server: RemoteCacheServer) -> None:
    assert request(server, "GET", "/")[0] == 404
    assert request(server, "GET", "/cas/../../etc/passwd")[0] == 404
    assert request(server, "GET", "/cas/" + "A" * 64)[0] == 404


def test_corrupt_blob_is_dropped_and_reported_missing(server: RemoteCacheServer) -> None:
    d = sha(b"good")
    request(server, "PUT", f"/cas/{d}", b"good")
    server.cas.path_for(d).write_bytes(b"evil")
    assert request(server, "GET", f"/cas/{d}")[0] == 404
    assert not server.cas.has(d)


def test_manifest_round_trip(server: RemoteCacheServer) -> None:
    m = manifest_for(b"one")
    for blob in (b"one", b""):
        request(server, "PUT", f"/cas/{sha(blob)}", blob)
    fp = "f" * 64
    assert request(server, "GET", f"/ac/{fp}")[0] == 404
    body = json.dumps(m.to_json()).encode()
    assert request(server, "PUT", f"/ac/{fp}", body)[0] == 201
    assert request(server, "HEAD", f"/ac/{fp}")[0] == 200
    status, got = request(server, "GET", f"/ac/{fp}")
    assert status == 200 and Manifest.from_json(json.loads(got)) == m


def test_manifest_referencing_missing_blob_conflicts(server: RemoteCacheServer) -> None:
    m = manifest_for(b"never uploaded")
    status, body = request(server, "PUT", "/ac/" + "e" * 64, json.dumps(m.to_json()).encode())
    assert status == 409 and sha(b"never uploaded").encode() in body
    assert request(server, "GET", "/ac/" + "e" * 64)[0] == 404


@pytest.mark.parametrize("body", [b"not json", b"{}", b'{"version": 1, "outputs": "x"}'])
def test_malformed_manifest_is_rejected(server: RemoteCacheServer, body: bytes) -> None:
    assert request(server, "PUT", "/ac/" + "d" * 64, body)[0] == 400


def test_token_is_required_when_configured(tmp_path: Path) -> None:
    srv = RemoteCacheServer(tmp_path / "r", token="s3cret")
    srv.start_background()
    try:
        d = sha(b"x")
        assert request(srv, "PUT", f"/cas/{d}", b"x")[0] == 401
        bad = {"Authorization": "Bearer nope"}
        assert request(srv, "PUT", f"/cas/{d}", b"x", bad)[0] == 401
        good = {"Authorization": "Bearer s3cret"}
        assert request(srv, "PUT", f"/cas/{d}", b"x", good)[0] == 201
        assert request(srv, "GET", f"/cas/{d}", headers=good) == (200, b"x")
    finally:
        srv.shutdown()
        srv.server_close()


def test_missing_content_length_is_rejected(server: RemoteCacheServer) -> None:
    u = urlsplit(server.url)
    conn = http.client.HTTPConnection(u.hostname or "", u.port, timeout=5)
    try:
        conn.putrequest("PUT", f"/cas/{sha(b'')}")
        conn.endheaders()
        assert conn.getresponse().status == 411
    finally:
        conn.close()
