"""HTTP remote cache server: a CAS and an action cache behind a tiny REST protocol.

Protocol (all paths under the server root)::

    HEAD /cas/<sha256>   200 if the blob exists, else 404
    GET  /cas/<sha256>   the blob bytes (verified on read; a corrupt blob is deleted, 404)
    PUT  /cas/<sha256>   store the body; 400 unless sha256(body) == <sha256>
    GET  /ac/<sha256>    the action manifest (JSON), or 404
    PUT  /ac/<sha256>    store a manifest; 400 if malformed, 409 if it references a
                         blob the server does not have (no dangling entries)

The server never trusts clients: blob bodies are re-hashed, manifests are parsed with the
same validator the local cache uses, and request bodies are capped. An optional shared
bearer token protects every route.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from dagcache.action_cache import ActionCache, Manifest, ManifestError
from dagcache.cas import ContentStore, CorruptBlobError, MissingBlobError

_ROUTE_RE = re.compile(r"^/(cas|ac)/([0-9a-f]{64})$")
DEFAULT_MAX_BODY = 512 << 20


class _Handler(BaseHTTPRequestHandler):
    server: RemoteCacheServer
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        if self.server.verbose:
            super().log_message(format, *args)

    # -- helpers -----------------------------------------------------------------------

    def _reply(self, status: HTTPStatus, body: bytes = b"", ctype: str = "text/plain") -> None:
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _route(self) -> tuple[str, str] | None:
        token = self.server.token
        if token is not None:
            given = self.headers.get("Authorization", "")
            if not hmac.compare_digest(given.encode(), f"Bearer {token}".encode()):
                self._reply(HTTPStatus.UNAUTHORIZED, b"missing or bad token\n")
                return None
        m = _ROUTE_RE.match(self.path)
        if m is None:
            self._reply(HTTPStatus.NOT_FOUND, b"no such route\n")
            return None
        return m.group(1), m.group(2)

    def _body(self) -> bytes | None:
        raw = self.headers.get("Content-Length")
        if raw is None or not raw.isdigit():
            self._reply(HTTPStatus.LENGTH_REQUIRED, b"Content-Length required\n")
            return None
        length = int(raw)
        if length > self.server.max_body:
            self.close_connection = True
            self._reply(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, b"body too large\n")
            return None
        return self.rfile.read(length)

    # -- verbs -------------------------------------------------------------------------

    def do_HEAD(self) -> None:  # noqa: N802
        route = self._route()
        if route is None:
            return
        kind, key = route
        exists = (
            self.server.cas.has(key) if kind == "cas" else self.server.ac.get(key) is not None
        )
        self._reply(HTTPStatus.OK if exists else HTTPStatus.NOT_FOUND)

    def do_GET(self) -> None:  # noqa: N802
        route = self._route()
        if route is None:
            return
        kind, key = route
        if kind == "ac":
            manifest = self.server.ac.get(key)
            if manifest is None:
                self._reply(HTTPStatus.NOT_FOUND, b"no such action\n")
                return
            body = json.dumps(manifest.to_json(), sort_keys=True).encode()
            self._reply(HTTPStatus.OK, body, "application/json")
            return
        try:
            data = self.server.cas.read_bytes(key)
        except MissingBlobError:
            self._reply(HTTPStatus.NOT_FOUND, b"no such blob\n")
            return
        except CorruptBlobError:
            self.server.cas.delete(key)
            self._reply(HTTPStatus.NOT_FOUND, b"no such blob\n")
            return
        self._reply(HTTPStatus.OK, data, "application/octet-stream")

    def do_PUT(self) -> None:  # noqa: N802
        route = self._route()
        if route is None:
            return
        kind, key = route
        body = self._body()
        if body is None:
            return
        if kind == "cas":
            if hashlib.sha256(body).hexdigest() != key:
                self._reply(HTTPStatus.BAD_REQUEST, b"digest mismatch\n")
                return
            existed = self.server.cas.has(key)
            self.server.cas.put_bytes(body)
            self._reply(HTTPStatus.OK if existed else HTTPStatus.CREATED)
            return
        try:
            manifest = Manifest.from_json(json.loads(body))
        except (ValueError, ManifestError) as e:
            self._reply(HTTPStatus.BAD_REQUEST, f"bad manifest: {e}\n".encode())
            return
        missing = sorted(d for d in manifest.blob_digests() if not self.server.cas.has(d))
        if missing:
            msg = "missing blobs: " + " ".join(missing) + "\n"
            self._reply(HTTPStatus.CONFLICT, msg.encode())
            return
        self.server.ac.put(key, manifest)
        self._reply(HTTPStatus.CREATED)


class RemoteCacheServer(ThreadingHTTPServer):
    """Serve the cache stored under ``root``. Port 0 picks a free port."""

    daemon_threads = True
    request_queue_size = 128
    """socketserver's default listen backlog of 5 resets connections under parallel builds."""

    def __init__(
        self,
        root: Path,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        token: str | None = None,
        max_body: int = DEFAULT_MAX_BODY,
        verbose: bool = False,
    ) -> None:
        self.cas = ContentStore(root / "cas")
        self.ac = ActionCache(root / "ac")
        self.token = token
        self.max_body = max_body
        self.verbose = verbose
        super().__init__((host, port), _Handler)

    @property
    def url(self) -> str:
        host, port = self.server_address[:2]
        return f"http://{host!s}:{port}"

    def start_background(self) -> threading.Thread:
        """Serve on a daemon thread (for tests and embedding); stop with shutdown()."""
        t = threading.Thread(target=self.serve_forever, name="dagcache-remote", daemon=True)
        t.start()
        return t
