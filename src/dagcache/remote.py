"""HTTP client for the remote cache protocol served by :mod:`dagcache.remote_server`.

Downloads are verified: a blob whose bytes do not hash to the requested digest raises
:class:`RemoteError`, exactly like a transport failure, so a misbehaving server can
never inject content. A 404 is a plain miss (``None``/``False``); every other failure
raises :class:`RemoteError` and it is the caller's job to degrade to local-only.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import threading
from urllib.parse import urlsplit

from dagcache.action_cache import Manifest, ManifestError
from dagcache.cas import check_digest

DEFAULT_TIMEOUT = 10.0


class RemoteError(Exception):
    """The remote cache could not be reached or answered with something unusable."""


class RemoteCache:
    """Thread-safe client; each thread keeps its own keep-alive connection."""

    def __init__(
        self, url: str, *, token: str | None = None, timeout: float = DEFAULT_TIMEOUT
    ) -> None:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError(f"remote cache URL must be http(s)://host[:port]: {url!r}")
        self.url = url.rstrip("/")
        self._scheme = parts.scheme
        self._host = parts.hostname
        self._port = parts.port
        self._prefix = parts.path.rstrip("/")
        self._token = token
        self.timeout = timeout
        self._local = threading.local()

    def _conn(self) -> http.client.HTTPConnection:
        conn: http.client.HTTPConnection | None = getattr(self._local, "conn", None)
        if conn is None:
            cls = (
                http.client.HTTPSConnection if self._scheme == "https"
                else http.client.HTTPConnection
            )
            conn = cls(self._host, self._port, timeout=self.timeout)
            self._local.conn = conn
        return conn

    def _drop_conn(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    def _request(self, method: str, path: str, body: bytes | None = None) -> tuple[int, bytes]:
        headers = {"Content-Length": str(len(body or b""))}
        if self._token is not None:
            headers["Authorization"] = f"Bearer {self._token}"
        # One retry on a fresh connection covers a keep-alive socket the server closed.
        for attempt in (0, 1):
            try:
                conn = self._conn()
                conn.request(method, self._prefix + path, body=body, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                if resp.will_close:
                    self._drop_conn()
                return resp.status, data
            except (OSError, http.client.HTTPException) as e:
                self._drop_conn()
                if attempt == 1:
                    raise RemoteError(f"{method} {path}: {e}") from e
        raise AssertionError("unreachable")  # pragma: no cover

    @staticmethod
    def _unexpected(method: str, path: str, status: int, body: bytes) -> RemoteError:
        detail = body[:200].decode("utf-8", errors="replace").strip()
        return RemoteError(f"{method} {path}: HTTP {status} {detail}".rstrip())

    # -- blobs -------------------------------------------------------------------------

    def has_blob(self, digest: str) -> bool:
        check_digest(digest)
        status, body = self._request("HEAD", f"/cas/{digest}")
        if status in (200, 404):
            return status == 200
        raise self._unexpected("HEAD", f"/cas/{digest}", status, body)

    def get_blob(self, digest: str) -> bytes | None:
        check_digest(digest)
        status, body = self._request("GET", f"/cas/{digest}")
        if status == 404:
            return None
        if status != 200:
            raise self._unexpected("GET", f"/cas/{digest}", status, body)
        if hashlib.sha256(body).hexdigest() != digest:
            raise RemoteError(f"GET /cas/{digest}: content does not match digest")
        return body

    def put_blob(self, data: bytes) -> str:
        digest = hashlib.sha256(data).hexdigest()
        status, body = self._request("PUT", f"/cas/{digest}", data)
        if status not in (200, 201):
            raise self._unexpected("PUT", f"/cas/{digest}", status, body)
        return digest

    # -- action cache ------------------------------------------------------------------

    def get_manifest(self, fingerprint: str) -> Manifest | None:
        check_digest(fingerprint)
        status, body = self._request("GET", f"/ac/{fingerprint}")
        if status == 404:
            return None
        if status != 200:
            raise self._unexpected("GET", f"/ac/{fingerprint}", status, body)
        try:
            return Manifest.from_json(json.loads(body))
        except (ValueError, ManifestError) as e:
            raise RemoteError(f"GET /ac/{fingerprint}: bad manifest: {e}") from e

    def put_manifest(self, fingerprint: str, manifest: Manifest) -> None:
        check_digest(fingerprint)
        data = json.dumps(manifest.to_json(), sort_keys=True).encode()
        status, body = self._request("PUT", f"/ac/{fingerprint}", data)
        if status != 201:
            raise self._unexpected("PUT", f"/ac/{fingerprint}", status, body)

    def close(self) -> None:
        self._drop_conn()
