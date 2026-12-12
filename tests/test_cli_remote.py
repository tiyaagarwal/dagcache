"""CLI remote cache: flags, env vars, degradation, and the ``serve`` subprocess."""

import json
import os
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from dagcache.cli import main
from dagcache.remote import RemoteCache
from dagcache.remote_server import RemoteCacheServer

CONFIG = """
[task.gen]
cmd = "tr a-z A-Z < a.txt > b.txt"
inputs = ["a.txt"]
outputs = ["b.txt"]
"""

Cap = pytest.CaptureFixture[str]


@pytest.fixture
def server(tmp_path: Path) -> Iterator[RemoteCacheServer]:
    srv = RemoteCacheServer(tmp_path / "remote")
    srv.start_background()
    yield srv
    srv.shutdown()
    srv.server_close()


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "proj"
    root.mkdir()
    (root / "a.txt").write_text("abc\n")
    (root / "dagcache.toml").write_text(CONFIG)
    monkeypatch.chdir(root)
    monkeypatch.delenv("DAGCACHE_REMOTE", raising=False)
    monkeypatch.delenv("DAGCACHE_REMOTE_TOKEN", raising=False)
    return root


def test_clean_checkout_restores_from_remote(
    project: Path, server: RemoteCacheServer, capsys: Cap
) -> None:
    assert main(["run", "-q", "--remote-cache", server.url]) == 0
    assert "1 uploaded" in capsys.readouterr().out
    assert main(["clean", "--outputs"]) == 0
    capsys.readouterr()
    assert main(["run", "-q", "--remote-cache", server.url]) == 0
    assert "1 cached" in capsys.readouterr().out
    assert (project / "b.txt").read_text() == "ABC\n"


def test_remote_from_environment(
    project: Path, server: RemoteCacheServer, monkeypatch: pytest.MonkeyPatch, capsys: Cap
) -> None:
    monkeypatch.setenv("DAGCACHE_REMOTE", server.url)
    assert main(["run", "-q", "--events", "-"]) == 0
    summary = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert summary["cache"]["remote_uploads"] == 1


def test_read_only_flag(project: Path, server: RemoteCacheServer) -> None:
    assert main(["run", "-q", "--remote-cache", server.url, "--remote-read-only"]) == 0
    assert list(server.ac.root.glob("*/*.json")) == []


def test_token_from_environment(
    project: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Cap
) -> None:
    srv = RemoteCacheServer(tmp_path / "locked", token="tok")
    srv.start_background()
    try:
        assert main(["run", "-q", "--remote-cache", srv.url]) == 0
        assert "401" in capsys.readouterr().err
        monkeypatch.setenv("DAGCACHE_REMOTE_TOKEN", "tok")
        main(["clean"])
        assert main(["run", "-q", "--remote-cache", srv.url]) == 0
        assert "1 uploaded" in capsys.readouterr().out
    finally:
        srv.shutdown()
        srv.server_close()


def test_unreachable_remote_warns_but_builds(project: Path, capsys: Cap) -> None:
    code = main(["run", "-q", "--remote-cache", "http://127.0.0.1:9", "--remote-timeout",
                 "0.5"])
    out = capsys.readouterr()
    assert code == 0 and "OK: 1 built" in out.out
    assert "remote cache had 2 error(s)" in out.err


def test_bad_remote_url_is_usage_error(project: Path, capsys: Cap) -> None:
    assert main(["run", "--remote-cache", "ftp://nope"]) == 2
    assert "http(s)" in capsys.readouterr().err


def test_serve_refuses_public_bind_without_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Cap
) -> None:
    monkeypatch.delenv("DAGCACHE_REMOTE_TOKEN", raising=False)
    assert main(["serve", str(tmp_path / "r"), "--host", "0.0.0.0"]) == 2
    assert "DAGCACHE_REMOTE_TOKEN" in capsys.readouterr().err


def test_serve_subprocess(tmp_path: Path) -> None:
    env = {**os.environ, "DAGCACHE_REMOTE_TOKEN": "sub"}
    proc = subprocess.Popen(
        [sys.executable, "-m", "dagcache", "serve", str(tmp_path / "r"), "--port", "0"],
        stderr=subprocess.PIPE, text=True, env=env,
    )
    try:
        assert proc.stderr is not None
        line = proc.stderr.readline()
        m = re.search(r"at (http://\S+)", line)
        assert m, line
        client = RemoteCache(m.group(1), token="sub")
        digest = client.put_blob(b"over the wire")
        assert client.get_blob(digest) == b"over the wire"
        client.close()
    finally:
        proc.terminate()
        proc.wait(timeout=10)
