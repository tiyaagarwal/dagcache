import os
import subprocess
from pathlib import Path

import pytest

from dagcache.sandbox import Audit, audit, create_sandbox, output_dirs


def write(root: Path, rel: str, data: str, *, executable: bool = False) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(data)
    if executable:
        p.chmod(0o755)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    r = tmp_path / "proj"
    write(r, "src/a.txt", "A")
    write(r, "src/deep/b.txt", "B")
    write(r, "tool.sh", "#!/bin/sh\necho tool\n", executable=True)
    write(r, "secret.txt", "not declared")
    return r


def sh(cmd: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["/bin/sh", "-c", cmd], cwd=cwd, capture_output=True, text=True)


def test_stages_only_the_listed_files(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt", "src/deep/b.txt"], tmp_path / "sbx")
    assert (sbx.path / "src/deep/b.txt").read_text() == "B"
    assert not (sbx.path / "secret.txt").exists()
    assert sh("cat secret.txt", sbx.path).returncode != 0
    assert set(sbx.staged) == {"src/a.txt", "src/deep/b.txt"}


def test_staged_files_are_read_only_but_keep_exec_bit(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt", "tool.sh"], tmp_path / "sbx")
    assert not os.access(sbx.path / "src/a.txt", os.W_OK)
    assert sh("./tool.sh", sbx.path).stdout == "tool\n"
    assert sh("echo x > src/a.txt", sbx.path).returncode != 0


def test_each_sandbox_is_fresh(root: Path, tmp_path: Path) -> None:
    a = create_sandbox(root, ["src/a.txt"], tmp_path / "sbx")
    b = create_sandbox(root, ["src/a.txt"], tmp_path / "sbx")
    assert a.path != b.path


def test_remove_deletes_read_only_tree(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt", "src/deep/b.txt"], tmp_path / "sbx")
    sbx.remove()
    assert not sbx.path.exists()


def test_failed_staging_leaves_nothing_behind(root: Path, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        create_sandbox(root, ["src/a.txt", "missing.txt"], tmp_path / "sbx")
    assert list((tmp_path / "sbx").iterdir()) == []


def test_clean_run_has_no_violations(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt"], tmp_path / "sbx")
    sh("mkdir out && cat src/a.txt > out/a.txt", sbx.path)
    result = audit(sbx, ["out/*"])
    assert result == Audit()
    assert result.clean and result.messages() == []


def test_undeclared_outputs_reported(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt"], tmp_path / "sbx")
    sh("mkdir out && echo 1 > out/a.txt && echo 2 > stray.log && echo 3 > src/new", sbx.path)
    result = audit(sbx, ["out/*"])
    assert result.undeclared_outputs == ("src/new", "stray.log")
    assert not result.clean
    assert "undeclared output 'stray.log'" in result.messages()


def test_replaced_or_deleted_inputs_reported(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt", "src/deep/b.txt", "tool.sh"], tmp_path / "sbx")
    # The directory is writable, so a task can unlink and recreate a read-only input.
    sh("rm src/a.txt && echo changed > src/a.txt && rm src/deep/b.txt && chmod -x tool.sh",
       sbx.path)
    result = audit(sbx, [])
    assert result.modified_inputs == ("src/a.txt", "src/deep/b.txt", "tool.sh")
    assert "modified input 'tool.sh'" in result.messages()


def test_input_that_is_also_a_declared_output_may_change(root: Path, tmp_path: Path) -> None:
    sbx = create_sandbox(root, ["src/a.txt"], tmp_path / "sbx")
    sh("rm src/a.txt && echo regenerated > src/a.txt", sbx.path)
    assert audit(sbx, ["src/a.txt"]).clean


def test_output_dirs_are_literal_prefixes() -> None:
    assert output_dirs(["build/gen/*.o", "out/**/x.txt", "top.txt", "a/b/c", "*/x"]) == [
        "a/b", "build/gen", "out",
    ]


def test_sandbox_precreates_output_directories(tmp_path: Path) -> None:
    sbx = create_sandbox(tmp_path, [], tmp_path / "sbx", ["build/out.txt", "gen/*.c"])
    try:
        assert (sbx.path / "build").is_dir() and (sbx.path / "gen").is_dir()
        assert not (sbx.path / "build/out.txt").exists()
    finally:
        sbx.remove()
