import io
import json

from dagcache.cache import CacheStats
from dagcache.report import EventLog, format_summary, summary_event, task_event
from dagcache.scheduler import BuildReport, Status, TaskReport


def sample() -> BuildReport:
    rep = BuildReport(wall_s=1.5)
    rep.tasks = {
        "fast": TaskReport("fast", Status.CACHED, "a" * 64, duration_s=0.01, exit_code=0),
        "slow": TaskReport("slow", Status.BUILT, "b" * 64, duration_s=1.2, exit_code=0),
        "bad": TaskReport("bad", Status.FAILED, "c" * 64, duration_s=0.3, exit_code=2,
                          stderr=b"boom\n", reason="exit code 2"),
        "after": TaskReport("after", Status.SKIPPED, reason="dependency 'bad' failed"),
    }
    return rep


def test_task_event_fields() -> None:
    ok = task_event(sample().tasks["slow"])
    assert ok == {"event": "task", "task": "slow", "status": "built", "duration_s": 1.2,
                  "fingerprint": "b" * 64, "exit_code": 0}
    bad = task_event(sample().tasks["bad"])
    assert bad["reason"] == "exit code 2" and bad["stderr"] == "boom\n"
    skipped = task_event(sample().tasks["after"])
    assert "fingerprint" not in skipped and "exit_code" not in skipped


def test_failed_output_is_truncated_to_tail() -> None:
    r = TaskReport("t", Status.FAILED, stdout=b"x" * 5000 + b"END")
    out = task_event(r)["stdout"]
    assert out.startswith("...") and out.endswith("END") and len(out) == 2003


def test_violations_are_listed() -> None:
    r = TaskReport("t", Status.BUILT, violations=("read undeclared file a",))
    assert task_event(r)["violations"] == ["read undeclared file a"]


def test_event_log_writes_json_lines() -> None:
    buf = io.StringIO()
    log = EventLog(buf)
    for r in sample().tasks.values():
        log.task(r)
    stats = CacheStats(hits=1, misses=3, stores=1)
    log.write(summary_event(sample(), stats))
    events = [json.loads(line) for line in buf.getvalue().splitlines()]
    assert [e["event"] for e in events] == ["task"] * 4 + ["summary"]
    assert all("ts" in e for e in events)
    assert events[-1]["counts"] == {"built": 1, "cached": 1, "failed": 1, "skipped": 1}
    assert events[-1]["ok"] is False and events[-1]["cache"]["hits"] == 1


def test_summary_table_sorted_slowest_first() -> None:
    text = format_summary(sample(), CacheStats(hits=1, misses=3))
    lines = text.splitlines()
    assert lines[0].split() == ["TASK", "STATUS", "TIME", "NOTE"]
    assert [ln.split()[0] for ln in lines[1:5]] == ["slow", "bad", "fast", "after"]
    assert "exit code 2" in lines[2]
    assert lines[-1] == ("FAILED: 1 built, 1 cached, 1 failed, 1 skipped in 1.50s, "
                         "cache hit rate 25%")


def test_summary_of_empty_build() -> None:
    assert format_summary(BuildReport(), CacheStats()).splitlines()[-1] == (
        "OK: nothing to do in 0.00s"
    )
