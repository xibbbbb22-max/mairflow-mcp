from datetime import datetime, timezone

from mairflow_mcp.formatting import format_duration, parse_timestamp, summarize_task_instances

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


def ti(task_id: str, state: str | None, **extra) -> dict:
    return {"task_id": task_id, "state": state, "map_index": -1, "try_number": 1, "max_tries": 2, **extra}


def test_format_duration() -> None:
    assert format_duration(None) is None
    assert format_duration(5.7) == "5s"
    assert format_duration(125) == "2m05s"
    assert format_duration(3 * 3600 + 61) == "3h01m01s"


def test_parse_timestamp_accepts_z_suffix() -> None:
    assert parse_timestamp("2026-01-01T11:00:00.5Z") == datetime(2026, 1, 1, 11, 0, 0, 500000, timezone.utc)
    assert parse_timestamp(None) is None
    assert parse_timestamp("not a date") is None


def test_summarize_task_instances() -> None:
    tis = [
        ti("extract", "success"),
        ti("load", "running", start_date="2026-01-01T11:50:00Z", hostname="worker-1"),
        ti("transform", "running", start_date="2026-01-01T10:00:00Z", hostname="worker-2"),
        ti("check", "failed", end_date="2026-01-01T11:00:00Z", duration=42.0, try_number=3),
        ti("report", "upstream_failed", try_number=0),
        ti("wait", None, try_number=0),
        {**ti("split", "queued"), "map_index": 3},
    ]

    summary = summarize_task_instances(tis, max_listed=10, now=NOW)

    assert summary["task_instances"] == 7
    assert summary["progress"] == "3/7 finished (42%)"
    assert summary["state_counts"] == {
        "running": 2,
        "queued": 1,
        "failed": 1,
        "upstream_failed": 1,
        "success": 1,
        "no_status": 1,
    }
    assert list(summary["state_counts"]) == [
        "running",
        "queued",
        "failed",
        "upstream_failed",
        "success",
        "no_status",
    ]
    assert summary["running"] == [
        {
            "task": "transform",
            "try": "1/3",
            "started": "2026-01-01T10:00:00Z",
            "running_for": "2h00m00s",
            "hostname": "worker-2",
        },
        {
            "task": "load",
            "try": "1/3",
            "started": "2026-01-01T11:50:00Z",
            "running_for": "10m00s",
            "hostname": "worker-1",
        },
    ]
    assert summary["failed"] == [
        {"task": "check", "try": "3/3", "ended": "2026-01-01T11:00:00Z", "duration": "42s"}
    ]
    assert summary["upstream_failed"] == [{"task": "report"}]
    assert summary["queued"] == ["split[3]"]
    assert "note" not in summary


def test_summarize_truncates_long_lists() -> None:
    tis = [ti(f"t{i}", "scheduled") for i in range(5)]
    summary = summarize_task_instances(tis, max_listed=2, now=NOW)
    assert summary["scheduled"] == ["t0", "t1"]
    assert "at most 2 tasks per state" in summary["note"]
