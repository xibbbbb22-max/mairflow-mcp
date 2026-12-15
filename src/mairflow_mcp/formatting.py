"""Turn Airflow API payloads into compact, model-friendly output."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

DAG_FIELDS = (
    "dag_id",
    "dag_display_name",
    "description",
    "is_paused",
    "is_stale",
    "has_import_errors",
    "timetable_summary",
    "next_dagrun_run_after",
    "owners",
)

DAG_RUN_FIELDS = (
    "dag_run_id",
    "dag_id",
    "state",
    "run_type",
    "logical_date",
    "run_after",
    "queued_at",
    "start_date",
    "end_date",
    "duration",
    "triggered_by",
    "triggering_user_name",
    "conf",
    "note",
)

TASK_INSTANCE_FIELDS = (
    "task_id",
    "map_index",
    "rendered_map_index",
    "state",
    "operator_name",
    "start_date",
    "end_date",
    "duration",
    "hostname",
    "note",
)

# Keys that repeat the request on every log line (the Airflow UI hides these too), plus the
# task-instance UUID, which only costs tokens.
_LOG_CONTEXT_KEYS = {"dag_id", "task_id", "run_id", "try_number", "map_index", "ti_id"}


TIMESTAMP_FIELDS = {
    "start_date",
    "end_date",
    "queued_at",
    "run_after",
    "logical_date",
    "next_dagrun_run_after",
}
_FRACTIONAL_SECONDS = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\.\d+(Z|[+-]\d\d:\d\d)?$")


def short_timestamp(value: Any) -> Any:
    """Drop fractional seconds: '2026-01-01T03:11:25.428748Z' -> '2026-01-01T03:11:25Z'."""
    if isinstance(value, str):
        match = _FRACTIONAL_SECONDS.match(value)
        if match:
            return match.group(1) + (match.group(2) or "")
    return value


def pick(data: dict[str, Any], fields: Iterable[str]) -> dict[str, Any]:
    """Keep the listed fields, dropping ones that are missing or null; shorten timestamps."""
    return {
        f: short_timestamp(data[f]) if f in TIMESTAMP_FIELDS else data[f]
        for f in fields
        if data.get(f) is not None
    }


def attempt(ti: dict[str, Any]) -> str | None:
    """'2/3' = second attempt out of three allowed; None before the first attempt."""
    try_number = ti.get("try_number")
    if not try_number:
        return None
    max_tries = ti.get("max_tries")
    return f"{try_number}/{max_tries + 1}" if max_tries is not None else str(try_number)


def compact_dag(dag: dict[str, Any]) -> dict[str, Any]:
    out = pick(dag, DAG_FIELDS)
    if out.get("dag_display_name") == out.get("dag_id"):
        out.pop("dag_display_name", None)
    out["tags"] = [t["name"] if isinstance(t, dict) else t for t in dag.get("tags") or []]
    return out


def compact_dag_run(run: dict[str, Any]) -> dict[str, Any]:
    out = pick(run, DAG_RUN_FIELDS)
    if not out.get("conf"):
        out.pop("conf", None)
    return out


def _timedelta_seconds(value: Any) -> float | None:
    if isinstance(value, dict) and "seconds" in value:
        return value.get("days", 0) * 86400 + value["seconds"] + value.get("microseconds", 0) / 1e6
    return None


def compact_task(task: dict[str, Any], *, with_dependencies: bool = True) -> dict[str, Any]:
    """A task definition, keeping only settings that differ from Airflow's defaults."""
    out: dict[str, Any] = {"task_id": task.get("task_id"), "operator": task.get("operator_name")}
    if task.get("task_display_name") not in (None, task.get("task_id")):
        out["display_name"] = task["task_display_name"]
    if task.get("is_mapped"):
        out["mapped"] = True
    if with_dependencies and task.get("downstream_task_ids"):
        out["downstream"] = sorted(task["downstream_task_ids"])
    if task.get("trigger_rule") not in (None, "all_success"):
        out["trigger_rule"] = task["trigger_rule"]
    if task.get("retries"):
        out["retries"] = int(task["retries"])
    if task.get("pool") not in (None, "default_pool"):
        out["pool"] = task["pool"]
    if task.get("depends_on_past"):
        out["depends_on_past"] = True
    timeout = _timedelta_seconds(task.get("execution_timeout"))
    if timeout:
        out["execution_timeout"] = format_duration(timeout)
    return out


def compact_task_instance(ti: dict[str, Any]) -> dict[str, Any]:
    out = pick(ti, TASK_INSTANCE_FIELDS)
    if out.get("map_index") == -1:
        out.pop("map_index")
    if "state" not in out:
        out["state"] = None  # "no status" is meaningful, keep it explicit
    try_label = attempt(ti)
    if try_label:
        out["try"] = try_label
    return out


# Display order for task-instance states; None ("no status") means not scheduled yet.
STATE_ORDER = (
    "running",
    "queued",
    "scheduled",
    "deferred",
    "up_for_retry",
    "up_for_reschedule",
    "restarting",
    "awaiting_input",
    "failed",
    "upstream_failed",
    "success",
    "skipped",
    "removed",
    "no_status",
)
FINISHED_STATES = {"success", "failed", "upstream_failed", "skipped", "removed"}
# States listed task by task in a run summary, in this order.
DETAILED_STATES = ("running", "failed", "up_for_retry", "upstream_failed", "deferred", "awaiting_input")
# States listed by name only.
NAMED_STATES = ("queued", "scheduled", "up_for_reschedule", "restarting")


def parse_timestamp(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        # Python 3.10 does not accept a trailing "Z".
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def format_duration(seconds: float | None) -> str | None:
    if seconds is None:
        return None
    seconds = int(max(seconds, 0))
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h{minutes:02d}m{secs:02d}s"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


def task_label(ti: dict[str, Any]) -> str:
    map_index = ti.get("map_index", -1)
    if map_index is None or map_index < 0:
        return ti.get("task_id", "?")
    return f"{ti.get('task_id')}[{map_index}]"


def _since(start: str | None, now: datetime) -> str | None:
    started = parse_timestamp(start)
    return format_duration((now - started).total_seconds()) if started else None


def _detail(ti: dict[str, Any], state: str, now: datetime) -> dict[str, Any]:
    entry: dict[str, Any] = {"task": task_label(ti), "try": attempt(ti)}
    if state in ("running", "deferred", "awaiting_input"):
        entry["started"] = short_timestamp(ti.get("start_date"))
        entry["running_for"] = _since(ti.get("start_date"), now)
    elif state in ("failed", "up_for_retry"):
        entry["ended"] = short_timestamp(ti.get("end_date"))
        entry["duration"] = format_duration(ti.get("duration"))
    if state == "running" and ti.get("hostname"):
        entry["hostname"] = ti["hostname"]
    return {k: v for k, v in entry.items() if v is not None}


def summarize_task_instances(
    tis: list[dict[str, Any]], *, max_listed: int, now: datetime | None = None
) -> dict[str, Any]:
    """Counts per state plus the tasks worth looking at, for one DAG run."""
    now = now or datetime.now(timezone.utc)
    by_state: dict[str, list[dict[str, Any]]] = {}
    for ti in tis:
        by_state.setdefault(ti.get("state") or "no_status", []).append(ti)

    counts = Counter({state: len(items) for state, items in by_state.items()})
    ordered = [s for s in STATE_ORDER if s in counts] + sorted(s for s in counts if s not in STATE_ORDER)
    finished = sum(counts[s] for s in FINISHED_STATES)
    total = len(tis)

    summary: dict[str, Any] = {
        "task_instances": total,
        "progress": f"{finished}/{total} finished ({finished * 100 // total if total else 0}%)",
        "state_counts": {s: counts[s] for s in ordered},
    }
    truncated = False
    for state in DETAILED_STATES:
        items = by_state.get(state)
        if not items:
            continue
        if state in ("running", "deferred", "awaiting_input"):
            # Longest-running first.
            items = sorted(items, key=lambda t: t.get("start_date") or "")
        summary[state] = [_detail(t, state, now) for t in items[:max_listed]]
        truncated |= len(items) > max_listed
    for state in NAMED_STATES:
        items = by_state.get(state)
        if not items:
            continue
        summary[state] = [task_label(t) for t in items[:max_listed]]
        truncated |= len(items) > max_listed
    if truncated:
        summary["note"] = (
            f"Lists show at most {max_listed} tasks per state; "
            "use list_task_instances with a state filter for the rest."
        )
    return summary


def _render_error_detail(errors: Any) -> str:
    if not isinstance(errors, list):
        return json.dumps(errors, ensure_ascii=False, default=str)
    blocks = []
    for exc in errors:
        if not isinstance(exc, dict):
            blocks.append(str(exc))
            continue
        lines = ["Traceback (most recent call last):"]
        for frame in exc.get("frames") or []:
            lines.append(
                f'  File "{frame.get("filename")}", line {frame.get("lineno")}, in {frame.get("name")}'
            )
        lines.append(f"{exc.get('exc_type', 'Exception')}: {exc.get('exc_value', '')}")
        blocks.append("\n".join(lines))
    return "\n".join(blocks)


def render_log_message(message: Any) -> str:
    """Render one entry of ``TaskInstancesLogResponse.content`` the way the Airflow UI does in text mode."""
    if isinstance(message, str):
        return message
    if not isinstance(message, dict):
        return json.dumps(message, ensure_ascii=False, default=str)

    fields = dict(message)
    event = fields.pop("event", "")
    level = fields.pop("level", None)
    timestamp = fields.pop("timestamp", None)
    errors = fields.pop("error_detail", None)
    if "filename" in fields and "lineno" in fields:
        fields["loc"] = f"{fields.pop('filename')}:{fields.pop('lineno')}"

    parts = []
    if timestamp:
        parts.append(f"[{timestamp}]")
    if level:
        parts.append(f"{str(level).upper()} -")
    parts.append(str(event))
    for key, value in fields.items():
        if key in _LOG_CONTEXT_KEYS:
            continue
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False, default=str)
        parts.append(f"{'source' if key == 'logger' else key}={value}")

    line = " ".join(parts)
    if errors:
        line += "\n" + _render_error_detail(errors)
    return line


def render_log(content: Iterable[Any], contains: str | None = None) -> tuple[list[str], int]:
    """Render log content into physical lines.

    With ``contains``, keep only entries whose rendered text contains it (case-insensitive); an
    entry with a traceback is kept or dropped as a whole. Returns the lines and the entry count.
    """
    entries = [render_log_message(message) for message in content]
    if contains:
        needle = contains.casefold()
        entries = [e for e in entries if needle in e.casefold()]
    lines: list[str] = []
    for entry in entries:
        lines.extend(entry.splitlines() or [""])
    return lines, len(entries)
