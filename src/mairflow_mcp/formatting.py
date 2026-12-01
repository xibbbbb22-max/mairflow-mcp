"""Turn Airflow API payloads into compact, model-friendly output."""

from __future__ import annotations

import json
from collections.abc import Iterable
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
    "try_number",
    "max_tries",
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


def pick(data: dict[str, Any], fields: Iterable[str]) -> dict[str, Any]:
    """Keep the listed fields, dropping ones that are missing or null."""
    return {f: data[f] for f in fields if data.get(f) is not None}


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


def compact_task_instance(ti: dict[str, Any]) -> dict[str, Any]:
    out = pick(ti, TASK_INSTANCE_FIELDS)
    if out.get("map_index") == -1:
        out.pop("map_index")
    if "state" not in out:
        out["state"] = None  # "no status" is meaningful, keep it explicit
    return out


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


def render_log(content: Iterable[Any]) -> list[str]:
    """Render log content into physical lines."""
    lines: list[str] = []
    for message in content:
        lines.extend(render_log_message(message).splitlines() or [""])
    return lines
