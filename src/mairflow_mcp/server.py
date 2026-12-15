"""MCP tool definitions for Airflow."""

from datetime import datetime, timezone
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from . import __version__
from .client import AirflowClient, Page
from .config import AirflowConfig
from .formatting import (
    compact_dag,
    compact_dag_run,
    compact_task,
    compact_task_instance,
    format_duration,
    parse_timestamp,
    render_log,
    short_timestamp,
    summarize_task_instances,
)

# Upper bound of task instances read by get_dag_run_summary.
MAX_SUMMARY_TASKS = 10_000

DagRunState = Literal["queued", "running", "success", "failed"]
TaskInstanceState = Literal[
    "removed",
    "scheduled",
    "queued",
    "running",
    "success",
    "restarting",
    "failed",
    "up_for_retry",
    "up_for_reschedule",
    "upstream_failed",
    "skipped",
    "deferred",
    "awaiting_input",
]

DagId = Annotated[str, Field(description="DAG id, e.g. 'example_bash_operator'")]
DagRunId = Annotated[str, Field(description="DAG run id, e.g. 'manual__2026-01-01T00:00:00+00:00'")]

READ_ONLY = ToolAnnotations(read_only_hint=True, open_world_hint=False)
Offset = Annotated[
    int, Field(ge=0, description="Skip this many items (use next_offset from a previous call)")
]

INSTRUCTIONS = """\
Tools for an Apache Airflow 3.x deployment (REST API v2).

Typical flows:
- "How is DAG X doing / what is running now": call get_dag_run_summary(dag_id) once. It picks the
  current run itself and covers every task instance; do not page through list_task_instances for this.
- Find DAGs: list_dags (filter by dag_id_pattern, tags, paused), then get_dag for details.
- Which tasks a DAG has (as deployed, including ones that never ran) and how they depend on
  each other: list_dag_tasks.
- Debug a failure: get_dag_run_summary (or list_dag_runs(dag_id, state=["failed"])) ->
  list_task_instances(dag_id, dag_run_id, state=["failed", "upstream_failed"]) -> get_task_logs.
- Listings return next_offset when more items exist; pass it as offset to continue.
- DAG missing from the list: list_import_errors shows files that failed to parse.
- Overall status: get_health.
Write tools (trigger_dag_run, pause_dag, unpause_dag, clear_task_instances) are only present when the
server is not in read-only mode. clear_task_instances defaults to a dry run; show the user what would be
cleared and only re-run with dry_run=false once they agree.
"""


def create_server(config: AirflowConfig, client: AirflowClient | None = None) -> MCPServer:
    airflow = client or AirflowClient(config)
    mcp = MCPServer("mairflow-mcp", version=__version__, instructions=INSTRUCTIONS)

    def page_result(page: Page, key: str, items: list[dict[str, Any]], offset: int) -> dict[str, Any]:
        result: dict[str, Any] = {"total_entries": page.total_entries, key: items}
        if page.total_entries is not None and offset + len(page.items) < page.total_entries:
            result["next_offset"] = offset + len(page.items)
        return result

    # ------------------------------------------------------------ read tools

    @mcp.tool(annotations=READ_ONLY)
    async def get_health() -> dict[str, Any]:
        """Airflow version plus health of the metadatabase, scheduler, triggerer and dag processor."""
        version = await airflow.get_version()
        health = await airflow.get_health()
        return {"airflow_version": version.get("version"), "health": health}

    @mcp.tool(annotations=READ_ONLY)
    async def list_dags(
        dag_id_pattern: Annotated[
            str | None,
            Field(description="Case-insensitive substring match on dag_id ('%' and '_' are SQL wildcards)"),
        ] = None,
        tags: Annotated[list[str] | None, Field(description="Only DAGs having any of these tags")] = None,
        paused: Annotated[bool | None, Field(description="true = only paused, false = only active")] = None,
        last_run_state: Annotated[
            DagRunState | None, Field(description="Only DAGs whose latest run is in this state")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=1000)] = 50,
        offset: Offset = 0,
    ) -> dict[str, Any]:
        """List DAGs (stale DAGs whose file is gone are excluded), ordered by dag_id."""
        page = await airflow.list_dags(
            dag_id_pattern=dag_id_pattern,
            tags=tags,
            paused=paused,
            last_dag_run_state=last_run_state,
            order_by="dag_id",
            limit=limit,
            offset=offset,
        )
        return page_result(page, "dags", [compact_dag(d) for d in page.items], offset)

    @mcp.tool(annotations=READ_ONLY)
    async def get_dag(dag_id: DagId) -> dict[str, Any]:
        """Full details of one DAG: schedule, params, owners, tags, file location, doc_md, concurrency."""
        return await airflow.get_dag_details(dag_id)

    @mcp.tool(annotations=READ_ONLY)
    async def list_dag_tasks(
        dag_id: DagId,
        task_id_contains: Annotated[
            str | None, Field(description="Only tasks whose id contains this text (case-insensitive)")
        ] = None,
        with_dependencies: Annotated[
            bool, Field(description="Include each task's downstream task ids")
        ] = True,
    ) -> dict[str, Any]:
        """Tasks defined in the DAG as currently deployed (its latest parsed version): operator,
        downstream dependencies and non-default settings (retries, pool, trigger rule, timeout).

        Needs no DAG run and includes tasks that have never run, unlike list_task_instances.
        """
        details = await airflow.get_dag_details(dag_id)
        data = await airflow.list_tasks(dag_id)
        tasks = data.get("tasks") or []
        operators: dict[str, int] = {}
        for task in tasks:
            name = task.get("operator_name") or "?"
            operators[name] = operators.get(name, 0) + 1
        if task_id_contains:
            needle = task_id_contains.casefold()
            tasks = [t for t in tasks if needle in (t.get("task_id") or "").casefold()]

        version = details.get("latest_dag_version") or {}
        result: dict[str, Any] = {
            "dag_id": dag_id,
            "deployed_version": {
                k: short_timestamp(version.get(k)) if k == "created_at" else version.get(k)
                for k in ("version_number", "created_at", "bundle_version")
                if version.get(k) is not None
            },
            "last_parsed_time": short_timestamp(details.get("last_parsed_time")),
            "total_tasks": data.get("total_entries", len(data.get("tasks") or [])),
            "operator_counts": dict(sorted(operators.items(), key=lambda kv: -kv[1])),
        }
        if task_id_contains:
            result["matching_tasks"] = len(tasks)
        result["tasks"] = [compact_task(t, with_dependencies=with_dependencies) for t in tasks]
        return {k: v for k, v in result.items() if v not in (None, {})}

    @mcp.tool(annotations=READ_ONLY)
    async def list_dag_runs(
        dag_id: Annotated[str, Field(description="DAG id, or '~' for runs of all DAGs")],
        state: Annotated[list[DagRunState] | None, Field(description="Only runs in these states")] = None,
        limit: Annotated[int, Field(ge=1, le=500)] = 20,
        offset: Offset = 0,
        order_by: Annotated[
            str,
            Field(
                description="Sort field, '-' prefix for descending. "
                "One of run_after, logical_date, start_date, end_date, duration, state, id"
            ),
        ] = "-run_after",
    ) -> dict[str, Any]:
        """List DAG runs, newest first by default."""
        sort = [order_by]
        if order_by.lstrip("-") != "id":
            # Tie-breaker so pages never overlap.
            sort.append("-id" if order_by.startswith("-") else "id")
        page = await airflow.list_dag_runs(dag_id, state=state, order_by=sort, limit=limit, offset=offset)
        return page_result(page, "dag_runs", [compact_dag_run(r) for r in page.items], offset)

    @mcp.tool(annotations=READ_ONLY)
    async def get_dag_run_summary(
        dag_id: DagId,
        dag_run_id: Annotated[
            str | None,
            Field(
                description="Run to summarize. Default: the latest running run, "
                "or the latest run when none is running"
            ),
        ] = None,
        max_listed: Annotated[int, Field(ge=1, le=200, description="Max tasks listed per state")] = 30,
    ) -> dict[str, Any]:
        """One-call overview of a DAG run: progress, task counts per state, and which tasks are running
        (and for how long), failed, retrying or waiting.

        Reads every task instance of the run however many there are, so use this first for questions
        like "how is DAG X doing" or "what is running now" instead of paging list_task_instances.
        """
        selected = None
        other_running: list[str] = []
        if dag_run_id is None:
            newest_first = ["-run_after", "-id"]
            running = await airflow.list_dag_runs(dag_id, state=["running"], order_by=newest_first, limit=20)
            if running.items:
                run = running.items[0]
                other_running = [r["dag_run_id"] for r in running.items[1:]]
                selected = "latest running run"
            else:
                latest = await airflow.list_dag_runs(dag_id, order_by=newest_first, limit=1)
                if not latest.items:
                    raise ToolError(f"DAG {dag_id} has no runs yet.")
                run = latest.items[0]
                selected = "no run is running; showing the latest run"
        else:
            run = await airflow.get_dag_run(dag_id, dag_run_id)

        page = await airflow.list_task_instances(
            dag_id, run["dag_run_id"], order_by="id", limit=MAX_SUMMARY_TASKS
        )
        now = datetime.now(timezone.utc)
        summary: dict[str, Any] = {"dag_run": compact_dag_run(run)}
        started = parse_timestamp(run.get("start_date"))
        if started and run.get("state") in ("queued", "running"):
            summary["dag_run"]["elapsed"] = format_duration((now - started).total_seconds())
        if selected:
            summary["selected"] = selected
        if other_running:
            summary["other_running_runs"] = other_running
        summary.update(summarize_task_instances(page.items, max_listed=max_listed, now=now))
        if page.total_entries is not None and page.total_entries > len(page.items):
            summary["warning"] = (
                f"The run has {page.total_entries} task instances; only {len(page.items)} were summarized."
            )
        return summary

    @mcp.tool(annotations=READ_ONLY)
    async def get_dag_run(dag_id: DagId, dag_run_id: DagRunId) -> dict[str, Any]:
        """Full details of one DAG run, including conf, data interval and DAG versions."""
        return await airflow.get_dag_run(dag_id, dag_run_id)

    @mcp.tool(annotations=READ_ONLY)
    async def list_task_instances(
        dag_id: DagId,
        dag_run_id: DagRunId,
        state: Annotated[
            list[TaskInstanceState] | None, Field(description="Only task instances in these states")
        ] = None,
        task_id: Annotated[str | None, Field(description="Only this task (all map indexes)")] = None,
        limit: Annotated[int, Field(ge=1, le=1000)] = 100,
        offset: Offset = 0,
    ) -> dict[str, Any]:
        """List task instances of a DAG run with state, try number, timing and operator.

        Best with a state or task_id filter; for an overview of a whole run use get_dag_run_summary.
        """
        page = await airflow.list_task_instances(
            dag_id, dag_run_id, state=state, task_id=task_id, order_by="id", limit=limit, offset=offset
        )
        return page_result(page, "task_instances", [compact_task_instance(t) for t in page.items], offset)

    # Plain text output: Codex would otherwise hand the model a JSON-escaped {"result": "..."} string.
    @mcp.tool(annotations=READ_ONLY, structured_output=False)
    async def get_task_logs(
        dag_id: DagId,
        dag_run_id: DagRunId,
        task_id: str,
        try_number: Annotated[
            int | None, Field(ge=1, description="Attempt number; defaults to the latest attempt")
        ] = None,
        map_index: Annotated[int, Field(ge=-1, description="Map index for mapped tasks, -1 otherwise")] = -1,
        max_lines: Annotated[
            int, Field(ge=1, le=5000, description="Return only the last N lines of the log")
        ] = 200,
        contains: Annotated[
            str | None,
            Field(description="Only log entries containing this text, case-insensitive (e.g. 'error')"),
        ] = None,
    ) -> str:
        """Log of one task attempt as plain text (tail), with Python tracebacks reconstructed."""
        header_state = ""
        if try_number is None:
            ti = await airflow.get_task_instance(dag_id, dag_run_id, task_id, map_index)
            try_number = ti.get("try_number") or 0
            header_state = f", state={ti.get('state')}"
            if try_number < 1:
                return (
                    f"Task {task_id} in run {dag_run_id} has not started yet "
                    f"(state={ti.get('state')}), so there is no log."
                )

        data = await airflow.get_task_log(dag_id, dag_run_id, task_id, try_number, map_index)
        lines, entries = render_log(data.get("content") or [], contains)
        shown = lines[-max_lines:]
        target = task_id if map_index < 0 else f"{task_id}[{map_index}]"
        header = f"# Log {dag_id} / {dag_run_id} / {target}, try {try_number}{header_state}"
        if contains:
            header += f", {entries} entries containing {contains!r}"
        if len(shown) < len(lines):
            header += f" (last {len(shown)} of {len(lines)} lines)"
        elif not lines:
            header += " (empty)"
        return "\n".join([header, *shown])

    @mcp.tool(annotations=READ_ONLY)
    async def list_import_errors(
        filename_pattern: Annotated[
            str | None, Field(description="Case-insensitive substring match on the DAG file path")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> dict[str, Any]:
        """DAG files that failed to parse, with their stack traces (why a DAG is missing)."""
        data = await airflow.list_import_errors(
            filename_pattern=filename_pattern, limit=limit, order_by="-timestamp"
        )
        return {
            "total_entries": data.get("total_entries"),
            "import_errors": [
                {k: e.get(k) for k in ("filename", "bundle_name", "timestamp", "stack_trace")}
                for e in data.get("import_errors", [])
            ],
        }

    if config.read_only:
        return mcp

    # ----------------------------------------------------------- write tools

    @mcp.tool(
        annotations=ToolAnnotations(read_only_hint=False, destructive_hint=False, open_world_hint=False)
    )
    async def trigger_dag_run(
        dag_id: DagId,
        conf: Annotated[
            dict[str, Any] | None, Field(description="Run configuration, available as params/dag_run.conf")
        ] = None,
        logical_date: Annotated[
            str | None,
            Field(description="ISO 8601 logical date; omit for a manual run without a logical date"),
        ] = None,
        dag_run_id: Annotated[str | None, Field(description="Custom run id; generated if omitted")] = None,
        note: Annotated[str | None, Field(description="Note shown on the run in the UI")] = None,
    ) -> dict[str, Any]:
        """Trigger a new DAG run. A paused DAG accepts the run but will not start it until unpaused."""
        body: dict[str, Any] = {"logical_date": logical_date}
        if conf is not None:
            body["conf"] = conf
        if dag_run_id:
            body["dag_run_id"] = dag_run_id
        if note:
            body["note"] = note
        return compact_dag_run(await airflow.trigger_dag_run(dag_id, body))

    pause_annotations = ToolAnnotations(
        read_only_hint=False, destructive_hint=False, idempotent_hint=True, open_world_hint=False
    )

    @mcp.tool(annotations=pause_annotations)
    async def pause_dag(dag_id: DagId) -> dict[str, Any]:
        """Pause a DAG so the scheduler stops creating and starting its runs."""
        return compact_dag(await airflow.set_dag_paused(dag_id, True))

    @mcp.tool(annotations=pause_annotations)
    async def unpause_dag(dag_id: DagId) -> dict[str, Any]:
        """Unpause a DAG so the scheduler resumes it."""
        return compact_dag(await airflow.set_dag_paused(dag_id, False))

    @mcp.tool(annotations=ToolAnnotations(read_only_hint=False, destructive_hint=True, open_world_hint=False))
    async def clear_task_instances(
        dag_id: DagId,
        dag_run_id: DagRunId,
        task_ids: Annotated[
            list[str] | None, Field(description="Tasks to clear; all tasks of the run if omitted")
        ] = None,
        only_failed: Annotated[
            bool, Field(description="Only clear failed / upstream_failed task instances")
        ] = True,
        include_downstream: bool = False,
        include_upstream: bool = False,
        dry_run: Annotated[
            bool, Field(description="Only report what would be cleared. Set false to actually clear")
        ] = True,
    ) -> dict[str, Any]:
        """Clear task instances so the scheduler re-runs them (Airflow's "Clear" / retry).

        Defaults to a dry run. The DAG run goes back to queued when tasks are cleared.
        """
        body: dict[str, Any] = {
            "dag_run_id": dag_run_id,
            "dry_run": dry_run,
            "only_failed": only_failed,
            "include_downstream": include_downstream,
            "include_upstream": include_upstream,
            "reset_dag_runs": True,
        }
        if task_ids:
            body["task_ids"] = task_ids
        data = await airflow.clear_task_instances(dag_id, body)
        task_instances = [compact_task_instance(t) for t in data.get("task_instances", [])]
        if dry_run:
            message = (
                f"Dry run: {len(task_instances)} task instance(s) would be cleared. "
                "Call again with dry_run=false to clear them."
            )
        else:
            message = f"Cleared {len(task_instances)} task instance(s); the scheduler will re-run them."
        return {"dry_run": dry_run, "message": message, "task_instances": task_instances}

    return mcp
