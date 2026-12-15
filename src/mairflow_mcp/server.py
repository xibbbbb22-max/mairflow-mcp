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
    build_failure_report,
    compact_dag,
    compact_dag_run,
    compact_pool,
    compact_task,
    compact_task_instance,
    format_duration,
    parse_timestamp,
    render_log,
    render_source,
    render_task_instance,
    retry_hint,
    set_display_timezone,
    short_timestamp,
    summarize_task_instances,
)
from .times import TIME_HELP, resolve_window, to_api

# Upper bound of task instances read by get_dag_run_summary.
MAX_SUMMARY_TASKS = 10_000
# Upper bounds for get_failure_report.
MAX_REPORT_RUNS = 1_000
MAX_REPORT_TASKS = 5_000
# Task instance states in which Airflow's dependency check explains what the task waits for.
WAITING_STATES = {
    None,
    "scheduled",
    "queued",
    "up_for_retry",
    "up_for_reschedule",
    "upstream_failed",
    "deferred",
}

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
Since = Annotated[str | None, Field(description=f"Start of the time window (inclusive): {TIME_HELP}")]
Until = Annotated[str | None, Field(description=f"End of the time window (exclusive): {TIME_HELP}")]

INSTRUCTIONS = """\
Tools for an Apache Airflow 3.x deployment (REST API v2).

Times: dates and words like "today" in arguments mean the server's time zone (shown as
`timezone` in tool output); returned timestamps are in that zone with their UTC offset.

Typical flows:
- Morning check, "what failed today / since last night": get_failure_report(since="today") once,
  for all DAGs; then get_task_logs / get_task_instance for the tasks it lists.
- "How is DAG X doing / what is running now": call get_dag_run_summary(dag_id) once. It picks the
  current run itself and covers every task instance; do not page through list_task_instances for this.
- Find DAGs: list_dags (filter by dag_id_pattern, tags, paused), then get_dag for details.
- Which tasks a DAG has (as deployed, including ones that never ran) and how they depend on
  each other: list_dag_tasks.
- Debug a failure: get_dag_run_summary (or list_dag_runs(dag_id, state=["failed"])) ->
  list_task_instances(dag_id, dag_run_id, state=["failed", "upstream_failed"]) -> get_task_logs.
  get_task_instance shows the rendered SQL / command the task actually ran; get_dag_source shows
  the DAG code (with line numbers matching tracebacks).
- A task stuck in scheduled / queued / no status: get_task_instance explains what it waits for;
  list_pools shows pools without free slots.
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
    tz = config.tzinfo
    set_display_timezone(tz)

    def window_params(
        since: str | None, until: str | None, field: str
    ) -> tuple[dict[str, str], dict[str, str]]:
        """Airflow query parameters for a [since, until) window on ``field``, and how it was read."""
        start, end, described = resolve_window(since, until, tz)
        described["field"] = field
        params = {}
        if start:
            params[f"{field}_gte"] = to_api(start)
        if end:
            params[f"{field}_lt"] = to_api(end)
        return params, described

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
        since: Since = None,
        until: Until = None,
    ) -> dict[str, Any]:
        """List DAG runs, newest first by default. since/until filter on run_after: when the run
        became due (scheduled) or was triggered (manual)."""
        sort = [order_by]
        if order_by.lstrip("-") != "id":
            # Tie-breaker so pages never overlap.
            sort.append("-id" if order_by.startswith("-") else "id")
        window, described = window_params(since, until, "run_after")
        page = await airflow.list_dag_runs(
            dag_id, state=state, order_by=sort, limit=limit, offset=offset, **window
        )
        result = page_result(page, "dag_runs", [compact_dag_run(r) for r in page.items], offset)
        if window:
            result["window"] = described
        return result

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
        dag_id: Annotated[str, Field(description="DAG id, or '~' for all DAGs")],
        dag_run_id: Annotated[
            str, Field(description="DAG run id, or '~' (default) for all runs of the DAG")
        ] = "~",
        state: Annotated[
            list[TaskInstanceState] | None, Field(description="Only task instances in these states")
        ] = None,
        task_id: Annotated[str | None, Field(description="Only this task (all map indexes)")] = None,
        limit: Annotated[int, Field(ge=1, le=1000)] = 100,
        offset: Offset = 0,
        since: Since = None,
        until: Until = None,
    ) -> dict[str, Any]:
        """List task instances with state, try, timing and operator: of one run, of every run of a DAG
        (dag_run_id='~', newest first), or of all DAGs (dag_id='~'). since/until filter on the run's
        run_after (when it became due or was triggered).

        Best with a state, task_id or time filter; for a whole run use get_dag_run_summary, and for
        "what failed today" use get_failure_report.
        """
        across_runs = "~" in (dag_id, dag_run_id)
        window, described = window_params(since, until, "run_after")
        page = await airflow.list_task_instances(
            dag_id,
            dag_run_id,
            state=state,
            task_id=task_id,
            # One run: stable creation order. Across runs: most recent first.
            order_by=["-start_date", "id"] if across_runs else "id",
            limit=limit,
            offset=offset,
            **window,
        )
        items = [compact_task_instance(t, with_context=across_runs) for t in page.items]
        result = page_result(page, "task_instances", items, offset)
        if window:
            result["window"] = described
        return result

    @mcp.tool(annotations=READ_ONLY)
    async def get_failure_report(
        since: Annotated[
            str, Field(description=f"Start of the window (inclusive), default 'today': {TIME_HELP}")
        ] = "today",
        until: Until = None,
        dag_id: Annotated[str, Field(description="Limit to one DAG; '~' (default) for all DAGs")] = "~",
        max_listed: Annotated[
            int, Field(ge=1, le=200, description="Max entries listed per DAG and list")
        ] = 20,
    ) -> dict[str, Any]:
        """Morning check in one call: DAG runs and task instances that are failed, up_for_retry or
        upstream_failed right now and ended within the window, grouped by DAG with the worst first.

        Failures that have since been re-run successfully are not included. Follow up with
        get_task_logs or get_task_instance for the listed tasks.
        """
        window, described = window_params(since, until, "end_date")
        runs = await airflow.list_dag_runs(
            dag_id, state=["failed"], order_by=["-end_date", "-id"], limit=MAX_REPORT_RUNS, **window
        )
        tis = await airflow.list_task_instances(
            dag_id,
            "~",
            state=["failed", "up_for_retry", "upstream_failed"],
            order_by=["-end_date", "id"],
            limit=MAX_REPORT_TASKS,
            **window,
        )
        report: dict[str, Any] = {"window": described}
        report.update(build_failure_report(runs.items, tis.items, max_listed=max_listed))
        if tis.total_entries is not None and tis.total_entries > len(tis.items):
            report["warning"] = (
                f"{tis.total_entries} matching task instances; only the latest {len(tis.items)} are included."
            )
        if not report["dags"]:
            report["message"] = "Nothing is failed, retrying or upstream_failed in this window."
        return report

    # Plain text: the payload is mostly SQL / commands, which JSON escaping makes hard to read.
    @mcp.tool(annotations=READ_ONLY, structured_output=False)
    async def get_task_instance(
        dag_id: DagId,
        dag_run_id: DagRunId,
        task_id: str,
        map_index: Annotated[int, Field(ge=-1, description="Map index for mapped tasks, -1 otherwise")] = -1,
        include_rendered: Annotated[
            bool, Field(description="Include rendered template fields (the actual SQL, command, params)")
        ] = True,
        max_field_chars: Annotated[
            int, Field(ge=200, le=200_000, description="Truncate each rendered field to this many characters")
        ] = 20_000,
    ) -> str:
        """One task instance in detail: state, attempts, timing, pool / queue / host, the rendered
        template fields (e.g. the SQL with its partition date filled in), and, when it has not started
        yet or is waiting, Airflow's own explanation of what it is waiting for.
        """
        ti = await airflow.get_task_instance(dag_id, dag_run_id, task_id, map_index)
        state = ti.get("state")
        dependencies: list[dict[str, Any]] = []
        if state in WAITING_STATES:
            data = await airflow.get_task_dependencies(dag_id, dag_run_id, task_id, map_index)
            dependencies = data.get("dependencies") or []
        # Airflow's dependency check says nothing for these two; explain them ourselves.
        if state == "up_for_retry" and not dependencies:
            task = await airflow.get_task(dag_id, task_id)
            dependencies = [{"name": "Waiting to retry", "reason": retry_hint(ti, task)}]
        elif state == "upstream_failed" and not dependencies:
            dependencies = [
                {
                    "name": "Upstream failed",
                    "reason": "an upstream task failed (or was itself upstream_failed), so this one was "
                    "never started. Fix the failing upstream task and clear it with include_downstream "
                    "to re-run this one.",
                }
            ]
        return render_task_instance(
            ti, dependencies, include_rendered=include_rendered, max_field_chars=max_field_chars
        )

    @mcp.tool(annotations=READ_ONLY, structured_output=False)
    async def get_dag_source(
        dag_id: DagId,
        version_number: Annotated[
            int | None, Field(ge=1, description="DAG version; defaults to the deployed (latest) one")
        ] = None,
        start_line: Annotated[int | None, Field(ge=1, description="First line to return")] = None,
        end_line: Annotated[int | None, Field(ge=1, description="Last line to return")] = None,
    ) -> str:
        """Source code of the DAG file, with line numbers (they match traceback line numbers).
        Use start_line / end_line to read part of a large file.
        """
        if start_line and end_line and start_line > end_line:
            raise ToolError("start_line must not be greater than end_line")
        data = await airflow.get_dag_source(dag_id, version_number)
        return render_source(
            dag_id,
            data.get("content") or "",
            version_number=data.get("version_number"),
            start_line=start_line,
            end_line=end_line,
        )

    @mcp.tool(annotations=READ_ONLY)
    async def list_pools() -> dict[str, Any]:
        """Pools with their slot usage. A pool with no open slots makes tasks in it wait in
        scheduled/queued; pools with the most queued tasks come first.
        """
        page = await airflow.list_pools(limit=1000)
        pools = sorted(
            (compact_pool(p) for p in page.items),
            key=lambda p: (-(p["queued"] + p["scheduled"]), p["name"] or ""),
        )
        result: dict[str, Any] = {"total_entries": page.total_entries, "pools": pools}
        full = [p["name"] for p in pools if p.get("full")]
        if full:
            result["full_pools"] = full
        return result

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
