"""MCP tool definitions for Airflow."""

from typing import Annotated, Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations
from pydantic import Field

from . import __version__
from .client import AirflowClient
from .config import AirflowConfig
from .formatting import compact_dag, compact_dag_run, compact_task_instance, render_log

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

INSTRUCTIONS = """\
Tools for an Apache Airflow 3.x deployment (REST API v2).

Typical flows:
- Find DAGs: list_dags (filter by dag_id_pattern, tags, paused), then get_dag for details.
- Debug a failure: list_dag_runs(dag_id, state=["failed"]) -> list_task_instances(dag_id, dag_run_id,
  state=["failed", "upstream_failed"]) -> get_task_logs for the failing task.
- DAG missing from the list: list_import_errors shows files that failed to parse.
- Overall status: get_health.
Write tools (trigger_dag_run, pause_dag, unpause_dag, clear_task_instances) are only present when the
server is not in read-only mode. clear_task_instances defaults to a dry run; show the user what would be
cleared and only re-run with dry_run=false once they agree.
"""


def create_server(config: AirflowConfig, client: AirflowClient | None = None) -> MCPServer:
    airflow = client or AirflowClient(config)
    mcp = MCPServer("mairflow-mcp", version=__version__, instructions=INSTRUCTIONS)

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
        limit: Annotated[int, Field(ge=1, le=500)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """List DAGs (stale DAGs whose file is gone are excluded), ordered by dag_id."""
        data = await airflow.list_dags(
            dag_id_pattern=dag_id_pattern,
            tags=tags,
            paused=paused,
            last_dag_run_state=last_run_state,
            limit=limit,
            offset=offset,
        )
        return {
            "total_entries": data.get("total_entries"),
            "dags": [compact_dag(d) for d in data.get("dags", [])],
        }

    @mcp.tool(annotations=READ_ONLY)
    async def get_dag(dag_id: DagId) -> dict[str, Any]:
        """Full details of one DAG: schedule, params, owners, tags, file location, doc_md, concurrency."""
        return await airflow.get_dag_details(dag_id)

    @mcp.tool(annotations=READ_ONLY)
    async def list_dag_runs(
        dag_id: Annotated[str, Field(description="DAG id, or '~' for runs of all DAGs")],
        state: Annotated[list[DagRunState] | None, Field(description="Only runs in these states")] = None,
        limit: Annotated[int, Field(ge=1, le=200)] = 20,
        order_by: Annotated[
            str,
            Field(
                description="Sort field, '-' prefix for descending. "
                "One of run_after, logical_date, start_date, end_date, duration, state, id"
            ),
        ] = "-run_after",
    ) -> dict[str, Any]:
        """List DAG runs, newest first by default."""
        data = await airflow.list_dag_runs(dag_id, state=state, limit=limit, order_by=order_by)
        return {
            "total_entries": data.get("total_entries"),
            "dag_runs": [compact_dag_run(r) for r in data.get("dag_runs", [])],
        }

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
        limit: Annotated[int, Field(ge=1, le=500)] = 100,
    ) -> dict[str, Any]:
        """List the task instances of a DAG run with state, try number, timing and operator."""
        data = await airflow.list_task_instances(
            dag_id, dag_run_id, state=state, task_id=task_id, limit=limit, order_by="start_date"
        )
        return {
            "total_entries": data.get("total_entries"),
            "task_instances": [compact_task_instance(t) for t in data.get("task_instances", [])],
        }

    @mcp.tool(annotations=READ_ONLY)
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
        lines = render_log(data.get("content") or [])
        shown = lines[-max_lines:]
        target = task_id if map_index < 0 else f"{task_id}[{map_index}]"
        header = f"# Log {dag_id} / {dag_run_id} / {target}, try {try_number}{header_state}"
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
