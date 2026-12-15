import json

import httpx
import pytest
from mcp import Client

from mairflow_mcp.server import create_server

from .conftest import FakeAirflow

pytestmark = pytest.mark.anyio

RUN_ID = "scheduled__2026-01-01T00:00:00+00:00"
RUN_PATH = "/api/v2/dags/etl/dagRuns/scheduled__2026-01-01T00%3A00%3A00%2B00%3A00"

WRITE_TOOLS = {"trigger_dag_run", "pause_dag", "unpause_dag", "clear_task_instances"}
READ_TOOLS = {
    "get_health",
    "list_dags",
    "get_dag",
    "list_dag_tasks",
    "list_dag_runs",
    "get_dag_run",
    "get_dag_run_summary",
    "list_task_instances",
    "get_task_logs",
    "list_import_errors",
    "get_failure_report",
    "get_task_instance",
    "get_dag_source",
    "list_pools",
}


def text_of(result) -> str:
    return "\n".join(c.text for c in result.content if c.type == "text")


@pytest.fixture
def server(make_client):
    client = make_client()
    return create_server(client.config, client)


async def test_tool_list_and_read_only_mode(make_client) -> None:
    client = make_client()
    async with Client(create_server(client.config, client)) as mcp:
        tools = {t.name: t for t in (await mcp.list_tools()).tools}
    assert set(tools) == READ_TOOLS | WRITE_TOOLS
    assert tools["list_dags"].annotations.read_only_hint is True
    assert tools["clear_task_instances"].annotations.destructive_hint is True
    assert "dag_id_pattern" in tools["list_dags"].input_schema["properties"]

    ro_client = make_client(read_only=True)
    async with Client(create_server(ro_client.config, ro_client)) as mcp:
        names = {t.name for t in (await mcp.list_tools()).tools}
    assert names == READ_TOOLS


async def test_list_dags_is_compact(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        "/api/v2/dags",
        {
            "total_entries": 1,
            "dags": [
                {
                    "dag_id": "etl",
                    "dag_display_name": "etl",
                    "description": None,
                    "is_paused": False,
                    "is_stale": False,
                    "has_import_errors": False,
                    "timetable_summary": "@daily",
                    "next_dagrun_run_after": "2026-01-02T00:00:00Z",
                    "owners": ["data"],
                    "tags": [{"name": "prod", "dag_id": "etl"}],
                    "fileloc": "/opt/airflow/dags/etl.py",
                    "file_token": "x" * 100,
                }
            ],
        },
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool("list_dags", {"tags": ["prod"], "paused": False})

    assert not result.is_error
    assert result.structured_content == {
        "total_entries": 1,
        "dags": [
            {
                "dag_id": "etl",
                "is_paused": False,
                "is_stale": False,
                "has_import_errors": False,
                "timetable_summary": "@daily",
                "next_dagrun_run_after": "2026-01-02T00:00:00Z",
                "owners": ["data"],
                "tags": ["prod"],
            }
        ],
    }
    params = fake_airflow.api_requests()[-1].url.params
    assert params.get_list("tags") == ["prod"]
    assert params["paused"] == "false"


async def test_get_task_logs_uses_latest_try_and_renders_tracebacks(
    fake_airflow: FakeAirflow, server
) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load",
        {"task_id": "load", "state": "failed", "try_number": 2, "map_index": -1},
    )
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load/logs/2",
        {
            "continuation_token": None,
            "content": [
                "plain line",
                {
                    "timestamp": "2026-01-01T00:00:01Z",
                    "event": "Starting",
                    "level": "info",
                    "logger": "airflow.task",
                    "dag_id": "etl",
                    "ti_id": "01a23173-bb03-7a38-a067-3004990aa0c0",
                },
                {
                    "timestamp": "2026-01-01T00:00:02Z",
                    "event": "Task failed with exception",
                    "level": "error",
                    "error_detail": [
                        {
                            "exc_type": "ValueError",
                            "exc_value": "bad row 42",
                            "frames": [
                                {"filename": "/opt/airflow/dags/etl.py", "lineno": 10, "name": "load"}
                            ],
                        }
                    ],
                },
            ],
        },
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_logs", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load"}
        )

    text = text_of(result)
    assert not result.is_error, text
    assert text.splitlines()[0] == f"# Log etl / {RUN_ID} / load, try 2, state=failed"
    assert "[2026-01-01T00:00:01Z] INFO - Starting source=airflow.task" in text
    assert "dag_id=" not in text
    assert "ti_id=" not in text
    assert 'File "/opt/airflow/dags/etl.py", line 10, in load' in text
    assert text.rstrip().endswith("ValueError: bad row 42")
    log_request = fake_airflow.api_requests()[-1]
    assert log_request.url.params["full_content"] == "true"
    assert log_request.headers["Accept"] == "application/json"


async def test_get_task_logs_tail(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load/logs/1",
        {"continuation_token": None, "content": [f"line {i}" for i in range(10)]},
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_logs",
            {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load", "try_number": 1, "max_lines": 3},
        )
    assert text_of(result).splitlines() == [
        f"# Log etl / {RUN_ID} / load, try 1 (last 3 of 10 lines)",
        "line 7",
        "line 8",
        "line 9",
    ]


async def test_get_task_logs_for_task_that_never_ran(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET", f"{RUN_PATH}/taskInstances/load", {"task_id": "load", "state": "scheduled", "try_number": 0}
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_logs", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load"}
        )
    assert "has not started yet (state=scheduled)" in text_of(result)


async def test_trigger_dag_run_sends_logical_date_null(fake_airflow: FakeAirflow, server) -> None:
    captured = {}

    def trigger(request: httpx.Request) -> httpx.Response:
        captured.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "dag_run_id": "manual__x",
                "dag_id": "etl",
                "state": "queued",
                "run_type": "manual",
                "conf": {},
            },
        )

    fake_airflow.routes[("POST", "/api/v2/dags/etl/dagRuns")] = trigger
    async with Client(server) as mcp:
        result = await mcp.call_tool("trigger_dag_run", {"dag_id": "etl", "conf": {"date": "2026-01-01"}})

    assert captured == {"logical_date": None, "conf": {"date": "2026-01-01"}}
    assert result.structured_content == {
        "dag_run_id": "manual__x",
        "dag_id": "etl",
        "state": "queued",
        "run_type": "manual",
    }


async def test_pause_dag_uses_update_mask(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add("PATCH", "/api/v2/dags/etl", {"dag_id": "etl", "is_paused": True, "tags": []})
    async with Client(server) as mcp:
        result = await mcp.call_tool("pause_dag", {"dag_id": "etl"})
    request = fake_airflow.api_requests()[-1]
    assert request.url.params["update_mask"] == "is_paused"
    assert json.loads(request.content) == {"is_paused": True}
    assert result.structured_content["is_paused"] is True


async def test_clear_task_instances_defaults_to_dry_run(fake_airflow: FakeAirflow, server) -> None:
    captured = {}

    def clear(request: httpx.Request) -> httpx.Response:
        captured.update(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "task_instances": [{"task_id": "load", "state": "failed", "map_index": -1, "try_number": 1}],
                "total_entries": 1,
            },
        )

    fake_airflow.routes[("POST", "/api/v2/dags/etl/clearTaskInstances")] = clear
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "clear_task_instances", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_ids": ["load"]}
        )

    assert captured["dry_run"] is True
    assert captured["only_failed"] is True
    assert captured["dag_run_id"] == RUN_ID
    assert captured["task_ids"] == ["load"]
    assert result.structured_content["message"].startswith("Dry run: 1 task instance(s) would be cleared")


async def test_api_errors_are_returned_to_the_model(server) -> None:
    async with Client(server) as mcp:
        result = await mcp.call_tool("get_dag", {"dag_id": "missing"})
    assert result.is_error
    assert "HTTP 404" in text_of(result)
    assert "/api/v2/dags/missing/details" in text_of(result)


def big_run_task_instances() -> list[dict]:
    """250 plain tasks plus a task mapped over 120 items: 370 task instances, 4 API pages."""
    tis = []
    for i in range(250):
        state = "success" if i < 200 else "running" if i < 205 else "failed" if i < 207 else None
        tis.append(
            {
                "task_id": f"load_{i:03}",
                "map_index": -1,
                "state": state,
                "try_number": 1 if state else 0,
                "max_tries": 0,
                "start_date": f"2026-01-01T00:{i % 60:02}:00Z" if state else None,
            }
        )
    for m in range(120):
        tis.append({"task_id": "split", "map_index": m, "state": "queued" if m < 50 else "success"})
    return tis


async def test_dag_run_summary_picks_running_run_and_reads_every_page(
    fake_airflow: FakeAirflow, server
) -> None:
    fake_airflow.add_collection(
        "/api/v2/dags/etl/dagRuns",
        "dag_runs",
        [
            {"dag_run_id": RUN_ID, "dag_id": "etl", "state": "running", "start_date": "2026-01-01T00:00:00Z"},
            {"dag_run_id": "manual__older", "dag_id": "etl", "state": "running"},
        ],
    )
    fake_airflow.add_collection(f"{RUN_PATH}/taskInstances", "task_instances", big_run_task_instances())

    async with Client(server) as mcp:
        result = await mcp.call_tool("get_dag_run_summary", {"dag_id": "etl", "max_listed": 10})

    summary = result.structured_content
    assert not result.is_error, text_of(result)
    assert summary["dag_run"]["dag_run_id"] == RUN_ID
    assert "elapsed" in summary["dag_run"]
    assert summary["selected"] == "latest running run"
    assert summary["other_running_runs"] == ["manual__older"]
    assert summary["task_instances"] == 370
    assert summary["progress"] == "272/370 finished (73%)"
    assert summary["state_counts"] == {
        "running": 5,
        "queued": 50,
        "failed": 2,
        "success": 270,
        "no_status": 43,
    }
    assert [t["task"] for t in summary["running"]] == [
        "load_200",
        "load_201",
        "load_202",
        "load_203",
        "load_204",
    ]
    assert summary["queued"][:2] == ["split[0]", "split[1]"]
    assert len(summary["queued"]) == 10
    assert "note" in summary
    run_query = [r for r in fake_airflow.api_requests() if r.url.path.endswith("/dagRuns")][0].url.params
    assert run_query.get_list("state") == ["running"]
    assert run_query.get_list("order_by") == ["-run_after", "-id"]


async def test_dag_run_summary_falls_back_to_latest_run(fake_airflow: FakeAirflow, server) -> None:
    def runs(request: httpx.Request) -> httpx.Response:
        if request.url.params.get_list("state") == ["running"]:
            return httpx.Response(200, json={"dag_runs": [], "total_entries": 0})
        return httpx.Response(
            200, json={"dag_runs": [{"dag_run_id": RUN_ID, "state": "success"}], "total_entries": 1}
        )

    fake_airflow.routes[("GET", "/api/v2/dags/etl/dagRuns")] = runs
    fake_airflow.add_collection(
        f"{RUN_PATH}/taskInstances", "task_instances", [{"task_id": "a", "state": "success", "map_index": -1}]
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool("get_dag_run_summary", {"dag_id": "etl"})
    summary = result.structured_content
    assert summary["selected"] == "no run is running; showing the latest run"
    assert summary["progress"] == "1/1 finished (100%)"
    assert "elapsed" not in summary["dag_run"]


async def test_dag_run_summary_without_runs(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection("/api/v2/dags/etl/dagRuns", "dag_runs", [])
    async with Client(server) as mcp:
        result = await mcp.call_tool("get_dag_run_summary", {"dag_id": "etl"})
    assert result.is_error
    assert "has no runs yet" in text_of(result)


async def test_list_task_instances_reports_next_offset(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection(f"{RUN_PATH}/taskInstances", "task_instances", big_run_task_instances())
    async with Client(server) as mcp:
        first = await mcp.call_tool(
            "list_task_instances", {"dag_id": "etl", "dag_run_id": RUN_ID, "limit": 150}
        )
        last = await mcp.call_tool(
            "list_task_instances", {"dag_id": "etl", "dag_run_id": RUN_ID, "limit": 300, "offset": 150}
        )
    assert len(first.structured_content["task_instances"]) == 150
    assert first.structured_content["next_offset"] == 150
    assert len(last.structured_content["task_instances"]) == 220
    assert "next_offset" not in last.structured_content


LOG_CONTENT = [
    {"timestamp": "2026-01-01T00:00:01Z", "event": "Reading partition dt=2026-01-01", "level": "info"},
    {"timestamp": "2026-01-01T00:00:02Z", "event": "Loaded 120 rows", "level": "info"},
    {
        "timestamp": "2026-01-01T00:00:03Z",
        "event": "Task failed with exception",
        "level": "error",
        "error_detail": [
            {
                "exc_type": "HiveError",
                "exc_value": "Table not found: dw.orders",
                "frames": [{"filename": "/dags/etl.py", "lineno": 7, "name": "load"}],
            }
        ],
    },
]


async def test_task_logs_are_plain_text_not_structured(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load/logs/1",
        {"continuation_token": None, "content": LOG_CONTENT},
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_logs", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load", "try_number": 1}
        )
        tools = {t.name: t for t in (await mcp.list_tools()).tools}
    # Codex sends structured_content when present; a plain string keeps the log readable.
    assert result.structured_content is None
    assert tools["get_task_logs"].output_schema is None
    assert 'File "/dags/etl.py", line 7, in load' in text_of(result)


async def test_task_logs_contains_filter_keeps_tracebacks_whole(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load/logs/1",
        {"continuation_token": None, "content": LOG_CONTENT},
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_logs",
            {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load", "try_number": 1, "contains": "ORDERS"},
        )
    lines = text_of(result).splitlines()
    assert lines[0] == f"# Log etl / {RUN_ID} / load, try 1, 1 entries containing 'ORDERS'"
    assert lines[1] == "[2026-01-01T00:00:03Z] ERROR - Task failed with exception"
    assert lines[-1] == "HiveError: Table not found: dw.orders"
    assert "Loaded 120 rows" not in text_of(result)


async def test_task_instances_are_compact(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection(
        f"{RUN_PATH}/taskInstances",
        "task_instances",
        [
            {
                "task_id": "load",
                "map_index": -1,
                "state": "up_for_retry",
                "try_number": 2,
                "max_tries": 3,
                "start_date": "2026-01-01T03:11:25.428748Z",
                "end_date": "2026-01-01T03:11:30.084202+00:00",
                "duration": 4.655,
                "operator_name": "HiveOperator",
            }
        ],
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool("list_task_instances", {"dag_id": "etl", "dag_run_id": RUN_ID})
    assert result.structured_content["task_instances"] == [
        {
            "task_id": "load",
            "state": "up_for_retry",
            "operator_name": "HiveOperator",
            "start_date": "2026-01-01T03:11:25Z",
            "end_date": "2026-01-01T03:11:30Z",
            "duration": 4.655,
            "try": "2/4",
        }
    ]


def task_def(task_id: str, operator: str = "HiveOperator", **extra) -> dict:
    base = {
        "task_id": task_id,
        "task_display_name": task_id,
        "operator_name": operator,
        "trigger_rule": "all_success",
        "retries": 0.0,
        "pool": "default_pool",
        "depends_on_past": False,
        "execution_timeout": None,
        "is_mapped": False,
        "downstream_task_ids": [],
    }
    return {**base, **extra}


async def test_list_dag_tasks(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        "/api/v2/dags/etl/details",
        {
            "dag_id": "etl",
            "last_parsed_time": "2026-01-02T01:00:00.123456Z",
            "latest_dag_version": {
                "id": "x",
                "version_number": 7,
                "created_at": "2026-01-01T10:00:00.5Z",
                "bundle_version": None,
            },
        },
    )
    fake_airflow.add(
        "GET",
        "/api/v2/dags/etl/tasks",
        {
            "total_entries": 3,
            "tasks": [
                task_def("extract_orders", downstream_task_ids=["load_orders"], retries=2.0),
                task_def(
                    "load_orders",
                    downstream_task_ids=["report"],
                    pool="hive_pool",
                    execution_timeout={"__type": "TimeDelta", "days": 0, "seconds": 3600, "microseconds": 0},
                ),
                task_def("report", "@task", trigger_rule="all_done", is_mapped=True),
            ],
        },
    )
    async with Client(server) as mcp:
        full = await mcp.call_tool("list_dag_tasks", {"dag_id": "etl"})
        filtered = await mcp.call_tool(
            "list_dag_tasks", {"dag_id": "etl", "task_id_contains": "ORDERS", "with_dependencies": False}
        )

    assert full.structured_content == {
        "dag_id": "etl",
        "deployed_version": {"version_number": 7, "created_at": "2026-01-01T10:00:00Z"},
        "last_parsed_time": "2026-01-02T01:00:00Z",
        "total_tasks": 3,
        "operator_counts": {"HiveOperator": 2, "@task": 1},
        "tasks": [
            {
                "task_id": "extract_orders",
                "operator": "HiveOperator",
                "downstream": ["load_orders"],
                "retries": 2,
            },
            {
                "task_id": "load_orders",
                "operator": "HiveOperator",
                "downstream": ["report"],
                "pool": "hive_pool",
                "execution_timeout": "1h00m00s",
            },
            {"task_id": "report", "operator": "@task", "mapped": True, "trigger_rule": "all_done"},
        ],
    }
    assert filtered.structured_content["matching_tasks"] == 2
    assert filtered.structured_content["total_tasks"] == 3
    assert [t["task_id"] for t in filtered.structured_content["tasks"]] == ["extract_orders", "load_orders"]
    assert all("downstream" not in t for t in filtered.structured_content["tasks"])


# ---------------------------------------------------------------- batch 1: inspection tools


async def test_failure_report_uses_local_day_and_groups_by_dag(
    fake_airflow: FakeAirflow, make_client
) -> None:
    client = make_client(timezone="Asia/Shanghai")
    server = create_server(client.config, client)
    fake_airflow.add(
        "GET",
        "/api/v2/dags/~/dagRuns",
        {
            "total_entries": 1,
            "dag_runs": [
                {
                    "dag_run_id": "scheduled__2026-12-14T17:00:00+00:00",
                    "dag_id": "hive_dw_daily",
                    "run_type": "scheduled",
                    "end_date": "2026-12-15T01:05:00.123Z",
                }
            ],
        },
    )
    fake_airflow.add(
        "GET",
        "/api/v2/dags/~/dagRuns/~/taskInstances",
        {
            "total_entries": 4,
            "task_instances": [
                {
                    "dag_id": "hive_dw_daily",
                    "dag_run_id": "scheduled__2026-12-14T17:00:00+00:00",
                    "task_id": "load_orders",
                    "map_index": -1,
                    "state": "failed",
                    "try_number": 3,
                    "max_tries": 2,
                    "end_date": "2026-12-15T01:04:00Z",
                    "duration": 65.2,
                },
                {
                    "dag_id": "hive_dw_daily",
                    "dag_run_id": "scheduled__2026-12-14T17:00:00+00:00",
                    "task_id": "report",
                    "map_index": -1,
                    "state": "upstream_failed",
                },
                {
                    "dag_id": "sales_hourly",
                    "dag_run_id": "scheduled__2026-12-15T00:00:00+00:00",
                    "task_id": "extract",
                    "map_index": 2,
                    "state": "up_for_retry",
                    "try_number": 1,
                    "max_tries": 3,
                    "end_date": "2026-12-15T00:30:00Z",
                    "duration": 3,
                },
                {"dag_id": "x", "dag_run_id": "r", "task_id": "ignored", "state": "success"},
            ],
        },
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool("get_failure_report", {"since": "2026-12-15", "until": "2026-12-16"})

    report = result.structured_content
    assert not result.is_error, text_of(result)
    assert report["window"] == {
        "timezone": "Asia/Shanghai",
        "since": "2026-12-15T00:00:00+08:00",
        "until": "2026-12-16T00:00:00+08:00",
        "field": "end_date",
    }
    assert report["totals"] == {
        "dags_affected": 2,
        "failed_runs": 1,
        "failed_tasks": 1,
        "retrying_tasks": 1,
        "upstream_failed_tasks": 1,
    }
    hive, sales = report["dags"]
    assert hive == {
        "dag_id": "hive_dw_daily",
        "failed_runs": [
            {
                "dag_run_id": "scheduled__2026-12-14T17:00:00+00:00",
                "run_type": "scheduled",
                "ended": "2026-12-15T09:05:00+08:00",
            }
        ],
        "failed_tasks": [
            {
                "task": "load_orders",
                "dag_run_id": "scheduled__2026-12-14T17:00:00+00:00",
                "try": "3/3",
                "ended": "2026-12-15T09:04:00+08:00",
                "duration": "1m05s",
            }
        ],
        "upstream_failed_count": 1,
        "upstream_failed_tasks": ["report"],
    }
    assert sales["retrying_tasks"][0]["task"] == "extract[2]"
    # The local day is sent to Airflow as UTC, filtering on when the run / attempt ended.
    for request in fake_airflow.api_requests():
        assert request.url.params["end_date_gte"] == "2026-12-14T16:00:00Z"
        assert request.url.params["end_date_lt"] == "2026-12-15T16:00:00Z"
    ti_request = [r for r in fake_airflow.api_requests() if r.url.path.endswith("/taskInstances")][0]
    assert ti_request.url.params.get_list("state") == ["failed", "up_for_retry", "upstream_failed"]


async def test_failure_report_when_all_is_well(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection("/api/v2/dags/~/dagRuns", "dag_runs", [])
    fake_airflow.add_collection("/api/v2/dags/~/dagRuns/~/taskInstances", "task_instances", [])
    async with Client(server) as mcp:
        result = await mcp.call_tool("get_failure_report", {})
    assert result.structured_content["message"].startswith("Nothing is failed")
    assert result.structured_content["totals"]["dags_affected"] == 0


async def test_list_task_instances_across_runs_with_window(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection(
        "/api/v2/dags/etl/dagRuns/~/taskInstances",
        "task_instances",
        [{"dag_id": "etl", "dag_run_id": "r1", "task_id": "load", "map_index": -1, "state": "failed"}],
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "list_task_instances", {"dag_id": "etl", "state": ["failed"], "since": "2026-12-15T08:00:00Z"}
        )
    sc = result.structured_content
    assert sc["task_instances"] == [
        {"dag_id": "etl", "dag_run_id": "r1", "task_id": "load", "state": "failed"}
    ]
    assert sc["window"]["since"] == "2026-12-15T08:00:00Z"
    params = fake_airflow.api_requests()[-1].url.params
    # run_after is never null; Airflow treats a missing start_date as "now", which would match
    # old task instances that have not started.
    assert params["run_after_gte"] == "2026-12-15T08:00:00Z"
    assert "start_date_gte" not in params
    assert params.get_list("order_by") == ["-start_date", "id"]


async def test_list_dag_runs_time_window(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection("/api/v2/dags/etl/dagRuns", "dag_runs", [])
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "list_dag_runs", {"dag_id": "etl", "since": "2026-12-14", "until": "2026-12-15"}
        )
    params = fake_airflow.api_requests()[-1].url.params
    assert (params["run_after_gte"], params["run_after_lt"]) == (
        "2026-12-14T00:00:00Z",
        "2026-12-15T00:00:00Z",
    )
    assert result.structured_content["window"]["until"] == "2026-12-15T00:00:00Z"
    assert result.structured_content["window"]["field"] == "run_after"


async def test_bad_time_argument_is_explained(server) -> None:
    async with Client(server) as mcp:
        result = await mcp.call_tool("list_dag_runs", {"dag_id": "etl", "since": "last tuesday"})
    assert result.is_error
    assert "Cannot understand time 'last tuesday'" in text_of(result)


async def test_get_task_instance_explains_waiting_task(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load",
        {
            "dag_id": "etl",
            "dag_run_id": RUN_ID,
            "task_id": "load",
            "map_index": -1,
            "state": "scheduled",
            "try_number": 0,
            "max_tries": 2,
            "operator_name": "HiveOperator",
            "pool": "hive_pool",
            "pool_slots": 1,
            "queue": "default",
            "rendered_fields": {
                "hql": "INSERT OVERWRITE TABLE dw.orders PARTITION (dt='2026-12-14')\nSELECT 1",
                "params": {},
            },
        },
    )
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load/dependencies",
        {
            "dependencies": [
                {
                    "name": "Pool Slots Available",
                    "reason": "Not scheduling since there are 0 open slots in pool hive_pool",
                }
            ]
        },
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_instance", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load"}
        )
    text = text_of(result)
    assert result.structured_content is None
    assert text.splitlines()[0] == f"# Task etl / {RUN_ID} / load"
    assert "state: scheduled | operator: HiveOperator" in text
    assert "- Pool Slots Available: Not scheduling since there are 0 open slots in pool hive_pool" in text
    assert "### hql\n```\nINSERT OVERWRITE TABLE dw.orders PARTITION (dt='2026-12-14')\nSELECT 1\n```" in text
    assert "### params" not in text  # empty fields are skipped


async def test_get_task_instance_skips_dependency_check_when_finished(
    fake_airflow: FakeAirflow, server
) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load",
        {
            "dag_id": "etl",
            "dag_run_id": RUN_ID,
            "task_id": "load",
            "map_index": -1,
            "state": "success",
            "rendered_fields": {},
        },
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_instance", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load"}
        )
    assert not result.is_error
    assert not any(r.url.path.endswith("/dependencies") for r in fake_airflow.api_requests())
    assert "no rendered template fields" in text_of(result)


async def test_get_dag_source_with_line_numbers(fake_airflow: FakeAirflow, server) -> None:
    source = "\n".join(f"line {i}" for i in range(1, 13))
    fake_airflow.add(
        "GET", "/api/v2/dagSources/etl", {"dag_id": "etl", "content": source, "version_number": 4}
    )
    async with Client(server) as mcp:
        whole = await mcp.call_tool("get_dag_source", {"dag_id": "etl"})
        part = await mcp.call_tool("get_dag_source", {"dag_id": "etl", "start_line": 9, "end_line": 11})
    assert text_of(whole).splitlines()[:2] == ["# Source of etl (DAG version 4), 12 lines", " 1  line 1"]
    assert text_of(part).splitlines() == [
        "# Source of etl (DAG version 4), lines 9-11 of 12",
        " 9  line 9",
        "10  line 10",
        "11  line 11",
    ]


async def test_list_pools_flags_full_pools(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add_collection(
        "/api/v2/pools",
        "pools",
        [
            {
                "name": "default_pool",
                "slots": 128,
                "open_slots": 120,
                "running_slots": 8,
                "queued_slots": 0,
                "scheduled_slots": 0,
                "deferred_slots": 0,
            },
            {
                "name": "hive_pool",
                "slots": 4,
                "open_slots": 0,
                "running_slots": 4,
                "queued_slots": 37,
                "scheduled_slots": 5,
                "deferred_slots": 0,
            },
            {
                "name": "unbounded",
                "slots": -1,
                "open_slots": -1,
                "running_slots": 2,
                "queued_slots": 0,
                "scheduled_slots": 0,
                "deferred_slots": 0,
            },
        ],
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool("list_pools", {})
    sc = result.structured_content
    assert [p["name"] for p in sc["pools"]] == ["hive_pool", "default_pool", "unbounded"]
    assert sc["pools"][0] == {
        "name": "hive_pool",
        "slots": 4,
        "running": 4,
        "queued": 37,
        "scheduled": 5,
        "deferred": 0,
        "open": 0,
        "full": True,
    }
    assert sc["pools"][2]["slots"] == "unlimited"
    assert sc["full_pools"] == ["hive_pool"]


async def test_get_task_instance_explains_retry_wait(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/load",
        {
            "dag_id": "etl",
            "dag_run_id": RUN_ID,
            "task_id": "load",
            "map_index": -1,
            "state": "up_for_retry",
            "try_number": 1,
            "max_tries": 3,
            "end_date": "2026-12-15T11:04:48.5Z",
            "rendered_fields": {},
        },
    )
    fake_airflow.add("GET", f"{RUN_PATH}/taskInstances/load/dependencies", {"dependencies": []})
    fake_airflow.add(
        "GET",
        "/api/v2/dags/etl/tasks/load",
        {
            "task_id": "load",
            "retry_delay": {"__type": "TimeDelta", "days": 0, "seconds": 1800, "microseconds": 0},
            "retry_exponential_backoff": 0,
        },
    )
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_instance",
            {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "load", "include_rendered": False},
        )
    assert (
        "- Waiting to retry: attempt 1 failed; 3 attempt(s) left; next attempt after its retry_delay "
        "of 30m00s, around 2026-12-15T11:34:48Z"
    ) in text_of(result)


async def test_get_task_instance_explains_upstream_failed(fake_airflow: FakeAirflow, server) -> None:
    fake_airflow.add(
        "GET",
        f"{RUN_PATH}/taskInstances/report",
        {
            "dag_id": "etl",
            "dag_run_id": RUN_ID,
            "task_id": "report",
            "map_index": -1,
            "state": "upstream_failed",
        },
    )
    fake_airflow.add("GET", f"{RUN_PATH}/taskInstances/report/dependencies", {"dependencies": []})
    async with Client(server) as mcp:
        result = await mcp.call_tool(
            "get_task_instance", {"dag_id": "etl", "dag_run_id": RUN_ID, "task_id": "report"}
        )
    assert "- Upstream failed: an upstream task failed" in text_of(result)
