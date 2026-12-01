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
    "list_dag_runs",
    "get_dag_run",
    "list_task_instances",
    "get_task_logs",
    "list_import_errors",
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
