import httpx
import pytest

from mairflow_mcp.client import AirflowAPIError, AirflowAuthError, AirflowClient, AirflowConnectionError

from .conftest import FakeAirflow, make_config

pytestmark = pytest.mark.anyio

RUN_ID = "manual__2026-01-01T00:00:00+00:00"


async def test_logs_in_and_sends_bearer_token(fake_airflow: FakeAirflow, make_client) -> None:
    fake_airflow.add("GET", "/api/v2/version", {"version": "3.3.1", "git_version": None})
    client = make_client()

    assert (await client.get_version())["version"] == "3.3.1"
    assert await client.get_version()

    assert fake_airflow.issued_tokens == 1
    assert all(r.headers["Authorization"] == "Bearer token-1" for r in fake_airflow.api_requests())


async def test_relogins_once_when_token_expires(fake_airflow: FakeAirflow, make_client) -> None:
    fake_airflow.add("GET", "/api/v2/version", {"version": "3.3.1"})
    client = make_client()
    await client.get_version()

    fake_airflow.expire_tokens()
    await client.get_version()

    assert fake_airflow.issued_tokens == 2
    assert fake_airflow.api_requests()[-1].headers["Authorization"] == "Bearer token-2"


async def test_static_token_without_credentials_is_not_refreshed(
    fake_airflow: FakeAirflow, make_client
) -> None:
    fake_airflow.add("GET", "/api/v2/version", {"version": "3.3.1"})
    client = make_client(username=None, password=None, token="expired")

    with pytest.raises(AirflowAuthError, match="rejected AIRFLOW_TOKEN .*may have expired"):
        await client.get_version()
    assert fake_airflow.issued_tokens == 0


async def test_static_token_is_used_without_login(fake_airflow: FakeAirflow, make_client) -> None:
    fake_airflow.add("GET", "/api/v2/version", {"version": "3.3.1"})
    fake_airflow.valid_tokens.add("my-jwt")
    client = make_client(username=None, password=None, token="my-jwt")

    assert (await client.get_version())["version"] == "3.3.1"
    assert fake_airflow.issued_tokens == 0
    assert fake_airflow.api_requests()[-1].headers["Authorization"] == "Bearer my-jwt"


async def test_expired_static_token_is_renewed_with_credentials(
    fake_airflow: FakeAirflow, make_client
) -> None:
    fake_airflow.add("GET", "/api/v2/version", {"version": "3.3.1"})
    client = make_client(token="expired")

    await client.get_version()
    assert fake_airflow.issued_tokens == 1
    assert fake_airflow.api_requests()[-1].headers["Authorization"] == "Bearer token-1"


async def test_bad_credentials_give_clear_error(make_client) -> None:
    client = make_client(password="wrong")
    with pytest.raises(AirflowAuthError, match="check AIRFLOW_USERNAME / AIRFLOW_PASSWORD"):
        await client.get_version()


async def test_path_segments_are_encoded(fake_airflow: FakeAirflow, make_client) -> None:
    fake_airflow.add(
        "GET",
        "/api/v2/dags/my_dag/dagRuns/manual__2026-01-01T00%3A00%3A00%2B00%3A00",
        {"dag_run_id": RUN_ID},
    )
    client = make_client()
    assert (await client.get_dag_run("my_dag", RUN_ID))["dag_run_id"] == RUN_ID


async def test_list_params_are_repeated_and_none_dropped(fake_airflow: FakeAirflow, make_client) -> None:
    fake_airflow.add("GET", "/api/v2/dags/my_dag/dagRuns", {"dag_runs": [], "total_entries": 0})
    client = make_client()
    await client.list_dag_runs("my_dag", state=["failed", "running"], limit=5, order_by=None)

    params = fake_airflow.api_requests()[-1].url.params
    assert params.get_list("state") == ["failed", "running"]
    assert params["limit"] == "5"
    assert "order_by" not in params


async def test_validation_errors_are_flattened(fake_airflow: FakeAirflow, make_client) -> None:
    fake_airflow.add(
        "POST",
        "/api/v2/dags/my_dag/dagRuns",
        {"detail": [{"loc": ["body", "logical_date"], "msg": "Field required", "type": "missing"}]},
        status=422,
    )
    client = make_client()
    with pytest.raises(AirflowAPIError, match="HTTP 422: body.logical_date: Field required") as info:
        await client.trigger_dag_run("my_dag", {})
    assert info.value.status_code == 422


async def test_connection_errors_are_wrapped() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    client = AirflowClient(make_config(), transport=httpx.MockTransport(refuse))
    with pytest.raises(AirflowConnectionError, match="Cannot reach Airflow at http://airflow.test"):
        await client.get_version()
    await client.aclose()
