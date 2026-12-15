"""Thin async client for the Airflow 3.x public REST API (``/api/v2``).

Authentication follows Airflow 3: a JWT is obtained from ``POST /auth/token``
(username/password) and sent as ``Authorization: Bearer <token>``. When the token
expires the client logs in again once and retries the request.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import anyio
import httpx
from mcp.server.mcpserver.exceptions import ToolError

from . import __version__
from .config import AirflowConfig

API_PREFIX = "/api/v2"
_MAX_DETAIL_CHARS = 2000
# Pages fetched in parallel when a listing spans several pages.
_PAGE_CONCURRENCY = 4


class AirflowError(ToolError):
    """Base error. Subclasses ToolError so the message is shown to the model as-is."""


class AirflowConnectionError(AirflowError):
    """Airflow could not be reached."""


class AirflowAuthError(AirflowError):
    """Could not obtain or use an Airflow API token."""


class AirflowAPIError(AirflowError):
    """Airflow answered with a non-2xx status."""

    def __init__(self, status_code: int, method: str, path: str, detail: str) -> None:
        self.status_code = status_code
        self.method = method
        self.path = path
        self.detail = detail
        super().__init__(f"Airflow API {method} {path} failed with HTTP {status_code}: {detail}")


@dataclass
class Page:
    items: list[dict[str, Any]]
    total_entries: int | None


def _seg(value: object) -> str:
    """Encode one URL path segment (run ids contain ':' and '+')."""
    return quote(str(value), safe="")


def _clean(params: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in params.items() if v is not None}


def _error_detail(response: httpx.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        text = response.text.strip() or response.reason_phrase
        return text[:_MAX_DETAIL_CHARS]

    detail = payload.get("detail", payload) if isinstance(payload, dict) else payload
    if isinstance(detail, list):
        # FastAPI validation errors: [{"loc": [...], "msg": "...", ...}, ...]
        parts = []
        for item in detail:
            if isinstance(item, dict) and "msg" in item:
                loc = ".".join(str(p) for p in item.get("loc", []))
                parts.append(f"{loc}: {item['msg']}" if loc else str(item["msg"]))
            else:
                parts.append(str(item))
        text = "; ".join(parts)
    else:
        text = detail if isinstance(detail, str) else str(detail)
    return text[:_MAX_DETAIL_CHARS]


class AirflowClient:
    def __init__(self, config: AirflowConfig, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._config = config
        self._token: str | None = config.token
        self._token_lock = anyio.Lock()
        self._http = httpx.AsyncClient(
            base_url=config.base_url,
            timeout=config.timeout,
            verify=config.verify_ssl,
            transport=transport,
            headers={"Accept": "application/json", "User-Agent": f"mairflow-mcp/{__version__}"},
        )

    @property
    def config(self) -> AirflowConfig:
        return self._config

    async def aclose(self) -> None:
        await self._http.aclose()

    # ------------------------------------------------------------------ auth

    @property
    def _can_login(self) -> bool:
        # With a static token and no credentials there is nothing to refresh with.
        return self._config.has_credentials or self._config.token is None

    async def _login(self) -> str:
        try:
            if self._config.has_credentials:
                response = await self._http.post(
                    "/auth/token",
                    json={"username": self._config.username, "password": self._config.password},
                )
            else:
                # Only works when Airflow runs with simple_auth_manager_all_admins=True.
                response = await self._http.get("/auth/token")
        except httpx.HTTPError as exc:
            raise AirflowConnectionError(f"Cannot reach Airflow at {self._config.base_url}: {exc}") from exc

        if response.status_code in (200, 201):
            token = response.json().get("access_token")
            if token:
                return token
        detail = _error_detail(response) if response.is_error else "response did not contain access_token"
        if self._config.has_credentials:
            hint = "check AIRFLOW_USERNAME / AIRFLOW_PASSWORD"
        else:
            hint = "set AIRFLOW_USERNAME and AIRFLOW_PASSWORD, or AIRFLOW_TOKEN"
        raise AirflowAuthError(
            f"Could not get an API token from {self._config.base_url}/auth/token "
            f"(HTTP {response.status_code}: {detail}); {hint}"
        )

    async def _refresh_token(self, stale: str | None) -> str:
        async with self._token_lock:
            # Another request may already have refreshed it while we waited.
            if self._token is not None and self._token != stale:
                return self._token
            self._token = await self._login()
            return self._token

    # --------------------------------------------------------------- request

    async def _send(
        self,
        method: str,
        path: str,
        token: str,
        params: dict[str, Any] | None,
        json: Any,
    ) -> httpx.Response:
        try:
            return await self._http.request(
                method,
                path,
                params=_clean(params or {}),
                json=json,
                headers={"Authorization": f"Bearer {token}"},
            )
        except httpx.HTTPError as exc:
            raise AirflowConnectionError(
                f"Request {method} {path} to {self._config.base_url} failed: {exc!r}"
            ) from exc

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
    ) -> Any:
        token = self._token or await self._refresh_token(None)
        response = await self._send(method, path, token, params, json)

        if response.status_code == 401:
            if not self._can_login:
                raise AirflowAuthError(
                    f"Airflow rejected AIRFLOW_TOKEN (HTTP 401: {_error_detail(response)}). "
                    "The token may have expired (Airflow issues 24h tokens by default): generate a new one, "
                    "or set AIRFLOW_USERNAME and AIRFLOW_PASSWORD so tokens are renewed automatically"
                )
            token = await self._refresh_token(token)
            response = await self._send(method, path, token, params, json)

        if response.is_error:
            raise AirflowAPIError(response.status_code, method, path, _error_detail(response))
        if response.status_code == 204 or not response.content:
            return None
        return response.json()

    async def paginate(
        self,
        path: str,
        key: str,
        *,
        limit: int,
        offset: int = 0,
        params: dict[str, Any] | None = None,
    ) -> Page:
        """Fetch up to ``limit`` items of a collection starting at ``offset``.

        Airflow silently caps every page at ``[api] maximum_page_limit`` (100 by default), so
        the first response tells us the effective page size; remaining pages are fetched in
        parallel. Callers should pass a stable ``order_by`` so pages do not overlap.
        """
        base = dict(params or {})
        first = await self.request("GET", path, params={**base, "limit": limit, "offset": offset})
        items: list[dict[str, Any]] = list(first.get(key) or [])
        total = first.get("total_entries")
        page_size = len(items)
        if page_size == 0 or page_size >= limit:
            return Page(items[:limit], total)

        end = offset + limit
        if total is not None:
            end = min(end, total)
            starts = list(range(offset + page_size, end, page_size))
            pages: dict[int, list[dict[str, Any]]] = {}
            errors: list[AirflowError] = []
            limiter = anyio.Semaphore(_PAGE_CONCURRENCY)

            async def fetch(start: int) -> None:
                async with limiter:
                    try:
                        data = await self.request(
                            "GET",
                            path,
                            params={**base, "limit": min(page_size, end - start), "offset": start},
                        )
                    except AirflowError as exc:
                        errors.append(exc)
                        return
                    pages[start] = list(data.get(key) or [])

            async with anyio.create_task_group() as group:
                for start in starts:
                    group.start_soon(fetch, start)
            if errors:
                raise errors[0]
            for start in starts:
                items.extend(pages[start])
        else:
            # No total available: walk pages until a short one.
            while len(items) < limit:
                data = await self.request(
                    "GET",
                    path,
                    params={
                        **base,
                        "limit": min(page_size, limit - len(items)),
                        "offset": offset + len(items),
                    },
                )
                batch = list(data.get(key) or [])
                items.extend(batch)
                if len(batch) < page_size:
                    break
        return Page(items[:limit], total)

    # ----------------------------------------------------------- endpoints

    async def get_version(self) -> dict[str, Any]:
        return await self.request("GET", f"{API_PREFIX}/version")

    async def get_health(self) -> dict[str, Any]:
        return await self.request("GET", f"{API_PREFIX}/monitor/health")

    async def list_dags(self, *, limit: int, offset: int = 0, **params: Any) -> Page:
        return await self.paginate(f"{API_PREFIX}/dags", "dags", limit=limit, offset=offset, params=params)

    async def get_dag_details(self, dag_id: str) -> dict[str, Any]:
        return await self.request("GET", f"{API_PREFIX}/dags/{_seg(dag_id)}/details")

    async def list_tasks(self, dag_id: str) -> dict[str, Any]:
        """Tasks of the DAG's latest parsed version (not paginated by Airflow)."""
        return await self.request(
            "GET", f"{API_PREFIX}/dags/{_seg(dag_id)}/tasks", params={"order_by": "task_id"}
        )

    async def get_task(self, dag_id: str, task_id: str) -> dict[str, Any]:
        """One task definition from the DAG's latest parsed version."""
        return await self.request("GET", f"{API_PREFIX}/dags/{_seg(dag_id)}/tasks/{_seg(task_id)}")

    async def set_dag_paused(self, dag_id: str, is_paused: bool) -> dict[str, Any]:
        return await self.request(
            "PATCH",
            f"{API_PREFIX}/dags/{_seg(dag_id)}",
            params={"update_mask": "is_paused"},
            json={"is_paused": is_paused},
        )

    async def list_dag_runs(self, dag_id: str, *, limit: int, offset: int = 0, **params: Any) -> Page:
        return await self.paginate(
            f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns", "dag_runs", limit=limit, offset=offset, params=params
        )

    async def get_dag_run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        return await self.request("GET", f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}")

    async def trigger_dag_run(self, dag_id: str, body: dict[str, Any]) -> dict[str, Any]:
        return await self.request("POST", f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns", json=body)

    async def list_task_instances(
        self, dag_id: str, dag_run_id: str, *, limit: int, offset: int = 0, **params: Any
    ) -> Page:
        return await self.paginate(
            f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}/taskInstances",
            "task_instances",
            limit=limit,
            offset=offset,
            params=params,
        )

    async def get_task_instance(
        self, dag_id: str, dag_run_id: str, task_id: str, map_index: int = -1
    ) -> dict[str, Any]:
        path = f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}/taskInstances/{_seg(task_id)}"
        if map_index >= 0:
            path += f"/{map_index}"
        return await self.request("GET", path)

    async def get_task_log(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        try_number: int,
        map_index: int = -1,
    ) -> dict[str, Any]:
        return await self.request(
            "GET",
            f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}"
            f"/taskInstances/{_seg(task_id)}/logs/{try_number}",
            params={"full_content": True, "map_index": map_index},
        )

    async def get_task_dependencies(
        self, dag_id: str, dag_run_id: str, task_id: str, map_index: int = -1
    ) -> dict[str, Any]:
        """Why Airflow is not scheduling this task instance (empty when nothing blocks it)."""
        return await self.request(
            "GET",
            f"{API_PREFIX}/dags/{_seg(dag_id)}/dagRuns/{_seg(dag_run_id)}/taskInstances/{_seg(task_id)}/dependencies",
            params={"map_index": map_index},
        )

    async def get_dag_source(self, dag_id: str, version_number: int | None = None) -> dict[str, Any]:
        return await self.request(
            "GET", f"{API_PREFIX}/dagSources/{_seg(dag_id)}", params={"version_number": version_number}
        )

    async def list_pools(self, *, limit: int) -> Page:
        return await self.paginate(f"{API_PREFIX}/pools", "pools", limit=limit)

    async def clear_task_instances(self, dag_id: str, body: dict[str, Any]) -> dict[str, Any]:
        return await self.request("POST", f"{API_PREFIX}/dags/{_seg(dag_id)}/clearTaskInstances", json=body)

    async def list_import_errors(self, **params: Any) -> dict[str, Any]:
        return await self.request("GET", f"{API_PREFIX}/importErrors", params=params)
