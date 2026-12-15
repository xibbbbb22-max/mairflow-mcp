from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from mairflow_mcp.config import AirflowConfig, ConfigError
from mairflow_mcp.times import display, parse_time, resolve_window, to_api

SHANGHAI = ZoneInfo("Asia/Shanghai")
# 2026-12-15 01:30 in Shanghai is still 2026-12-14 in UTC.
NOW = datetime(2026, 12, 14, 17, 30, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "value, expected_utc",
    [
        ("today", "2026-12-14T16:00:00Z"),
        ("yesterday", "2026-12-13T16:00:00Z"),
        ("now", "2026-12-14T17:30:00Z"),
        ("6h", "2026-12-14T11:30:00Z"),
        ("30m", "2026-12-14T17:00:00Z"),
        ("2d", "2026-12-12T17:30:00Z"),
        ("2026-12-01", "2026-11-30T16:00:00Z"),
        ("2026-12-01T08:00", "2026-12-01T00:00:00Z"),
        ("2026-12-01T08:00:00Z", "2026-12-01T08:00:00Z"),
        ("2026-12-01T08:00:00+09:00", "2026-11-30T23:00:00Z"),
    ],
)
def test_parse_time_in_local_zone(value: str, expected_utc: str) -> None:
    assert to_api(parse_time(value, SHANGHAI, NOW)) == expected_utc


def test_parse_time_rejects_nonsense() -> None:
    with pytest.raises(ToolError, match="Cannot understand time 'last tuesday'"):
        parse_time("last tuesday", SHANGHAI, NOW)


def test_resolve_window() -> None:
    start, end, described = resolve_window("today", None, SHANGHAI, NOW)
    assert end is None
    assert described == {"timezone": "Asia/Shanghai", "since": "2026-12-15T00:00:00+08:00", "until": "now"}
    with pytest.raises(ToolError, match="must be before"):
        resolve_window("today", "yesterday", SHANGHAI, NOW)


def test_display() -> None:
    assert display(NOW, SHANGHAI) == "2026-12-15T01:30:00+08:00"
    assert display(NOW, timezone.utc) == "2026-12-14T17:30:00Z"


def test_timezone_config() -> None:
    config = AirflowConfig.from_env({"AIRFLOW_BASE_URL": "http://x", "MAIRFLOW_TIMEZONE": "Asia/Shanghai"})
    assert config.tzinfo == SHANGHAI
    assert AirflowConfig.from_env({"AIRFLOW_BASE_URL": "http://x"}).timezone is None
    with pytest.raises(ConfigError, match="MAIRFLOW_TIMEZONE"):
        AirflowConfig.from_env({"AIRFLOW_BASE_URL": "http://x", "MAIRFLOW_TIMEZONE": "Mars/Base"})
