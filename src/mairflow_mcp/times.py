"""Time arguments in the user's time zone: 'today', 'yesterday', '6h', '2026-12-15', ISO datetimes.

Airflow stores and filters in UTC; people think in local days ("what failed today?"). Tools take
times as text, resolve them in the configured zone and send UTC to the API.
"""

from __future__ import annotations

import re
from datetime import date, datetime, time, timedelta, timezone, tzinfo

from mcp.server.mcpserver.exceptions import ToolError

TIME_HELP = (
    "'today', 'yesterday', 'now', a duration ago such as '30m', '6h' or '2d', "
    "a date such as '2026-12-15' (start of that day), or an ISO datetime"
)

_AGO = re.compile(r"^(\d+)\s*([mhd])$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_UNITS = {"m": "minutes", "h": "hours", "d": "days"}


def zone_name(tz: tzinfo) -> str:
    return getattr(tz, "key", None) or datetime.now(tz).tzname() or str(tz)


def parse_time(value: str, tz: tzinfo, now: datetime | None = None) -> datetime:
    """Resolve a time argument to an aware datetime; dates and bare times are taken in ``tz``."""
    now = (now or datetime.now(timezone.utc)).astimezone(tz)
    text = value.strip()
    lowered = text.lower()
    if lowered == "now":
        return now
    if lowered in ("today", "yesterday"):
        day = now.date() - timedelta(days=1 if lowered == "yesterday" else 0)
        return datetime.combine(day, time(), tz)
    match = _AGO.match(lowered)
    if match:
        return now - timedelta(**{_UNITS[match.group(2)]: int(match.group(1))})
    if _DATE.match(text):
        return datetime.combine(date.fromisoformat(text), time(), tz)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        raise ToolError(f"Cannot understand time {value!r}; use {TIME_HELP}") from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=tz)


def to_api(moment: datetime) -> str:
    """UTC ISO string for Airflow query parameters."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def display(moment: datetime, tz: tzinfo) -> str:
    local = moment.astimezone(tz).replace(microsecond=0)
    text = local.isoformat()
    return text[:-6] + "Z" if text.endswith("+00:00") else text


def resolve_window(
    since: str | None, until: str | None, tz: tzinfo, now: datetime | None = None
) -> tuple[datetime | None, datetime | None, dict[str, str]]:
    """Parse a [since, until) window; also return how it was understood, for the tool's output."""
    start = parse_time(since, tz, now) if since else None
    end = parse_time(until, tz, now) if until else None
    if start and end and start >= end:
        raise ToolError(f"'since' ({display(start, tz)}) must be before 'until' ({display(end, tz)})")
    described = {"timezone": zone_name(tz)}
    if start:
        described["since"] = display(start, tz)
    described["until"] = display(end, tz) if end else "now"
    return start, end, described
