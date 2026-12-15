"""Configuration loaded from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off", ""}


class ConfigError(ValueError):
    """Raised when the environment does not describe a usable Airflow connection."""


def _parse_bool(name: str, value: str | None, default: bool) -> bool:
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in _TRUE:
        return True
    if normalized in _FALSE:
        return False
    raise ConfigError(f"{name} must be a boolean (true/false), got {value!r}")


@dataclass(frozen=True)
class AirflowConfig:
    base_url: str
    username: str | None = None
    password: str | None = None
    token: str | None = None
    verify_ssl: bool = True
    timeout: float = 30.0
    read_only: bool = False
    timezone: str | None = None  # IANA name; None means this computer's local time zone

    @property
    def has_credentials(self) -> bool:
        return bool(self.username and self.password)

    @property
    def tzinfo(self) -> tzinfo:
        """Zone for 'today' in time arguments and for displayed timestamps."""
        if self.timezone:
            return ZoneInfo(self.timezone)
        return datetime.now().astimezone().tzinfo  # type: ignore[return-value]

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> AirflowConfig:
        env = os.environ if env is None else env

        base_url = (env.get("AIRFLOW_BASE_URL") or "").strip().rstrip("/")
        if not base_url:
            raise ConfigError("AIRFLOW_BASE_URL is required, e.g. http://localhost:8080")
        if not base_url.startswith(("http://", "https://")):
            raise ConfigError(f"AIRFLOW_BASE_URL must start with http:// or https://, got {base_url!r}")
        # Accept a URL that already points at the API root.
        for suffix in ("/api/v2", "/api/v1"):
            if base_url.endswith(suffix):
                base_url = base_url[: -len(suffix)]

        username = env.get("AIRFLOW_USERNAME") or None
        password = env.get("AIRFLOW_PASSWORD") or None
        if bool(username) != bool(password):
            raise ConfigError("AIRFLOW_USERNAME and AIRFLOW_PASSWORD must be set together")

        raw_timeout = env.get("AIRFLOW_TIMEOUT")
        try:
            timeout = float(raw_timeout) if raw_timeout else 30.0
        except ValueError as exc:
            raise ConfigError(f"AIRFLOW_TIMEOUT must be a number of seconds, got {raw_timeout!r}") from exc
        if timeout <= 0:
            raise ConfigError("AIRFLOW_TIMEOUT must be greater than 0")

        timezone = (env.get("MAIRFLOW_TIMEZONE") or "").strip() or None
        if timezone:
            try:
                ZoneInfo(timezone)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise ConfigError(
                    f"MAIRFLOW_TIMEZONE must be an IANA time zone such as Asia/Shanghai, got {timezone!r}"
                ) from exc

        return cls(
            base_url=base_url,
            username=username,
            password=password,
            token=env.get("AIRFLOW_TOKEN") or None,
            verify_ssl=_parse_bool("AIRFLOW_VERIFY_SSL", env.get("AIRFLOW_VERIFY_SSL"), True),
            timeout=timeout,
            read_only=_parse_bool("MAIRFLOW_READ_ONLY", env.get("MAIRFLOW_READ_ONLY"), False),
            timezone=timezone,
        )
