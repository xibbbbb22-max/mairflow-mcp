"""Command line entry point: ``mairflow-mcp`` / ``python -m mairflow_mcp``."""

from __future__ import annotations

import argparse
import logging
import os
import sys

from . import __version__
from .config import AirflowConfig, ConfigError
from .server import create_server


def _split(value: str | None) -> list[str]:
    return [item.strip() for item in (value or "").split(",") if item.strip()]


def _fail(message: str) -> None:
    print(f"mairflow-mcp: {message}", file=sys.stderr)
    raise SystemExit(2)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="mairflow-mcp",
        description="MCP server for Apache Airflow 3.x. Configure it with AIRFLOW_* environment variables.",
    )
    parser.add_argument(
        "--transport",
        choices=["stdio", "streamable-http"],
        default="stdio",
        help="MCP transport (default: stdio)",
    )
    http = parser.add_argument_group(
        "streamable-http options",
        "Clients authenticate with 'Authorization: Bearer <token>', where the token is one of the "
        "comma-separated values in MAIRFLOW_MCP_TOKEN. MCP is served at /mcp, a health check at /healthz.",
    )
    http.add_argument("--host", default="127.0.0.1", help="Bind address (default: 127.0.0.1)")
    http.add_argument("--port", type=int, default=8000, help="Port (default: 8000)")
    http.add_argument(
        "--allowed-host",
        action="append",
        default=[],
        metavar="DOMAIN",
        help="Domain clients use to reach this server through a reverse proxy, e.g. mcp.example.com. "
        "Enables Host-header checks; repeatable. Also read from MAIRFLOW_ALLOWED_HOSTS (comma-separated).",
    )
    http.add_argument(
        "--stateful",
        action="store_true",
        help="Keep MCP sessions and stream responses over SSE. By default every request is answered "
        "with plain JSON and no session is kept, which works through any gateway and survives restarts.",
    )
    http.add_argument(
        "--no-auth",
        action="store_true",
        help="Serve without a bearer token. Anyone who can reach the port can use your Airflow account.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = parser.parse_args(argv)

    try:
        config = AirflowConfig.from_env()
    except ConfigError as exc:
        _fail(f"configuration error: {exc}")

    tokens = _split(os.environ.get("MAIRFLOW_MCP_TOKEN"))
    if args.transport == "streamable-http" and not tokens and not args.no_auth:
        _fail(
            "streamable-http needs MAIRFLOW_MCP_TOKEN (clients send it as a bearer token); "
            "generate one with: openssl rand -hex 32. Pass --no-auth to serve without authentication."
        )

    server = create_server(config)
    # httpx logs every request at INFO; keep stderr for real problems.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    if args.transport == "stdio":
        server.run("stdio")
        return

    from .http import run_http

    if not tokens:
        print("mairflow-mcp: WARNING: serving without authentication (--no-auth)", file=sys.stderr)
    allowed_hosts = [*args.allowed_host, *_split(os.environ.get("MAIRFLOW_ALLOWED_HOSTS"))]
    run_http(
        server,
        tokens=tokens,
        host=args.host,
        port=args.port,
        allowed_hosts=allowed_hosts,
        stateless=not args.stateful,
    )


if __name__ == "__main__":
    main()
