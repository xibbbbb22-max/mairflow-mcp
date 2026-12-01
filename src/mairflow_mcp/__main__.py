"""Command line entry point: ``mairflow-mcp`` / ``python -m mairflow_mcp``."""

from __future__ import annotations

import argparse
import logging
import sys

from . import __version__
from .config import AirflowConfig, ConfigError
from .server import create_server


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
    parser.add_argument("--host", default="127.0.0.1", help="Bind address for streamable-http")
    parser.add_argument("--port", type=int, default=8000, help="Port for streamable-http")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = parser.parse_args(argv)

    try:
        config = AirflowConfig.from_env()
    except ConfigError as exc:
        print(f"mairflow-mcp: configuration error: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc

    server = create_server(config)
    # httpx logs every request at INFO; keep stderr for real problems.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    if args.transport == "stdio":
        server.run("stdio")
    else:
        server.run("streamable-http", host=args.host, port=args.port)


if __name__ == "__main__":
    main()
