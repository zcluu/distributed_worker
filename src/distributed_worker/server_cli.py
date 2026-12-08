from __future__ import annotations

import argparse
import os
import sys

import uvicorn

from distributed_worker.api import create_app
from distributed_worker.config import APISettings, resolve_root
from distributed_worker.errors import DistributedWorkerError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="distributedworker-api",
        description="Run the optional HTTP view over a shared DistributedWorker queue",
    )
    parser.add_argument("--root", "-r", help="Shared queue root; defaults to DW_ROOT")
    parser.add_argument(
        "--host", "-H", default=os.environ.get("DW_API_HOST", "127.0.0.1")
    )
    parser.add_argument(
        "--port", "-o", type=int, default=int(os.environ.get("DW_API_PORT", "8765"))
    )
    parser.add_argument("--token", default=os.environ.get("DW_API_TOKEN"))
    parser.add_argument("--allow-unauthenticated", action="store_true")
    parser.add_argument("--log-level", default="info")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.host not in {"127.0.0.1", "localhost", "::1"} and not (
            args.token or args.allow_unauthenticated
        ):
            raise ValueError(
                "a non-loopback API requires --token or explicit --allow-unauthenticated"
            )
        settings = APISettings(
            root=resolve_root(args.root),
            host=args.host,
            port=args.port,
            token=args.token,
        )
        uvicorn.run(
            create_app(settings),
            host=settings.host,
            port=settings.port,
            log_level=args.log_level,
        )
        return 0
    except (DistributedWorkerError, OSError, ValueError) as exc:
        message = exc.message if isinstance(exc, DistributedWorkerError) else str(exc)
        print(f"distributedworker-api: {message}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
