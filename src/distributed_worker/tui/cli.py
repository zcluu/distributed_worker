from __future__ import annotations

import argparse
import sys

from distributed_worker.config import resolve_root
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.tui.app import DistributedWorkerTUI


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="distributedworker-tui",
        description="Monitor and control a DistributedWorker shared queue",
    )
    parser.add_argument("-r", "--root", help="Shared queue root; defaults to DW_ROOT")
    parser.add_argument(
        "-i",
        "--interval",
        type=float,
        default=2.0,
        metavar="SECONDS",
        help="Refresh interval (default: 2.0)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(sys.argv[1:] if argv is None else argv)
    try:
        root = resolve_root(args.root)
        app = DistributedWorkerTUI(root, refresh_interval_seconds=args.interval)
        app.run()
        return 0
    except (DistributedWorkerError, OSError, ValueError) as exc:
        message = exc.message if isinstance(exc, DistributedWorkerError) else str(exc)
        print(f"distributedworker-tui: {message}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
