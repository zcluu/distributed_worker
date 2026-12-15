from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
from pathlib import Path

from distributed_worker.agent.daemon import AgentDaemon
from distributed_worker.agent.lifecycle import AgentLifecycle
from distributed_worker.config import AgentSettings, load_user_config, resolve_root
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.workers import default_worker_id


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="distributedworker-agent",
        description="Claim and execute tasks from a shared DistributedWorker directory",
        allow_abbrev=False,
    )
    parser.add_argument("--root", "-r", help="Shared queue root; defaults to DW_ROOT")
    parser.add_argument("--config", type=Path, help="Optional TOML configuration path")
    parser.add_argument(
        "--worker-id", "-w", help="Stable worker ID; generated from this host by default"
    )
    parser.add_argument(
        "--gpus",
        "-g",
        help="Comma-separated GPU indexes/UUIDs, or 'all' (default: all)",
    )
    parser.add_argument(
        "--max-tasks",
        "-x",
        type=int,
        help="Maximum concurrent tasks; derived from -G and visible GPUs when omitted",
    )
    parser.add_argument(
        "-G",
        "--gpu-max-tasks",
        "--max-tasks-per-gpu",
        dest="max_tasks_per_gpu",
        type=int,
        metavar="N",
        help="Maximum concurrent tasks per GPU; defaults to 1 when neither -x nor -G is set",
    )
    parser.add_argument(
        "--queues", "-q", help="Comma-separated accepted queues (default: default)"
    )
    parser.add_argument(
        "--label", action="append", default=[], metavar="KEY=VALUE", help="Worker label"
    )
    parser.add_argument(
        "--gpu-assign-cooldown-seconds",
        type=float,
        default=5.0,
        help="Seconds to prefer other GPUs after an assignment (default: 5; 0 disables)",
    )
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument("--heartbeat-seconds", type=float, default=10.0)
    parser.add_argument("--claim-stale-seconds", type=float, default=90.0)
    parser.add_argument("--worker-stale-seconds", type=float, default=45.0)
    parser.add_argument(
        "--max-clock-skew-seconds",
        "-k",
        type=float,
        default=5.0,
        help="Maximum local/shared-storage clock skew allowed at startup",
    )
    parser.add_argument("--shutdown-grace-seconds", type=float, default=30.0)
    parser.add_argument("--wrapper-watchdog-seconds", type=float, default=45.0)
    parser.add_argument(
        "--orphan-terminate-grace-seconds",
        type=float,
        default=5.0,
        help="Seconds allowed after orphaned task SIGTERM before SIGKILL (default: 5)",
    )
    parser.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING"], default="INFO")
    return parser


_LIFECYCLE_ACTIONS = {"start", "stop", "status", "logs"}


def main(argv: list[str] | None = None) -> int:
    values = list(sys.argv[1:] if argv is None else argv)
    if values and values[0] in _LIFECYCLE_ACTIONS:
        return _lifecycle_main(values[0], values[1:])
    return _foreground_main(values)


def _foreground_main(values: list[str]) -> int:
    args = build_parser().parse_args(values)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        user_config = load_user_config(args.config)
        labels = dict(user_config.agent.labels)
        labels.update(_key_values(args.label))
        gpu_selectors = (
            _comma_values(args.gpus)
            if args.gpus is not None
            else user_config.agent.gpu_selectors
        )
        accepted_queues = (
            _comma_values(args.queues)
            if args.queues is not None
            else user_config.agent.accepted_queues
        )
        settings = AgentSettings(
            root=resolve_root(args.root, config_path=args.config),
            worker_id=args.worker_id or default_worker_id(),
            gpu_selectors=gpu_selectors,
            max_concurrent_tasks=(
                args.max_tasks
                if args.max_tasks is not None
                else user_config.agent.max_concurrent_tasks
            ),
            max_tasks_per_gpu=(
                args.max_tasks_per_gpu
                if args.max_tasks_per_gpu is not None
                else user_config.agent.max_tasks_per_gpu
            ),
            accepted_queues=accepted_queues,
            labels=labels,
            gpu_assign_cooldown_seconds=(
                args.gpu_assign_cooldown_seconds
                if args.gpu_assign_cooldown_seconds is not None
                else user_config.agent.gpu_assign_cooldown_seconds
            ),
            poll_interval_seconds=args.poll_seconds,
            heartbeat_interval_seconds=args.heartbeat_seconds,
            claim_stale_seconds=args.claim_stale_seconds,
            worker_stale_seconds=args.worker_stale_seconds,
            max_clock_skew_seconds=args.max_clock_skew_seconds,
            shutdown_grace_seconds=args.shutdown_grace_seconds,
            wrapper_watchdog_seconds=args.wrapper_watchdog_seconds,
            orphan_terminate_grace_seconds=args.orphan_terminate_grace_seconds,
        )
        daemon = AgentDaemon(settings)

        def stop(_signum: int, _frame: object) -> None:
            daemon.stop()

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        daemon.run()
        return 0
    except (DistributedWorkerError, ValueError) as exc:
        message = exc.message if isinstance(exc, DistributedWorkerError) else str(exc)
        logging.getLogger(__name__).error("%s", message)
        return 2


def _lifecycle_main(action: str, values: list[str]) -> int:
    management = argparse.ArgumentParser(
        prog=f"distributedworker-agent {action}",
        description=f"{action.title()} a local background DistributedWorker Agent",
        allow_abbrev=False,
    )
    management.add_argument("--root", "-r", help="Shared queue root; defaults to DW_ROOT")
    management.add_argument("--config", type=Path, help="Optional TOML configuration path")
    management.add_argument("--worker-id", "-w")
    if action == "stop":
        management.add_argument(
            "--wait-seconds",
            type=float,
            help="Maximum wait for confirmed exit (default: wait without a deadline)",
        )
    if action == "status":
        management.add_argument("--json", "-j", action="store_true")
    if action == "logs":
        management.add_argument("--follow", "-f", action="store_true")
    if action == "start":
        agent_parser = build_parser()
        agent_parser.prog = "distributedworker-agent start"
        agent_parser.add_argument("--wait-seconds", type=float, default=30.0)
        args = agent_parser.parse_args(values)
    else:
        args = management.parse_args(values)
    try:
        root = resolve_root(args.root, config_path=args.config)
        worker_id = args.worker_id or default_worker_id()
        lifecycle = AgentLifecycle(root, worker_id)
        if action == "start":
            child_arguments = _without_wait_option(values)
            status = lifecycle.start(child_arguments, wait_seconds=args.wait_seconds)
            print(f"Agent {status.worker_id} is ONLINE (pid {status.pid})")
            print(f"Log: {status.log_path}")
            return 0
        if action == "stop":
            status = lifecycle.stop(wait_seconds=args.wait_seconds)
            print(f"Agent {status.worker_id} is {status.status}")
            return 0
        if action == "logs":
            lifecycle.print_logs(sys.stdout, follow=args.follow)
            return 0
        status = lifecycle.inspect()
        if args.json:
            print(json.dumps(status.as_dict(), ensure_ascii=False, indent=2))
        else:
            print(f"worker:  {status.worker_id}")
            print(f"status:  {status.status}")
            print(f"control: {status.control}")
            print(f"pid:     {status.pid or '-'}")
            print(f"tasks:   {len(status.active_attempt_ids)}")
            print(f"log:     {status.log_path}")
        return 0 if status.running else 1
    except (DistributedWorkerError, ValueError, OSError) as exc:
        message = exc.message if isinstance(exc, DistributedWorkerError) else str(exc)
        print(f"distributedworker-agent: {message}", file=sys.stderr)
        return 2


def _without_wait_option(values: list[str]) -> list[str]:
    result: list[str] = []
    index = 0
    while index < len(values):
        value = values[index]
        if value == "--wait-seconds":
            index += 2
            continue
        if value.startswith("--wait-seconds="):
            index += 1
            continue
        result.append(value)
        index += 1
    return result


def _comma_values(value: str) -> list[str]:
    values = [item.strip() for item in value.split(",") if item.strip()]
    if not values:
        raise ValueError("comma-separated option cannot be empty")
    return values


def _key_values(values: list[str]) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for value in values:
        key, separator, item = value.partition("=")
        if not separator or not key:
            raise ValueError(f"expected KEY=VALUE, got {value!r}")
        parsed[key] = item
    return parsed


if __name__ == "__main__":
    raise SystemExit(main())
