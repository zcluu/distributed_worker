from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from distributed_worker.agent.cli import main as agent_main
from distributed_worker.config import resolve_root, save_root_config
from distributed_worker.domain.task_spec import TaskSpec
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry
from distributed_worker.monitoring import QueueMonitor
from distributed_worker.runner import main as runner_main
from distributed_worker.summary import build_summary, format_summary

_DELEGATED_COMMANDS = {"agent", "run", "console", "tui", "web", "api"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dw", description="DistributedWorker terminal control")
    parser.add_argument("--root", "-r", help="Shared queue root; defaults to DW_ROOT")
    subcommands = parser.add_subparsers(dest="group", required=True)

    initialize = subcommands.add_parser("init", help="Configure and verify a shared queue")
    initialize.add_argument(
        "--root", "-r", help="Shared queue root visible on every server"
    )
    initialize.add_argument("--config", type=Path, help="Configuration file to write")
    initialize.add_argument("--force", "-f", action="store_true", help="Replace existing config")
    initialize.add_argument(
        "--max-clock-skew-seconds",
        "-k",
        type=float,
        default=5.0,
        help="Maximum local/shared-storage clock skew allowed",
    )

    subcommands.add_parser("agent", help="Run a worker Agent on this server", add_help=False)
    subcommands.add_parser("run", help="Submit a command and follow its logs", add_help=False)
    subcommands.add_parser("console", help="Open the terminal user interface", add_help=False)
    subcommands.add_parser("web", help="Start the optional Web console", add_help=False)

    task = subcommands.add_parser("task", help="Inspect and control tasks")
    task_commands = task.add_subparsers(dest="action", required=True)
    task_list = task_commands.add_parser("list")
    task_list.add_argument("--project", "-p")
    task_list.add_argument("--state")
    task_list.add_argument("--limit", "-l", type=int, default=100)
    task_list.add_argument("--json", "-j", action="store_true")
    task_show = task_commands.add_parser("show")
    task_show.add_argument("task_id")
    task_show.add_argument("--json", "-j", action="store_true")
    task_logs = task_commands.add_parser("logs")
    task_logs.add_argument("task_id")
    task_logs.add_argument("--follow", "-f", action="store_true")
    task_logs.add_argument("--stream", choices=["stdout", "stderr", "agent"], default="stdout")
    task_logs.add_argument("--attempt-id")
    task_cancel = task_commands.add_parser("cancel")
    task_cancel.add_argument("task_id")
    task_cancel.add_argument("--reason", default="")
    task_retry = task_commands.add_parser("retry")
    task_retry.add_argument("task_id")
    task_submit = task_commands.add_parser("submit")
    task_submit.add_argument("spec", type=Path)
    task_submit.add_argument("--detach", "-d", action="store_true")

    worker = subcommands.add_parser("worker", help="Inspect workers")
    worker_commands = worker.add_subparsers(dest="action", required=True)
    worker_list = worker_commands.add_parser("list")
    worker_list.add_argument("--json", "-j", action="store_true")
    worker_show = worker_commands.add_parser("show")
    worker_show.add_argument("worker_id")
    worker_control = worker_commands.add_parser("control")
    worker_control.add_argument("worker_id")
    worker_control.add_argument("state", choices=["run", "drain", "stop"])
    worker_control.add_argument("--reason", default="")

    queue = subcommands.add_parser("queue", help="Inspect the shared queue")
    queue_commands = queue.add_subparsers(dest="action", required=True)
    queue_doctor = queue_commands.add_parser("doctor")
    queue_doctor.add_argument(
        "--max-clock-skew-seconds",
        "-k",
        type=float,
        default=5.0,
        help="Maximum local/shared-storage clock skew allowed",
    )

    events = subcommands.add_parser("events", help="Show recent immutable events")
    events.add_argument("--limit", type=int, default=100)
    summary = subcommands.add_parser("summary", help="Show queue and Worker capacity summary")
    summary.add_argument("--json", "-j", action="store_true")
    return parser


def app(argv: list[str] | None = None) -> int:
    values = list(sys.argv[1:] if argv is None else argv)
    try:
        root, values = _extract_root_arguments(values)
    except ValueError as exc:
        print(f"dw: {exc}", file=sys.stderr)
        return 2
    delegated = _delegated_arguments(values)
    if delegated is not None:
        command, arguments = delegated
        if root is not None:
            if command == "agent" and arguments and arguments[0] in {
                "start",
                "stop",
                "status",
                "logs",
            }:
                arguments = [arguments[0], "--root", root, *arguments[1:]]
            else:
                arguments = ["--root", root, *arguments]
        if command == "run":
            return runner_main(arguments)
        if command == "agent":
            return agent_main(arguments)
        if command in {"api", "web"}:
            from distributed_worker.server_cli import main as api_main

            return api_main(arguments)
        try:
            from distributed_worker.tui.cli import main as tui_main
        except ImportError:
            print(
                "dw: TUI dependencies are not installed; install distributed-worker[tui]",
                file=sys.stderr,
            )
            return 2
        return tui_main(arguments)
    args = build_parser().parse_args(values)
    if root is not None:
        args.root = root
    try:
        if args.group == "init":
            return _init_command(args)
        root_path = resolve_root(args.root)
        queue = FilesystemQueue(root_path, create=False)
        if args.group == "task":
            return _task_command(queue, args)
        if args.group == "worker":
            return _worker_command(root_path, args)
        if args.group == "queue" and args.action == "doctor":
            result = queue.doctor(max_clock_skew_seconds=args.max_clock_skew_seconds)
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0 if result["ok"] else 2
        if args.group == "events":
            print(json.dumps(queue.events.list(limit=args.limit), ensure_ascii=False, indent=2))
            return 0
        if args.group == "summary":
            summary = build_summary(root_path)
            if args.json:
                print(json.dumps(summary, ensure_ascii=False, indent=2))
            else:
                print(format_summary(summary))
            return 0
        raise ValueError("unknown command")
    except (DistributedWorkerError, ValueError, OSError) as exc:
        message = exc.message if isinstance(exc, DistributedWorkerError) else str(exc)
        print(f"dw: {message}", file=sys.stderr)
        return 2


def _delegated_arguments(values: list[str]) -> tuple[str, list[str]] | None:
    if not values or values[0] not in _DELEGATED_COMMANDS:
        return None
    return values[0], values[1:]


def _extract_root_arguments(values: list[str]) -> tuple[str | None, list[str]]:
    roots: list[str] = []
    remainder: list[str] = []
    index = 0
    while index < len(values):
        value = values[index]
        if value == "--":
            remainder.extend(values[index:])
            break
        if value in {"--root", "-r"}:
            if index + 1 >= len(values):
                raise ValueError(f"argument {value}: expected one argument")
            roots.append(values[index + 1])
            index += 2
            continue
        if value.startswith("--root="):
            root = value.partition("=")[2]
            if not root:
                raise ValueError("argument --root: expected one argument")
            roots.append(root)
            index += 1
            continue
        remainder.append(value)
        index += 1

    distinct_roots = list(dict.fromkeys(roots))
    if len(distinct_roots) > 1:
        raise ValueError("conflicting --root values were provided")
    return (distinct_roots[0] if distinct_roots else None), remainder


def _init_command(args: argparse.Namespace) -> int:
    if args.root is None:
        raise DistributedWorkerError(
            "ROOT_REQUIRED", "pass --root to select the shared queue directory"
        )
    root = Path(args.root).expanduser().resolve()
    queue = FilesystemQueue(root, create=True)
    doctor = queue.doctor(max_clock_skew_seconds=args.max_clock_skew_seconds)
    if not doctor["ok"]:
        raise DistributedWorkerError(
            "QUEUE_DOCTOR_FAILED", f"shared filesystem checks failed for {root}"
        )
    config_path = save_root_config(root, path=args.config, overwrite=args.force)
    print(f"Shared queue: {root}")
    print(f"Configuration: {config_path}")
    print("Filesystem checks: passed")
    return 0


def _task_command(queue: FilesystemQueue, args: argparse.Namespace) -> int:
    if args.action == "list":
        items = queue.list_tasks(project=args.project, state=args.state, limit=args.limit)
        if args.json:
            print(json.dumps(items, ensure_ascii=False, indent=2))
        else:
            _print_task_table(items)
        return 0
    if args.action == "show":
        item = queue.get_task(args.task_id)
        if args.json:
            print(json.dumps(item, ensure_ascii=False, indent=2))
        else:
            _print_task(item)
        return 0
    if args.action == "logs":
        if args.follow:
            for stream, data in queue.follow_logs(args.task_id, streams=(args.stream,)):
                destination = sys.stderr if stream == "stderr" else sys.stdout
                destination.write(data)
                destination.flush()
        else:
            page = queue.read_log(
                args.task_id,
                attempt_id=args.attempt_id,
                stream=args.stream,
                limit_bytes=1_048_576,
            )
            print(page["data"], end="")
        return 0
    if args.action == "cancel":
        item = queue.cancel_task(args.task_id, reason=args.reason)
        print(f"{args.task_id}: {item['state']}")
        return 0
    if args.action == "retry":
        item = queue.retry_task(args.task_id)
        print(f"{args.task_id}: {item['state']}")
        return 0
    if args.action == "submit":
        payload = json.loads(args.spec.read_text(encoding="utf-8"))
        spec = TaskSpec.model_validate(payload)
        item = queue.submit(spec)
        task_id = str(item["task_id"])
        print(task_id)
        if not args.detach:
            for stream, data in queue.follow_logs(task_id):
                destination = sys.stdout if stream == "stdout" else sys.stderr
                destination.write(data)
                destination.flush()
        return 0
    raise ValueError("unknown task action")


def _worker_command(root: Path, args: argparse.Namespace) -> int:
    registry = WorkerRegistry(root, create=False)
    if args.action == "control":
        control = registry.set_control(
            args.worker_id,
            args.state,
            actor="cli",
            reason=args.reason,
        )
        print(json.dumps(control.model_dump(mode="json"), ensure_ascii=False, indent=2))
        return 0
    workers = QueueMonitor(root).list_workers()
    if args.action == "list":
        if args.json:
            print(json.dumps(workers, ensure_ascii=False, indent=2))
        else:
            print(f"{'WORKER':<42} {'STATUS':<12} {'HOST':<24} {'ACTIVE':>6} TASKS")
            for worker in workers:
                registration = worker.get("registration") or {}
                heartbeat = worker.get("heartbeat") or {}
                active = heartbeat.get("active_attempt_ids") or []
                active_tasks = worker.get("active_tasks") or []
                task_names = ", ".join(str(task.get("task_name", "")) for task in active_tasks)
                print(
                    f"{str(worker['worker_id']):<42} {str(worker['status']):<12} "
                    f"{str(registration.get('hostname', '')):<24} {len(active):>6} {task_names}"
                )
        return 0
    if args.action == "show":
        item = next(
            (worker for worker in workers if worker.get("worker_id") == args.worker_id), None
        )
        if item is None:
            raise ValueError(f"worker not found: {args.worker_id}")
        print(json.dumps(item, ensure_ascii=False, indent=2))
        return 0
    raise ValueError("unknown worker action")


def _print_task_table(items: list[dict[str, Any]]) -> None:
    print(f"{'TASK':<48} {'STATE':<12} {'PROJECT':<18} {'NAME'}")
    for item in items:
        print(
            f"{str(item['task_id']):<48} {str(item['state']):<12} "
            f"{str(item['project']):<18} {item['name']}"
        )


def _print_task(item: dict[str, Any]) -> None:
    state = item["state_record"]
    spec = item["spec"]
    execution = spec["execution"]
    print(f"task:      {item['task_id']}")
    print(f"state:     {item['state']}")
    print(f"name:      {item['name']}")
    print(f"project:   {item['project']}")
    print(f"cwd:       {execution['cwd']}")
    print(f"command:   {json.dumps(execution['argv'], ensure_ascii=False)}")
    print(f"attempts:  {state['attempt_count']}")
    print(f"current:   {state['current_attempt_id'] or '-'}")
    print(f"winner:    {state['winning_attempt_id'] or '-'}")
    if state.get("last_failure_reason"):
        print(f"failure:   {state['last_failure_reason']}: {state['last_error']}")
    attempts = item.get("attempts") or []
    if attempts:
        latest = attempts[-1]
        print(f"stdout:    {latest['stdout_path']}")
        print(f"stderr:    {latest['stderr_path']}")
        print(f"output:    {latest['output_dir']}")


if __name__ == "__main__":
    raise SystemExit(app())
