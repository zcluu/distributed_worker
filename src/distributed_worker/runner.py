from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from distributed_worker.config import resolve_root
from distributed_worker.domain.states import FailureReason, TaskState
from distributed_worker.domain.task_spec import (
    ExecutionSpec,
    ResourceSpec,
    ResultChecks,
    ResultSpec,
    RetrySpec,
    TaskSpec,
)
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.units import parse_capacity_mib, parse_duration_seconds


def build_parser() -> argparse.ArgumentParser:
    failure_reasons = [reason.value for reason in FailureReason]
    parser = argparse.ArgumentParser(
        prog="dw-run",
        description="Submit a command to the shared DistributedWorker queue and follow its logs",
        allow_abbrev=False,
        epilog=(
            "Use '--' before the real command. Example: dw-run --gpu -- "
            "python train.py --epochs 100"
        ),
    )
    parser.add_argument("--root", "-r", help="Shared queue root; defaults to DW_ROOT")
    parser.add_argument("--name", "-n", help="Human-readable task name")
    parser.add_argument("--project", "-p", default="default")
    parser.add_argument("--queue", "-q", default="default")
    parser.add_argument(
        "--cwd", "-C", help="Absolute shared execution directory (default: current directory)"
    )
    parser.add_argument(
        "--gpu",
        "-g",
        action="store_true",
        help="Reserve one GPU for this process",
    )
    parser.add_argument("--gpu-memory", "-m", help="Minimum free GPU memory")
    parser.add_argument("--gpu-model", action="append", default=[])
    parser.add_argument("--gpu-shared", action="store_true", help="Allow non-exclusive GPU use")
    parser.add_argument("--gpu-max-utilization", type=int)
    parser.add_argument("--cpu", "-c", type=int, default=1, help="CPU cores to reserve")
    parser.add_argument("--ram", "-M", default="1GiB", help="RAM to reserve")
    parser.add_argument("--priority", "-P", type=int, default=0)
    parser.add_argument(
        "--timeout", "-t", default="0s", help="Execution timeout, e.g. 30m or 2h"
    )
    parser.add_argument("--terminate-grace", default="30s")
    parser.add_argument("--max-attempts", "-a", type=int, default=2)
    parser.add_argument("--retry-delay", default="30s")
    parser.add_argument("--retry-backoff", type=float, default=2.0)
    parser.add_argument("--retry-max-delay", default="15m")
    parser.add_argument("--env", "-e", action="append", default=[], metavar="KEY=VALUE")
    parser.add_argument("--label", "-l", action="append", default=[], metavar="KEY=VALUE")
    parser.add_argument(
        "--require-worker-label",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Require a matching Worker label; repeat for multiple labels",
    )
    parser.add_argument(
        "--forbid-worker",
        action="append",
        default=[],
        metavar="WORKER_ID",
        help="Prevent this task from running on a Worker; repeat as needed",
    )
    parser.add_argument(
        "--retry-on",
        action="append",
        choices=[*failure_reasons, "none"],
        metavar="REASON",
        help="Replace retry failure reasons; repeat, or use 'none'",
    )
    parser.add_argument(
        "--prefer-different-worker-on",
        action="append",
        choices=[*failure_reasons, "none"],
        metavar="REASON",
        help="Replace failure reasons that avoid the previous Worker; repeat, or use 'none'",
    )
    parser.add_argument("--result-path")
    parser.add_argument("--result-format", choices=["json", "file", "none"])
    parser.add_argument("--result-optional", action="store_true")
    parser.add_argument(
        "--result-equals",
        action="append",
        default=[],
        metavar="PATH=JSON",
        help="Require a dotted JSON result field to equal a JSON value; repeat as needed",
    )
    parser.add_argument(
        "--result-nonempty",
        action="append",
        default=[],
        metavar="PATH",
        help="Require a dotted JSON result field to be nonempty; repeat as needed",
    )
    parser.add_argument(
        "--detach", "-d", action="store_true", help="Submit and return immediately"
    )
    parser.add_argument(
        "--json", "-j", action="store_true", help="Print machine-readable submission data"
    )
    parser.add_argument("--cancel-on-interrupt", action="store_true")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser


def main(argv: list[str] | None = None) -> int:
    values = list(sys.argv[1:] if argv is None else argv)
    try:
        boundary = values.index("--") if "--" in values else len(values)
        if any(value in {"-h", "--help"} for value in values[:boundary]):
            build_parser().print_help()
            return 0
        if "--" not in values:
            raise ValueError("command must follow '--'")
        args = build_parser().parse_args(values)
        command = list(args.command)
        if not command or command.pop(0) != "--":
            raise ValueError("command must follow '--'")
        if not command:
            raise ValueError("a command is required after '--'")
        if args.json and not args.detach:
            raise ValueError("--json requires --detach")
        gpu_only_requested = (
            args.gpu_memory is not None
            or bool(args.gpu_model)
            or args.gpu_shared
            or args.gpu_max_utilization is not None
        )
        if not args.gpu and gpu_only_requested:
            raise ValueError("each GPU-specific option requires --gpu")
        cwd = Path(args.cwd).expanduser().resolve() if args.cwd else Path.cwd().resolve()
        if not cwd.is_dir():
            raise ValueError(f"cwd does not exist or is not a directory: {cwd}")
        gpu_count = 1 if args.gpu else 0
        result = _result_spec(
            args.result_path,
            args.result_format,
            args.result_optional,
            equals=args.result_equals,
            nonempty=args.result_nonempty,
        )
        retry_defaults = RetrySpec()
        spec = TaskSpec(
            name=args.name or _default_name(command),
            project=args.project,
            queue=args.queue,
            priority=args.priority,
            labels=_key_values(args.label),
            execution=ExecutionSpec(
                argv=command,
                cwd=str(cwd),
                env=_key_values(args.env),
                timeout_seconds=parse_duration_seconds(args.timeout),
                terminate_grace_seconds=parse_duration_seconds(args.terminate_grace),
            ),
            resources=ResourceSpec(
                gpu_count=gpu_count,
                gpu_memory_min_mib=(
                    parse_capacity_mib(args.gpu_memory, allow_zero=True)
                    if gpu_count > 0 and args.gpu_memory is not None
                    else 0
                ),
                gpu_exclusive=not args.gpu_shared,
                gpu_models=list(args.gpu_model),
                gpu_max_utilization_percent=(
                    args.gpu_max_utilization
                    if args.gpu_max_utilization is not None
                    else 20
                ),
                cpu_cores=args.cpu,
                ram_mib=parse_capacity_mib(args.ram),
                required_worker_labels=_key_values(args.require_worker_label),
                forbidden_worker_ids=list(args.forbid_worker),
            ),
            retry=RetrySpec(
                max_attempts=args.max_attempts,
                initial_delay_seconds=parse_duration_seconds(args.retry_delay),
                backoff_multiplier=args.retry_backoff,
                max_delay_seconds=parse_duration_seconds(args.retry_max_delay),
                retry_on=_failure_reasons(args.retry_on, retry_defaults.retry_on),
                prefer_different_worker_on=_failure_reasons(
                    args.prefer_different_worker_on,
                    retry_defaults.prefer_different_worker_on,
                ),
            ),
            result=result,
        )
        queue = FilesystemQueue(resolve_root(args.root), create=False)
        submitted = queue.submit(spec, actor=f"cli:{os.getpid()}")
        task_id = str(submitted["task_id"])
        if args.json:
            print(json.dumps(submitted, ensure_ascii=False, indent=2))
        else:
            print(f"submitted {task_id}")
            print(f"cwd: {cwd}")
            print(f"command: {_format_argv(command)}")
        if args.detach:
            return 0
        try:
            for stream, data in queue.follow_logs(task_id):
                destination = sys.stdout if stream == "stdout" else sys.stderr
                destination.write(data)
                destination.flush()
        except KeyboardInterrupt:
            if args.cancel_on_interrupt:
                queue.cancel_task(task_id, reason="submitter interrupted")
                print(f"\ncancellation requested for {task_id}", file=sys.stderr)
            else:
                print(f"\ntask continues in background: {task_id}", file=sys.stderr)
            return 130
        final = queue.get_task(task_id)
        if not args.json:
            print(f"task {task_id}: {final['state']}")
        return _task_exit_code(final)
    except (DistributedWorkerError, OSError, ValueError) as exc:
        message = exc.message if isinstance(exc, DistributedWorkerError) else str(exc)
        print(f"dw-run: {message}", file=sys.stderr)
        return 2


def _result_spec(
    path: str | None,
    format_name: str | None,
    optional: bool,
    *,
    equals: list[str] | None = None,
    nonempty: list[str] | None = None,
) -> ResultSpec:
    equality_checks = _json_key_values(equals or [])
    nonempty_checks = list(dict.fromkeys(nonempty or []))
    has_checks = bool(equality_checks or nonempty_checks)
    if path is None and format_name in {None, "none"} and not has_checks:
        return ResultSpec()
    if format_name == "none":
        if path is not None or has_checks:
            raise ValueError(
                "--result-format none cannot be combined with a result path or checks"
            )
        return ResultSpec()
    result_path = path or "{output_dir}/result.json"
    selected_format = format_name or (
        "json" if result_path.endswith(".json") or has_checks else "file"
    )
    if has_checks and selected_format != "json":
        raise ValueError("--result-equals and --result-nonempty require --result-format json")
    return ResultSpec(
        path=result_path,
        format=selected_format,
        required=not optional,
        checks=ResultChecks(equals=equality_checks, nonempty=nonempty_checks),
    )


def _default_name(command: list[str]) -> str:
    executable = Path(command[0]).name or "task"
    if executable.startswith("python"):
        index = 1
        while index < len(command):
            value = command[index]
            if value == "-m" and index + 1 < len(command):
                return command[index + 1][:256]
            if value == "-c":
                break
            if value in {"-W", "-X", "--check-hash-based-pycs"}:
                index += 2
                continue
            if value == "--":
                index += 1
                if index < len(command):
                    return (Path(command[index]).name or executable)[:256]
                break
            if not value.startswith("-"):
                return (Path(value).name or executable)[:256]
            index += 1
    return executable[:256]


def _key_values(values: list[str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for value in values:
        key, separator, item = value.partition("=")
        if not separator or not key:
            raise ValueError(f"expected KEY=VALUE, got {value!r}")
        result[key] = item
    return result


def _json_key_values(values: list[str]) -> dict[str, object]:
    result: dict[str, object] = {}
    for value in values:
        key, separator, item = value.partition("=")
        if not separator or not key:
            raise ValueError(f"expected PATH=JSON, got {value!r}")
        try:
            result[key] = json.loads(item, parse_constant=_reject_nonfinite_json)
        except (json.JSONDecodeError, ValueError) as exc:
            raise ValueError(f"invalid JSON value for result field {key!r}: {exc}") from exc
    return result


def _failure_reasons(
    values: list[str] | None,
    defaults: list[FailureReason],
) -> list[FailureReason]:
    if values is None:
        return list(defaults)
    if "none" in values:
        if len(values) != 1:
            raise ValueError("'none' cannot be combined with other failure reasons")
        return []
    return [FailureReason(value) for value in values]


def _reject_nonfinite_json(value: str) -> object:
    raise ValueError(f"non-standard JSON constant is not allowed: {value}")


def _format_argv(argv: list[str]) -> str:
    import shlex

    return shlex.join(argv)


def _task_exit_code(task: dict[str, object]) -> int:
    state = TaskState(str(task["state"]))
    if state == TaskState.SUCCEEDED:
        return 0
    if state == TaskState.CANCELLED:
        return 130
    attempts = task.get("attempts")
    if isinstance(attempts, list) and attempts:
        latest = attempts[-1]
        if isinstance(latest, dict):
            exit_code = latest.get("exit_code")
            if isinstance(exit_code, int) and 1 <= exit_code <= 255:
                return exit_code
            if isinstance(exit_code, int) and -127 <= exit_code < 0:
                return 128 + abs(exit_code)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
