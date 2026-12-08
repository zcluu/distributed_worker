"""Prepare and verify a parameterized cross-host claim acceptance run."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from distributed_worker.domain.states import TaskState
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.atomic import atomic_write_json
from distributed_worker.filesystem.queue import FilesystemQueue


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def prepare(args: argparse.Namespace) -> int:
    queue = FilesystemQueue(args.root)
    task_ids = []
    for round_no in range(args.rounds):
        task = queue.submit(
            TaskSpec(
                name=f"cross-host-claim-{round_no:04d}",
                execution=ExecutionSpec(argv=["true"], cwd=str(args.root.resolve())),
            ),
            actor="acceptance-controller",
        )
        task_ids.append(str(task["task_id"]))
    args.control.mkdir(parents=True, exist_ok=True)
    atomic_write_json(args.control / "manifest.json", task_ids)
    print(json.dumps({"manifest": str(args.control / "manifest.json"), "rounds": args.rounds}))
    return 0


def verify(args: argparse.Namespace) -> int:
    queue = FilesystemQueue(args.root)
    task_ids: list[str] = _read_json(args.control / "manifest.json")
    winners: dict[str, int] = {contender: 0 for contender in args.contender}
    maximum_elapsed_ns = 0
    maximum_start_delta_seconds = 0.0
    for round_no, task_id in enumerate(task_ids):
        result_paths = [
            args.control / "results" / str(round_no) / f"{contender}.json"
            for contender in args.contender
        ]
        missing = [str(path) for path in result_paths if not path.is_file()]
        if missing:
            raise AssertionError(f"round {round_no} is missing results: {missing}")
        results = [_read_json(path) for path in result_paths]
        won = [result for result in results if result["won"]]
        if len(won) != 1:
            raise AssertionError(f"round {round_no} had {len(won)} winners: {results}")
        winner = str(won[0]["contender"])
        winners[winner] += 1
        maximum_elapsed_ns = max(
            maximum_elapsed_ns,
            *(int(result["elapsed_ns"]) for result in results),
        )
        started = [float(result["started_epoch"]) for result in results]
        start_delta = max(started) - min(started)
        maximum_start_delta_seconds = max(maximum_start_delta_seconds, start_delta)
        if start_delta > args.max_start_delta:
            raise AssertionError(
                f"round {round_no} contenders started {start_delta:.6f}s apart"
            )

        task = queue.get_task(task_id)
        attempts = queue.list_attempts(task_id)
        if task["state"] != TaskState.RUNNING.value:
            raise AssertionError(f"round {round_no} task state is {task['state']}")
        if len(attempts) != 1:
            raise AssertionError(f"round {round_no} has {len(attempts)} attempts")
        if attempts[0]["attempt_id"] != won[0]["attempt_id"]:
            raise AssertionError(f"round {round_no} winner attempt does not match queue")

    summary = {
        "contenders": args.contender,
        "exactly_one_winner_rounds": len(task_ids),
        "maximum_claim_elapsed_ns": maximum_elapsed_ns,
        "maximum_start_delta_seconds": maximum_start_delta_seconds,
        "rounds": len(task_ids),
        "winners": winners,
    }
    atomic_write_json(args.control / "summary.json", summary)
    print(json.dumps(summary, sort_keys=True))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    prepare_parser = subparsers.add_parser("prepare")
    prepare_parser.add_argument("--root", type=Path, required=True)
    prepare_parser.add_argument("--control", type=Path, required=True)
    prepare_parser.add_argument("--rounds", type=int, default=100)
    prepare_parser.set_defaults(function=prepare)

    verify_parser = subparsers.add_parser("verify")
    verify_parser.add_argument("--root", type=Path, required=True)
    verify_parser.add_argument("--control", type=Path, required=True)
    verify_parser.add_argument("--contender", action="append", required=True)
    verify_parser.add_argument("--max-start-delta", type=float, default=0.5)
    verify_parser.set_defaults(function=verify)

    args = parser.parse_args()
    if args.command == "prepare" and args.rounds < 1:
        parser.error("--rounds must be positive")
    if args.command == "verify" and (
        len(set(args.contender)) != len(args.contender) or len(args.contender) < 2
    ):
        parser.error("provide at least two unique --contender values")
    return args.function(args)


if __name__ == "__main__":
    raise SystemExit(main())
