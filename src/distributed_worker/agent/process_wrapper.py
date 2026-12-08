from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from contextlib import suppress
from pathlib import Path

import psutil

from distributed_worker.filesystem.atomic import atomic_write_json
from distributed_worker.filesystem.permissions import SHARED_PROCESS_UMASK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--status-path", type=Path, required=True)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--attempt-no", type=int, required=True)
    parser.add_argument("--claim-token-hash", required=True)
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--parent-create-time", type=float, required=True)
    parser.add_argument("--watchdog-seconds", type=float, required=True)
    parser.add_argument("--watchdog-fd", type=int)
    parser.add_argument("--launch-fd", type=int)
    parser.add_argument(
        "--terminate-grace-seconds",
        type=float,
        required=True,
        help="Orphan cleanup grace after the Agent process disappears",
    )
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    command = list(args.command)
    if command and command[0] == "--":
        command.pop(0)
    if not command:
        _write_status(
            args,
            exit_code=127,
            launch_error="command is empty",
            command_started=False,
            supervision_lost=False,
        )
        return 127
    if args.watchdog_fd is not None:
        os.set_blocking(args.watchdog_fd, False)
    if args.launch_fd is not None:
        authorized = _wait_for_launch_authorization(args)
        os.close(args.launch_fd)
        if not authorized:
            if args.watchdog_fd is not None:
                os.close(args.watchdog_fd)
            _write_status(
                args,
                exit_code=125,
                launch_error="",
                command_started=False,
                supervision_lost=True,
            )
            return 125
    try:
        child = subprocess.Popen(
            command,
            start_new_session=False,
            umask=SHARED_PROCESS_UMASK,
        )
    except OSError as exc:
        if args.watchdog_fd is not None:
            os.close(args.watchdog_fd)
        _write_status(
            args,
            exit_code=127,
            launch_error=str(exc),
            command_started=False,
            supervision_lost=False,
        )
        return 127

    def keep_wrapper_alive(_signum: int, _frame: object) -> None:
        return

    signal.signal(signal.SIGTERM, keep_wrapper_alive)
    signal.signal(signal.SIGINT, keep_wrapper_alive)

    last_watchdog_pulse = time.monotonic()
    parent_missing_since: float | None = None
    termination_started: float | None = None
    supervision_lost = False
    try:
        while child.poll() is None:
            now = time.monotonic()
            watchdog_eof = False
            if args.watchdog_fd is not None:
                received_pulse, watchdog_eof = _drain_watchdog(args.watchdog_fd)
                if received_pulse:
                    last_watchdog_pulse = now

            if _process_matches(args.parent_pid, args.parent_create_time):
                parent_missing_since = None
            else:
                parent_missing_since = parent_missing_since or now

            parent_timed_out = (
                parent_missing_since is not None
                and now - parent_missing_since >= args.watchdog_seconds
            )
            watchdog_timed_out = (
                args.watchdog_fd is not None
                and now - last_watchdog_pulse >= args.watchdog_seconds
            )
            if watchdog_eof or watchdog_timed_out or parent_timed_out:
                supervision_lost = True
                if termination_started is None:
                    termination_started = now
                    _signal_group(signal.SIGTERM)
                elif now - termination_started >= args.terminate_grace_seconds:
                    _signal_group(signal.SIGKILL)
            time.sleep(0.2)
    finally:
        if args.watchdog_fd is not None:
            os.close(args.watchdog_fd)

    exit_code = int(child.returncode)
    _write_status(
        args,
        exit_code=exit_code,
        launch_error="",
        command_started=True,
        supervision_lost=supervision_lost,
    )
    return _shell_exit_code(exit_code)


def _write_status(
    args: argparse.Namespace,
    *,
    exit_code: int,
    launch_error: str,
    command_started: bool,
    supervision_lost: bool,
) -> None:
    atomic_write_json(
        args.status_path,
        {
            "schema_version": "distributedworker.process-status/v1",
            "task_id": args.task_id,
            "attempt_id": args.attempt_id,
            "attempt_no": args.attempt_no,
            "claim_token_hash": args.claim_token_hash,
            "command_started": command_started,
            "exit_code": exit_code,
            "launch_error": launch_error,
            "supervision_lost": supervision_lost,
            "finished_epoch": time.time(),
        },
    )


def _wait_for_launch_authorization(args: argparse.Namespace) -> bool:
    os.set_blocking(args.launch_fd, False)
    parent_missing_since: float | None = None
    while True:
        try:
            authorization = os.read(args.launch_fd, 1)
        except BlockingIOError:
            authorization = None
        except OSError:
            return False
        if authorization == b"\x01":
            return True
        if authorization == b"":
            return False

        now = time.monotonic()
        if args.watchdog_fd is not None:
            _received_pulse, watchdog_eof = _drain_watchdog(args.watchdog_fd)
            if watchdog_eof:
                return False
        if _process_matches(args.parent_pid, args.parent_create_time):
            parent_missing_since = None
        else:
            parent_missing_since = parent_missing_since or now
        # The launch handshake may legitimately outlast the watchdog interval:
        # the Agent commits durable claim and start state before authorizing the
        # child, and that write can block on a shared filesystem. A missing
        # pulse is not supervision loss while the parent is alive; only a closed
        # pipe or a vanished parent aborts the handshake here. Heartbeat misses
        # are still enforced once the child is running.
        if (
            parent_missing_since is not None
            and now - parent_missing_since >= args.watchdog_seconds
        ):
            return False
        time.sleep(min(0.05, max(0.01, args.watchdog_seconds / 4)))


def _process_matches(pid: int, create_time: float) -> bool:
    try:
        return abs(psutil.Process(pid).create_time() - create_time) < 0.01
    except (psutil.Error, OSError):
        return False


def _drain_watchdog(fd: int) -> tuple[bool, bool]:
    received = False
    while True:
        try:
            chunk = os.read(fd, 4096)
        except BlockingIOError:
            return received, False
        except OSError:
            return received, True
        if not chunk:
            return received, True
        received = True


def _signal_group(signum: signal.Signals) -> None:
    with suppress(ProcessLookupError):
        os.killpg(os.getpgrp(), signum)


def _shell_exit_code(exit_code: int) -> int:
    return exit_code if exit_code >= 0 else 128 + abs(exit_code)


if __name__ == "__main__":
    sys.exit(main())
