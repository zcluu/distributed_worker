"""Small cross-host flock probe for manual NFS acceptance testing.

This helper intentionally uses only APIs available in Python 3.6 so it can run
on older worker hosts without installing DistributedWorker.
"""

import argparse
import errno
import fcntl
import json
import os
import socket
import sys
import time


def _atomic_json(path, payload):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    temporary = f"{path}.{os.getpid()}.tmp"
    with open(temporary, "w") as stream:
        json.dump(payload, stream, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _acquire(descriptor, timeout):
    deadline = time.monotonic() + timeout
    while True:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.02)


def _open_lock(path):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    return os.open(path, os.O_RDWR | os.O_CREAT, 0o660)


def hold(args):
    descriptor = _open_lock(args.path)
    acquired = _acquire(descriptor, args.timeout)
    if not acquired:
        print("LOCK_TIMEOUT")
        return 2
    _atomic_json(
        args.ready,
        {
            "acquired_epoch": time.time(),
            "hostname": socket.gethostname(),
            "pid": os.getpid(),
        },
    )
    print("LOCK_ACQUIRED", flush=True)
    try:
        deadline = time.monotonic() + args.max_hold
        while not os.path.exists(args.release):
            if time.monotonic() >= deadline:
                print("HOLD_TIMEOUT", file=sys.stderr)
                return 3
            time.sleep(0.05)
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)
    print("LOCK_RELEASED")
    return 0


def try_lock(args):
    descriptor = _open_lock(args.path)
    try:
        acquired = _acquire(descriptor, args.timeout)
        if not acquired:
            print("LOCK_TIMEOUT")
            return 2
        print("LOCK_ACQUIRED")
        return 0
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)


def main():
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command")

    hold_parser = subparsers.add_parser("hold")
    hold_parser.add_argument("--path", required=True)
    hold_parser.add_argument("--ready", required=True)
    hold_parser.add_argument("--release", required=True)
    hold_parser.add_argument("--timeout", type=float, default=5.0)
    hold_parser.add_argument("--max-hold", type=float, default=60.0)
    hold_parser.set_defaults(function=hold)

    try_parser = subparsers.add_parser("try")
    try_parser.add_argument("--path", required=True)
    try_parser.add_argument("--timeout", type=float, default=1.0)
    try_parser.set_defaults(function=try_lock)

    args = parser.parse_args()
    if not hasattr(args, "function"):
        parser.error("a command is required")
    return args.function(args)


if __name__ == "__main__":
    sys.exit(main())
