from __future__ import annotations

import fcntl
import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.permissions import (
    create_shared_directory,
    open_shared_file,
)


@contextmanager
def file_lock(
    path: Path,
    *,
    timeout_seconds: float = 10,
) -> Iterator[None]:
    create_shared_directory(path.parent, parents=True, exist_ok=True)
    if path.is_dir():
        raise DistributedWorkerError(
            "LEGACY_LOCK_DIRECTORY",
            f"cannot use legacy lock directory {path}; stop older Agents and remove it",
        )
    descriptor = open_shared_file(path, os.O_RDWR)
    deadline = time.monotonic() + timeout_seconds
    acquired = False
    try:
        while True:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise DistributedWorkerError(
                        "LOCK_TIMEOUT", f"timed out waiting for file lock {path}"
                    ) from None
                time.sleep(0.02)
        yield
    finally:
        if acquired:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)
