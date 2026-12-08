from __future__ import annotations

import os
from pathlib import Path

SHARED_DIRECTORY_MODE = 0o2770
SHARED_FILE_MODE = 0o660
SHARED_PROCESS_UMASK = 0o007


def create_shared_directory(
    path: Path,
    *,
    parents: bool = False,
    exist_ok: bool = False,
) -> None:
    """Create one shared directory without letting the process umask narrow its mode."""
    if parents and not path.parent.exists():
        create_shared_directory(path.parent, parents=True, exist_ok=True)
    try:
        path.mkdir(
            mode=SHARED_DIRECTORY_MODE,
            parents=False,
            exist_ok=False,
        )
    except FileExistsError:
        if not exist_ok or not path.is_dir():
            raise
    else:
        path.chmod(SHARED_DIRECTORY_MODE)


def open_shared_file(
    path: Path,
    flags: int,
    *,
    exclusive: bool = False,
    mode: int = SHARED_FILE_MODE,
) -> int:
    """Open a shared file and apply its exact mode only when this call creates it."""
    create_flags = flags | os.O_CREAT | os.O_EXCL
    try:
        descriptor = os.open(path, create_flags, mode)
    except FileExistsError:
        if exclusive:
            raise
        return os.open(path, flags)
    try:
        os.fchmod(descriptor, mode)
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor


def create_shared_file(path: Path, *, exist_ok: bool = False) -> None:
    descriptor = open_shared_file(path, os.O_WRONLY, exclusive=not exist_ok)
    os.close(descriptor)
