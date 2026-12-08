from __future__ import annotations

import json
import os
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any

from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.permissions import (
    SHARED_FILE_MODE,
    create_shared_directory,
    open_shared_file,
)


def atomic_write_json(path: Path, payload: dict[str, Any], *, mode: int = 0o660) -> None:
    encoded = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    atomic_write_text(path, encoded, mode=mode)


def atomic_write_text(path: Path, value: str, *, mode: int = 0o660) -> None:
    if mode == SHARED_FILE_MODE:
        create_shared_directory(path.parent, parents=True, exist_ok=True)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        descriptor = open_shared_file(
            temporary,
            os.O_WRONLY,
            exclusive=True,
            mode=mode,
        )
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            output.write(value)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        with suppress(FileNotFoundError):
            temporary.unlink()


def read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise DistributedWorkerError(
            "CORRUPT_JSON",
            f"cannot read valid JSON from {path}: {exc}",
            details={"path": str(path)},
        ) from exc
    if not isinstance(value, dict):
        raise DistributedWorkerError(
            "CORRUPT_JSON", f"JSON document is not an object: {path}", details={"path": str(path)}
        )
    return value


def try_read_json(path: Path) -> dict[str, Any] | None:
    try:
        return read_json(path)
    except FileNotFoundError:
        return None
