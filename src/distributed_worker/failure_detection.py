from __future__ import annotations

from pathlib import Path


def stderr_mentions_oom(path: Path) -> bool:
    try:
        with path.open("rb") as source:
            source.seek(max(0, path.stat().st_size - 256_000))
            text = source.read().decode("utf-8", errors="ignore").lower()
    except OSError:
        return False
    indicators = ("out of memory", "cuda error: out of memory", "cudnn_status_alloc_failed")
    return any(indicator in text for indicator in indicators)
