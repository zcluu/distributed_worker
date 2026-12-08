from __future__ import annotations

import time
import uuid


def new_id(prefix: str) -> str:
    timestamp_ms = int(time.time() * 1000)
    return f"{prefix}_{timestamp_ms:013x}_{uuid.uuid4().hex}"
