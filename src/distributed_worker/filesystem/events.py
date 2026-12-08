from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from distributed_worker.filesystem.atomic import atomic_write_json, read_json
from distributed_worker.filesystem.ids import new_id
from distributed_worker.filesystem.permissions import create_shared_directory


class EventStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def append(
        self,
        event_type: str,
        entity_type: str,
        entity_id: str,
        payload: dict[str, Any] | None = None,
        *,
        actor: str,
    ) -> dict[str, Any]:
        now = datetime.now(UTC)
        event_id = new_id("evt")
        event = {
            "schema_version": "distributedworker.event/v1",
            "event_id": event_id,
            "event_type": event_type,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "payload": payload or {},
            "actor": actor,
            "created_at": now.isoformat().replace("+00:00", "Z"),
            "created_epoch": now.timestamp(),
        }
        day = self.root / now.date().isoformat()
        create_shared_directory(day, exist_ok=True)
        atomic_write_json(day / f"{event_id}.json", event)
        return event

    def list(self, *, limit: int = 200) -> list[dict[str, Any]]:
        paths = sorted(self.root.glob("*/*.json"), reverse=True)[:limit]
        return [read_json(path) for path in reversed(paths)]
