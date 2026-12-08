from __future__ import annotations

from typing import Any


class DistributedWorkerError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.details = details or {}


class NotFoundError(DistributedWorkerError):
    def __init__(self, entity: str, entity_id: str) -> None:
        super().__init__(
            "NOT_FOUND",
            f"{entity} not found: {entity_id}",
            status_code=404,
            details={"entity": entity, "id": entity_id},
        )


class ConflictError(DistributedWorkerError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(code, message, status_code=409)
