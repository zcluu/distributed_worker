from __future__ import annotations

import asyncio
import json
import os
import secrets
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, Header, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict

from distributed_worker import __version__
from distributed_worker.config import APISettings
from distributed_worker.domain.states import TaskState
from distributed_worker.domain.task_spec import TaskSpec
from distributed_worker.errors import DistributedWorkerError, NotFoundError
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry
from distributed_worker.monitoring import QueueMonitor


class ActionBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = ""


class WorkerControlBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    desired_state: Literal["RUN", "DRAIN", "STOP"]
    reason: str = ""


def require_principal(
    request: Request,
    authorization: str | None = Header(default=None),
) -> str:
    settings: APISettings = request.app.state.settings
    if settings.token is None:
        return "api:local"
    if not authorization or not authorization.startswith("Bearer "):
        raise DistributedWorkerError(
            "UNAUTHENTICATED", "a Bearer token is required", status_code=401
        )
    supplied = authorization.removeprefix("Bearer ").strip()
    if not secrets.compare_digest(supplied, settings.token):
        raise DistributedWorkerError(
            "UNAUTHENTICATED", "Bearer token is invalid", status_code=401
        )
    return "api:token"


APIPrincipal = Annotated[str, Depends(require_principal)]


def _discover_web_dist(configured: Path | None) -> Path | None:
    if configured is not None:
        candidates = [configured]
    elif value := os.environ.get("DW_WEB_DIST"):
        candidates = [Path(value)]
    else:
        package_root = Path(__file__).resolve().parents[1]
        project_root = Path(__file__).resolve().parents[3]
        candidates = [
            Path(__file__).resolve().parent / "static",
            package_root / "web" / "dist",
            project_root / "web" / "dist",
        ]

    for candidate in candidates:
        try:
            resolved = candidate.expanduser().resolve()
        except (OSError, RuntimeError):
            continue
        if resolved.is_dir() and (resolved / "index.html").is_file():
            return resolved
    return None


def _static_file(web_dist: Path, requested_path: str) -> Path | None:
    try:
        candidate = (web_dist / requested_path).resolve()
        candidate.relative_to(web_dist)
    except (OSError, RuntimeError, ValueError):
        return None
    return candidate


def create_app(settings: APISettings, *, web_dist: Path | None = None) -> FastAPI:
    queue = FilesystemQueue(settings.root, create=False)
    workers = WorkerRegistry(settings.root, create=False)
    monitor = QueueMonitor(settings.root, queue=queue, worker_registry=workers)
    resolved_web_dist = _discover_web_dist(web_dist)
    app = FastAPI(
        title="DistributedWorker Filesystem API",
        description="Optional HTTP view over a shared DistributedWorker queue",
        version=__version__,
        openapi_url="/api/v1/openapi.json",
        docs_url="/api/v1/docs",
        redoc_url=None,
    )
    app.state.settings = settings
    app.state.queue = queue
    app.state.web_dist = resolved_web_dist

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next: Any) -> Response:
        request_id = request.headers.get("X-Request-ID") or f"req_{uuid.uuid4().hex}"
        request.state.request_id = request_id
        response: Response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response

    @app.exception_handler(DistributedWorkerError)
    async def distributed_error_handler(
        request: Request, exc: DistributedWorkerError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "details": exc.details,
                    "request_id": getattr(request.state, "request_id", ""),
                }
            },
        )

    @app.get("/api/v1/health/live")
    def health_live() -> dict[str, Any]:
        return {"status": "ok", "version": __version__}

    @app.get("/api/v1/health/ready")
    def health_ready() -> dict[str, Any]:
        return {
            "status": "ready",
            "version": __version__,
            "queue_root": str(queue.root),
            "queue_schema": queue.layout.version.read_text(encoding="utf-8").strip(),
        }

    @app.post("/api/v1/tasks", status_code=201)
    def submit_task(body: TaskSpec, principal: APIPrincipal) -> dict[str, Any]:
        return queue.submit(body, actor=principal)

    @app.get("/api/v1/tasks")
    def list_tasks(
        _principal: APIPrincipal,
        project: str | None = None,
        state: TaskState | None = None,
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, Any]:
        return {"items": queue.list_tasks(project=project, state=state, limit=limit)}

    @app.get("/api/v1/tasks/{task_id}")
    def get_task(task_id: str, _principal: APIPrincipal) -> dict[str, Any]:
        return queue.get_task(task_id)

    @app.get("/api/v1/tasks/{task_id}/attempts")
    def list_attempts(task_id: str, _principal: APIPrincipal) -> dict[str, Any]:
        return {"items": queue.list_attempts(task_id)}

    @app.post("/api/v1/tasks/{task_id}:cancel")
    def cancel_task(
        task_id: str, body: ActionBody, principal: APIPrincipal
    ) -> dict[str, Any]:
        return queue.cancel_task(task_id, reason=body.reason, actor=principal)

    @app.post("/api/v1/tasks/{task_id}:retry")
    def retry_task(task_id: str, principal: APIPrincipal) -> dict[str, Any]:
        return queue.retry_task(task_id, actor=principal)

    @app.get("/api/v1/tasks/{task_id}/logs")
    def get_logs(
        task_id: str,
        _principal: APIPrincipal,
        attempt_id: str | None = None,
        stream: Literal["stdout", "stderr", "agent"] = "stdout",
        after: int = Query(default=0, ge=0),
        limit_bytes: int = Query(default=262_144, ge=1, le=1_048_576),
    ) -> dict[str, Any]:
        return queue.read_log(
            task_id,
            attempt_id=attempt_id,
            stream=stream,
            after=after,
            limit_bytes=limit_bytes,
        )

    @app.get("/api/v1/workers")
    def list_workers(_principal: APIPrincipal) -> dict[str, Any]:
        return {"items": monitor.list_workers()}

    @app.get("/api/v1/workers/{worker_id}")
    def get_worker(worker_id: str, _principal: APIPrincipal) -> dict[str, Any]:
        item = next(
            (
                worker
                for worker in monitor.list_workers()
                if worker.get("worker_id") == worker_id
            ),
            None,
        )
        if item is None:
            raise NotFoundError("worker", worker_id)
        return item

    @app.post("/api/v1/workers/{worker_id}:control")
    def control_worker(
        worker_id: str,
        body: WorkerControlBody,
        principal: APIPrincipal,
    ) -> dict[str, Any]:
        workers.set_control(
            worker_id,
            body.desired_state,
            actor=principal,
            reason=body.reason,
        )
        item = next(
            (
                worker
                for worker in monitor.list_workers()
                if worker.get("worker_id") == worker_id
            ),
            None,
        )
        if item is None:
            raise NotFoundError("worker", worker_id)
        return item

    @app.get("/api/v1/events")
    def list_events(
        _principal: APIPrincipal,
        limit: int = Query(default=200, ge=1, le=1000),
    ) -> dict[str, Any]:
        return {"items": queue.events.list(limit=limit)}

    @app.get("/api/v1/events/stream")
    async def stream_events(
        request: Request,
        _principal: APIPrincipal,
        after: str | None = None,
    ) -> StreamingResponse:
        async def generate() -> AsyncIterator[str]:
            cursor = after or ""
            while not await request.is_disconnected():
                events = queue.events.list(limit=1000)
                pending = [event for event in events if str(event.get("event_id", "")) > cursor]
                if pending:
                    for event in pending:
                        cursor = str(event["event_id"])
                        yield (
                            f"id: {cursor}\nevent: {event['event_type']}\n"
                            f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
                        )
                else:
                    yield ": keepalive\n\n"
                await asyncio.sleep(1)

        return StreamingResponse(generate(), media_type="text/event-stream")

    @app.api_route("/{frontend_path:path}", methods=["GET", "HEAD"], include_in_schema=False)
    def serve_frontend(request: Request, frontend_path: str) -> Response:
        # Unknown API routes must remain API 404s instead of returning the SPA shell.
        if frontend_path == "api" or frontend_path.startswith("api/"):
            return JSONResponse(status_code=404, content={"detail": "Not Found"})

        if resolved_web_dist is None:
            if frontend_path:
                return JSONResponse(status_code=404, content={"detail": "Not Found"})
            return JSONResponse(
                content={
                    "name": "DistributedWorker",
                    "version": __version__,
                    "mode": "api-only",
                    "message": "The API is ready; the web interface is not installed.",
                    "api": {
                        "health": "/api/v1/health/ready",
                        "documentation": "/api/v1/docs",
                        "openapi": "/api/v1/openapi.json",
                    },
                }
            )

        requested_file = _static_file(resolved_web_dist, frontend_path)
        if requested_file is None:
            return JSONResponse(status_code=404, content={"detail": "Not Found"})
        if requested_file.is_file():
            return FileResponse(requested_file)

        accepts_html = "text/html" in request.headers.get("accept", "")
        is_extensionless = Path(frontend_path).suffix == ""
        if not frontend_path or accepts_html or is_extensionless:
            return FileResponse(
                resolved_web_dist / "index.html",
                headers={"Cache-Control": "no-cache"},
            )
        return JSONResponse(status_code=404, content={"detail": "Not Found"})

    return app


def app_from_root(root: Path, *, token: str | None = None) -> FastAPI:
    return create_app(APISettings(root=root, token=token))
