from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest

from distributed_worker.api import create_app
from distributed_worker.config import APISettings
from distributed_worker.filesystem.queue import FilesystemQueue


def _write_dist(dist: Path) -> None:
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text(
        '<!doctype html><html><body id="distributedworker-spa"></body></html>',
        encoding="utf-8",
    )
    (dist / "assets" / "app.js").write_text(
        'document.body.dataset.loaded = "true";', encoding="utf-8"
    )


def test_built_spa_is_served_without_shadowing_api_routes(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    _write_dist(dist)
    FilesystemQueue(tmp_path / "queue")
    app = create_app(APISettings(root=tmp_path / "queue"), web_dist=dist)

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            root = await client.get("/")
            assert root.status_code == 200
            assert "distributedworker-spa" in root.text
            assert root.headers["cache-control"] == "no-cache"

            asset = await client.get("/assets/app.js")
            assert asset.status_code == 200
            assert asset.headers["content-type"].startswith("text/javascript")
            assert "dataset.loaded" in asset.text

            deep_link = await client.get("/tasks/task_123", headers={"Accept": "text/html"})
            assert deep_link.status_code == 200
            assert "distributedworker-spa" in deep_link.text

            health = await client.get("/api/v1/health/live")
            assert health.status_code == 200
            assert health.json()["status"] == "ok"
            assert (await client.get("/api/v1/docs")).status_code == 200
            assert (await client.get("/api/v1/openapi.json")).status_code == 200

            missing_api = await client.get("/api/v1/not-a-route", headers={"Accept": "text/html"})
            assert missing_api.status_code == 404
            assert missing_api.json() == {"detail": "Not Found"}

            missing_asset = await client.get("/assets/missing.js")
            assert missing_asset.status_code == 404
            assert missing_asset.json() == {"detail": "Not Found"}

    asyncio.run(scenario())


def test_static_resolution_rejects_traversal_and_external_symlinks(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    _write_dist(dist)
    secret = tmp_path / "secret.txt"
    secret.write_text("not public", encoding="utf-8")
    (dist / "external.txt").symlink_to(secret)
    FilesystemQueue(tmp_path / "queue")
    app = create_app(APISettings(root=tmp_path / "queue"), web_dist=dist)

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            traversal = await client.get("/%2e%2e/secret.txt")
            assert traversal.status_code == 404
            assert "not public" not in traversal.text

            symlink = await client.get("/external.txt")
            assert symlink.status_code == 404
            assert "not public" not in symlink.text

    asyncio.run(scenario())


def test_missing_dist_keeps_api_available(tmp_path: Path) -> None:
    FilesystemQueue(tmp_path / "queue")
    app = create_app(
        APISettings(root=tmp_path / "queue"), web_dist=tmp_path / "missing-dist"
    )

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            root = await client.get("/")
            assert root.status_code == 200
            assert root.json()["mode"] == "api-only"
            assert root.json()["api"]["documentation"] == "/api/v1/docs"
            assert (await client.get("/dashboard")).status_code == 404
            assert (await client.get("/api/v1/health/ready")).status_code == 200

    asyncio.run(scenario())


def test_web_dist_can_be_configured_with_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dist = tmp_path / "dist"
    _write_dist(dist)
    monkeypatch.setenv("DW_WEB_DIST", str(dist))
    FilesystemQueue(tmp_path / "queue")
    app = create_app(APISettings(root=tmp_path / "queue"))

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert "distributedworker-spa" in (await client.get("/")).text

    asyncio.run(scenario())


def test_api_rejects_invalid_task_filters_and_log_streams(tmp_path: Path) -> None:
    FilesystemQueue(tmp_path / "queue")
    app = create_app(APISettings(root=tmp_path / "queue"), web_dist=tmp_path / "missing")

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            invalid_state = await client.get("/api/v1/tasks", params={"state": "UNKNOWN"})
            assert invalid_state.status_code == 422

            invalid_stream = await client.get(
                "/api/v1/tasks/missing/logs", params={"stream": "combined"}
            )
            assert invalid_stream.status_code == 422

    asyncio.run(scenario())
