#!/usr/bin/env python3
"""Validate public metadata and build an inspectable DistributedWorker wheel."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REQUIRED_FILES = {
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "LICENSE",
    "README.md",
    "SECURITY.md",
    "install-distributedworker",
}
REQUIRED_COMMANDS = {
    "distributedworker-agent",
    "distributedworker-api",
    "distributedworker-run",
    "distributedworker-tui",
    "dw",
    "dw-run",
}
WEB_SOURCE = Path("web")
WEB_WHEEL_PREFIX = "distributed_worker/api/static/"
SDIST_REQUIRED_SUFFIXES = {
    "LICENSE",
    "README.md",
    "install-distributedworker",
    "pyproject.toml",
    "web/dist/index.html",
    "web/package-lock.json",
    "web/package.json",
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=PROJECT_ROOT)
    parser.add_argument("--dist-dir", type=Path)
    parser.add_argument("--skip-build", action="store_true")
    return parser


def load_project(root: Path) -> dict[str, Any]:
    pyproject = root / "pyproject.toml"
    if not pyproject.is_file():
        raise ValueError("pyproject.toml is missing")
    with pyproject.open("rb") as source:
        payload = tomllib.load(source)
    project = payload.get("project")
    if not isinstance(project, dict):
        raise ValueError("[project] metadata is missing")
    return project


def verify_metadata(root: Path) -> None:
    missing = sorted(name for name in REQUIRED_FILES if not (root / name).is_file())
    if missing:
        raise ValueError(f"required public files are missing: {', '.join(missing)}")
    project = load_project(root)
    if project.get("name") != "distributed-worker":
        raise ValueError("project name must be 'distributed-worker'")
    if not isinstance(project.get("version"), str):
        raise ValueError("project version is missing")
    if project.get("license") != "MIT":
        raise ValueError("project license metadata must match the MIT LICENSE file")
    authors = project.get("authors")
    if not isinstance(authors, list) or not authors or not isinstance(authors[0], dict):
        raise ValueError("project authors metadata is missing")
    if authors[0].get("name") != "DistributedWorker contributors":
        raise ValueError("project author metadata is inconsistent")
    classifiers = project.get("classifiers")
    if not isinstance(classifiers, list) or (
        "License :: OSI Approved :: MIT License" not in classifiers
    ):
        raise ValueError("project classifiers must declare the MIT license")
    if project.get("requires-python") != ">=3.12":
        raise ValueError("requires-python must declare the supported >=3.12 contract")
    scripts = project.get("scripts")
    if not isinstance(scripts, dict):
        raise ValueError("[project.scripts] is missing")
    missing_commands = sorted(REQUIRED_COMMANDS - scripts.keys())
    if missing_commands:
        raise ValueError(f"console commands are missing: {', '.join(missing_commands)}")
    optional = project.get("optional-dependencies")
    if not isinstance(optional, dict) or not {"api", "tui"}.issubset(optional):
        raise ValueError("api and tui optional dependency groups are required")


def run_public_tree_check(root: Path) -> None:
    subprocess.run(
        [sys.executable, str(root / "scripts" / "check_public_tree.py"), "--root", str(root)],
        cwd=root,
        check=True,
    )


def build_web(root: Path) -> None:
    source_root = root / WEB_SOURCE
    package = source_root / "package.json"
    lock = source_root / "package-lock.json"
    if not package.is_file() or not lock.is_file():
        raise ValueError("web/package.json and web/package-lock.json are required")
    payload = json.loads(package.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("scripts"), dict):
        raise ValueError("web package scripts are missing")
    if "build" not in payload["scripts"]:
        raise ValueError("web package does not define a build script")
    with tempfile.TemporaryDirectory(prefix="distributedworker-web-build-") as temporary:
        web_root = Path(temporary) / "web"
        web_root.mkdir()
        for name in (
            "index.html",
            "package-lock.json",
            "package.json",
            "tsconfig.app.json",
            "tsconfig.json",
            "tsconfig.node.json",
            "vite.config.ts",
        ):
            shutil.copy2(source_root / name, web_root / name)
        shutil.copytree(source_root / "src", web_root / "src")
        subprocess.run(["npm", "ci", "--no-audit", "--no-fund"], cwd=web_root, check=True)
        subprocess.run(["npm", "test"], cwd=web_root, check=True)
        subprocess.run(["npm", "run", "build"], cwd=web_root, check=True)
        built_dist = web_root / "dist"
        index = built_dist / "index.html"
        if not index.is_file() or '<div id="app"></div>' not in index.read_text(
            encoding="utf-8"
        ):
            raise ValueError("Web build did not produce the expected Vue application shell")
        expected = _directory_payload(built_dist)
        committed = source_root / "dist"
        if committed.is_dir():
            if expected != _directory_payload(committed):
                raise ValueError(
                    "web/dist is stale; run 'npm ci && npm test && npm run build' in web/ "
                    "and include the generated assets"
                )
        else:
            # Fresh checkouts have no generated assets. Publish the verified
            # build into the ignored source tree so the wheel and sdist built
            # below include the Web console.
            shutil.copytree(built_dist, committed)


def _directory_payload(root: Path) -> dict[str, bytes]:
    if not root.is_dir():
        return {}
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def build_and_inspect_wheel(root: Path, dist_dir: Path) -> Path:
    with tempfile.TemporaryDirectory(prefix="distributedworker-release-") as temporary:
        wheel_dir = Path(temporary)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pip",
                "wheel",
                "--no-deps",
                "--wheel-dir",
                str(wheel_dir),
                str(root),
            ],
            cwd=root,
            check=True,
        )
        wheels = sorted(wheel_dir.glob("distributed_worker-*.whl"))
        if len(wheels) != 1:
            raise ValueError(f"expected one wheel, found {len(wheels)}")
        with zipfile.ZipFile(wheels[0]) as archive:
            names = set(archive.namelist())
            if "distributed_worker/__init__.py" not in names:
                raise ValueError("wheel does not contain the distributed_worker package")
            if not any(name.endswith(".dist-info/METADATA") for name in names):
                raise ValueError("wheel metadata is missing")
            web_index = f"{WEB_WHEEL_PREFIX}index.html"
            if web_index not in names:
                raise ValueError("wheel does not contain the Web application entry point")
            web_assets = [
                name
                for name in names
                if name.startswith(f"{WEB_WHEEL_PREFIX}assets/")
                and not name.endswith(".map")
            ]
            if not web_assets:
                raise ValueError("wheel does not contain compiled Web application assets")
            source_maps = sorted(name for name in names if name.endswith(".map"))
            if source_maps:
                raise ValueError(f"wheel contains JavaScript source maps: {', '.join(source_maps)}")
            prohibited = sorted(
                name
                for name in names
                if "__pycache__" in name
                or name.endswith((".pyc", ".pyo"))
                or name.startswith(("tests/", ".distributedworker/"))
            )
            if prohibited:
                raise ValueError(f"wheel contains prohibited files: {', '.join(prohibited)}")
        dist_dir.mkdir(parents=True, exist_ok=True)
        artifact = dist_dir / wheels[0].name
        artifact.write_bytes(wheels[0].read_bytes())
    return artifact


def smoke_test_wheel(artifact: Path) -> None:
    with tempfile.TemporaryDirectory(prefix="distributedworker-wheel-smoke-") as temporary:
        environment = Path(temporary) / "venv"
        queue_root = Path(temporary) / "queue"
        subprocess.run([sys.executable, "-m", "venv", str(environment)], check=True)
        python = environment / "bin" / "python"
        subprocess.run(
            [
                str(python),
                "-m",
                "pip",
                "install",
                f"{artifact}[api,tui]",
            ],
            check=True,
        )
        command_bin = environment / "bin"
        for command_name in sorted(REQUIRED_COMMANDS):
            subprocess.run(
                [str(command_bin / command_name), "--help"],
                check=True,
                stdout=subprocess.DEVNULL,
            )
        initialize_installed_queue(
            command_bin,
            queue_root,
            Path(temporary) / "config.toml",
        )
        smoke = (
            "from distributed_worker.api.app import _discover_web_dist; "
            "p=_discover_web_dist(None); "
            "assert p is not None and (p/'index.html').is_file() and any((p/'assets').iterdir())"
        )
        clean_environment = os.environ.copy()
        clean_environment.pop("DW_WEB_DIST", None)
        subprocess.run([str(python), "-c", smoke], check=True, env=clean_environment)
        smoke_test_installed_interfaces(
            command_bin,
            python,
            queue_root,
            Path(temporary),
        )


def initialize_installed_queue(
    command_bin: Path,
    queue_root: Path,
    config_path: Path,
) -> None:
    subprocess.run(
        [
            str(command_bin / "dw"),
            "init",
            "--root",
            str(queue_root),
            "--config",
            str(config_path),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    subprocess.run(
        [str(command_bin / "dw"), "--root", str(queue_root), "queue", "doctor"],
        check=True,
        stdout=subprocess.DEVNULL,
    )


def smoke_test_installed_interfaces(
    command_bin: Path,
    python: Path,
    queue_root: Path,
    working_directory: Path,
) -> None:
    smoke_test_installed_terminal(command_bin, python, queue_root, working_directory)
    smoke_test_installed_http(command_bin, python, queue_root)


def smoke_test_installed_terminal(
    command_bin: Path,
    python: Path,
    queue_root: Path,
    working_directory: Path,
) -> None:
    worker_id = "worker-release-smoke"
    lifecycle_options = [
        "--root",
        str(queue_root),
        "--worker-id",
        worker_id,
    ]
    start = subprocess.run(
        [
            str(command_bin / "dw"),
            "agent",
            "start",
            *lifecycle_options,
            "--max-tasks",
            "1",
            "--poll-seconds",
            "0.05",
            "--heartbeat-seconds",
            "0.2",
            "--claim-stale-seconds",
            "10",
            "--worker-stale-seconds",
            "3",
            "--wrapper-watchdog-seconds",
            "5",
            "--orphan-terminate-grace-seconds",
            "0.5",
            "--shutdown-grace-seconds",
            "1",
            "--wait-seconds",
            "15",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=20,
    )
    if start.returncode != 0:
        raise ValueError(
            "installed Agent did not start: "
            f"stdout={start.stdout!r}, stderr={start.stderr!r}"
        )
    try:
        child = (
            "import json,os,pathlib,sys; "
            "print('installed-run-stdout',os.environ['RELEASE_SMOKE']); "
            "print('installed-run-stderr',file=sys.stderr); "
            "pathlib.Path(os.environ['DW_OUTPUT_DIR'],'result.json').write_text("
            "json.dumps({'installed':True}),encoding='utf-8')"
        )
        run = subprocess.run(
            [
                str(command_bin / "dw-run"),
                "--root",
                str(queue_root),
                "--name",
                "installed-run-smoke",
                "--cwd",
                str(working_directory),
                "--cpu",
                "1",
                "--ram",
                "16MiB",
                "--max-attempts",
                "1",
                "--env",
                "RELEASE_SMOKE=works",
                "--result-path",
                "{output_dir}/result.json",
                "--result-format",
                "json",
                "--",
                str(python),
                "-c",
                child,
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if run.returncode != 0:
            raise ValueError(
                "installed dw-run workflow failed: "
                f"stdout={run.stdout!r}, stderr={run.stderr!r}"
            )
        if "installed-run-stdout works" not in run.stdout:
            raise ValueError(f"installed dw-run did not forward stdout: {run.stdout!r}")
        if "installed-run-stderr" not in run.stderr:
            raise ValueError(f"installed dw-run did not forward stderr: {run.stderr!r}")

        listed = subprocess.run(
            [
                str(command_bin / "dw"),
                "--root",
                str(queue_root),
                "task",
                "list",
                "--json",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        tasks = json.loads(listed.stdout)
        task = next(
            (item for item in tasks if item.get("name") == "installed-run-smoke"),
            None,
        )
        if not isinstance(task, dict) or task.get("state") != "SUCCEEDED":
            raise ValueError(f"installed task result is missing or invalid: {tasks!r}")
        shown = subprocess.run(
            [
                str(command_bin / "dw"),
                "--root",
                str(queue_root),
                "task",
                "show",
                str(task["task_id"]),
                "--json",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        detail = json.loads(shown.stdout)
        attempts = detail.get("attempts")
        if not isinstance(attempts, list) or len(attempts) != 1:
            raise ValueError(f"installed task Attempt history is invalid: {detail!r}")
        attempt = attempts[0]
        result_path = Path(str(attempt["output_dir"])) / "result.json"
        if json.loads(result_path.read_text(encoding="utf-8")) != {"installed": True}:
            raise ValueError("installed task result was not written to DW_OUTPUT_DIR")

        summary = subprocess.run(
            [
                str(command_bin / "dw"),
                "--root",
                str(queue_root),
                "summary",
                "--json",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        snapshot = json.loads(summary.stdout)
        if snapshot.get("tasks", {}).get("SUCCEEDED") != 1:
            raise ValueError(f"installed summary did not report success: {snapshot!r}")
    finally:
        stopped = subprocess.run(
            [
                str(command_bin / "dw"),
                "agent",
                "stop",
                *lifecycle_options,
                "--wait-seconds",
                "15",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=20,
        )
        if stopped.returncode != 0:
            raise ValueError(
                "installed Agent did not stop: "
                f"stdout={stopped.stdout!r}, stderr={stopped.stderr!r}"
            )


def smoke_test_installed_http(command_bin: Path, python: Path, queue_root: Path) -> None:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = int(listener.getsockname()[1])
    process = subprocess.Popen(
        [
            str(command_bin / "distributedworker-api"),
            "--root",
            str(queue_root),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        script = r"""
import json, re, sys, time, urllib.error, urllib.request
base = sys.argv[1]
deadline = time.monotonic() + 15
last_error = None
while time.monotonic() < deadline:
    try:
        with urllib.request.urlopen(base + '/api/v1/health/ready', timeout=1) as response:
            ready = json.load(response)
        break
    except (OSError, urllib.error.URLError) as exc:
        last_error = exc
        time.sleep(0.1)
else:
    raise RuntimeError(f'API did not become ready: {last_error}')
assert ready['status'] == 'ready'
with urllib.request.urlopen(base + '/', timeout=2) as response:
    assert response.status == 200
    assert response.headers.get_content_type() == 'text/html'
    html = response.read().decode('utf-8')
assert '<div id="app"></div>' in html
assets = re.findall(r'(?:src|href)="(/assets/[^"]+)"', html)
assert assets, html
for path in assets:
    with urllib.request.urlopen(base + path, timeout=5) as response:
        assert response.status == 200
        assert response.read(1)
"""
        subprocess.run(
            [str(python), "-c", script, f"http://127.0.0.1:{port}"],
            check=True,
            timeout=20,
        )
    finally:
        process.terminate()
        try:
            stdout, stderr = process.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate(timeout=5)
        if process.returncode not in {0, -15}:
            raise ValueError(
                f"installed API did not shut down cleanly ({process.returncode}): "
                f"stdout={stdout!r}, stderr={stderr!r}"
            )


def build_and_inspect_sdist(root: Path, dist_dir: Path) -> Path:
    dist_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--disable-pip-version-check",
            "--quiet",
            "build>=1,<2",
        ],
        check=True,
    )
    subprocess.run(
        [
            sys.executable,
            "-m",
            "build",
            "--sdist",
            "--outdir",
            str(dist_dir),
            str(root),
        ],
        check=True,
    )
    archives = sorted(dist_dir.glob("distributed_worker-*.tar.gz"))
    if len(archives) != 1:
        raise ValueError(f"expected one source distribution, found {len(archives)}")
    with tarfile.open(archives[0], mode="r:gz") as archive:
        names = {member.name for member in archive.getmembers()}
        stripped = {name.partition("/")[2] for name in names if "/" in name}
        missing = sorted(SDIST_REQUIRED_SUFFIXES - stripped)
        if missing:
            raise ValueError(f"source distribution is missing: {', '.join(missing)}")
        prohibited = sorted(
            name
            for name in stripped
            if any(
                part in {
                    ".distributedworker",
                    ".git",
                    ".mypy_cache",
                    ".pytest_cache",
                    ".ruff_cache",
                    ".venv",
                    "__pycache__",
                    "node_modules",
                    "site",
                }
                for part in Path(name).parts
            )
            or name.endswith((".pyc", ".pyo", ".map"))
        )
        if prohibited:
            raise ValueError(
                f"source distribution contains prohibited files: {', '.join(prohibited[:20])}"
            )
    return archives[0]


def smoke_test_sdist(artifact: Path) -> None:
    with tempfile.TemporaryDirectory(prefix="distributedworker-sdist-smoke-") as temporary:
        environment = Path(temporary) / "venv"
        queue_root = Path(temporary) / "queue"
        subprocess.run([sys.executable, "-m", "venv", str(environment)], check=True)
        python = environment / "bin" / "python"
        node_free_path = str(Path(python).parent)
        clean_environment = os.environ.copy()
        clean_environment["PATH"] = node_free_path
        clean_environment.pop("DW_WEB_DIST", None)
        subprocess.run(
            [
                str(python),
                "-m",
                "pip",
                "install",
                f"{artifact}[api,tui]",
            ],
            check=True,
            env=clean_environment,
        )
        command_bin = environment / "bin"
        initialize_installed_queue(
            command_bin,
            queue_root,
            Path(temporary) / "config.toml",
        )
        smoke_test_installed_interfaces(
            command_bin,
            python,
            queue_root,
            Path(temporary),
        )


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    root = args.root.resolve()
    try:
        verify_metadata(root)
        run_public_tree_check(root)
        if args.skip_build:
            print("Release metadata check passed.")
            return 0
        build_web(root)
        dist_dir = (args.dist_dir or (root / "dist")).resolve()
        artifact = build_and_inspect_wheel(root, dist_dir)
        smoke_test_wheel(artifact)
        source_artifact = build_and_inspect_sdist(root, dist_dir)
        smoke_test_sdist(source_artifact)
        print(f"Release verification passed: {artifact}, {source_artifact}")
        return 0
    except (
        OSError,
        subprocess.CalledProcessError,
        tarfile.TarError,
        ValueError,
        zipfile.BadZipFile,
    ) as exc:
        print(f"verify-release: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
