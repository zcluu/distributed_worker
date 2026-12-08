from __future__ import annotations

import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _release_verifier_module():
    import importlib.util

    source = PROJECT_ROOT / "scripts" / "verify_release.py"
    spec = importlib.util.spec_from_file_location("verify_release", source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_shell_installer_contract() -> None:
    completed = subprocess.run(
        ["bash", str(PROJECT_ROOT / "scripts" / "test_installer.sh")],
        cwd=PROJECT_ROOT,
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "Installer contract passed." in completed.stdout


@pytest.mark.parametrize(
    ("relative", "content", "expected"),
    [
        (
            "notes.txt",
            "/" + "home/researcher/private/run.py\n",
            "concrete Unix user path",
        ),
        (
            "credential.txt",
            "github" + "_pat_ABCDEFGHIJKLMNOPQRSTUVWXYZ123456\n",
            "GitHub token",
        ),
        (
            "legacy.md",
            "Watch" + "GPU\n",
            "legacy product reference",
        ),
        ("address.txt", "10" + ".24.8.19\n", "private IPv4 address"),
        ("id_ed25519", "placeholder\n", "prohibited credential file"),
    ],
)
def test_public_tree_check_rejects_sensitive_material(
    tmp_path: Path,
    relative: str,
    content: str,
    expected: str,
) -> None:
    (tmp_path / relative).write_text(content, encoding="utf-8")
    completed = subprocess.run(
        [
            sys.executable,
            str(PROJECT_ROOT / "scripts" / "check_public_tree.py"),
            "--root",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 1
    assert expected in completed.stderr


def test_public_tree_check_ignores_build_and_runtime_state(tmp_path: Path) -> None:
    (tmp_path / "README.md").write_text("Public documentation.\n", encoding="utf-8")
    for directory in (".venv", ".distributedworker", "node_modules", "__pycache__"):
        ignored = tmp_path / directory
        ignored.mkdir()
        (ignored / "secret.txt").write_text(
            "/" + "home/researcher/private/run.py\n", encoding="utf-8"
        )
    completed = subprocess.run(
        [
            sys.executable,
            str(PROJECT_ROOT / "scripts" / "check_public_tree.py"),
            "--root",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr
    assert "Public-tree check passed." in completed.stdout


def test_installer_contains_no_ml_runtime_assumption() -> None:
    installer = (PROJECT_ROOT / "install-distributedworker").read_text(encoding="utf-8")
    lowered = installer.lower()
    assert "import torch" not in lowered
    assert "cuda.is_available" not in lowered
    assert "nvmlinit" not in lowered


def test_release_metadata_contract() -> None:
    verifier = _release_verifier_module()
    verifier.verify_metadata(PROJECT_ROOT)


def test_development_extra_can_collect_the_complete_test_suite() -> None:
    verifier = _release_verifier_module()
    project = verifier.load_project(PROJECT_ROOT)
    optional = project["optional-dependencies"]
    development = optional["dev"]

    assert any(requirement.startswith("textual") for requirement in development)


def test_release_verifier_rejects_wheel_without_web_assets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier = _release_verifier_module()

    def fake_run(command: list[str], **_kwargs: object) -> None:
        wheel_directory = Path(command[command.index("--wheel-dir") + 1])
        wheel = wheel_directory / "distributed_worker-0.1.0-py3-none-any.whl"
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr("distributed_worker/__init__.py", "")
            archive.writestr("distributed_worker-0.1.0.dist-info/METADATA", "")

    monkeypatch.setattr(verifier.subprocess, "run", fake_run)
    with pytest.raises(ValueError, match="Web application entry point"):
        verifier.build_and_inspect_wheel(PROJECT_ROOT, tmp_path / "dist")


def test_release_verifier_runs_installed_terminal_workflow_before_http(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier = _release_verifier_module()
    observed: list[str] = []

    monkeypatch.setattr(
        verifier,
        "smoke_test_installed_terminal",
        lambda *_args: observed.append("terminal"),
    )
    monkeypatch.setattr(
        verifier,
        "smoke_test_installed_http",
        lambda *_args: observed.append("http"),
    )

    verifier.smoke_test_installed_interfaces(
        tmp_path / "bin",
        tmp_path / "bin" / "python",
        tmp_path / "queue",
        tmp_path,
    )

    assert observed == ["terminal", "http"]


def test_release_verifier_initializes_temporary_queue_before_doctor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier = _release_verifier_module()
    observed: list[list[str]] = []

    monkeypatch.setattr(
        verifier.subprocess,
        "run",
        lambda command, **_kwargs: observed.append([str(value) for value in command]),
    )

    command_bin = tmp_path / "bin"
    queue_root = tmp_path / "queue"
    config_path = tmp_path / "config.toml"
    verifier.initialize_installed_queue(command_bin, queue_root, config_path)

    assert observed == [
        [
            str(command_bin / "dw"),
            "init",
            "--root",
            str(queue_root),
            "--config",
            str(config_path),
        ],
        [str(command_bin / "dw"), "--root", str(queue_root), "queue", "doctor"],
    ]


@pytest.mark.parametrize("artifact_kind", ["wheel", "sdist"])
def test_release_smoke_prepares_queue_before_installed_interfaces(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    artifact_kind: str,
) -> None:
    verifier = _release_verifier_module()
    observed: list[str] = []

    monkeypatch.setattr(verifier.subprocess, "run", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        verifier,
        "initialize_installed_queue",
        lambda *_args: observed.append("init"),
    )
    monkeypatch.setattr(
        verifier,
        "smoke_test_installed_interfaces",
        lambda *_args: observed.append("interfaces"),
    )

    artifact = tmp_path / f"package.{artifact_kind}"
    if artifact_kind == "wheel":
        verifier.smoke_test_wheel(artifact)
    else:
        verifier.smoke_test_sdist(artifact)

    assert observed == ["init", "interfaces"]
