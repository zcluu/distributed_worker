from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from distributed_worker.config import load_user_config


def test_init_configures_and_verifies_shared_root(tmp_path: Path) -> None:
    root = tmp_path / "shared"
    config = tmp_path / "config.toml"
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "distributed_worker.cli",
            "init",
            "-r",
            str(root),
            "--config",
            str(config),
        ],
        text=True,
        capture_output=True,
        check=False,
        env=os.environ.copy(),
    )

    assert completed.returncode == 0, completed.stderr
    assert "Filesystem checks: passed" in completed.stdout
    assert load_user_config(config).root == root.resolve()
    assert (root / "VERSION").is_file()
