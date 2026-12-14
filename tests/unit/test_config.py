from __future__ import annotations

from pathlib import Path

import pytest

from distributed_worker.config import (
    AgentSettings,
    load_user_config,
    resolve_concurrency_limits,
    save_root_config,
)
from distributed_worker.errors import DistributedWorkerError


def test_save_root_config_round_trips_and_refuses_implicit_overwrite(tmp_path: Path) -> None:
    root = tmp_path / "shared queue"
    config_path = tmp_path / "config" / "config.toml"

    saved = save_root_config(root, path=config_path)

    assert saved == config_path.resolve()
    assert load_user_config(config_path).root == root.resolve()
    assert config_path.stat().st_mode & 0o777 == 0o600
    with pytest.raises(DistributedWorkerError, match="already exists"):
        save_root_config(tmp_path / "other", path=config_path)

    save_root_config(tmp_path / "other", path=config_path, overwrite=True)
    assert load_user_config(config_path).root == (tmp_path / "other").resolve()


def test_agent_default_timing_relationships_are_safe(tmp_path: Path) -> None:
    settings = AgentSettings(root=tmp_path, worker_id="worker-default-timing")

    assert settings.claim_stale_seconds >= settings.heartbeat_interval_seconds * 3
    assert settings.worker_stale_seconds >= settings.heartbeat_interval_seconds * 3
    assert settings.claim_stale_seconds >= (
        settings.wrapper_watchdog_seconds
        + settings.orphan_terminate_grace_seconds
        + 1
    )


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        (
            {"heartbeat_interval_seconds": 2, "claim_stale_seconds": 5},
            "claim_stale_seconds.*heartbeat_interval_seconds",
        ),
        (
            {"heartbeat_interval_seconds": 2, "worker_stale_seconds": 5},
            "worker_stale_seconds.*heartbeat_interval_seconds",
        ),
        (
            {
                "heartbeat_interval_seconds": 1,
                "claim_stale_seconds": 6,
                "wrapper_watchdog_seconds": 3,
                "orphan_terminate_grace_seconds": 3,
            },
            "claim_stale_seconds.*wrapper_watchdog_seconds.*orphan_terminate_grace_seconds",
        ),
    ],
)
def test_agent_timing_relationships_reject_unsafe_values(
    tmp_path: Path,
    overrides: dict[str, float],
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message):
        AgentSettings(
            root=tmp_path,
            worker_id="worker-unsafe-timing",
            **overrides,
        )

def test_concurrency_limits_default_to_one_task_per_visible_gpu() -> None:
    assert resolve_concurrency_limits(
        max_concurrent_tasks=None,
        max_tasks_per_gpu=None,
        gpu_count=3,
    ) == (3, 1)


def test_concurrency_limits_use_total_only_when_only_max_tasks_is_set() -> None:
    assert resolve_concurrency_limits(
        max_concurrent_tasks=5,
        max_tasks_per_gpu=None,
        gpu_count=3,
    ) == (5, 0)


def test_concurrency_limits_derive_total_from_per_gpu_cap() -> None:
    assert resolve_concurrency_limits(
        max_concurrent_tasks=None,
        max_tasks_per_gpu=2,
        gpu_count=3,
    ) == (6, 2)


def test_concurrency_limits_intersect_explicit_values() -> None:
    assert resolve_concurrency_limits(
        max_concurrent_tasks=4,
        max_tasks_per_gpu=2,
        gpu_count=3,
    ) == (4, 2)


def test_concurrency_limits_treat_zero_per_gpu_cap_as_no_cap() -> None:
    assert resolve_concurrency_limits(
        max_concurrent_tasks=None,
        max_tasks_per_gpu=0,
        gpu_count=3,
    ) == (3, 0)


def test_concurrency_limits_keep_cpu_only_hosts_at_one() -> None:
    assert resolve_concurrency_limits(
        max_concurrent_tasks=None,
        max_tasks_per_gpu=None,
        gpu_count=0,
    ) == (1, 1)
    assert resolve_concurrency_limits(
        max_concurrent_tasks=None,
        max_tasks_per_gpu=2,
        gpu_count=0,
    ) == (1, 2)


def test_concurrency_limits_reject_derived_total_above_safety_bound() -> None:
    with pytest.raises(ValueError, match="exceeds 256"):
        resolve_concurrency_limits(
            max_concurrent_tasks=None,
            max_tasks_per_gpu=200,
            gpu_count=2,
        )
