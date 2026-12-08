from __future__ import annotations

import os
import time
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

from distributed_worker.filesystem.ids import new_id
from distributed_worker.filesystem.permissions import (
    create_shared_directory,
    open_shared_file,
)


@dataclass(frozen=True, slots=True)
class StorageClockSample:
    storage_epoch: float
    local_midpoint_epoch: float
    sampled_monotonic: float
    estimated_skew_seconds: float
    uncertainty_seconds: float

    def now_epoch(self) -> float:
        return self.storage_epoch + (time.monotonic() - self.sampled_monotonic)

    def report(self, *, max_clock_skew_seconds: float) -> dict[str, float | str | bool]:
        if max_clock_skew_seconds < 0:
            raise ValueError("max_clock_skew_seconds must not be negative")
        minimum_skew = max(
            0.0, abs(self.estimated_skew_seconds) - self.uncertainty_seconds
        )
        return {
            "source": "shared_filesystem_mtime",
            "storage_epoch": self.storage_epoch,
            "local_epoch": self.local_midpoint_epoch,
            "estimated_skew_seconds": self.estimated_skew_seconds,
            "uncertainty_seconds": self.uncertainty_seconds,
            "max_clock_skew_seconds": max_clock_skew_seconds,
            "ok": minimum_skew <= max_clock_skew_seconds,
        }


class SharedStorageClock:
    """A process-local clock calibrated against shared filesystem metadata time."""

    def __init__(self, probe_directory: Path) -> None:
        self.probe_directory = probe_directory
        self._sample = self._take_sample()

    def now_epoch(self) -> float:
        return self._sample.now_epoch()

    def report(self, *, max_clock_skew_seconds: float) -> dict[str, float | str | bool]:
        return self._sample.report(max_clock_skew_seconds=max_clock_skew_seconds)

    def refresh(self) -> None:
        self._sample = self._take_sample()

    def _take_sample(self) -> StorageClockSample:
        create_shared_directory(self.probe_directory, parents=True, exist_ok=True)
        probe = self.probe_directory / f"{new_id('clock')}.probe"
        before_epoch = time.time()
        before_monotonic = time.monotonic()
        try:
            descriptor = open_shared_file(probe, os.O_WRONLY, exclusive=True)
            with os.fdopen(descriptor, "wb") as output:
                output.write(b"distributedworker-clock-probe\n")
                output.flush()
                os.fsync(output.fileno())
            storage_epoch = probe.stat().st_mtime_ns / 1_000_000_000
        finally:
            with suppress(FileNotFoundError):
                probe.unlink()
        after_monotonic = time.monotonic()
        after_epoch = time.time()
        local_midpoint = (before_epoch + after_epoch) / 2
        sampled_monotonic = (before_monotonic + after_monotonic) / 2
        return StorageClockSample(
            storage_epoch=storage_epoch,
            local_midpoint_epoch=local_midpoint,
            sampled_monotonic=sampled_monotonic,
            estimated_skew_seconds=local_midpoint - storage_epoch,
            uncertainty_seconds=(after_epoch - before_epoch) / 2,
        )
