# Changelog

All notable changes to DistributedWorker are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Releases follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Shared-filesystem task publication, worker registration, claiming, heartbeats, and recovery.
- `dw agent -G/--gpu-max-tasks N` to cap concurrent attempts per GPU independently of `--max-tasks`.
- Terminal task submission, inspection, cancellation, retry, and log streaming.
- Optional API, Web, and TUI operator interfaces.
- Isolated one-command installation with a post-install filesystem capability check.
- Parameterized `dw-run` launcher with an explicit argv boundary and single-GPU admission options.
- Background Agent lifecycle commands and compact shared-queue summary.

### Changed

- GPU selection now spreads attempts across the least-loaded eligible GPU instead of filling one card to the per-GPU cap before moving to the next.
- GPU assignments now use a short cooldown (`--gpu-assign-cooldown-seconds`, default 5s) so consecutive tasks prefer other cards while the previous task is still starting, falling back to the least-loaded/smallest GPU when all are cooling down.
- Agent concurrency now defaults to one task per visible GPU when neither `-x` nor `-G` is set. `-x` alone controls the total, `-G` alone derives the total, and specifying both applies both limits.

### Fixed

- Release verification now builds the Web console in a fresh checkout before packaging instead of rejecting the missing generated assets.
- Console refreshes no longer reset table scroll or rebuild unchanged widgets, which made the view jump up and down every two seconds.
- Building and installing from a checkout without `web/dist` no longer fails; the Web console is bundled only when it has been built.
- Slow launch authorization no longer trips the wrapper watchdog and misclassifies tasks as `LAUNCH_ERROR`.
- A workload terminated after the Agent stops supervising it is reported as `WORKER_LOST` instead of `NONZERO_EXIT`.
- Worker heartbeats now exclude externally busy and locally reserved GPUs from available capacity.
- `dw agent stop` waits for confirmed Agent exit by default while retaining an explicit timeout option.
- The development dependency set now installs everything required by the complete default test suite.

## [0.1.0] - 2026-08-12

### Added

- Initial public alpha release.
