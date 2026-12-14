# DistributedWorker

[中文](README.zh-CN.md)

A terminal-first experiment runner for multiple servers, coordinated entirely through a shared filesystem. Workers register, tasks are published, work is claimed, logs are stored, and failures are recovered through a single `DW_ROOT`. No database, message broker, or HTTP scheduler is required.

This release targets CPU tasks and single-process, single-GPU tasks. Multi-node training, DDP, gang scheduling, and cross-worker resource coordination are not part of the public interface.

## How it works

```text
dw run ----------------+
Worker Agent A --------+--> shared DW_ROOT <--+-- dw console
Worker Agent B --------+                      +-- optional Web/API
Worker Agent C --------+
```

- The CLI publishes tasks atomically into the shared directory.
- Agents register, heartbeat, and claim work through the same directory, without calling an API.
- Claims are serialized with `mkdir`, atomic rename, file locks, worker sessions, and claim tokens.
- If the Agent's supervision pipe disappears, the wrapper terminates the task's process group.
- Every execution uses its own Attempt directory; retries never overwrite earlier logs or results.
- The TUI and Web/API read the same source of truth and can be started or stopped independently.

All servers must access the queue and project directories at identical absolute paths.

## Install

Python 3.12 or newer is required. From the source directory:

```bash
./install-distributedworker
```

The installer creates an isolated environment with the CLI, TUI, and Web/API, then runs a filesystem self-check. It does not install PyTorch, CUDA, or project dependencies.

```text
environment: ${XDG_DATA_HOME:-$HOME/.local/share}/distributedworker/venv
commands:    ${XDG_BIN_HOME:-$HOME/.local/bin}
```

Terminal core only:

```bash
./install-distributedworker --extras core
```

All options:

```bash
./install-distributedworker --help
```

## Initialize

Create the queue once on any server that can access the shared mount:

```bash
dw init -r /shared/distributedworker
```

Only `dw init` creates a queue. Other commands, the TUI, the Web/API, and Agents refuse a missing, incomplete, or schema-incompatible root. Use `--force` to replace an existing configuration.

Verify the same mount on every server:

```bash
dw -r /shared/distributedworker queue doctor
```

`queue doctor` checks atomic JSON, same-mount rename, exclusive directory creation, kernel file locks, and clock skew relative to the shared storage. The default limit is 5 seconds; Agents apply the same check at startup. Keep servers synchronized with NTP or chrony.

## Start an Agent

On each worker server:

```bash
dw agent start
```

Restrict devices and concurrency:

```bash
dw agent start -g 0,1 -x 2      # two GPUs, two tasks
dw agent start -G 2             # two tasks per GPU, no total limit
```

By default an Agent runs one task per visible GPU. Web/API availability does not affect worker registration, claiming, or execution. For foreground diagnostics run `dw agent`; use `dw agent status`, `dw agent logs -f`, and `dw agent stop` for day-to-day operation.

## Submit tasks

Submit from a project directory that every worker can reach at the same path:

```bash
cd /shared/projects/example
dw-run -c 4 -M 8GiB -- python train.py --epochs 20
```

Single-GPU task:

```bash
dw-run \
  -n baseline \
  -g \
  -m 12GiB \
  -c 8 \
  -M 32GiB \
  -t 12h \
  -- python train.py --config configs/baseline.yaml
```

Everything after `--` runs as an argv array, not through a shell. Without `-C/--cwd`, the absolute path of the submitting directory is used. Tasks should write checkpoints and results to the injected `DW_OUTPUT_DIR`.

Result validation:

```bash
dw-run \
  --retry-on NONZERO_EXIT \
  --retry-on WORKER_LOST \
  --result-path '{output_dir}/result.json' \
  --result-format json \
  --result-equals 'status="ok"' \
  --result-nonempty metrics \
  -- python evaluate.py
```

Result paths must stay inside the current Attempt's `output/` directory. Waiting mode returns the task exit status; signal exits follow shell conventions, for example `SIGTERM` returns `143`.

Background submission and management:

```bash
dw-run -d -- python evaluate.py
dw summary
dw task list
dw task show <task-id>
dw task logs <task-id> -f
dw task cancel <task-id> --reason "superseded"
```

## TUI

```bash
dw console
```

The TUI reads the shared directory directly and does not need the API. It provides Tasks, Workers, Attempts, and Logs views, can submit CPU and single-GPU tasks, and can cancel or retry tasks. The Workers view shows status, resources, and current tasks, and can resume, drain, or stop a worker through shared control files. Quitting the TUI never stops Agents or tasks.

## Web and API

```bash
dw web
```

- Console: `http://127.0.0.1:8765/`
- OpenAPI: `http://127.0.0.1:8765/api/v1/docs`

A Bearer token is required when binding to a non-loopback address:

```bash
dw web -H 0.0.0.0 --token "$DW_API_TOKEN"
```

The Web/API can run on any server that can access `DW_ROOT`. Stopping or moving it does not affect Agents or tasks.

## Shared directory permissions

Use a dedicated Unix group with identical UID/GID mapping on all servers:

```bash
sudo groupadd --force distributedworker
sudo install -d -m 2770 -g distributedworker /shared/distributedworker
umask 0007
```

Prepare the directory before `dw init` and add submitters and Agent service accounts to the group. DistributedWorker enforces `2770` on new directories and `0660` on new files regardless of the caller's umask, and starts task wrappers with `0007`. Existing objects are not modified recursively; audit permissions before upgrading. On NFS, also verify export permissions, identity mapping, and root-squash policy.

## Documentation

Full documentation starts at [docs/index.md](docs/index.md). Build the site locally:

```bash
python -m pip install --requirement requirements-docs.txt
mkdocs build --strict
```

The documentation workflow publishes the site to GitHub Pages from the default branch.

## Development

```bash
ruff check src tests scripts
mypy src/distributed_worker
python -m pytest -q
bash scripts/test_installer.sh
python scripts/check_public_tree.py
python scripts/verify_release.py
mkdocs build --strict
```

Real shared-storage and GPU acceptance tests need an explicit environment; see [testing](docs/development/testing.md).
