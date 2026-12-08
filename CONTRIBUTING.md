# Contributing

DistributedWorker coordinates processes across hosts through a shared filesystem. Changes
must preserve atomic publication, exclusive claiming, attempt fencing, and process cleanup.

## Development Setup

Python 3.12 or newer is required. GPU hardware is not required by the default test suite.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev,api,tui]'
python scripts/check_public_tree.py
python -m ruff check src tests scripts
python -m mypy src/distributed_worker
python -m pytest -q
```

Run NFS and GPU tests only on explicitly authorized infrastructure using the environment
variables documented by their pytest marker descriptions.

## Pull Requests

- Include regression coverage for behavioral changes.
- Preserve terminal operation without an API server.
- Keep CLI option names consistent across commands and document user-visible changes.
- Do not add machine paths, credentials, real hostnames, GPU UUIDs, task data, or runtime state.
- Explain effects on claims, retries, process groups, cleanup, and compatibility when applicable.

Before publishing diagnostics, remove usernames, hostnames, paths, PIDs, task arguments,
environment values, GPU UUIDs, and credentials.

## Web Release Assets

`web/dist` is a controlled release input. Wheels and source distributions include these
compiled files so installation does not require Node.js. Any Web source change must run
`npm ci`, `npm test`, and `npm run build` from `web/`, then commit the refreshed `web/dist`.
The release verifier rebuilds the assets from the lock file, rejects source maps, and checks
the installed application over HTTP. Do not edit generated asset names or contents manually.
