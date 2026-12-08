# Security Policy

## Supported Versions

DistributedWorker is currently in public alpha. Security fixes are applied to the latest
revision of the default branch.

## Reporting a Vulnerability

Use GitHub private vulnerability reporting when available. If no private channel is
available, open a minimal issue asking the maintainers to establish one; do not include
vulnerability details in a public issue.

Include the affected revision, expected impact, and minimal reproduction. Remove real
hostnames, usernames, paths, PIDs, GPU UUIDs, credentials, task arguments, and proprietary
data from all reports.

## Security Boundary

The shared queue is a cooperative execution system, not a hostile multi-tenant sandbox.
Operators are responsible for filesystem ownership and permissions on the shared root.
Anyone who can publish or modify queue state may be able to cause commands to run on a
participating worker under that worker's operating-system account.

Relevant security properties include:

- task and worker identifiers cannot escape the shared root;
- atomic claims and fencing prevent stale attempts from publishing a winning result;
- API access requires explicit authentication when exposed beyond loopback;
- cancellation and shutdown signal only the supervised process group;
- diagnostics and Web responses must not disclose claim or session credentials.

