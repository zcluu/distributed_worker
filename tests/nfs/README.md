# Cross-host NFS acceptance

These probes validate kernel locks and queue claims across independent NFS
clients. Run them only in an isolated directory on a filesystem mounted by all
participating hosts.

## Kernel lock lifecycle

Start a holder on host A:

```bash
python tests/nfs/remote_lock_probe.py hold \
  --path <shared-root>/kernel.lock \
  --ready <shared-root>/holder.ready \
  --release <shared-root>/holder.release \
  --max-hold 60
```

After `holder.ready` appears, attempts from host B must time out, including
after the holder has run for more than ten seconds:

```bash
python tests/nfs/remote_lock_probe.py try \
  --path <shared-root>/kernel.lock \
  --timeout 1
```

Terminate the exact PID recorded in `holder.ready` with `SIGKILL`. The same
command on host B must then acquire the lock.

## Queue claim race

Prepare 100 tasks from a checkout with the project environment active:

```bash
PYTHONPATH=src python tests/nfs/remote_claim_controller.py prepare \
  --root <shared-root>/queue \
  --control <shared-root>/control \
  --rounds 100
```

Choose an epoch several seconds in the future and start one contender on each
host. Both commands must use the same epoch:

```bash
PYTHONPATH=src python tests/nfs/remote_claim_probe.py \
  --root <shared-root>/queue \
  --control <shared-root>/control \
  --manifest <shared-root>/control/manifest.json \
  --contender <host-a> \
  --start-epoch <epoch>
```

Verify the result after both contenders exit:

```bash
PYTHONPATH=src python tests/nfs/remote_claim_controller.py verify \
  --root <shared-root>/queue \
  --control <shared-root>/control \
  --contender <host-a> \
  --contender <host-b>
```

Verification requires exactly one winner, one Attempt, and a RUNNING task in
every round. It also rejects contenders whose recorded start times differ by
more than 500 milliseconds by default.
