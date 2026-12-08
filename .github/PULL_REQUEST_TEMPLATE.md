## Summary

Describe the user-visible outcome and why the change is required.

## Verification

- [ ] Regression or feature tests added
- [ ] `python scripts/check_public_tree.py`
- [ ] `python -m ruff check src tests scripts`
- [ ] `python -m mypy src/distributed_worker`
- [ ] `python -m pytest -q`
- [ ] No machine paths, credentials, runtime state, or real infrastructure identifiers added

## Operational Impact

Describe effects on queue compatibility, claims, worker lifecycle, retries, process signalling,
or shared-filesystem behavior. Write `None` when not applicable.

