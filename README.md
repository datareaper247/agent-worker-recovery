# Agent worker recovery

A worker stalls during a model request. Another worker takes over. The first
worker wakes up with a quota error. Can it mark the replacement's job failed?

Run this experiment with Python 3.10+ and SQLite 3.35+ on a local disk.

```sh
python3 recovery.py
python3 -m unittest -v
```

| Simulated time | Operation | Durable state |
| --- | --- | --- |
| 0 s | A claims the report | running, attempt 1 |
| 30 s | B takes over at the exact deadline | running, attempt 2 |
| 30 s | A reports failure | unchanged, returns False |
| 30 s | B reports success | done, attempt 2 |

## Why an attempt number?

A restarted process may reuse the same worker name. Each claim increments a
counter in the same SQL update that assigns ownership. Finishing, failing and
requeuing all require the matching worker, attempt and unexpired deadline.
A worker can release a job early on quota exhaustion with
`finish(lease, 'queued')`. After a crash the next claimant recovers it lazily.

The race test releases eight threads together, each using its own database
connection. Only one can take the expired job. SQLite serializes writers,
so unrelated jobs also contend. The default lock timeout can raise an error.

## Limits

Trusted local workers share a wall clock. Clock jumps affect expiry. Keep task
IDs unique and retain rows so attempt numbers never reset. The queue protects
its own state only. A stale worker could still send an email or charge an API.
External writes need their own idempotency or version checks. Scheduling,
backoff, renewal and authentication are outside this example.

This standalone simulation was written with AI assistance. It uses synthetic
jobs and makes no model calls.
