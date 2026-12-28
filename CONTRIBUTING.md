# Contributing to `blood-jobs`

Contributions must preserve lease-fencing invariants, capability hygiene, and honest delivery-semantics documentation. Do not claim PostgreSQL or concurrency behavior is verified unless a test actually executes that path.

## Hard Engineering Rules

1. **Pure Blood only** — zero `unsafe`, zero C FFI, and no new host capabilities outside `package.blood` (`sql` + `schedule` only in `deps`).
2. **Every worker transition is fenced** — any transition on a `.Running` job must enforce `(id, state = 'running', claim_generation, worker_id, lease_until_ns > now_ns)` and return `TransitionResult.LostLease` (or fail `Error.LostLease` in `complete_in`) when 0 rows match. Never treat `state = 'running'` alone as proof of ownership.
3. **Never silently ignore transition or DB failures** — return explicit results or surface counters in `RunStats`; never increment `completed`/`retried`/`discarded`/`snoozed`/`cancelled` unless a DB row actually transitioned.
4. **Checked nanosecond arithmetic** — use `checked_add_ns`, `checked_ms_to_ns`, and `BackoffPolicy.validate()`; never add raw durations to `i64` timestamps without overflow checks.
5. **No linear leaks** — every linear handle (`Channel`, `Sink`, `CancelSource`, `Task`, `InFlightEntry`, `WorkItem`) must be explicitly consumed on every exit path, including early `?` returns.
6. **Zero lint findings** — `blood lint` must exit `0` with zero warnings and zero advice.

## Local Verification Checklist

Before opening a pull request, run all gates with the pinned Blood toolchain (`v0.0.26`):

```sh
blood check
blood lint
blood test
BLOOD_RT_SCRUB=1 BLOOD_RT_NOCACHE=1 blood test --release
```

## Pull Request Style

- Keep PRs focused and atomic with clear commit messages.
- Include exact command outputs for `blood check`, `blood lint`, `blood test`, and scrubbed release tests in the PR description.
- Add an adversarial regression test for every concurrency, fencing, uniqueness, or state-machine fix.
- All contributions are licensed under MIT.
