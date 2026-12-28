# blood-jobs (`namespace jobs`)

River/Oban-style **transactional background job queue** for [Blood](https://github.com/anomalyco/blood) (`v0.0.26`).

Pure Blood, zero `unsafe`, zero C FFI. Enqueue typed jobs atomically inside your existing `pkg/sql` transaction (**PostgreSQL** or **SQLite**) — no Redis or RabbitMQ required.

## Delivery Semantics

- **Transactional enqueue (`insert_in`, `insert_many_in`):** Job persistence is atomic with the caller's SQL transaction. If the transaction rolls back, the job is never persisted; if it commits, the job is durably stored under the database's durability contract.
- **At-least-once execution with fenced leases:** Every claim atomically increments a monotonic `claim_generation` fencing token. All worker transitions (`complete`, `complete_in`, `snooze`, `fail_or_retry`, `discard`, `cancel_running`, `heartbeat`) enforce `(id, state = 'running', claim_generation, worker_id, lease_until_ns > now_ns)` and return `TransitionResult.LostLease` if ownership expired. External side effects can still occur more than once after a crash or acknowledgment failure, so **handlers must be idempotent**.
- **Best-effort priority ordering:** Candidate selection orders by `(priority ASC, scheduled_at_ns ASC, id ASC)`. Under concurrent `FOR UPDATE SKIP LOCKED` workers on PostgreSQL, a locked higher-priority row is skipped rather than blocking other workers.

## Example

```blood
@derive(std.Json)
struct SendReceipt {
    pub order_id: i64,
    pub email: str,
}

sql.tx { tx =>
    tx.exec(sql"INSERT INTO orders (id, total) VALUES (42, 9900)")?
    jobs.insert_in(
        tx,
        "send_receipt",
        SendReceipt { order_id: 42, email: "ada@example.com" },
        jobs.InsertOptions.default(),
    )?
}?
```

## Features

- **Transactional enqueue & transactional completion (`insert_in`, `complete_in`):** Commit business writes alongside job enqueue or job acknowledgment in the same `sql.Tx`.
- **PostgreSQL + SQLite via `pkg/sql`:**
  - PostgreSQL: `WITH candidates AS MATERIALIZED (... FOR UPDATE SKIP LOCKED)` + ordered `RETURNING`.
  - SQLite: single-statement atomic `UPDATE ... WHERE id IN (...) RETURNING ...` (no deferred read-to-write upgrade contention).
  - Ships forward-only `pkg/sql/migrate` schema (`version: 2026122801`) with `CHECK` constraints, partial indexes, uniqueness serialization table, and periodic tick ledger.
- **Fenced leases & automatic heartbeats:** `claim_generation` prevents expired workers from completing, discarding, snoozing, or renewing another execution's job. `run_queue_until_cancelled` automatically renews live leases every `lease_ms / 3` and runs bounded `rescue_stuck` passes.
- **Per-execution acknowledgment (no batch barrier):** Coordinator claims only up to free concurrency slots (`concurrency - in_flight`), dispatches each job in its own `std.tasks` `fork` with `JobContext { lease, cancel }`, and acknowledges each job immediately upon completion.
- **Serialized uniqueness deduplication:** `blood_job_unique_keys` serializes concurrent unique inserts across transactions with SQL-side state & expiration filtering.
- **Durable periodic cron ledger:** `blood_job_periodic_ticks (periodic_name, fire_at_ns)` `PRIMARY KEY` with `ON CONFLICT DO NOTHING RETURNING` prevents concurrent scheduler double-enqueue and survives job pruning.
- **O(1) exponential backoff + full jitter:** Validated `BackoffPolicy` using `pkg/schedule` saturating shifts and deterministic jitter with checked `i64` nanosecond math.
- **Zero-infra deterministic testing:** `process_one_at` and `drain_queue_at` run against `sql.sqlite.Memory` in milliseconds.

## Install

```sh
blood pkg add github:danieljohnmorris/blood-jobs@v0.3.0 --name jobs --caps Clock
```

Or in `package.blood`:

```blood
deps: [
    Dep {
        name: "jobs"
        source: .Git {
            url: "https://github.com/danieljohnmorris/blood-jobs.git"
            tag: "v0.3.0"
        }
        caps: [.Clock]
    }
]
```

## Quick start

```blood
provide { std.sys.Clock.Live, sql.sqlite.Memory } {
    jobs.migrate()?

    let _res = jobs.insert("send_receipt", SendReceipt { order_id: 1, email: "a@b.com" })?

    let stats = jobs.drain_queue_at(
        "default",
        "worker-1",
        30_000_000_000, // 30s lease
        jobs.BackoffPolicy.default(),
        jobs.now_utc_ns(),
        100,
        |job| {
            if job.kind == "send_receipt" {
                let args = job.decode_args<SendReceipt>() catch { _ => return .Discard("invalid SendReceipt JSON") }
                let _ = args
                .Ok
            } else {
                .Discard("unknown kind")
            }
        },
    )?
    assert stats.completed == 1
    assert stats.lost_leases == 0
}
```

## Verification

```sh
blood check
blood lint
blood test
BLOOD_RT_SCRUB=1 BLOOD_RT_NOCACHE=1 blood test --release
```

## License

MIT — Copyright (c) 2026 Daniel John Morris
