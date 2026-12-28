# blood-jobs (`namespace jobs`)

River/Oban-style **transactional background job queue** for [Blood](https://github.com/anomalyco/blood) (`v0.0.26`).

Pure Blood, zero `unsafe`, zero C FFI. Enqueue typed jobs atomically inside your existing `pkg/sql` transaction (**PostgreSQL** or **SQLite**) — no Redis or RabbitMQ required.

## Why transactional jobs?

With a separate queue broker (Redis/SQS/RabbitMQ), writing to your SQL database and enqueuing a job is a dual-write: if the SQL transaction rolls back, a ghost job still runs; if the process crashes between commit and enqueue, the job is lost.

`blood-jobs` stores the queue in a `blood_jobs` table inside your existing database so business writes and job enqueues commit or roll back atomically:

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

- **Transactional enqueue (`insert_in`, `insert_many_in`):** Runs inside your active `sql.Tx` — rollback cancels the job, commit guarantees delivery.
- **PostgreSQL + SQLite via `pkg/sql`:** Uses `FOR UPDATE SKIP LOCKED` on PostgreSQL and atomic `UPDATE ... RETURNING` transactions on SQLite. Ships its own `pkg/sql/migrate` schema via `jobs.migrate()`.
- **Typed JSON payloads:** `@derive(std.Json)` structs with `job.decode_args<T>()`.
- **Priority & scheduled execution:** Lower `priority` runs first; `scheduled_at_ns` holds future jobs in `.Scheduled` until due.
- **Retries, exponential backoff & dead-lettering:** Built on `pkg/schedule` (`BackoffPolicy.Fixed` and `BackoffPolicy.Exponential` with capping and deterministic full jitter). Exhausted jobs transition to `.Discarded` with `last_error`.
- **Snooze without burning attempts:** Return `Outcome.Snooze(delay_ns)` to defer a job without incrementing its attempt count.
- **Uniqueness / deduplication:** `UniqueOptions` hashes `(kind, queue, args)` with XXH64 and prevents duplicate inserts within `period_ns` across chosen states.
- **Periodic cron jobs:** `PeriodicJob.new` parses 5-field cron via `pkg/schedule.CronSchedule` and deduplicates every tick `(name, fire_at_ns)` across concurrent schedulers.
- **Lease heartbeats & crash rescue:** `heartbeat` extends leases; `rescue_stuck` reclaims abandoned `.Running` jobs back to `.Retryable` (or `.Discarded`).
- **Concurrent worker pool & graceful shutdown:** `run_queue_until_cancelled` claims batches on the coordinator (`sql.Db`), fans out up to `concurrency` `Shareable` `Handler` executions via `std.tasks.for_n_bounded`, and drains cleanly on `CancelToken`.
- **Zero-infra unit testing:** `process_one` and `drain_queue` run deterministically against `sql.sqlite.Memory` in milliseconds.

## Install

```sh
blood pkg add github:danieljohnmorris/blood-jobs@v0.1.0 --name jobs --caps Clock
```

Or in `package.blood`:

```blood
deps: [
    Dep {
        name: "jobs"
        source: .Git {
            url: "https://github.com/danieljohnmorris/blood-jobs.git"
            tag: "v0.1.0"
        }
        caps: [.Clock]
    }
]
```

## Quick start

```blood
provide { std.sys.Clock.Live, sql.sqlite.Memory } {
    jobs.migrate()?

    let res = jobs.insert("send_receipt", SendReceipt { order_id: 1, email: "a@b.com" })?

    let stats = jobs.drain_queue(
        "default",
        "worker-1",
        30_000_000_000, // 30s lease
        jobs.BackoffPolicy.default(),
        jobs.now_utc_ns(),
        100,
        |job| {
            if job.kind == "send_receipt" {
                let _args = job.decode_args<SendReceipt>() ?? SendReceipt { order_id: 0, email: "" }
                .Ok
            } else {
                .Discard("unknown kind")
            }
        },
    )?
    assert stats.completed == 1
}
```

## Verification

```sh
blood check
blood lint
BLOOD_RT_SCRUB=1 BLOOD_RT_NOCACHE=1 blood test --release
```

## License

MIT
