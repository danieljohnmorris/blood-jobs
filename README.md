# blood-jobs (`namespace jobs`)

[![CI](https://github.com/danieljohnmorris/blood-jobs/actions/workflows/ci.yml/badge.svg)](https://github.com/danieljohnmorris/blood-jobs/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-blood--jobs-dc1f3a)](https://danieljohnmorris.github.io/blood-jobs/)
[![blood.so](https://blood.so/badges/danieljohnmorris--blood-jobs.svg)](https://blood.so/project/danieljohnmorris--blood-jobs/?utm_source=github&utm_medium=badge)
[![Blood v0.0.26](https://img.shields.io/badge/Blood-v0.0.26-b91c1c)](https://github.com/anomalyco/blood)
[![Zero FFI](https://img.shields.io/badge/FFI-none%20%28pure%20Blood%29-0f766e)](#features)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A **River / Oban-style transactional background job queue** for [Blood](https://github.com/anomalyco/blood) — pure Blood, zero `unsafe`, zero C FFI.

Enqueue typed jobs atomically inside your existing `pkg/sql` transaction (**PostgreSQL** or **SQLite**). No Redis, RabbitMQ, or separate queue broker required.

---

- **Documentation (v0.3.1):** [danieljohnmorris.github.io/blood-jobs/](https://danieljohnmorris.github.io/blood-jobs/)

## Why transactional jobs?

With a separate queue broker (Redis, SQS, RabbitMQ), writing to your SQL database and enqueuing a job is a **dual-write**:

- If your SQL transaction rolls back, a ghost job still runs for data that never existed.
- If the process crashes between SQL commit and broker enqueue, the job is silently lost forever.

`blood-jobs` stores the queue in your existing PostgreSQL or SQLite database so business writes and job enqueues commit or roll back **atomically**:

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

---

## Install

```sh
blood pkg add github:danieljohnmorris/blood-jobs@v0.3.1 --name jobs --caps Clock
```

Or in `package.blood`:

```blood
deps: [
    Dep {
        name: "jobs"
        source: .Git {
            url: "https://github.com/danieljohnmorris/blood-jobs.git"
            tag: "v0.3.1"
        }
        caps: [.Clock]
    }
]
grants: [
    Grant { via: ["jobs", "sql"], caps: [.Clock] }
    Grant { via: ["jobs", "schedule"], caps: [.Clock] }
]
```

> `blood-jobs` runs against whatever `sql.Db` layer you provide in scope (`sql.pg` for PostgreSQL or `sql.sqlite` for SQLite).

---

## Production Worker Pool

Implement `jobs.Handler` on any `Shareable` context and run `jobs.run_queue_until_cancelled`. The coordinator claims only up to free concurrency slots, dispatches jobs to a fixed `std.tasks` worker pool, renews leases automatically (`lease_ms / 3`), rescues expired jobs in the same queue, and drains cleanly on `CancelToken`:

```blood
struct AppHandler {
    pub processed: std.sync.Shared<std.sync.Atomic<u64>>,
}

impl jobs.Handler for AppHandler {
    fn handle(h: AppHandler, ctx: jobs.JobContext, job: jobs.Job) -> jobs.Outcome {
        if ctx.exec_cancel.is_cancelled() {
            return .Retry("lease lost before work started")
        }
        if job.kind == "send_receipt" {
            let args = job.decode_args<SendReceipt>() catch { e => return .Discard("bad JSON: $e") }
            // perform idempotent work with `args`...
            let _ = std.sync.Shared.with(h.processed, |a| a.fetch_add(1, .AcqRel))
            return .Ok
        }
        .Discard("unknown job kind: ${job.kind}")
    }
}

// Inside your app with `sql.Db` (Postgres or SQLite), `Clock`, and `PoolTasks`:
jobs.migrate()?

let cancel_src = std.tasks.CancelSource.new()
defer cancel_src.close()

let qcfg = jobs.QueueConfig {
    name: "default"
    concurrency: 8
    poll_interval_ms: 50
    lease_ms: 30_000
    batch_size: 8
    rescue_interval_ms: 15_000
}

let stats = jobs.run_queue_until_cancelled(
    qcfg,
    "worker-1",
    jobs.BackoffPolicy.default(),
    cancel_src.token(),
    handler,
)?
```

---

## Recipes

### 1. Transactional completion (`complete_in`)
Atomically commit business updates and job acknowledgment in one transaction. If the worker's lease was lost, `complete_in` fails with `Error.LostLease` and `sql.tx` automatically rolls back the business write:

```blood
sql.tx { tx =>
    tx.exec(sql"UPDATE orders SET status = 'fulfilled' WHERE id = 42")?
    jobs.complete_in(tx, lease, jobs.now_utc_ns())?
}?
```

### 2. Uniqueness / Deduplication
Serialized via `blood_job_unique_keys` (safe under PostgreSQL `READ COMMITTED`, `REPEATABLE READ`, and `SERIALIZABLE`, plus SQLite):

```blood
let opts = jobs.InsertOptions {
    queue: "sync"
    priority: 0
    max_attempts: 10
    scheduled_at_ns: .None
    unique: .Some(jobs.UniqueOptions.default_for(300_000_000_000)) // 5 min window
    tags: ["billing"]
}
let res = jobs.insert_with("sync_customer", CustomerPayload { id: 42 }, opts)?
if res.duplicate {
    // Already queued or running within the 5-minute window
}
```

### 3. Periodic Cron Jobs
Backed by `pkg/schedule.CronSchedule` and a durable `blood_job_periodic_ticks (periodic_name, fire_at_ns)` ledger that survives `prune_terminal` and uses fair round-robin catch-up across schedules:

```blood
let nightly = jobs.PeriodicJob.new(
    "nightly-rollup",
    "0 2 * * *",
    "rollup",
    RollupArgs { scope: "all" },
    jobs.InsertOptions.default(),
)?
let run = jobs.enqueue_due_periodic([nightly], last_cursor_ns, jobs.now_utc_ns(), 50)?
// Persist `run.next_cursor_ns` for the next tick
```

### 4. Zero-Infra Unit Testing (`sql.sqlite.Memory`)
Test jobs deterministically in milliseconds with no Docker or external database:

```blood
provide { std.sys.Clock.Live, sql.sqlite.Memory } {
    jobs.migrate()?
    let _ = jobs.insert("send_receipt", SendReceipt { order_id: 1, email: "a@b.com" })?

    let stats = jobs.drain_queue_at(
        "default",
        "test-worker",
        30_000_000_000,
        jobs.BackoffPolicy.default(),
        jobs.now_utc_ns(),
        100,
        |job| {
            let _args = job.decode_args<SendReceipt>() catch { e => return .Discard("bad JSON: $e") }
            .Ok
        },
    )?
    assert stats.completed == 1
    assert stats.lost_leases == 0
}
```

---

## Benchmarks

Measured in `--release` mode on **Apple M3 Max** (Blood `v0.0.26`, `sql.sqlite.Memory`):

| Workload | Total Time | Throughput | Latency / Job |
|---|---:|---:|---:|
| Batch transactional enqueue (`1,000` jobs in 1 `sql.tx`) | `10.35 ms` | **~96,600 jobs/s** | `10.4 µs` |
| Single-transaction typed `jobs.insert` (`500` txs) | `8.95 ms` | **~55,900 jobs/s** | `17.9 µs` |
| Full claim + dispatch + fenced `complete` (`1,000` jobs) | `76.13 ms` | **~13,100 jobs/s** | `76.1 µs` |

---

## API Reference

| Area | Public API |
|---|---|
| **Schema** | `migrate()`, `migrations_for(dialect)`, `upgrade_from_v0_1()` |
| **Enqueue** | `insert`, `insert_with`, `insert_in(tx, ...)`, `insert_many_in(tx, ...)`, `insert_raw_in(tx, ...)` |
| **Inspect & Manage** | `get(id)`, `cancel(id, reason)`, `count_by_state`, `count_in_queue`, `list_by_state`, `prune_terminal(older_than_ns, limit)` |
| **Fenced Store** | `claim_batch`, `complete`, `complete_in(tx, lease, now)`, `snooze`, `fail_or_retry`, `discard`, `cancel_running`, `heartbeat`, `rescue_stuck_in_queue`, `rescue_stuck` |
| **Backoff & Cron** | `BackoffPolicy.{Fixed, Exponential}`, `compute_retry_delay_ns`, `PeriodicJob.new`, `enqueue_due_periodic` |
| **Workers & Testing** | `Handler`, `JobContext`, `QueueConfig`, `RunStats`, `run_queue_until_cancelled`, `process_one_at`, `drain_queue_at` |

---

## Delivery Semantics & Guarantees

- **Transactional enqueue:** Job persistence is atomic with the caller's SQL transaction.
- **At-least-once execution with fenced leases:** Every claim increments a monotonic `claim_generation` fencing token. Every worker transition (`complete`, `complete_in`, `snooze`, `fail_or_retry`, `discard`, `cancel_running`, `heartbeat`) verifies `(id, state = 'running', claim_generation, worker_id, lease_until_ns > now_ns)` and returns `TransitionResult.LostLease` (or fails `Error.LostLease` in `complete_in`) if ownership expired. External side effects can still occur more than once after a crash or acknowledgment failure, so **handlers must be idempotent**.
- **PostgreSQL + SQLite parity:** Uses `WITH candidates AS MATERIALIZED (... FOR UPDATE SKIP LOCKED)` + ordered `RETURNING` on PostgreSQL and single-statement atomic `UPDATE ... WHERE id IN (...) RETURNING` on SQLite.
- **Best-effort priority ordering:** Candidates are selected by `(priority ASC, scheduled_at_ns ASC, id ASC)`. Under concurrent `SKIP LOCKED` workers on PostgreSQL, a locked higher-priority row is skipped rather than blocking other workers.

---

## Verification

```sh
blood check
blood lint
blood test
BLOOD_RT_SCRUB=1 BLOOD_RT_NOCACHE=1 blood test --release
```

## License

MIT — Copyright (c) 2026 Daniel John Morris
