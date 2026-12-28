# Security Policy

## Scope & Verification Boundary

- `blood-jobs` (`namespace jobs`) is a pure-Blood, zero-FFI library targeting Blood `v0.0.26` (pre-alpha).
- Transactional enqueue makes job persistence atomic with the caller's SQL transaction. Job execution is **at-least-once** with monotonic `claim_generation` fencing tokens; external side effects in handlers must be idempotent.
- Blood's upstream `std.crypto` and `pkg/tls` are marked unaudited / pre-alpha by the Blood authors. `blood-jobs` does not invoke `std.crypto` or `pkg/tls` directly (uniqueness keys use `std.hash.xxh64` for non-cryptographic deduplication), and relies on the caller's `sql.Db` layer (`sql.pg` or `sql.sqlite`) for transport and storage security.
- CI exercises SQLite (`sql.sqlite.Memory`) on Ubuntu and macOS. PostgreSQL `FOR UPDATE SKIP LOCKED` queries and DDL are typechecked and reviewed, but live PostgreSQL concurrency tests are not yet run in CI.

## Audit Status

`blood-jobs` has undergone multiple AI-assisted adversarial reviews (`openai-codex/gpt-6.3-astra`) and automated Greptile Security checks. There has been no independent third-party human security audit.

## Supported Versions

| Version | Supported |
| :--- | :--- |
| `0.3.x` | Yes |
| `< 0.3.0` | No |

## Reporting a Vulnerability

Report security issues privately via [GitHub Security Advisories](https://github.com/danieljohnmorris/blood-jobs/security/advisories/new).
