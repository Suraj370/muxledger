# Project: Self-Healing Parallel FFmpeg Exporter + Idempotent Credit Ledger

## Stack & Hard Constraints
- Go 1.25+, PostgreSQL 16+, `github.com/jackc/pgx/v5` (use `pgxpool`, never `database/sql` or ORMs).
- Standard library `net/http` (Go 1.22+ routing), `os/exec`, `log/slog`. No heavy frameworks.
- Simplest possible architecture. No premature abstractions, no mock DBs—all tests run against real Postgres in Docker.

## Non-Negotiable Invariants
1. **Single ACID boundary:** Job creation, credit reservation, and chunk insertion happen in one transaction.
2. **No double-charge / no negative balance:** Enforced via `SELECT ... FOR UPDATE` on `accounts` + `UNIQUE (account_id, idempotency_key)` on `export_jobs` + DB `CHECK` constraints.
3. **Self-healing queue:** Workers claim chunks via `FOR UPDATE SKIP LOCKED` on `PENDING` or expired `LEASED` rows. No Redis/RabbitMQ.
4. **Clean process kills:** Spawn FFmpeg in its own process group (`Setpgid: true`) so context cancellation kills child processes cleanly with zero orphans.

## Verification Rule
- Every phase must end with `go test -v -race ./...` passing. Never weaken or edit existing tests to make them pass.