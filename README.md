# muxledger

A self-healing parallel FFmpeg exporter with an idempotent credit ledger. Postgres is both the job queue and the source of truth for money, so a crashed worker can neither lose an export nor double-charge for it.

```mermaid
flowchart LR
    UI["Dashboard<br/>web/index.html"]
    API["cmd/api<br/>net/http"]

    subgraph PG["PostgreSQL: single ACID boundary"]
        direction TB
        L[("Credit ledger<br/>accounts · credit_holds")]
        Q[("Chunk queue<br/>export_jobs · export_chunks")]
    end

    subgraph W["cmd/worker × N"]
        direction TB
        W1["worker"] --> F1["FFmpeg<br/>own process group"]
    end

    UI -- "POST /export + Idempotency-Key" --> API
    API -- "SSE snapshot every 400ms" --> UI
    API -- "1 tx: job + credit hold + chunks" --> PG
    API -. "poll (REPEATABLE READ)" .-> PG
    W -- "claim: FOR UPDATE SKIP LOCKED<br/>heartbeat: extend lease" --> Q
    W -- "1 tx: COMPLETED + capture hold<br/>or FAILED + void hold" --> L
```

1. `POST /export` probes the source, splits it into keyframe-aligned GOP chunks, and in **one transaction** creates the job, reserves its credits (a `HELD` hold), and enqueues the chunks. Replaying the same `Idempotency-Key` returns the original job (`200`) and never reserves twice.
2. Workers lease chunks with `FOR UPDATE SKIP LOCKED`, render each one with FFmpeg while heartbeating the lease, then lease and run the mux step.
3. Marking the job `COMPLETED` and capturing the hold commit together. Marking it `FAILED` and voiding the hold also commit together.
4. `GET /export/{id}/events` streams consistent snapshots (frame progress, per-chunk leases, ledger, hold status) to the dashboard.

| Endpoint | Purpose |
|---|---|
| `POST /export` | `{source_path, target_chunks, account_id}`. Returns `201` when created, `200` on replay, `402` on insufficient credits, `422` when a key is reused with different parameters |
| `GET /export/{id}/events` | SSE `snapshot` events until the job ends, then `end` |
| `GET /accounts/{id}` | Balance, reserved and available credits |

## Quickstart

Needs Go 1.25+, Docker (Compose v2), `ffmpeg`/`ffprobe` on `PATH`, and bash (Git Bash on Windows).

```bash
git clone https://github.com/Suraj370/muxledger.git
cd muxledger
./scripts/demo.sh
```

Then open http://localhost:8080.

## Demo: kill a worker live

`./scripts/demo.sh` starts Postgres, applies any missing migrations, and builds both binaries. It generates a 2-minute 1080p test clip (`tmp/media/input_2m.mp4`), then starts the API on `:8080` and `worker-1`…`worker-4`. For each worker it prints the PID and a ready-to-copy kill command:

```
  worker-1  pid 595      kill -9 595
  worker-2  pid 600      kill -9 600
  ...
```

1. Click **Start demo export**. The clip is split into 8 GOP chunks, and each chunk's bar shows which worker holds it.
2. From a second terminal, run one worker's `kill -9` while its chunk is rendering. Its FFmpeg dies with it (Linux and Windows), and that chunk's progress freezes. Its lease counts down.
3. After 15 s the lease expires: the row turns red, and the log shows `EXPIRED`.
4. A surviving worker reclaims the chunk. The log shows a `HANDOFF` line (`worker-2 → worker-3 · attempt 2`), and the row turns amber, marked `×2 RECLAIMED`.
5. The export completes, and the hold badge flips to `CAPTURED`, charged exactly once. **Replay key** resends the same request and gets `200`, with no second charge.

**Your own video:** paste its full path into the box in the dashboard's top bar (a path in quotes from Windows "Copy as path" works), then click **Export my video**. It is split at its own keyframes, so a file with sparse keyframes gets fewer chunks than requested. The export is video only, since audio isn't supported yet. When the export finishes, the event log prints where it was saved (`tmp/exports/`).

The exported video is identical to one rendered without a crash: that is the point. The crash shows up only on the dashboard, in `tmp/logs/`, and as `attempts = 2` on the reclaimed chunk.

Chunks of the demo clip render in about 6 s. For more time to catch one mid-render, start with `CHUNKS=4 ./scripts/demo.sh`: 4 longer chunks, one per worker.

Ctrl-C stops the API and every worker. Postgres keeps running (`docker compose stop`).

**Windows:** run the script with Git Bash. In PowerShell, plain `bash` starts WSL instead:

```powershell
$env:CHUNKS = 4   # optional: longer chunks
& "C:\Program Files\Git\bin\bash.exe" scripts/demo.sh
```

Each worker line also prints a `Stop-Process -Force -Id …` command for PowerShell.

## Why These Trade-offs

- **Postgres `SKIP LOCKED` instead of Redis.** The queue lives in the same database as the ledger, so "reserve credits + enqueue work" and "finish job + charge" are each a single transaction. No dual-write window can leave work enqueued without credits reserved, or a job finished without being charged.
- **Lease expiry instead of a recovery reaper.** "Claimable" means `PENDING` or `LEASED` with an expired lease, so any idle worker heals the queue. The `attempts` counter is a fencing token: a worker whose lease was taken over gets `ErrLeaseLost` on every write. The only sweep (`ReapExhausted`, run inside each worker) fails jobs whose *final* attempt died.
- **OS process containment, not cleanup code.** FFmpeg runs in its own process group (`Setpgid`), so cancellation `SIGKILL`s the whole group. `Pdeathsig` kills it if the worker itself is `kill -9`'d (Linux). On Windows a Job Object with `KILL_ON_JOB_CLOSE` does both. macOS has no parent-death signal, so there FFmpeg finishes its chunk to a per-attempt path nobody reads.
- **Balance invariants as `CHECK` constraints.** `SELECT … FOR UPDATE` on the account serializes credit changes. The schema rejects any bug that gets past it: `reserved_credits <= balance_credits`, non-negative balances, a hold is settled iff `settled_at` is set, and a lease exists iff the chunk is `LEASED`.

## Verified Failure Modes

Every case runs against real Postgres (and real FFmpeg where relevant) under `go test -v -race ./...`. There are no mocks.

| Failure | Test |
|---|---|
| 50 concurrent retries of one request produce one job, one hold and one reservation | [`ledger_test.go`](internal/ledger/ledger_test.go) `TestReserveExport_IdempotencyStorm` |
| 50 concurrent requests against too few credits never over-reserve | `TestReserveExport_OverdraftRace` |
| A hold can't be both captured and voided, and repeats are no-ops | `TestCaptureAndVoidHold` |
| 50 workers on 300 chunks: no chunk claimed twice, hold captured once | [`queue_test.go`](internal/queue/queue_test.go) `TestClaim_ConcurrentWorkersNeverDoubleClaim` |
| An expired lease is reclaimed, and the zombie worker is fenced off | `TestClaim_ExpiredLeaseIsReclaimedAndZombieIsFenced` |
| A zombie's `Complete` races 20 reclaimers, and exactly one side wins | `TestExpiredLease_ZombieCompleteRacesReclaim` |
| Exhausted retries fail the job and void the hold, never charging it | `TestFail_RetriesThenFailsJobAndVoidsHold`, `TestFail_FinalFailureRacesCompletions` |
| A worker that dies on its last attempt is reaped | `TestReapExhausted_FailsJobsStuckOnLastAttempt` |
| A crashed muxer is replaced and fenced, and the job is charged once | `TestMux_CrashedMuxerIsReplacedAndFenced`, `TestMux_ExhaustedMuxFailsJobAndVoidsHold` |
| A real worker process is `SIGKILL`ed mid-render: the chunk is reclaimed after the lease expires, the output has every frame, and the hold is charged once | [`recovery_test.go`](internal/worker/recovery_test.go) `TestRecovery_KilledWorkerChunkIsReclaimed` |
| Cancelling a render kills FFmpeg's process group immediately | [`media_test.go`](internal/media/media_test.go) `TestRenderChunk_CancelKillsFFmpeg` |

```bash
docker compose up -d
go test -v -race ./...
```

Never weaken or edit an existing test to make it pass.

## Benchmark

`./scripts/demo.sh --bench` renders `tmp/media/input_2m.mp4` (3,600 frames, 8 chunks) with 1 worker, then 4, in a scratch database (`muxledger_bench`). Wall clock runs from job creation to completion. Total compute is the sum of every chunk attempt's render time.

| Workers | Wall clock | Total compute | Speedup |
|---|---|---|---|
| 1 | 13.0s | 12.6s | 1.00× |
| 4 | 12.1s | 45.1s | 1.08× |

Measured on one Windows machine with 24 logical CPUs.

All workers share one host's CPUs, and x264 already uses every core. With 4 workers, four encoders compete for the same cores, so each chunk renders about 3.6× slower (45.1s of compute against 12.6s) and wall clock drops only 7%. On one machine, extra workers add fault tolerance; throughput scales with machines.
