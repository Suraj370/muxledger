#!/usr/bin/env bash
# Run the muxledger demo, or benchmark 1 worker against 4.
#
#   ./scripts/demo.sh           Postgres, API on :8080, 4 workers; prints a kill
#                               command per worker. Ctrl-C stops everything.
#   ./scripts/demo.sh --bench   Renders the same clip with 1 worker, then 4, in a
#                               scratch database; prints wall clock, speedup and
#                               total compute.
#
# Needs bash 3.2+, Docker Compose v2, Go 1.25+, ffmpeg/ffprobe and curl.
# Env: PORT (default 8080), CHUNKS (GOP chunks per export, default 8).
set -euo pipefail

cd "$(dirname "$0")/.."

PORT=${PORT:-8080}
BENCH_PORT=18080
CHUNKS=${CHUNKS:-8}
WORKERS=4
CLIP=tmp/media/input_2m.mp4
BIN=tmp/bin
LOGS=tmp/logs
DB=muxledger
BENCH_DB=muxledger_bench
DEMO_ACCOUNT=00000000-0000-0000-0000-000000000001

PIDS=()  # every process this script started; cleanup stops them all
NAMES=()

say() { printf '\033[1;32m==>\033[0m %s\n' "$*"; }
die() { printf '\033[1;31merror:\033[0m %s\n' "$*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "$1 is not on PATH"; }

usage() {
  sed -n '2,11s/^# \{0,1\}//p' "$0"
  exit "${1:-0}"
}

# ---------------------------------------------------------------- processes

# spawn NAME LOG CMD...: start CMD in the background. CMD is exec'd directly
# (no subshell), so $! is its own PID and `kill -9` hits the real process.
spawn() {
  local name=$1 log=$2
  shift 2
  "$@" >"$log" 2>&1 &
  PIDS+=("$!")
  NAMES+=("$name")
}

alive() { kill -0 "$1" 2>/dev/null; }

# stop PID...: SIGTERM (workers and API shut down gracefully), then SIGKILL
# whatever is still running after 10s.
stop() {
  local pid i any
  for pid in "$@"; do kill -TERM "$pid" 2>/dev/null || true; done
  for i in $(seq 1 100); do
    any=
    for pid in "$@"; do alive "$pid" && any=1; done
    [ -z "$any" ] && break
    sleep 0.1
  done
  for pid in "$@"; do kill -KILL "$pid" 2>/dev/null || true; done
  wait "$@" 2>/dev/null || true
}

cleanup() {
  trap - INT TERM EXIT
  if [ ${#PIDS[@]} -gt 0 ]; then
    echo
    say "stopping ${#PIDS[@]} processes (Postgres keeps running; 'docker compose stop' to stop it)"
    stop "${PIDS[@]}"
  fi
}
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM
trap cleanup EXIT

# Git Bash / Cygwin: the PID bash knows is not the one Task Manager shows.
winpid() { [ -r "/proc/$1/winpid" ] && cat "/proc/$1/winpid" || true; }

# ---------------------------------------------------------------- postgres

psql_db() { # DB ARGS...: psql inside the compose container
  local db=$1
  shift
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -q -U muxledger -d "$db" "$@"
}

query() { # DB SQL: one unaligned value
  psql_db "$1" -tAc "$2" | tr -d '\r'
}

# How to tell whether each migration has been applied. Compose applies them
# all on a fresh volume; an older volume may be missing the newer ones.
migration_applied() { # DB FILE
  local q col="SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE"
  case "$(basename "$2")" in
    001_init.sql)     q="SELECT to_regclass('public.accounts') IS NOT NULL" ;;
    002_worker.sql)   q="$col table_name = 'export_jobs' AND column_name = 'input_path')" ;;
    003_progress.sql) q="$col table_name = 'export_chunks' AND column_name = 'frames_rendered')" ;;
    *) die "scripts/demo.sh cannot tell whether $2 is applied: add it to migration_applied" ;;
  esac
  [ "$(query "$1" "$q")" = t ]
}

migrate() { # DB
  local f
  for f in migrations/*.sql; do
    migration_applied "$1" "$f" && continue
    say "applying $f to $1"
    psql_db "$1" <"$f" >/dev/null
  done
}

# ---------------------------------------------------------------- setup

setup() {
  local t
  for t in docker go ffmpeg ffprobe curl; do need "$t"; done
  mkdir -p "$BIN" "$LOGS" tmp/media

  say "starting Postgres"
  docker compose up -d --wait postgres >/dev/null
  migrate "$DB"

  say "building cmd/api and cmd/worker"
  EXE=$(go env GOEXE)
  go build -o "$BIN/api$EXE" ./cmd/api
  go build -o "$BIN/worker$EXE" ./cmd/worker

  if [ ! -s "$CLIP" ]; then
    say "generating 2-minute 1080p test clip: $CLIP"
    # A keyframe every second, so the clip splits into even GOP chunks.
    ffmpeg -hide_banner -nostdin -loglevel error \
      -f lavfi -i testsrc2=duration=120:size=1920x1080:rate=30 \
      -c:v libx264 -preset veryfast -crf 30 -g 30 -pix_fmt yuv420p \
      -y "$CLIP.partial.mp4"
    mv "$CLIP.partial.mp4" "$CLIP"
  fi
}

start_api() { # PORT DB EXPORT_DIR
  if curl -s -o /dev/null "http://127.0.0.1:$1/"; then
    die "port $1 is already in use"
  fi
  spawn api "$LOGS/api-$1.log" "$BIN/api$EXE" -addr "127.0.0.1:$1" \
    -db "postgres://muxledger:muxledger@localhost:5432/$2?sslmode=disable" \
    -demo-source "$CLIP" -export-dir "$3" -chunks "$CHUNKS"
  local pid=$! i
  for i in $(seq 1 150); do
    curl -fs -o /dev/null "http://127.0.0.1:$1/accounts/$DEMO_ACCOUNT" && return 0
    alive "$pid" || { tail -n 20 "$LOGS/api-$1.log" >&2; die "the API exited"; }
    sleep 0.2
  done
  die "the API did not come up on :$1 (see $LOGS/api-$1.log)"
}

start_worker() { # ID DB WORK_DIR: sets WORKER_PID once the worker is polling
  local log="$LOGS/$1.log" i
  spawn "$1" "$log" "$BIN/worker$EXE" -id "$1" -work-dir "$3" \
    -db "postgres://muxledger:muxledger@localhost:5432/$2?sslmode=disable"
  WORKER_PID=$!
  for i in $(seq 1 150); do
    grep -q '"msg":"worker started"' "$log" 2>/dev/null && return 0
    alive "$WORKER_PID" || { tail -n 20 "$log" >&2; die "$1 exited"; }
    sleep 0.2
  done
  die "$1 did not start (see $log)"
}

# ---------------------------------------------------------------- demo

W_IDS=()   # demo workers, parallel arrays: id, pid, "1" once reported dead
W_PIDS=()
W_GONE=()

add_worker() { # ID: start a demo worker and print its kill commands
  local pid wp
  start_worker "$1" "$DB" tmp/work
  pid=$WORKER_PID
  W_IDS+=("$1")
  W_PIDS+=("$pid")
  W_GONE+=("")
  wp=$(winpid "$pid")
  printf '  %-9s pid %-7s  kill -9 %s' "$1" "$pid" "$pid"
  [ -n "$wp" ] && printf '      (PowerShell: Stop-Process -Force -Id %s)' "$wp"
  echo
}

demo() {
  local i
  setup
  start_api "$PORT" "$DB" tmp/exports

  echo
  printf '  \033[1mDashboard\033[0m  http://localhost:%s   (click "Start demo export")\n\n' "$PORT"
  for i in $(seq 1 "$WORKERS"); do add_worker "worker-$i"; done
  echo
  echo "  Kill a worker while its chunk is rendering: its lease expires in 15s and"
  echo "  another worker reclaims the chunk. For more time to catch one mid-render,"
  echo "  start with CHUNKS=4 (fewer, longer chunks)."
  echo "  Logs: $LOGS/   Ctrl-C stops everything."
  echo

  local api_pid=${PIDS[0]}
  while :; do
    alive "$api_pid" || { tail -n 20 "$LOGS/api-$PORT.log" >&2; die "the API exited"; }
    for i in "${!W_PIDS[@]}"; do
      if [ -z "${W_GONE[$i]}" ] && ! alive "${W_PIDS[$i]}"; then
        W_GONE[i]=1
        wait "${W_PIDS[$i]}" 2>/dev/null || true # reap it quietly: no "Killed" line from bash
        say "${W_IDS[$i]} (pid ${W_PIDS[$i]}) is gone; its lease will expire and another worker takes over"
      fi
    done
    sleep 1
  done
}

# ---------------------------------------------------------------- bench

ms_to_s() { awk -v ms="$1" 'BEGIN { printf "%.1fs", ms / 1000 }'; }

# run_bench N: render the clip with N workers. Sets RUN_WALL_MS, RUN_COMPUTE_MS.
run_bench() {
  local n=$1 i key resp job status frames total
  local -a pids=()
  for i in $(seq 1 "$n"); do
    start_worker "bench-$n-$i" "$BENCH_DB" tmp/bench/work
    pids+=("$WORKER_PID")
  done

  key="bench-$n-$$-$(date +%s)"
  resp=$(curl -fsS -X POST "http://127.0.0.1:$BENCH_PORT/export" \
    -H "Idempotency-Key: $key" -H 'Content-Type: application/json' \
    -d "{\"source_path\": \"$CLIP\", \"target_chunks\": $CHUNKS}") || die "POST /export failed"
  job=$(printf '%s' "$resp" | sed -n 's/.*"job_id":"\([^"]*\)".*/\1/p')
  total=$(printf '%s' "$resp" | sed -n 's/.*"total_frames":\([0-9]*\).*/\1/p')
  [ -n "$job" ] || die "unexpected response: $resp"
  BENCH_FRAMES=$total

  # Workers were already polling, so the clock (job creation to completion,
  # from database timestamps) measures rendering and muxing only.
  for i in $(seq 1 2400); do
    status=$(query "$BENCH_DB" "SELECT status FROM export_jobs WHERE id = '$job'")
    case "$status" in COMPLETED | FAILED | CANCELLED) break ;; esac
    if [ $((i % 4)) -eq 0 ]; then
      frames=$(query "$BENCH_DB" "SELECT coalesce(sum(frames_rendered), 0) FROM export_chunks WHERE job_id = '$job'")
      printf '\r  %d worker(s): %s / %s frames ' "$n" "$frames" "$total"
    fi
    sleep 0.5
  done
  printf '\r\033[K'
  [ "$status" = COMPLETED ] ||
    die "$n-worker run ended ${status:-TIMED OUT}: $(query "$BENCH_DB" "SELECT coalesce(last_error, '') FROM export_jobs WHERE id = '$job'")"

  RUN_WALL_MS=$(query "$BENCH_DB" "SELECT (extract(epoch FROM updated_at - created_at) * 1000)::bigint FROM export_jobs WHERE id = '$job'")
  RUN_COMPUTE_MS=$(query "$BENCH_DB" "SELECT sum(compute_ms) FROM export_chunks WHERE job_id = '$job'")
  say "$n worker(s): wall $(ms_to_s "$RUN_WALL_MS"), compute $(ms_to_s "$RUN_COMPUTE_MS")"
  stop "${pids[@]}"
}

bench() {
  setup
  say "creating scratch database $BENCH_DB"
  psql_db postgres -c "DROP DATABASE IF EXISTS $BENCH_DB WITH (FORCE)" -c "CREATE DATABASE $BENCH_DB" >/dev/null
  migrate "$BENCH_DB"
  rm -rf tmp/bench
  start_api "$BENCH_PORT" "$BENCH_DB" tmp/bench/exports

  run_bench 1
  local wall1=$RUN_WALL_MS compute1=$RUN_COMPUTE_MS
  run_bench "$WORKERS"
  local wall4=$RUN_WALL_MS compute4=$RUN_COMPUTE_MS
  rm -rf tmp/bench # two rendered exports; the numbers are all we keep

  local speedup cpus
  speedup=$(awk -v a="$wall1" -v b="$wall4" 'BEGIN { printf "%.2f", a / b }')
  cpus=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo '?')
  echo
  printf '  %s · %s frames · %s chunks · %s CPUs\n\n' "$CLIP" "$BENCH_FRAMES" "$CHUNKS" "$cpus"
  printf '  %-8s %-10s %-14s %s\n' workers wall total-compute speedup
  printf '  %-8s %-10s %-14s %s\n' 1 "$(ms_to_s "$wall1")" "$(ms_to_s "$compute1")" 1.00x
  printf '  %-8s %-10s %-14s %s\n' "$WORKERS" "$(ms_to_s "$wall4")" "$(ms_to_s "$compute4")" "${speedup}x"
  echo
  echo "  README rows:"
  printf '  | 1 | %s | %s | 1.00× |\n' "$(ms_to_s "$wall1")" "$(ms_to_s "$compute1")"
  printf '  | %s | %s | %s | %s× |\n' "$WORKERS" "$(ms_to_s "$wall4")" "$(ms_to_s "$compute4")" "$speedup"
}

# ---------------------------------------------------------------- main

case "${1:-}" in
  "") demo ;;
  --bench) bench ;;
  -h | --help) usage ;;
  *) echo "unknown option: $1" >&2; usage 2 >&2 ;;
esac
