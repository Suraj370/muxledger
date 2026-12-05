// Command worker claims export chunks from Postgres, renders them with
// FFmpeg, and muxes finished jobs. Run as many as you like against the same
// database and a shared work directory.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"muxledger/internal/media"
	"muxledger/internal/queue"
	"muxledger/internal/worker"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
		os.Exit(1)
	}
}

func run() error {
	hostname, _ := os.Hostname()
	var (
		dbURL       = flag.String("db", envOr("DATABASE_URL", "postgres://muxledger:muxledger@localhost:5432/muxledger?sslmode=disable"), "Postgres URL")
		id          = flag.String("id", fmt.Sprintf("%s-%d", hostname, os.Getpid()), "unique worker id")
		workDir     = flag.String("work-dir", envOr("MUXLEDGER_WORK_DIR", filepath.Join(os.TempDir(), "muxledger")), "directory shared by all workers for chunk renders")
		maxAttempts = flag.Int("max-attempts", 3, "claims per chunk (and per mux step) before the job fails")
		lease       = flag.Duration("lease", 15*time.Second, "lease length, renewed on every FFmpeg progress tick")
		poll        = flag.Duration("poll", 500*time.Millisecond, "idle poll interval")
		progress    = flag.Duration("progress-interval", 500*time.Millisecond, "how often a render reports progress and renews its lease")
	)
	flag.Parse()
	if *progress > 0 {
		media.ProgressInterval = *progress
	}

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("worker", *id)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}

	w := worker.New(queue.New(pool, *maxAttempts), worker.Config{
		ID:            *id,
		WorkDir:       *workDir,
		PollInterval:  *poll,
		LeaseDuration: *lease,
		Logger:        log,
	})
	log.Info("worker started", "work_dir", *workDir, "lease", lease.String(), "max_attempts", *maxAttempts)
	err = w.Run(ctx)
	log.Info("worker stopped")
	return err
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
