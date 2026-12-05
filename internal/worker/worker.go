// Package worker runs the render loop: claim a chunk, render it with FFmpeg
// while heartbeating its lease, report the result, and mux finished jobs.
//
// Workers share nothing but Postgres and WorkDir. Chunk renders are written
// to WorkDir/<job>/chunk-<index>-a<attempt>.mp4: each attempt gets its own
// file, so a dead worker's half-written output can never be mistaken for, or
// collide with, the retry's.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"muxledger/internal/media"
	"muxledger/internal/queue"
)

type Config struct {
	ID            string        // unique per worker process; recorded as the lease owner
	WorkDir       string        // shared by all workers
	PollInterval  time.Duration // idle wait between claims; default 500ms
	LeaseDuration time.Duration // lease length, renewed on every progress tick; default 15s
	ReapInterval  time.Duration // how often to fail jobs stuck on exhausted leases; default 5s
	Logger        *slog.Logger
}

type Worker struct {
	q   *queue.Queue
	cfg Config
	log *slog.Logger
}

func New(q *queue.Queue, cfg Config) *Worker {
	if cfg.ID == "" || cfg.WorkDir == "" {
		panic("worker: ID and WorkDir are required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 15 * time.Second
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Worker{q: q, cfg: cfg, log: cfg.Logger}
}

// ChunkPath is where attempt `attempt` of chunk `index` of a job is rendered.
func ChunkPath(workDir string, jobID uuid.UUID, index, attempt int) string {
	return filepath.Join(workDir, jobID.String(), fmt.Sprintf("chunk-%04d-a%d.mp4", index, attempt))
}

// Run claims and processes work until ctx is cancelled. Work in progress when
// ctx is cancelled is abandoned: FFmpeg is killed and the lease is left to
// expire, after which another worker retries it.
func (w *Worker) Run(ctx context.Context) error {
	var lastReap time.Time
	for ctx.Err() == nil {
		if time.Since(lastReap) >= w.cfg.ReapInterval {
			lastReap = time.Now()
			if n, err := w.q.ReapExhausted(ctx); err != nil && ctx.Err() == nil {
				w.log.Error("reap exhausted work", "err", err)
			} else if n > 0 {
				w.log.Warn("failed jobs stuck on exhausted leases", "jobs", n)
			}
		}

		worked, err := w.step(ctx)
		if err != nil && ctx.Err() == nil {
			w.log.Error("work step failed", "err", err)
		}
		if worked && err == nil {
			continue // there may be more: don't wait
		}
		select {
		case <-ctx.Done():
		case <-time.After(w.cfg.PollInterval):
		}
	}
	return nil
}

// step does one unit of work. Mux steps go first: they finish jobs.
func (w *Worker) step(ctx context.Context) (worked bool, err error) {
	ml, err := w.q.ClaimMux(ctx, w.cfg.ID, w.cfg.LeaseDuration)
	switch {
	case err == nil:
		return true, w.mux(ctx, ml)
	case !errors.Is(err, queue.ErrNoWork):
		return false, err
	}

	l, err := w.q.Claim(ctx, w.cfg.ID, w.cfg.LeaseDuration)
	switch {
	case err == nil:
		return true, w.render(ctx, l)
	case errors.Is(err, queue.ErrNoWork):
		return false, nil
	default:
		return false, err
	}
}

var errLeaseLost = errors.New("lease lost")

func (w *Worker) render(ctx context.Context, l queue.Lease) error {
	log := w.log.With("job", l.JobID, "chunk", l.ChunkIndex, "attempt", l.Attempt)
	out := ChunkPath(w.cfg.WorkDir, l.JobID, l.ChunkIndex, l.Attempt)
	log.Info("chunk claimed", "frames", l.Frames, "output", out)

	var renderErr error
	if l.Frames < 1 || l.InputPath == "" {
		renderErr = errors.New("chunk has no frame count or job has no input path")
	} else if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		renderErr = err
	}
	if renderErr != nil {
		return w.fail(ctx, log, l, renderErr)
	}

	renderCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	onProgress := func(frames int) {
		_, err := w.q.Heartbeat(ctx, l, frames, w.cfg.LeaseDuration)
		switch {
		case errors.Is(err, queue.ErrLeaseLost):
			cancel(errLeaseLost)
		case err != nil:
			// Keep rendering: if the database stays unreachable the lease
			// expires and Complete reports ErrLeaseLost.
			log.Warn("extend lease", "err", err)
		}
		log.Info("chunk progress", "frames_rendered", frames, "frames", l.Frames)
	}
	err := media.RenderChunk(renderCtx, media.Chunk{
		Segment: media.Segment{
			Index:    l.ChunkIndex,
			StartSec: float64(l.StartMs) / 1000,
			EndSec:   float64(l.EndMs) / 1000,
			Frames:   l.Frames,
		},
		InputPath:  l.InputPath,
		OutputPath: out,
	}, onProgress)
	switch {
	case ctx.Err() != nil:
		log.Info("shutting down mid-render; lease will expire")
		return nil
	case errors.Is(context.Cause(renderCtx), errLeaseLost):
		log.Warn("lease lost mid-render; abandoned chunk")
		return nil
	case err != nil:
		return w.fail(ctx, log, l, err)
	}

	muxReady, err := w.q.Complete(ctx, l)
	if errors.Is(err, queue.ErrLeaseLost) {
		log.Warn("lease lost before completion; discarded render")
		return nil
	}
	if err != nil {
		return fmt.Errorf("complete chunk: %w", err) // lease expires; the chunk is retried
	}
	log.Info("chunk done", "mux_ready", muxReady)
	return nil
}

func (w *Worker) fail(ctx context.Context, log *slog.Logger, l queue.Lease, cause error) error {
	log.Warn("chunk failed", "err", cause)
	jobFailed, err := w.q.Fail(ctx, l, cause.Error())
	if errors.Is(err, queue.ErrLeaseLost) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("fail chunk: %w", err)
	}
	if jobFailed {
		log.Error("job failed: chunk out of attempts; credits released")
	}
	return nil
}

func (w *Worker) mux(ctx context.Context, ml queue.MuxLease) error {
	log := w.log.With("job", ml.JobID, "mux_attempt", ml.Attempt)
	log.Info("mux claimed", "chunks", len(ml.Chunks), "output", ml.OutputPath)
	if ml.OutputPath == "" || len(ml.Chunks) == 0 {
		return w.failMux(ctx, log, ml, errors.New("job has no output path or no chunks"))
	}
	paths := make([]string, len(ml.Chunks))
	for i, c := range ml.Chunks {
		paths[i] = ChunkPath(w.cfg.WorkDir, ml.JobID, c.Index, c.Attempt)
	}

	// Concat is fast (-c copy) but not instant on long exports: heartbeat.
	muxCtx, cancel := context.WithCancelCause(ctx)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		t := time.NewTicker(w.cfg.LeaseDuration / 3)
		defer t.Stop()
		for {
			select {
			case <-muxCtx.Done():
				return
			case <-t.C:
				if _, err := w.q.ExtendMux(muxCtx, ml, w.cfg.LeaseDuration); errors.Is(err, queue.ErrLeaseLost) {
					cancel(errLeaseLost)
					return
				}
			}
		}
	}()

	// Write next to the output and rename into place, so the output path only
	// ever holds a complete file. The name is unique per mux attempt.
	ext := filepath.Ext(ml.OutputPath)
	partial := fmt.Sprintf("%s.partial-%d%s", strings.TrimSuffix(ml.OutputPath, ext), ml.Attempt, ext)
	err := os.MkdirAll(filepath.Dir(ml.OutputPath), 0o755)
	if err == nil {
		err = media.ConcatChunks(muxCtx, paths, partial)
	}
	if err == nil {
		err = os.Rename(partial, ml.OutputPath)
	}
	leaseLost := errors.Is(context.Cause(muxCtx), errLeaseLost)
	cancel(nil)
	<-heartbeatDone

	switch {
	case ctx.Err() != nil:
		_ = os.Remove(partial)
		log.Info("shutting down mid-mux; lease will expire")
		return nil
	case leaseLost:
		_ = os.Remove(partial)
		log.Warn("mux lease lost; abandoned mux")
		return nil
	case err != nil:
		_ = os.Remove(partial)
		return w.failMux(ctx, log, ml, err)
	}

	if err := w.q.FinishMux(ctx, ml); errors.Is(err, queue.ErrLeaseLost) {
		// Another muxer took over and will finish; it writes the same bytes.
		log.Warn("mux lease lost before finishing")
		return nil
	} else if err != nil {
		return fmt.Errorf("finish mux: %w", err) // lease expires; the mux is retried
	}
	log.Info("export completed; credits captured", "output", ml.OutputPath)

	if err := os.RemoveAll(filepath.Join(w.cfg.WorkDir, ml.JobID.String())); err != nil {
		log.Warn("remove chunk renders", "err", err)
	}
	return nil
}

func (w *Worker) failMux(ctx context.Context, log *slog.Logger, ml queue.MuxLease, cause error) error {
	log.Warn("mux failed", "err", cause)
	jobFailed, err := w.q.FailMux(ctx, ml, cause.Error())
	if errors.Is(err, queue.ErrLeaseLost) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("fail mux: %w", err)
	}
	if jobFailed {
		log.Error("job failed: mux out of attempts; credits released")
	}
	return nil
}
