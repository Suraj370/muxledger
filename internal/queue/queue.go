// Package queue hands export work to workers through Postgres.
//
// There are two kinds of work, both leased the same way:
//
//   - Chunks: a worker claims one with FOR UPDATE SKIP LOCKED, so concurrent
//     claimers never block on or double-claim the same row.
//   - Mux steps: when a job's last chunk is DONE the job becomes MUXING, and a
//     worker claims the job itself to concatenate the chunks.
//
// A claim is a lease with an expiry: if the worker dies, the work becomes
// claimable again once the lease expires. That is the self-healing part;
// there is no broker.
//
// Every claim increments an attempts counter and the lease records that
// number. Completing, failing or extending a lease only works if the row is
// still held by the same worker at the same attempt, so a worker whose lease
// expired and was re-claimed by someone else gets ErrLeaseLost instead of
// overwriting the new owner's state.
//
// Credits move atomically with job state: the hold is captured in the same
// transaction that marks the job COMPLETED (FinishMux) and voided in the
// same transaction that marks it FAILED.
//
// Lock order: export_jobs -> export_chunks -> accounts -> credit_holds.
// Claim, Extend and ClaimMux never wait on a lock (they lock one row via SKIP
// LOCKED, or one chunk that only job-locking callers wait on), so they cannot
// form a cycle with the calls that lock the job first.
package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"muxledger/internal/ledger"
)

var (
	// ErrNoWork means nothing is claimable right now.
	ErrNoWork = errors.New("queue: no claimable work")
	// ErrLeaseLost means the lease expired and the work was re-claimed, or
	// the job was failed underneath it. The worker must stop and discard its output.
	ErrLeaseLost = errors.New("queue: lease lost")
)

// Lease is a claimed chunk. Pass it back unchanged to Complete, Fail or Extend.
type Lease struct {
	ChunkID    uuid.UUID
	JobID      uuid.UUID
	ChunkIndex int
	StartMs    int64
	EndMs      int64
	Frames     int    // exact frame count of the span; 0 if unknown
	InputPath  string // the job's source media
	WorkerID   string
	Attempt    int // fencing token: the chunk's attempts value at claim time
	ExpiresAt  time.Time
}

// MuxLease is a claimed mux step. Pass it back unchanged to FinishMux,
// FailMux or ExtendMux.
type MuxLease struct {
	JobID      uuid.UUID
	OutputPath string
	// Chunks are the job's DONE chunks in order; Attempt identifies which
	// render produced each one's output.
	Chunks    []DoneChunk
	WorkerID  string
	Attempt   int // fencing token: the job's mux_attempts value at claim time
	ExpiresAt time.Time
}

type DoneChunk struct {
	Index   int
	Attempt int
}

type Queue struct {
	pool        *pgxpool.Pool
	maxAttempts int
}

// New returns a queue that gives each chunk, and each job's mux step, at most
// maxAttempts claims before failing the job.
func New(pool *pgxpool.Pool, maxAttempts int) *Queue {
	if maxAttempts < 1 {
		panic("queue: maxAttempts must be >= 1")
	}
	return &Queue{pool: pool, maxAttempts: maxAttempts}
}

// Claim leases the oldest claimable chunk to workerID for leaseFor. A chunk is
// claimable when it is PENDING, or LEASED with an expired lease, and has
// attempts left. Returns ErrNoWork if there is none.
func (q *Queue) Claim(ctx context.Context, workerID string, leaseFor time.Duration) (Lease, error) {
	if workerID == "" || leaseFor <= 0 {
		return Lease{}, fmt.Errorf("queue: claim needs a worker id and a positive lease")
	}
	l := Lease{WorkerID: workerID}
	err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			WITH candidate AS (
				SELECT id
				  FROM export_chunks
				 WHERE (status = 'PENDING' OR (status = 'LEASED' AND lease_expires_at < now()))
				   AND attempts < $3
				 ORDER BY created_at, chunk_index
				 LIMIT 1
				 FOR UPDATE SKIP LOCKED
			)
			UPDATE export_chunks c
			   SET status           = 'LEASED',
			       lease_owner      = $1,
			       lease_expires_at = now() + $2 * interval '1 millisecond',
			       attempts         = c.attempts + 1,
			       -- Reclaiming an expired lease: bank the dead attempt's time
			       -- up to its last heartbeat. leased_at is NULL otherwise.
			       compute_ms       = c.compute_ms + `+bankedMs("c.updated_at", "c.leased_at")+`,
			       leased_at        = now(),
			       frames_rendered  = 0,
			       updated_at       = now()
			  FROM candidate, export_jobs j
			 WHERE c.id = candidate.id AND j.id = c.job_id
			RETURNING c.id, c.job_id, c.chunk_index, c.start_ms, c.end_ms, c.frames,
			          j.input_path, c.attempts, c.lease_expires_at`,
			workerID, leaseFor.Milliseconds(), q.maxAttempts,
		).Scan(&l.ChunkID, &l.JobID, &l.ChunkIndex, &l.StartMs, &l.EndMs, &l.Frames,
			&l.InputPath, &l.Attempt, &l.ExpiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoWork
		}
		if err != nil {
			return fmt.Errorf("claim chunk: %w", err)
		}

		// Best effort: if another transaction holds the job row, it is a
		// Complete/Fail for this job, which sets the status itself.
		if _, err := tx.Exec(ctx, `
			UPDATE export_jobs SET status = 'RUNNING', updated_at = now()
			 WHERE id = (SELECT id FROM export_jobs
			              WHERE id = $1 AND status = 'PENDING'
			              FOR UPDATE SKIP LOCKED)`,
			l.JobID,
		); err != nil {
			return fmt.Errorf("mark job running: %w", err)
		}
		return nil
	})
	if err != nil {
		return Lease{}, err
	}
	return l, nil
}

// Extend pushes the lease expiry to now+leaseFor. Long-running workers call it
// as a heartbeat. Returns the new expiry, or ErrLeaseLost.
func (q *Queue) Extend(ctx context.Context, l Lease, leaseFor time.Duration) (time.Time, error) {
	return q.extend(ctx, l, leaseFor, -1)
}

// Heartbeat is Extend that also records how many frames this attempt has
// rendered so far (clamped to the chunk's frame count, when known), so the
// API can report real progress.
func (q *Queue) Heartbeat(ctx context.Context, l Lease, framesRendered int, leaseFor time.Duration) (time.Time, error) {
	if framesRendered < 0 {
		framesRendered = 0
	}
	return q.extend(ctx, l, leaseFor, framesRendered)
}

// extend renews the lease; framesRendered < 0 leaves progress unchanged.
func (q *Queue) extend(ctx context.Context, l Lease, leaseFor time.Duration, framesRendered int) (time.Time, error) {
	var expires time.Time
	err := q.pool.QueryRow(ctx, `
		UPDATE export_chunks
		   SET lease_expires_at = now() + $4 * interval '1 millisecond',
		       frames_rendered  = CASE WHEN $5::int < 0 THEN frames_rendered
		                               WHEN frames > 0  THEN least($5::int, frames)
		                               ELSE $5::int END,
		       updated_at = now()
		 WHERE id = $1 AND status = 'LEASED' AND lease_owner = $2 AND attempts = $3
		RETURNING lease_expires_at`,
		l.ChunkID, l.WorkerID, l.Attempt, leaseFor.Milliseconds(), framesRendered,
	).Scan(&expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("extend lease: %w", err)
	}
	return expires, nil
}

// Complete marks the leased chunk DONE. If it was the job's last unfinished
// chunk, the job becomes MUXING (unclaimed, so ClaimMux will hand it out);
// muxReady reports that. Credits are not touched until FinishMux.
//
// A lease that expired but was not re-claimed can still complete: the work
// was done and nobody else has started it again.
func (q *Queue) Complete(ctx context.Context, l Lease) (muxReady bool, err error) {
	err = pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		// The job lock serializes all Complete/Fail calls for this job, which
		// makes the "any chunks left?" count below exact.
		jobStatus, err := lockJob(ctx, tx, l.JobID)
		if err != nil {
			return err
		}

		tag, err := tx.Exec(ctx, `
			UPDATE export_chunks
			   SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL,
			       compute_ms = compute_ms + `+bankedMs("now()", "leased_at")+`, leased_at = NULL,
			       frames_rendered = frames,
			       updated_at = now()
			 WHERE id = $1 AND job_id = $2 AND status = 'LEASED' AND lease_owner = $3 AND attempts = $4`,
			l.ChunkID, l.JobID, l.WorkerID, l.Attempt,
		)
		if err != nil {
			return fmt.Errorf("complete chunk: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}

		var remaining int
		if err := tx.QueryRow(ctx,
			`SELECT count(*) FROM export_chunks WHERE job_id = $1 AND status <> 'DONE'`, l.JobID,
		).Scan(&remaining); err != nil {
			return fmt.Errorf("count remaining chunks: %w", err)
		}

		if remaining > 0 {
			if jobStatus == "PENDING" {
				return setJobStatus(ctx, tx, l.JobID, "RUNNING")
			}
			return nil
		}
		if err := setJobStatus(ctx, tx, l.JobID, "MUXING"); err != nil {
			return err
		}
		muxReady = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return muxReady, nil
}

// Fail records a failed attempt. If the chunk has attempts left it goes back
// to PENDING for another worker. Otherwise the whole job fails: its remaining
// chunks are marked FAILED (their current holders will get ErrLeaseLost) and
// its credit hold is voided, all in one transaction. jobFailed reports that.
func (q *Queue) Fail(ctx context.Context, l Lease, reason string) (jobFailed bool, err error) {
	err = pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		if _, err := lockJob(ctx, tx, l.JobID); err != nil {
			return err
		}

		retry := l.Attempt < q.maxAttempts
		next := "FAILED"
		if retry {
			next = "PENDING"
		}
		tag, err := tx.Exec(ctx, `
			UPDATE export_chunks
			   SET status = $5, lease_owner = NULL, lease_expires_at = NULL,
			       compute_ms = compute_ms + `+bankedMs("now()", "leased_at")+`, leased_at = NULL,
			       -- A retry starts from frame 0; a final failure keeps where it died.
			       frames_rendered = CASE WHEN $5 = 'PENDING' THEN 0 ELSE frames_rendered END,
			       last_error = $6, updated_at = now()
			 WHERE id = $1 AND job_id = $2 AND status = 'LEASED' AND lease_owner = $3 AND attempts = $4`,
			l.ChunkID, l.JobID, l.WorkerID, l.Attempt, next, reason,
		)
		if err != nil {
			return fmt.Errorf("fail chunk: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		if retry {
			return nil
		}

		if err := failJob(ctx, tx, l.JobID,
			fmt.Sprintf("chunk %d failed after %d attempts: %s", l.ChunkIndex, l.Attempt, reason),
		); err != nil {
			return err
		}
		jobFailed = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return jobFailed, nil
}

// ClaimMux leases the mux step of a MUXING job that is unclaimed or whose mux
// lease expired, and has mux attempts left. Returns ErrNoWork if there is none.
func (q *Queue) ClaimMux(ctx context.Context, workerID string, leaseFor time.Duration) (MuxLease, error) {
	if workerID == "" || leaseFor <= 0 {
		return MuxLease{}, fmt.Errorf("queue: claim needs a worker id and a positive lease")
	}
	ml := MuxLease{WorkerID: workerID}
	err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			WITH candidate AS (
				SELECT id
				  FROM export_jobs
				 WHERE status = 'MUXING'
				   AND (mux_lease_expires_at IS NULL OR mux_lease_expires_at < now())
				   AND mux_attempts < $3
				 ORDER BY updated_at
				 LIMIT 1
				 FOR UPDATE SKIP LOCKED
			)
			UPDATE export_jobs j
			   SET mux_owner            = $1,
			       mux_lease_expires_at = now() + $2 * interval '1 millisecond',
			       mux_attempts         = j.mux_attempts + 1,
			       updated_at           = now()
			  FROM candidate
			 WHERE j.id = candidate.id
			RETURNING j.id, j.output_path, j.mux_attempts, j.mux_lease_expires_at`,
			workerID, leaseFor.Milliseconds(), q.maxAttempts,
		).Scan(&ml.JobID, &ml.OutputPath, &ml.Attempt, &ml.ExpiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoWork
		}
		if err != nil {
			return fmt.Errorf("claim mux: %w", err)
		}

		// Chunks of a MUXING job are all DONE and never change again.
		rows, err := tx.Query(ctx,
			`SELECT chunk_index, attempts FROM export_chunks WHERE job_id = $1 ORDER BY chunk_index`,
			ml.JobID)
		if err != nil {
			return fmt.Errorf("list chunks: %w", err)
		}
		ml.Chunks, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (DoneChunk, error) {
			var c DoneChunk
			err := r.Scan(&c.Index, &c.Attempt)
			return c, err
		})
		if err != nil {
			return fmt.Errorf("list chunks: %w", err)
		}
		return nil
	})
	if err != nil {
		return MuxLease{}, err
	}
	return ml, nil
}

// ExtendMux pushes the mux lease expiry to now+leaseFor, or returns ErrLeaseLost.
func (q *Queue) ExtendMux(ctx context.Context, ml MuxLease, leaseFor time.Duration) (time.Time, error) {
	var expires time.Time
	err := q.pool.QueryRow(ctx, `
		UPDATE export_jobs
		   SET mux_lease_expires_at = now() + $4 * interval '1 millisecond', updated_at = now()
		 WHERE id = $1 AND status = 'MUXING' AND mux_owner = $2 AND mux_attempts = $3
		RETURNING mux_lease_expires_at`,
		ml.JobID, ml.WorkerID, ml.Attempt, leaseFor.Milliseconds(),
	).Scan(&expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("extend mux lease: %w", err)
	}
	return expires, nil
}

// FinishMux marks the job COMPLETED and captures its credit hold, in one
// transaction. Call it only once the final output is in place.
func (q *Queue) FinishMux(ctx context.Context, ml MuxLease) error {
	return pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE export_jobs
			   SET status = 'COMPLETED', mux_owner = NULL, mux_lease_expires_at = NULL, updated_at = now()
			 WHERE id = $1 AND status = 'MUXING' AND mux_owner = $2 AND mux_attempts = $3`,
			ml.JobID, ml.WorkerID, ml.Attempt,
		)
		if err != nil {
			return fmt.Errorf("complete job: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		if err := ledger.CaptureHoldTx(ctx, tx, ml.JobID); err != nil {
			return fmt.Errorf("capture hold: %w", err)
		}
		return nil
	})
}

// FailMux records a failed mux attempt. With attempts left, the job stays
// MUXING and is released for another try. Otherwise the job fails and its
// hold is voided, in one transaction. jobFailed reports that.
func (q *Queue) FailMux(ctx context.Context, ml MuxLease, reason string) (jobFailed bool, err error) {
	err = pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE export_jobs
			   SET mux_owner = NULL, mux_lease_expires_at = NULL, last_error = $4, updated_at = now()
			 WHERE id = $1 AND status = 'MUXING' AND mux_owner = $2 AND mux_attempts = $3`,
			ml.JobID, ml.WorkerID, ml.Attempt, reason,
		)
		if err != nil {
			return fmt.Errorf("release mux: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		if ml.Attempt < q.maxAttempts {
			return nil
		}
		if err := failJob(ctx, tx, ml.JobID,
			fmt.Sprintf("mux failed after %d attempts: %s", ml.Attempt, reason),
		); err != nil {
			return err
		}
		jobFailed = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return jobFailed, nil
}

// ReapExhausted fails jobs whose last allowed lease expired, on a chunk or on
// the mux step: the worker died on its final attempt, so nothing will claim
// the work again and nobody will report the failure. Run it periodically.
// Returns the number of jobs it failed.
func (q *Queue) ReapExhausted(ctx context.Context) (int, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT job_id
		  FROM export_chunks
		 WHERE status = 'LEASED' AND lease_expires_at < now() AND attempts >= $1
		UNION
		SELECT id
		  FROM export_jobs
		 WHERE status = 'MUXING' AND mux_lease_expires_at < now() AND mux_attempts >= $1`,
		q.maxAttempts,
	)
	if err != nil {
		return 0, fmt.Errorf("find exhausted work: %w", err)
	}
	jobIDs, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return 0, fmt.Errorf("find exhausted work: %w", err)
	}

	reaped := 0
	for _, jobID := range jobIDs {
		err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
			// Recheck under the job lock: the holder may have finished in time.
			var reason string
			err := tx.QueryRow(ctx, `
				SELECT coalesce(CASE
				         WHEN j.status = 'MUXING'
				              AND j.mux_lease_expires_at < now() AND j.mux_attempts >= $2
				           THEN format('mux lease expired after %s attempts', j.mux_attempts)
				         WHEN j.status IN ('PENDING', 'RUNNING')
				           THEN (SELECT format('chunk %s lease expired after %s attempts', c.chunk_index, c.attempts)
				                   FROM export_chunks c
				                  WHERE c.job_id = j.id AND c.status = 'LEASED'
				                    AND c.lease_expires_at < now() AND c.attempts >= $2
				                  ORDER BY c.chunk_index
				                  LIMIT 1)
				       END, '')
				  FROM export_jobs j
				 WHERE j.id = $1
				   FOR UPDATE OF j`,
				jobID, q.maxAttempts,
			).Scan(&reason)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("recheck exhausted job: %w", err)
			}
			if reason == "" {
				return nil
			}
			if err := failJob(ctx, tx, jobID, reason); err != nil {
				return err
			}
			reaped++
			return nil
		})
		if err != nil {
			return reaped, err
		}
	}
	return reaped, nil
}

// bankedMs is a SQL expression for the milliseconds from `from` to `until`,
// or 0 when `from` is NULL (no attempt in flight). It banks an attempt's
// render time into export_chunks.compute_ms.
func bankedMs(until, from string) string {
	return fmt.Sprintf("greatest(0, (extract(epoch FROM (%s - %s)) * 1000)::bigint)", until, from)
}

// lockJob takes the job row lock and returns the job's status.
func lockJob(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) (string, error) {
	var status string
	err := tx.QueryRow(ctx,
		`SELECT status FROM export_jobs WHERE id = $1 FOR UPDATE`, jobID,
	).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLeaseLost // a lease for a job that doesn't exist is not a lease
	}
	if err != nil {
		return "", fmt.Errorf("lock job: %w", err)
	}
	return status, nil
}

// setJobStatus moves the job to status with no mux lease held: every caller
// either leaves MUXING, or enters it unclaimed.
func setJobStatus(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, status string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE export_jobs
		   SET status = $2, mux_owner = NULL, mux_lease_expires_at = NULL, updated_at = now()
		 WHERE id = $1`, jobID, status,
	); err != nil {
		return fmt.Errorf("set job %s: %w", status, err)
	}
	return nil
}

// failJob fails the job and every unfinished chunk of it, and voids its hold.
// The caller must hold the job lock.
func failJob(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, reason string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE export_chunks
		   SET status = 'FAILED', lease_owner = NULL, lease_expires_at = NULL,
		       -- In-flight attempts are banked up to their last heartbeat.
		       compute_ms = compute_ms + `+bankedMs("updated_at", "leased_at")+`, leased_at = NULL,
		       last_error = $2, updated_at = now()
		 WHERE job_id = $1 AND status IN ('PENDING', 'LEASED')`,
		jobID, reason,
	); err != nil {
		return fmt.Errorf("fail remaining chunks: %w", err)
	}
	if err := setJobStatus(ctx, tx, jobID, "FAILED"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE export_jobs SET last_error = $2 WHERE id = $1`, jobID, reason,
	); err != nil {
		return fmt.Errorf("record job error: %w", err)
	}
	if err := ledger.VoidHoldTx(ctx, tx, jobID); err != nil {
		return fmt.Errorf("void hold: %w", err)
	}
	return nil
}
