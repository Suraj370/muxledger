// Package queue hands export chunks to workers through Postgres.
//
// A worker claims one chunk with FOR UPDATE SKIP LOCKED, so concurrent
// claimers never block on or double-claim the same row. A claim is a lease
// with an expiry: if the worker dies, the chunk becomes claimable again once
// the lease expires. That is the self-healing part; there is no broker.
//
// Every claim increments the chunk's attempts counter and the lease records
// that number. Complete, Fail and Extend only act if the chunk is still
// LEASED by the same worker at the same attempt, so a worker whose lease
// expired and was re-claimed by someone else gets ErrLeaseLost instead of
// overwriting the new owner's state.
//
// Lock order: export_jobs -> export_chunks -> accounts -> credit_holds.
// Claim and Extend lock a single chunk and never wait on a job lock (Claim
// promotes the job to RUNNING only via SKIP LOCKED), so they cannot form a
// cycle with Complete/Fail, which lock the job first.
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
	// ErrNoWork means no chunk is claimable right now.
	ErrNoWork = errors.New("queue: no claimable chunk")
	// ErrLeaseLost means the lease expired and the chunk was re-claimed, or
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
	WorkerID   string
	Attempt    int // fencing token: the chunk's attempts value at claim time
	ExpiresAt  time.Time
}

type Queue struct {
	pool        *pgxpool.Pool
	maxAttempts int
}

// New returns a queue that gives each chunk at most maxAttempts claims before
// failing its job.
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
			       updated_at       = now()
			  FROM candidate
			 WHERE c.id = candidate.id
			RETURNING c.id, c.job_id, c.chunk_index, c.start_ms, c.end_ms, c.attempts, c.lease_expires_at`,
			workerID, leaseFor.Milliseconds(), q.maxAttempts,
		).Scan(&l.ChunkID, &l.JobID, &l.ChunkIndex, &l.StartMs, &l.EndMs, &l.Attempt, &l.ExpiresAt)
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
	var expires time.Time
	err := q.pool.QueryRow(ctx, `
		UPDATE export_chunks
		   SET lease_expires_at = now() + $4 * interval '1 millisecond', updated_at = now()
		 WHERE id = $1 AND status = 'LEASED' AND lease_owner = $2 AND attempts = $3
		RETURNING lease_expires_at`,
		l.ChunkID, l.WorkerID, l.Attempt, leaseFor.Milliseconds(),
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
// chunk, the job becomes COMPLETED and its credit hold is captured in the same
// transaction; jobCompleted reports that.
//
// A lease that expired but was not re-claimed can still complete: the work
// was done and nobody else has started it again.
func (q *Queue) Complete(ctx context.Context, l Lease) (jobCompleted bool, err error) {
	err = pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
		// The job lock serializes all Complete/Fail calls for this job, which
		// makes the "any chunks left?" count below exact.
		jobStatus, err := lockJob(ctx, tx, l.JobID)
		if err != nil {
			return err
		}

		tag, err := tx.Exec(ctx, `
			UPDATE export_chunks
			   SET status = 'DONE', lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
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
		if err := setJobStatus(ctx, tx, l.JobID, "COMPLETED"); err != nil {
			return err
		}
		if err := ledger.CaptureHoldTx(ctx, tx, l.JobID); err != nil {
			return fmt.Errorf("capture hold: %w", err)
		}
		jobCompleted = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return jobCompleted, nil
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

// ReapExhausted fails jobs that have a chunk whose last allowed lease expired:
// the worker died on its final attempt, so Claim will never hand the chunk out
// again and nobody will call Fail for it. Run it periodically. Returns the
// number of jobs it failed.
func (q *Queue) ReapExhausted(ctx context.Context) (int, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT DISTINCT job_id
		  FROM export_chunks
		 WHERE status = 'LEASED' AND lease_expires_at < now() AND attempts >= $1`,
		q.maxAttempts,
	)
	if err != nil {
		return 0, fmt.Errorf("find exhausted chunks: %w", err)
	}
	jobIDs, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return 0, fmt.Errorf("find exhausted chunks: %w", err)
	}

	reaped := 0
	for _, jobID := range jobIDs {
		err := pgx.BeginFunc(ctx, q.pool, func(tx pgx.Tx) error {
			status, err := lockJob(ctx, tx, jobID)
			if err != nil {
				return err
			}
			if status != "PENDING" && status != "RUNNING" {
				return nil // settled since we looked
			}
			// Recheck under the job lock: the holder may have finished in time.
			var chunkIndex, attempts int
			err = tx.QueryRow(ctx, `
				SELECT chunk_index, attempts
				  FROM export_chunks
				 WHERE job_id = $1 AND status = 'LEASED' AND lease_expires_at < now() AND attempts >= $2
				 ORDER BY chunk_index
				 LIMIT 1
				 FOR UPDATE`,
				jobID, q.maxAttempts,
			).Scan(&chunkIndex, &attempts)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("recheck exhausted chunk: %w", err)
			}
			if err := failJob(ctx, tx, jobID,
				fmt.Sprintf("chunk %d lease expired after %d attempts", chunkIndex, attempts),
			); err != nil {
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

func setJobStatus(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, status string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE export_jobs SET status = $2, updated_at = now() WHERE id = $1`, jobID, status,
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
		       last_error = $2, updated_at = now()
		 WHERE job_id = $1 AND status IN ('PENDING', 'LEASED')`,
		jobID, reason,
	); err != nil {
		return fmt.Errorf("fail remaining chunks: %w", err)
	}
	if err := setJobStatus(ctx, tx, jobID, "FAILED"); err != nil {
		return err
	}
	if err := ledger.VoidHoldTx(ctx, tx, jobID); err != nil {
		return fmt.Errorf("void hold: %w", err)
	}
	return nil
}
