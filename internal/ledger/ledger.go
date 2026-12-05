// Package ledger reserves, captures and voids credits for export jobs.
//
// Every operation that touches an account's credits first takes a row lock on
// that account (SELECT ... FOR UPDATE). This serializes all credit changes per
// account, which is what makes the idempotency lookup and the balance check
// race-free under READ COMMITTED. The CHECK constraints in the schema are the
// backstop if this code is ever wrong.
//
// Settlement locks accounts -> credit_holds. ReserveExport locks only the
// account and inserts new rows. Callers of the *Tx variants may hold job and
// chunk locks first (see package queue); nothing here waits on those, so the
// order export_jobs -> export_chunks -> accounts -> credit_holds is acyclic.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrAccountNotFound     = errors.New("ledger: account not found")
	ErrInsufficientCredits = errors.New("ledger: insufficient credits")
	// ErrIdempotencyConflict means the key was already used for a request with
	// different parameters.
	ErrIdempotencyConflict = errors.New("ledger: idempotency key reused with different parameters")
	ErrHoldNotFound        = errors.New("ledger: credit hold not found")
	// ErrHoldSettled means the hold was already settled the other way
	// (capturing a voided hold, or voiding a captured one).
	ErrHoldSettled    = errors.New("ledger: credit hold already settled")
	ErrInvalidRequest = errors.New("ledger: invalid request")
)

// Hold statuses, as stored in credit_holds.status.
const (
	HoldHeld     = "HELD"
	HoldCaptured = "CAPTURED"
	HoldVoided   = "VOIDED"
)

// Chunk is one time range of the export, in milliseconds of source media.
// Frames is the exact number of video frames in the range, if known; the
// worker needs it to stop a render precisely on the boundary.
type Chunk struct {
	StartMs int64
	EndMs   int64
	Frames  int
}

type ReserveExportParams struct {
	AccountID      uuid.UUID
	IdempotencyKey string
	CostCredits    int64
	Chunks         []Chunk
	InputPath      string // source media the worker renders from
	OutputPath     string // where the worker writes the finished export
}

type Reservation struct {
	JobID       uuid.UUID
	HoldID      uuid.UUID
	CostCredits int64
	// Replayed is true when the idempotency key matched an existing job and
	// nothing new was written.
	Replayed bool
}

type Ledger struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Ledger {
	return &Ledger{pool: pool}
}

// ReserveExport creates the export job, its credit hold and its chunks, and
// moves CostCredits from spendable to reserved, all in one transaction.
//
// Repeating a call with the same (AccountID, IdempotencyKey) and the same
// parameters returns the original reservation with Replayed set; it never
// reserves twice.
func (l *Ledger) ReserveExport(ctx context.Context, p ReserveExportParams) (Reservation, error) {
	if err := p.validate(); err != nil {
		return Reservation{}, err
	}

	var res Reservation
	err := pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		var balance, reserved int64
		err := tx.QueryRow(ctx,
			`SELECT balance_credits, reserved_credits FROM accounts WHERE id = $1 FOR UPDATE`,
			p.AccountID,
		).Scan(&balance, &reserved)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAccountNotFound
		}
		if err != nil {
			return fmt.Errorf("lock account: %w", err)
		}

		// We hold the account lock, so any earlier request with this key has
		// either committed (and is visible to this new statement) or rolled back.
		var existing Reservation
		var totalChunks int
		var inputPath, outputPath string
		err = tx.QueryRow(ctx,
			`SELECT j.id, h.id, j.cost_credits, j.total_chunks, j.input_path, j.output_path
			   FROM export_jobs j
			   JOIN credit_holds h ON h.job_id = j.id
			  WHERE j.account_id = $1 AND j.idempotency_key = $2`,
			p.AccountID, p.IdempotencyKey,
		).Scan(&existing.JobID, &existing.HoldID, &existing.CostCredits, &totalChunks, &inputPath, &outputPath)
		switch {
		case err == nil:
			if existing.CostCredits != p.CostCredits || totalChunks != len(p.Chunks) ||
				inputPath != p.InputPath || outputPath != p.OutputPath {
				return ErrIdempotencyConflict
			}
			existing.Replayed = true
			res = existing
			return nil
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("look up idempotency key: %w", err)
		}

		if balance-reserved < p.CostCredits {
			return ErrInsufficientCredits
		}

		res = Reservation{JobID: uuid.New(), HoldID: uuid.New(), CostCredits: p.CostCredits}

		if _, err := tx.Exec(ctx,
			`INSERT INTO export_jobs
			        (id, account_id, idempotency_key, cost_credits, total_chunks, input_path, output_path)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			res.JobID, p.AccountID, p.IdempotencyKey, p.CostCredits, len(p.Chunks), p.InputPath, p.OutputPath,
		); err != nil {
			return fmt.Errorf("insert job: %w", err)
		}

		if _, err := tx.Exec(ctx,
			`UPDATE accounts
			    SET reserved_credits = reserved_credits + $2, updated_at = now()
			  WHERE id = $1`,
			p.AccountID, p.CostCredits,
		); err != nil {
			return fmt.Errorf("reserve credits: %w", err)
		}

		if _, err := tx.Exec(ctx,
			`INSERT INTO credit_holds (id, job_id, account_id, amount) VALUES ($1, $2, $3, $4)`,
			res.HoldID, res.JobID, p.AccountID, p.CostCredits,
		); err != nil {
			return fmt.Errorf("insert hold: %w", err)
		}

		ids := make([]uuid.UUID, len(p.Chunks))
		idx := make([]int32, len(p.Chunks))
		starts := make([]int64, len(p.Chunks))
		ends := make([]int64, len(p.Chunks))
		frames := make([]int32, len(p.Chunks))
		for i, c := range p.Chunks {
			ids[i], idx[i], starts[i], ends[i], frames[i] = uuid.New(), int32(i), c.StartMs, c.EndMs, int32(c.Frames)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO export_chunks (id, job_id, chunk_index, start_ms, end_ms, frames)
			 SELECT u.id, $1, u.idx, u.start_ms, u.end_ms, u.frames
			   FROM unnest($2::uuid[], $3::int[], $4::bigint[], $5::bigint[], $6::int[])
			        AS u(id, idx, start_ms, end_ms, frames)`,
			res.JobID, ids, idx, starts, ends, frames,
		); err != nil {
			return fmt.Errorf("insert chunks: %w", err)
		}
		return nil
	})
	if err != nil {
		return Reservation{}, err
	}
	return res, nil
}

// CaptureHold charges a held reservation: the credits leave both the balance
// and the reserved amount. Capturing an already-captured hold is a no-op.
func (l *Ledger) CaptureHold(ctx context.Context, jobID uuid.UUID) error {
	return pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		return CaptureHoldTx(ctx, tx, jobID)
	})
}

// VoidHold releases a held reservation back to spendable credits. Voiding an
// already-voided hold is a no-op.
func (l *Ledger) VoidHold(ctx context.Context, jobID uuid.UUID) error {
	return pgx.BeginFunc(ctx, l.pool, func(tx pgx.Tx) error {
		return VoidHoldTx(ctx, tx, jobID)
	})
}

// CaptureHoldTx is CaptureHold inside the caller's transaction, so settling
// the hold commits or rolls back together with the caller's job update.
func CaptureHoldTx(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) error {
	return settle(ctx, tx, jobID, HoldCaptured,
		`UPDATE accounts
		    SET balance_credits  = balance_credits  - $2,
		        reserved_credits = reserved_credits - $2,
		        updated_at = now()
		  WHERE id = $1`)
}

// VoidHoldTx is VoidHold inside the caller's transaction.
func VoidHoldTx(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) error {
	return settle(ctx, tx, jobID, HoldVoided,
		`UPDATE accounts
		    SET reserved_credits = reserved_credits - $2,
		        updated_at = now()
		  WHERE id = $1`)
}

func settle(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, target, accountSQL string) error {
	// Find the account without locking the hold, so we can take the
	// account lock first and keep the same lock order as ReserveExport.
	// A hold's account_id never changes, so this read cannot go stale.
	var accountID uuid.UUID
	err := tx.QueryRow(ctx,
		`SELECT account_id FROM credit_holds WHERE job_id = $1`, jobID,
	).Scan(&accountID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrHoldNotFound
	}
	if err != nil {
		return fmt.Errorf("find hold: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, accountID,
	); err != nil {
		return fmt.Errorf("lock account: %w", err)
	}

	var holdID uuid.UUID
	var amount int64
	var status string
	if err := tx.QueryRow(ctx,
		`SELECT id, amount, status FROM credit_holds WHERE job_id = $1 FOR UPDATE`, jobID,
	).Scan(&holdID, &amount, &status); err != nil {
		return fmt.Errorf("lock hold: %w", err)
	}
	switch status {
	case target:
		return nil // already settled this way: idempotent no-op
	case HoldHeld:
	default:
		return ErrHoldSettled
	}

	if _, err := tx.Exec(ctx, accountSQL, accountID, amount); err != nil {
		return fmt.Errorf("settle account: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE credit_holds SET status = $2, settled_at = now() WHERE id = $1`,
		holdID, target,
	); err != nil {
		return fmt.Errorf("settle hold: %w", err)
	}
	return nil
}

func (p ReserveExportParams) validate() error {
	switch {
	case p.AccountID == uuid.Nil:
		return fmt.Errorf("%w: account id is required", ErrInvalidRequest)
	case len(p.IdempotencyKey) == 0 || len(p.IdempotencyKey) > 255:
		return fmt.Errorf("%w: idempotency key must be 1-255 bytes", ErrInvalidRequest)
	case p.CostCredits <= 0:
		return fmt.Errorf("%w: cost must be positive", ErrInvalidRequest)
	case len(p.Chunks) == 0:
		return fmt.Errorf("%w: at least one chunk is required", ErrInvalidRequest)
	}
	for i, c := range p.Chunks {
		if c.StartMs < 0 || c.EndMs <= c.StartMs || c.Frames < 0 || c.Frames > math.MaxInt32 {
			return fmt.Errorf("%w: chunk %d has invalid range [%d, %d) or frame count %d", ErrInvalidRequest, i, c.StartMs, c.EndMs, c.Frames)
		}
	}
	return nil
}
