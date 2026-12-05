package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"muxledger/internal/ledger"
)

const defaultDatabaseURL = "postgres://muxledger:muxledger@localhost:5432/muxledger?sslmode=disable"

// newPool connects to the docker-compose Postgres. The pool is sized above the
// goroutine count so every goroutine holds its own connection and the races
// happen inside Postgres, not in the pool's acquire queue.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = defaultDatabaseURL
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	cfg.MaxConns = 60
	cfg.MinConns = 55 // dial up front so connection setup doesn't stagger the start

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping postgres (is `docker compose up -d` running?): %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// newAccount inserts a fresh account so each test owns its rows and needs no cleanup.
func newAccount(t *testing.T, pool *pgxpool.Pool, balance int64) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO accounts (id, balance_credits) VALUES ($1, $2)`, id, balance,
	); err != nil {
		t.Fatalf("insert account: %v", err)
	}
	return id
}

type accountState struct {
	balance, reserved   int64
	jobs, holds, chunks int
	heldCount, heldSum  int64
}

func loadState(t *testing.T, pool *pgxpool.Pool, accountID uuid.UUID) accountState {
	t.Helper()
	var s accountState
	err := pool.QueryRow(context.Background(), `
		SELECT a.balance_credits,
		       a.reserved_credits,
		       (SELECT count(*) FROM export_jobs WHERE account_id = a.id),
		       (SELECT count(*) FROM credit_holds WHERE account_id = a.id),
		       (SELECT count(*) FROM export_chunks c JOIN export_jobs j ON j.id = c.job_id
		         WHERE j.account_id = a.id),
		       (SELECT count(*) FROM credit_holds WHERE account_id = a.id AND status = 'HELD'),
		       (SELECT coalesce(sum(amount), 0) FROM credit_holds WHERE account_id = a.id AND status = 'HELD')
		  FROM accounts a WHERE a.id = $1`, accountID,
	).Scan(&s.balance, &s.reserved, &s.jobs, &s.holds, &s.chunks, &s.heldCount, &s.heldSum)
	if err != nil {
		t.Fatalf("load account state: %v", err)
	}
	return s
}

func chunks(n int) []ledger.Chunk {
	out := make([]ledger.Chunk, n)
	for i := range out {
		out[i] = ledger.Chunk{StartMs: int64(i) * 10_000, EndMs: int64(i+1) * 10_000}
	}
	return out
}

// storm releases n goroutines at the same instant and collects their results.
func storm(n int, fn func(i int) (ledger.Reservation, error)) ([]ledger.Reservation, []error) {
	results := make([]ledger.Reservation, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = fn(i)
		}()
	}
	close(start)
	wg.Wait()
	return results, errs
}

// 50 concurrent retries of the same request must produce exactly one job, one
// hold and one reservation, and every caller must get that same job back.
func TestReserveExport_IdempotencyStorm(t *testing.T) {
	const (
		goroutines = 50
		balance    = 1_000
		cost       = 40
		numChunks  = 4
	)
	pool := newPool(t)
	l := ledger.New(pool)
	accountID := newAccount(t, pool, balance)
	params := ledger.ReserveExportParams{
		AccountID:      accountID,
		IdempotencyKey: "storm-" + uuid.NewString(),
		CostCredits:    cost,
		Chunks:         chunks(numChunks),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	results, errs := storm(goroutines, func(int) (ledger.Reservation, error) {
		return l.ReserveExport(ctx, params)
	})

	var created int
	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d: ReserveExport: %v", i, err)
		}
		if !results[i].Replayed {
			created++
		}
		if results[i].JobID != results[0].JobID || results[i].HoldID != results[0].HoldID {
			t.Errorf("goroutine %d got job %s / hold %s, want job %s / hold %s",
				i, results[i].JobID, results[i].HoldID, results[0].JobID, results[0].HoldID)
		}
	}
	if created != 1 {
		t.Errorf("non-replayed results = %d, want exactly 1", created)
	}

	s := loadState(t, pool, accountID)
	if s.jobs != 1 {
		t.Errorf("export_jobs = %d, want 1", s.jobs)
	}
	if s.holds != 1 || s.heldCount != 1 {
		t.Errorf("credit_holds = %d (HELD %d), want 1 (HELD 1)", s.holds, s.heldCount)
	}
	if s.reserved != cost {
		t.Errorf("reserved_credits = %d, want %d (one reservation)", s.reserved, cost)
	}
	if s.heldSum != s.reserved {
		t.Errorf("sum of HELD holds = %d, reserved_credits = %d: ledger out of balance", s.heldSum, s.reserved)
	}
	if s.balance != balance {
		t.Errorf("balance_credits = %d, want %d (reserve must not charge)", s.balance, balance)
	}
	if s.chunks != numChunks {
		t.Errorf("export_chunks = %d, want %d", s.chunks, numChunks)
	}
}

// 50 concurrent 30-credit requests against 100 credits: exactly floor(100/30)=3
// may win, every loser must see ErrInsufficientCredits, and the account must
// never be over-reserved.
func TestReserveExport_OverdraftRace(t *testing.T) {
	const (
		goroutines = 50
		balance    = 100
		cost       = 30
		wantOK     = 3
	)
	pool := newPool(t)
	l := ledger.New(pool)
	accountID := newAccount(t, pool, balance)
	runID := uuid.NewString()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, errs := storm(goroutines, func(i int) (ledger.Reservation, error) {
		return l.ReserveExport(ctx, ledger.ReserveExportParams{
			AccountID:      accountID,
			IdempotencyKey: fmt.Sprintf("overdraft-%s-%d", runID, i),
			CostCredits:    cost,
			Chunks:         chunks(2),
		})
	})

	var ok, insufficient int
	for i, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ledger.ErrInsufficientCredits):
			insufficient++
		default:
			t.Errorf("goroutine %d: unexpected error: %v", i, err)
		}
	}
	if ok != wantOK {
		t.Errorf("successful reservations = %d, want %d", ok, wantOK)
	}
	if insufficient != goroutines-wantOK {
		t.Errorf("ErrInsufficientCredits = %d, want %d", insufficient, goroutines-wantOK)
	}

	s := loadState(t, pool, accountID)
	if s.reserved != wantOK*cost {
		t.Errorf("reserved_credits = %d, want %d", s.reserved, wantOK*cost)
	}
	if s.balance != balance {
		t.Errorf("balance_credits = %d, want %d", s.balance, balance)
	}
	if s.jobs != wantOK || s.holds != wantOK || s.heldCount != wantOK {
		t.Errorf("jobs = %d, holds = %d (HELD %d), want %d each", s.jobs, s.holds, s.heldCount, wantOK)
	}
	if s.heldSum != s.reserved {
		t.Errorf("sum of HELD holds = %d, reserved_credits = %d: ledger out of balance", s.heldSum, s.reserved)
	}
}

// Capture charges the hold, void releases it, repeats are no-ops, and a hold
// cannot be settled both ways.
func TestCaptureAndVoidHold(t *testing.T) {
	pool := newPool(t)
	l := ledger.New(pool)
	ctx := context.Background()
	accountID := newAccount(t, pool, 100)

	reserve := func(key string) ledger.Reservation {
		t.Helper()
		r, err := l.ReserveExport(ctx, ledger.ReserveExportParams{
			AccountID: accountID, IdempotencyKey: key, CostCredits: 30, Chunks: chunks(1),
		})
		if err != nil {
			t.Fatalf("ReserveExport(%s): %v", key, err)
		}
		return r
	}
	a, b := reserve("capture-me"), reserve("void-me")

	for range 2 { // second round checks idempotency
		if err := l.CaptureHold(ctx, a.JobID); err != nil {
			t.Fatalf("CaptureHold: %v", err)
		}
		if err := l.VoidHold(ctx, b.JobID); err != nil {
			t.Fatalf("VoidHold: %v", err)
		}
	}

	s := loadState(t, pool, accountID)
	if s.balance != 70 || s.reserved != 0 || s.heldCount != 0 {
		t.Errorf("balance=%d reserved=%d held=%d, want 70/0/0", s.balance, s.reserved, s.heldCount)
	}

	if err := l.VoidHold(ctx, a.JobID); !errors.Is(err, ledger.ErrHoldSettled) {
		t.Errorf("VoidHold on captured hold: got %v, want ErrHoldSettled", err)
	}
	if err := l.CaptureHold(ctx, b.JobID); !errors.Is(err, ledger.ErrHoldSettled) {
		t.Errorf("CaptureHold on voided hold: got %v, want ErrHoldSettled", err)
	}
	if err := l.CaptureHold(ctx, uuid.New()); !errors.Is(err, ledger.ErrHoldNotFound) {
		t.Errorf("CaptureHold on unknown job: got %v, want ErrHoldNotFound", err)
	}
}
