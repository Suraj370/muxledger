package queue_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"muxledger/internal/ledger"
	"muxledger/internal/queue"
	"muxledger/internal/testdb"
)

const (
	startBalance = 1_000
	jobCost      = 100
	longLease    = time.Minute
)

type fixture struct {
	t    *testing.T
	ctx  context.Context
	pool *pgxpool.Pool
}

func newFixture(t *testing.T) *fixture {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return &fixture{t: t, ctx: ctx, pool: testdb.New(t, 60)}
}

// newJob funds a new account and reserves a job with n chunks through the ledger.
func (f *fixture) newJob(n int) (jobID, accountID uuid.UUID) {
	f.t.Helper()
	accountID = uuid.New()
	if _, err := f.pool.Exec(f.ctx,
		`INSERT INTO accounts (id, balance_credits) VALUES ($1, $2)`, accountID, startBalance,
	); err != nil {
		f.t.Fatalf("insert account: %v", err)
	}
	chunks := make([]ledger.Chunk, n)
	for i := range chunks {
		chunks[i] = ledger.Chunk{StartMs: int64(i) * 5_000, EndMs: int64(i+1) * 5_000}
	}
	res, err := ledger.New(f.pool).ReserveExport(f.ctx, ledger.ReserveExportParams{
		AccountID: accountID, IdempotencyKey: uuid.NewString(), CostCredits: jobCost, Chunks: chunks,
	})
	if err != nil {
		f.t.Fatalf("ReserveExport: %v", err)
	}
	return res.JobID, accountID
}

// expire moves a lease into the past, standing in for a worker that died.
func (f *fixture) expire(l queue.Lease) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.ctx,
		`UPDATE export_chunks SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, l.ChunkID,
	); err != nil {
		f.t.Fatalf("expire lease: %v", err)
	}
}

func (f *fixture) claim(q *queue.Queue, worker string) queue.Lease {
	f.t.Helper()
	l, err := q.Claim(f.ctx, worker, longLease)
	if err != nil {
		f.t.Fatalf("Claim(%s): %v", worker, err)
	}
	return l
}

type jobState struct {
	jobStatus, holdStatus string
	balance, reserved     int64
	chunks                map[string]int // status -> count
}

func (f *fixture) state(jobID, accountID uuid.UUID) jobState {
	f.t.Helper()
	s := jobState{chunks: map[string]int{}}
	if err := f.pool.QueryRow(f.ctx, `
		SELECT j.status, h.status, a.balance_credits, a.reserved_credits
		  FROM export_jobs j
		  JOIN credit_holds h ON h.job_id = j.id
		  JOIN accounts a ON a.id = $2
		 WHERE j.id = $1`, jobID, accountID,
	).Scan(&s.jobStatus, &s.holdStatus, &s.balance, &s.reserved); err != nil {
		f.t.Fatalf("load job state: %v", err)
	}
	rows, err := f.pool.Query(f.ctx,
		`SELECT status, count(*) FROM export_chunks WHERE job_id = $1 GROUP BY status`, jobID)
	if err != nil {
		f.t.Fatalf("load chunk state: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			f.t.Fatalf("scan chunk state: %v", err)
		}
		s.chunks[st] = n
	}
	if err := rows.Err(); err != nil {
		f.t.Fatalf("load chunk state: %v", err)
	}
	return s
}

// assertCaptured: job done, charged exactly once, nothing left reserved.
func (f *fixture) assertCaptured(s jobState, nChunks int) {
	f.t.Helper()
	if s.jobStatus != "COMPLETED" || s.holdStatus != ledger.HoldCaptured {
		f.t.Errorf("job %s / hold %s, want COMPLETED / CAPTURED", s.jobStatus, s.holdStatus)
	}
	if s.balance != startBalance-jobCost || s.reserved != 0 {
		f.t.Errorf("balance %d reserved %d, want %d / 0", s.balance, s.reserved, startBalance-jobCost)
	}
	if s.chunks["DONE"] != nChunks {
		f.t.Errorf("chunks %v, want %d DONE", s.chunks, nChunks)
	}
}

// mux runs the job's mux step. Before it, the job must be waiting in MUXING
// with its hold still HELD: nothing is charged until the output exists.
func (f *fixture) mux(q *queue.Queue, jobID uuid.UUID) {
	f.t.Helper()
	var status, hold string
	if err := f.pool.QueryRow(f.ctx,
		`SELECT j.status, h.status FROM export_jobs j JOIN credit_holds h ON h.job_id = j.id WHERE j.id = $1`,
		jobID,
	).Scan(&status, &hold); err != nil {
		f.t.Fatalf("load job: %v", err)
	}
	if status != "MUXING" || hold != ledger.HoldHeld {
		f.t.Fatalf("before mux: job %s / hold %s, want MUXING / HELD", status, hold)
	}
	ml, err := q.ClaimMux(f.ctx, "muxer", longLease)
	if err != nil || ml.JobID != jobID {
		f.t.Fatalf("ClaimMux: job %s err=%v, want job %s", ml.JobID, err, jobID)
	}
	if err := q.FinishMux(f.ctx, ml); err != nil {
		f.t.Fatalf("FinishMux: %v", err)
	}
}

// expireMux moves a job's mux lease into the past.
func (f *fixture) expireMux(jobID uuid.UUID) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.ctx,
		`UPDATE export_jobs SET mux_lease_expires_at = now() - interval '1 second' WHERE id = $1`, jobID,
	); err != nil {
		f.t.Fatalf("expire mux lease: %v", err)
	}
}

// assertVoided: job failed, nothing charged, nothing left reserved.
func (f *fixture) assertVoided(s jobState) {
	f.t.Helper()
	if s.jobStatus != "FAILED" || s.holdStatus != ledger.HoldVoided {
		f.t.Errorf("job %s / hold %s, want FAILED / VOIDED", s.jobStatus, s.holdStatus)
	}
	if s.balance != startBalance || s.reserved != 0 {
		f.t.Errorf("balance %d reserved %d, want %d / 0", s.balance, s.reserved, startBalance)
	}
	if s.chunks["PENDING"] != 0 || s.chunks["LEASED"] != 0 {
		f.t.Errorf("chunks %v: failed job still has claimable chunks", s.chunks)
	}
}

// 50 workers drain a 300-chunk job concurrently. Every chunk must be claimed
// exactly once, exactly one Complete must finish the job, and the hold must be
// captured exactly once.
func TestClaim_ConcurrentWorkersNeverDoubleClaim(t *testing.T) {
	const workers, nChunks = 50, 300
	f := newFixture(t)
	q := queue.New(f.pool, 3)
	jobID, accountID := f.newJob(nChunks)

	var (
		mu          sync.Mutex
		claims      = map[uuid.UUID]int{}
		perWorker   = map[int]int{}
		completions int
		errs        []error
	)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				l, err := q.Claim(f.ctx, uuid.NewString(), longLease)
				if errors.Is(err, queue.ErrNoWork) {
					return
				}
				if err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
					return
				}
				done, err := q.Complete(f.ctx, l)
				mu.Lock()
				claims[l.ChunkID]++
				perWorker[w]++
				if done {
					completions++
				}
				if err != nil {
					errs = append(errs, err)
				}
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	for _, err := range errs {
		t.Errorf("worker error: %v", err)
	}
	if len(claims) != nChunks {
		t.Errorf("distinct chunks claimed = %d, want %d", len(claims), nChunks)
	}
	for id, n := range claims {
		if n != 1 {
			t.Errorf("chunk %s claimed %d times", id, n)
		}
	}
	if len(perWorker) < 2 {
		t.Errorf("only %d worker(s) got chunks: the test did not exercise concurrency", len(perWorker))
	}
	if completions != 1 {
		t.Errorf("Complete reported job completion %d times, want 1", completions)
	}
	f.mux(q, jobID)
	f.assertCaptured(f.state(jobID, accountID), nChunks)
}

// A live lease is not claimable. Once it expires another worker takes the
// chunk, and the original worker is fenced off from Complete, Fail and Extend.
func TestClaim_ExpiredLeaseIsReclaimedAndZombieIsFenced(t *testing.T) {
	f := newFixture(t)
	q := queue.New(f.pool, 3)
	jobID, accountID := f.newJob(1)

	zombie := f.claim(q, "zombie")
	if _, err := q.Claim(f.ctx, "eager", longLease); !errors.Is(err, queue.ErrNoWork) {
		t.Fatalf("claim during live lease: got %v, want ErrNoWork", err)
	}

	f.expire(zombie)
	heir := f.claim(q, "heir")
	if heir.ChunkID != zombie.ChunkID || heir.Attempt != zombie.Attempt+1 {
		t.Fatalf("heir got chunk %s attempt %d, want chunk %s attempt %d",
			heir.ChunkID, heir.Attempt, zombie.ChunkID, zombie.Attempt+1)
	}

	if _, err := q.Extend(f.ctx, zombie, longLease); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("zombie Extend: got %v, want ErrLeaseLost", err)
	}
	if _, err := q.Complete(f.ctx, zombie); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("zombie Complete: got %v, want ErrLeaseLost", err)
	}
	if _, err := q.Fail(f.ctx, zombie, "boom"); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("zombie Fail: got %v, want ErrLeaseLost", err)
	}

	if _, err := q.Extend(f.ctx, heir, longLease); err != nil {
		t.Errorf("heir Extend: %v", err)
	}
	done, err := q.Complete(f.ctx, heir)
	if err != nil || !done {
		t.Fatalf("heir Complete: done=%v err=%v, want done", done, err)
	}
	f.mux(q, jobID)
	f.assertCaptured(f.state(jobID, accountID), 1)
}

// The worker whose lease just expired calls Complete at the same instant as 20
// workers try to re-claim the chunk. Exactly one side may win, every round.
func TestExpiredLease_ZombieCompleteRacesReclaim(t *testing.T) {
	const rounds, claimers = 25, 20
	f := newFixture(t)
	q := queue.New(f.pool, 5)

	var zombieWins, heirWins int
	for round := range rounds {
		jobID, accountID := f.newJob(1)
		zombie := f.claim(q, "zombie")
		f.expire(zombie)

		var (
			wg        sync.WaitGroup
			start     = make(chan struct{})
			zombieErr error
			heirs     = make([]queue.Lease, claimers)
			heirErrs  = make([]error, claimers)
		)
		wg.Add(1 + claimers)
		go func() {
			defer wg.Done()
			<-start
			_, zombieErr = q.Complete(f.ctx, zombie)
		}()
		for i := range claimers {
			go func() {
				defer wg.Done()
				<-start
				heirs[i], heirErrs[i] = q.Claim(f.ctx, uuid.NewString(), longLease)
			}()
		}
		close(start)
		wg.Wait()

		var won []queue.Lease
		for i, err := range heirErrs {
			switch {
			case err == nil:
				won = append(won, heirs[i])
			case !errors.Is(err, queue.ErrNoWork):
				t.Fatalf("round %d: Claim: %v", round, err)
			}
		}
		switch {
		case zombieErr == nil && len(won) == 0:
			zombieWins++
		case errors.Is(zombieErr, queue.ErrLeaseLost) && len(won) == 1:
			heirWins++
			if done, err := q.Complete(f.ctx, won[0]); err != nil || !done {
				t.Fatalf("round %d: heir Complete: done=%v err=%v", round, done, err)
			}
		default:
			t.Fatalf("round %d: zombie err=%v and %d claimers won; want exactly one winner",
				round, zombieErr, len(won))
		}
		f.mux(q, jobID)
		f.assertCaptured(f.state(jobID, accountID), 1)
	}
	t.Logf("zombie won %d rounds, a re-claimer won %d", zombieWins, heirWins)
}

// A chunk that fails is retried until it runs out of attempts. Then the job
// fails: finished chunks stay DONE, everything else becomes FAILED, a worker
// mid-chunk loses its lease, and the hold is voided rather than captured.
func TestFail_RetriesThenFailsJobAndVoidsHold(t *testing.T) {
	const maxAttempts = 3
	f := newFixture(t)
	q := queue.New(f.pool, maxAttempts)
	jobID, accountID := f.newJob(3)

	bad := f.claim(q, "w-bad")     // chunk 0
	busy := f.claim(q, "w-busy")   // chunk 1, still running when the job fails
	quick := f.claim(q, "w-quick") // chunk 2, finishes first
	if done, err := q.Complete(f.ctx, quick); err != nil || done {
		t.Fatalf("Complete(chunk 2): done=%v err=%v", done, err)
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if bad.ChunkIndex != 0 || bad.Attempt != attempt {
			t.Fatalf("got chunk %d attempt %d, want chunk 0 attempt %d", bad.ChunkIndex, bad.Attempt, attempt)
		}
		jobFailed, err := q.Fail(f.ctx, bad, "ffmpeg exited 1")
		if err != nil {
			t.Fatalf("Fail attempt %d: %v", attempt, err)
		}
		if jobFailed != (attempt == maxAttempts) {
			t.Fatalf("Fail attempt %d: jobFailed=%v", attempt, jobFailed)
		}
		if attempt < maxAttempts {
			if s := f.state(jobID, accountID); s.jobStatus != "RUNNING" || s.holdStatus != ledger.HoldHeld {
				t.Fatalf("after retryable failure: job %s hold %s, want RUNNING / HELD", s.jobStatus, s.holdStatus)
			}
			bad = f.claim(q, "w-bad")
		}
	}

	if _, err := q.Complete(f.ctx, busy); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("Complete on failed job: got %v, want ErrLeaseLost", err)
	}
	if _, err := q.Claim(f.ctx, "late", longLease); !errors.Is(err, queue.ErrNoWork) {
		t.Errorf("Claim after job failed: got %v, want ErrNoWork", err)
	}
	s := f.state(jobID, accountID)
	f.assertVoided(s)
	if s.chunks["DONE"] != 1 || s.chunks["FAILED"] != 2 {
		t.Errorf("chunks %v, want 1 DONE and 2 FAILED", s.chunks)
	}
}

// One worker's final failure races 49 workers completing their chunks of the
// same job. No deadlocks, no stray errors, and the job must end FAILED with
// the hold voided: a job with a failed chunk must never be charged.
func TestFail_FinalFailureRacesCompletions(t *testing.T) {
	const nChunks = 50
	f := newFixture(t)
	q := queue.New(f.pool, 1)
	jobID, accountID := f.newJob(nChunks)

	leases := make([]queue.Lease, nChunks)
	for i := range leases {
		leases[i] = f.claim(q, uuid.NewString())
	}

	var (
		wg        sync.WaitGroup
		start     = make(chan struct{})
		completed = make([]bool, nChunks)
		jobDone   = make([]bool, nChunks)
		errs      = make([]error, nChunks)
		jobFailed bool
	)
	wg.Add(nChunks)
	go func() {
		defer wg.Done()
		<-start
		jobFailed, errs[0] = q.Fail(f.ctx, leases[0], "corrupt input")
	}()
	for i := 1; i < nChunks; i++ {
		go func() {
			defer wg.Done()
			<-start
			jobDone[i], errs[i] = q.Complete(f.ctx, leases[i])
			completed[i] = errs[i] == nil
		}()
	}
	close(start)
	wg.Wait()

	if errs[0] != nil || !jobFailed {
		t.Fatalf("Fail: jobFailed=%v err=%v", jobFailed, errs[0])
	}
	var nDone int
	for i := 1; i < nChunks; i++ {
		if errs[i] != nil && !errors.Is(errs[i], queue.ErrLeaseLost) {
			t.Errorf("Complete %d: %v", i, errs[i])
		}
		if jobDone[i] {
			t.Errorf("Complete %d reported the job completed", i)
		}
		if completed[i] {
			nDone++
		}
	}
	s := f.state(jobID, accountID)
	f.assertVoided(s)
	if s.chunks["DONE"] != nDone || s.chunks["FAILED"] != nChunks-nDone {
		t.Errorf("chunks %v, want %d DONE and %d FAILED", s.chunks, nDone, nChunks-nDone)
	}
	t.Logf("%d completions landed before the failure, %d were fenced off", nDone, nChunks-1-nDone)
}

// A worker that dies on the final attempt leaves a chunk Claim will never hand
// out again. ReapExhausted must fail that job, and only that job.
func TestReapExhausted_FailsJobsStuckOnLastAttempt(t *testing.T) {
	const maxAttempts = 2
	f := newFixture(t)
	q := queue.New(f.pool, maxAttempts)
	stuckJob, stuckAccount := f.newJob(1)

	for range maxAttempts {
		f.expire(f.claim(q, "doomed"))
	}
	if _, err := q.Claim(f.ctx, "w", longLease); !errors.Is(err, queue.ErrNoWork) {
		t.Fatalf("Claim of exhausted chunk: got %v, want ErrNoWork", err)
	}

	// An expired lease with attempts left is the queue's business, not the reaper's.
	healthyJob, healthyAccount := f.newJob(1)
	f.expire(f.claim(q, "slow"))

	n, err := q.ReapExhausted(f.ctx)
	if err != nil || n != 1 {
		t.Fatalf("ReapExhausted: reaped %d err=%v, want 1", n, err)
	}
	f.assertVoided(f.state(stuckJob, stuckAccount))

	if n, err := q.ReapExhausted(f.ctx); err != nil || n != 0 {
		t.Errorf("second ReapExhausted: reaped %d err=%v, want 0", n, err)
	}

	l := f.claim(q, "rescuer")
	if l.JobID != healthyJob || l.Attempt != 2 {
		t.Fatalf("rescuer got job %s attempt %d, want job %s attempt 2", l.JobID, l.Attempt, healthyJob)
	}
	if done, err := q.Complete(f.ctx, l); err != nil || !done {
		t.Fatalf("rescuer Complete: done=%v err=%v", done, err)
	}
	f.mux(q, healthyJob)
	f.assertCaptured(f.state(healthyJob, healthyAccount), 1)
}

// A muxer that dies is replaced once its mux lease expires, and the dead one
// can no longer finish, fail or extend. The job is charged exactly once.
func TestMux_CrashedMuxerIsReplacedAndFenced(t *testing.T) {
	f := newFixture(t)
	q := queue.New(f.pool, 3)
	jobID, accountID := f.newJob(2)
	for i := range 2 {
		ready, err := q.Complete(f.ctx, f.claim(q, "w"))
		if err != nil || ready != (i == 1) {
			t.Fatalf("Complete chunk %d: muxReady=%v err=%v", i, ready, err)
		}
	}

	dead, err := q.ClaimMux(f.ctx, "dead", longLease)
	if err != nil {
		t.Fatalf("ClaimMux: %v", err)
	}
	if _, err := q.ClaimMux(f.ctx, "eager", longLease); !errors.Is(err, queue.ErrNoWork) {
		t.Fatalf("ClaimMux during live mux lease: got %v, want ErrNoWork", err)
	}

	f.expireMux(jobID)
	heir, err := q.ClaimMux(f.ctx, "heir", longLease)
	if err != nil {
		t.Fatalf("heir ClaimMux: %v", err)
	}
	if heir.JobID != jobID || heir.Attempt != 2 || len(heir.Chunks) != 2 {
		t.Fatalf("heir lease %+v, want job %s attempt 2 with 2 chunks", heir, jobID)
	}
	for i, c := range heir.Chunks {
		if c.Index != i || c.Attempt != 1 {
			t.Errorf("chunk %d = %+v, want index %d rendered on attempt 1", i, c, i)
		}
	}

	if _, err := q.ExtendMux(f.ctx, dead, longLease); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("dead ExtendMux: got %v, want ErrLeaseLost", err)
	}
	if err := q.FinishMux(f.ctx, dead); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("dead FinishMux: got %v, want ErrLeaseLost", err)
	}
	if _, err := q.FailMux(f.ctx, dead, "boom"); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("dead FailMux: got %v, want ErrLeaseLost", err)
	}

	if _, err := q.ExtendMux(f.ctx, heir, longLease); err != nil {
		t.Errorf("heir ExtendMux: %v", err)
	}
	if err := q.FinishMux(f.ctx, heir); err != nil {
		t.Fatalf("heir FinishMux: %v", err)
	}
	if err := q.FinishMux(f.ctx, heir); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("second FinishMux: got %v, want ErrLeaseLost", err)
	}
	f.assertCaptured(f.state(jobID, accountID), 2)
}

// Mux failures are retried until attempts run out, then the job fails and the
// hold is voided. A muxer that dies on its last attempt is reaped the same way.
func TestMux_ExhaustedMuxFailsJobAndVoidsHold(t *testing.T) {
	const maxAttempts = 2
	f := newFixture(t)
	q := queue.New(f.pool, maxAttempts)
	readyJob := func() (uuid.UUID, uuid.UUID) {
		jobID, accountID := f.newJob(1)
		if ready, err := q.Complete(f.ctx, f.claim(q, "w")); err != nil || !ready {
			t.Fatalf("Complete: muxReady=%v err=%v", ready, err)
		}
		return jobID, accountID
	}

	failing, failingAccount := readyJob()
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		ml, err := q.ClaimMux(f.ctx, "m", longLease)
		if err != nil || ml.Attempt != attempt {
			t.Fatalf("ClaimMux: attempt %d err=%v, want attempt %d", ml.Attempt, err, attempt)
		}
		jobFailed, err := q.FailMux(f.ctx, ml, "disk full")
		if err != nil || jobFailed != (attempt == maxAttempts) {
			t.Fatalf("FailMux attempt %d: jobFailed=%v err=%v", attempt, jobFailed, err)
		}
	}
	s := f.state(failing, failingAccount)
	f.assertVoided(s)
	if s.chunks["DONE"] != 1 {
		t.Errorf("chunks %v, want the rendered chunk to stay DONE", s.chunks)
	}

	crashed, crashedAccount := readyJob()
	for range maxAttempts {
		if _, err := q.ClaimMux(f.ctx, "doomed", longLease); err != nil {
			t.Fatalf("ClaimMux: %v", err)
		}
		f.expireMux(crashed)
	}
	if _, err := q.ClaimMux(f.ctx, "m", longLease); !errors.Is(err, queue.ErrNoWork) {
		t.Fatalf("ClaimMux of exhausted job: got %v, want ErrNoWork", err)
	}
	if n, err := q.ReapExhausted(f.ctx); err != nil || n != 1 {
		t.Fatalf("ReapExhausted: reaped %d err=%v, want 1", n, err)
	}
	f.assertVoided(f.state(crashed, crashedAccount))
}

type progressRow struct {
	framesRendered int
	computeMs      int64
	leased         bool
}

func (f *fixture) progress(chunkID uuid.UUID) progressRow {
	f.t.Helper()
	var p progressRow
	if err := f.pool.QueryRow(f.ctx,
		`SELECT frames_rendered, compute_ms, leased_at IS NOT NULL FROM export_chunks WHERE id = $1`, chunkID,
	).Scan(&p.framesRendered, &p.computeMs, &p.leased); err != nil {
		f.t.Fatalf("load progress: %v", err)
	}
	return p
}

// backdate pretends the current attempt claimed the chunk `ago` before its
// last heartbeat, so banked compute time is large enough to assert on.
func (f *fixture) backdate(l queue.Lease, ago time.Duration) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.ctx,
		`UPDATE export_chunks SET leased_at = updated_at - $2 * interval '1 millisecond' WHERE id = $1`,
		l.ChunkID, ago.Milliseconds(),
	); err != nil {
		f.t.Fatalf("backdate lease: %v", err)
	}
}

// Heartbeats record real frame progress (clamped to the chunk), a reclaim
// banks the dead attempt's time up to its last heartbeat and restarts
// progress, and completion banks the live attempt and fills progress.
func TestHeartbeat_RecordsProgressAndBanksCompute(t *testing.T) {
	f := newFixture(t)
	q := queue.New(f.pool, 3)
	jobID, accountID := f.newJob(1)
	if _, err := f.pool.Exec(f.ctx, `UPDATE export_chunks SET frames = 100 WHERE job_id = $1`, jobID); err != nil {
		t.Fatalf("set frames: %v", err)
	}

	dead := f.claim(q, "dead")
	if p := f.progress(dead.ChunkID); p.framesRendered != 0 || p.computeMs != 0 || !p.leased {
		t.Fatalf("after claim: %+v, want 0 frames, 0ms, leased", p)
	}
	if _, err := q.Heartbeat(f.ctx, dead, 40, longLease); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if p := f.progress(dead.ChunkID); p.framesRendered != 40 {
		t.Fatalf("after heartbeat(40): %d frames, want 40", p.framesRendered)
	}
	if _, err := q.Heartbeat(f.ctx, dead, 500, longLease); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if p := f.progress(dead.ChunkID); p.framesRendered != 100 {
		t.Fatalf("after heartbeat(500): %d frames, want clamped to 100", p.framesRendered)
	}
	if _, err := q.Extend(f.ctx, dead, longLease); err != nil {
		t.Fatalf("Extend: %v", err)
	}
	if p := f.progress(dead.ChunkID); p.framesRendered != 100 {
		t.Fatalf("after Extend: %d frames, want unchanged 100", p.framesRendered)
	}

	// The worker dies 3s into its attempt; another reclaims the chunk.
	f.backdate(dead, 3*time.Second)
	f.expire(dead)
	heir := f.claim(q, "heir")
	p := f.progress(heir.ChunkID)
	if p.framesRendered != 0 || p.computeMs < 2_900 || p.computeMs > 3_100 || !p.leased {
		t.Fatalf("after reclaim: %+v, want 0 frames, ~3000ms banked, leased", p)
	}
	if _, err := q.Heartbeat(f.ctx, dead, 10, longLease); !errors.Is(err, queue.ErrLeaseLost) {
		t.Errorf("zombie Heartbeat: got %v, want ErrLeaseLost", err)
	}

	f.backdate(heir, 2*time.Second)
	if done, err := q.Complete(f.ctx, heir); err != nil || !done {
		t.Fatalf("Complete: done=%v err=%v", done, err)
	}
	p = f.progress(heir.ChunkID)
	if p.framesRendered != 100 || p.computeMs < 4_900 || p.leased {
		t.Fatalf("after complete: %+v, want 100 frames, >=5000ms banked, not leased", p)
	}
	f.mux(q, jobID)
	f.assertCaptured(f.state(jobID, accountID), 1)
}

// A retry restarts progress from frame 0 and banks the failed attempt.
func TestFail_ResetsProgressAndBanksCompute(t *testing.T) {
	f := newFixture(t)
	q := queue.New(f.pool, 3)
	f.newJob(1)

	l := f.claim(q, "w1")
	if _, err := q.Heartbeat(f.ctx, l, 25, longLease); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	f.backdate(l, time.Second)
	if failed, err := q.Fail(f.ctx, l, "boom"); err != nil || failed {
		t.Fatalf("Fail: jobFailed=%v err=%v, want a retry", failed, err)
	}
	if p := f.progress(l.ChunkID); p.framesRendered != 0 || p.computeMs < 1_000 || p.leased {
		t.Fatalf("after retryable fail: %+v, want 0 frames, >=1000ms banked, not leased", p)
	}
}
