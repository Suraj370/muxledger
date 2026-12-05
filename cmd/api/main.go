// Command api accepts export requests, reserves their credits, and streams
// live job state to the dashboard over Server-Sent Events.
//
// There is no auth: on startup it ensures a demo account exists, and requests
// that name no account use it. Bind it to localhost.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"muxledger/internal/ledger"
	"muxledger/internal/media"
	"muxledger/web"
)

var demoAccountID = uuid.MustParse("00000000-0000-0000-0000-000000000001")

const demoStartingCredits = 1000

type config struct {
	DemoSource       string        // used when a request names no source_path; generated if missing
	DemoSeconds      int           // length of a generated demo source
	ExportDir        string        // finished exports are written here
	DefaultChunks    int           // target_chunks when a request names none
	CreditsPerMinute int64         // export price, per started fraction of a minute of source
	PollInterval     time.Duration // SSE database poll interval
	AWSInstance      string        // what one worker is priced as
	AWSUSDPerHour    float64
}

type server struct {
	pool      *pgxpool.Pool
	ledger    *ledger.Ledger
	cfg       config
	log       *slog.Logger
	demoReady atomic.Bool // cfg.DemoSource exists and can be exported
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "api:", err)
		os.Exit(1)
	}
}

func run() error {
	tmp := filepath.Join(os.TempDir(), "muxledger")
	var (
		addr  = flag.String("addr", envOr("MUXLEDGER_ADDR", "127.0.0.1:8080"), "listen address")
		dbURL = flag.String("db", envOr("DATABASE_URL", "postgres://muxledger:muxledger@localhost:5432/muxledger?sslmode=disable"), "Postgres URL")
		cfg   config
	)
	flag.StringVar(&cfg.DemoSource, "demo-source", filepath.Join(tmp, "demo-source.mp4"), "source used when a request names none; generated with FFmpeg if missing (empty disables)")
	flag.IntVar(&cfg.DemoSeconds, "demo-seconds", 240, "length of a generated demo source: long enough that a worker can be killed mid-chunk")
	flag.StringVar(&cfg.ExportDir, "export-dir", filepath.Join(tmp, "exports"), "where finished exports are written")
	flag.IntVar(&cfg.DefaultChunks, "chunks", 8, "target_chunks when a request names none")
	flag.Int64Var(&cfg.CreditsPerMinute, "credits-per-minute", 10, "price of one minute of source")
	flag.DurationVar(&cfg.PollInterval, "poll", 400*time.Millisecond, "SSE database poll interval")
	flag.StringVar(&cfg.AWSInstance, "aws-instance", "c7i.xlarge", "instance type one worker is priced as")
	flag.Float64Var(&cfg.AWSUSDPerHour, "aws-usd-per-hour", 0.1785, "on-demand hourly price of -aws-instance (us-east-1 Linux)")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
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

	s := newServer(pool, cfg, log)
	if err := s.seed(ctx); err != nil {
		return err
	}
	// Generating the demo source takes a while on first start; serve
	// meanwhile (requests that need it get 503 until it is ready).
	go func() {
		if err := s.ensureDemoSource(ctx); err != nil && ctx.Err() == nil {
			// The API still works with an explicit source_path.
			log.Warn("no demo source; requests must name source_path", "err", err)
		}
	}()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		// Request contexts end on shutdown, which closes open SSE streams.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("api listening", "addr", "http://"+*addr, "demo_account", demoAccountID)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

func newServer(pool *pgxpool.Pool, cfg config, log *slog.Logger) *server {
	if cfg.DefaultChunks < 1 {
		cfg.DefaultChunks = 8
	}
	if cfg.CreditsPerMinute < 1 {
		cfg.CreditsPerMinute = 10
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 400 * time.Millisecond
	}
	return &server{pool: pool, ledger: ledger.New(pool), cfg: cfg, log: log}
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("POST /export", s.handleExport)
	mux.HandleFunc("GET /export/{id}/events", s.handleEvents)
	mux.HandleFunc("GET /accounts/{id}", s.handleAccount)
	return mux
}

// seed makes sure the demo account exists, and that the database has the
// progress columns this API reads (migrations/003_progress.sql).
func (s *server) seed(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx,
		`SELECT frames_rendered, compute_ms, leased_at FROM export_chunks LIMIT 0`,
	); err != nil {
		return fmt.Errorf("database is missing migrations/003_progress.sql (apply it, or `docker compose down -v` to re-init): %w", err)
	}
	tag, err := s.pool.Exec(ctx,
		`INSERT INTO accounts (id, balance_credits) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`,
		demoAccountID, demoStartingCredits)
	if err != nil {
		return fmt.Errorf("seed demo account: %w", err)
	}
	if tag.RowsAffected() > 0 {
		s.log.Info("created demo account", "account", demoAccountID, "credits", demoStartingCredits)
	}
	return nil
}

// ensureDemoSource generates the demo source video if it does not exist,
// then marks it ready: a 1080p30 test pattern with a keyframe every second
// (so it splits into even chunks), about 15 MB a minute.
func (s *server) ensureDemoSource(ctx context.Context) error {
	path := s.cfg.DemoSource
	if path == "" {
		return errors.New("disabled")
	}
	if fi, err := os.Stat(path); err == nil && fi.Mode().IsRegular() {
		s.demoReady.Store(true)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	s.log.Info("generating demo source", "path", path, "seconds", s.cfg.DemoSeconds)
	// Write aside and rename, so an interrupted run never leaves a truncated source.
	partial := path + ".partial.mp4"
	out, err := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", fmt.Sprintf("testsrc2=duration=%d:size=1920x1080:rate=30", s.cfg.DemoSeconds),
		"-c:v", "libx264", "-preset", "veryfast", "-crf", "30", "-g", "30", "-pix_fmt", "yuv420p",
		"-y", partial,
	).CombinedOutput()
	if err != nil {
		_ = os.Remove(partial)
		return fmt.Errorf("ffmpeg: %w: %s", err, out)
	}
	if err := os.Rename(partial, path); err != nil {
		return err
	}
	s.demoReady.Store(true)
	s.log.Info("demo source ready", "path", path)
	return nil
}

func (s *server) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(web.Index)
}

// --- POST /export ---------------------------------------------------------

type exportRequest struct {
	SourcePath   string    `json:"source_path"`
	TargetChunks int       `json:"target_chunks"`
	AccountID    uuid.UUID `json:"account_id"`
}

type exportResponse struct {
	JobID       uuid.UUID `json:"job_id"`
	HoldID      uuid.UUID `json:"hold_id"`
	AccountID   uuid.UUID `json:"account_id"`
	CostCredits int64     `json:"cost_credits"`
	Chunks      int       `json:"chunks"`
	TotalFrames int       `json:"total_frames"`
	SourcePath  string    `json:"source_path"`
	OutputPath  string    `json:"output_path"`
	Replayed    bool      `json:"replayed"`
	EventsURL   string    `json:"events_url"`
}

const maxTargetChunks = 64

func (s *server) handleExport(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 255 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is required (1-255 bytes)")
		return
	}

	var req exportRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if req.AccountID == uuid.Nil {
		req.AccountID = demoAccountID
	}
	if req.TargetChunks == 0 {
		req.TargetChunks = s.cfg.DefaultChunks
	}
	if req.TargetChunks < 1 || req.TargetChunks > maxTargetChunks {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("target_chunks must be 1-%d", maxTargetChunks))
		return
	}
	if req.SourcePath == "" {
		switch {
		case s.cfg.DemoSource == "":
			writeError(w, http.StatusBadRequest, "source_path is required")
			return
		case !s.demoReady.Load():
			w.Header().Set("Retry-After", "5")
			writeError(w, http.StatusServiceUnavailable, "the demo source is still being generated; retry shortly")
			return
		}
		req.SourcePath = s.cfg.DemoSource
	}
	// Workers may run from another directory, and a replay must name the
	// same path, so store it absolute. Only local regular files: FFmpeg
	// would otherwise happily open URLs.
	src, err := filepath.Abs(req.SourcePath)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid source_path")
		return
	}
	if fi, err := os.Stat(src); err != nil || !fi.Mode().IsRegular() {
		writeError(w, http.StatusBadRequest, "source_path is not a readable file: "+src)
		return
	}

	probeCtx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	segs, err := media.ProbeAndSplit(probeCtx, src, req.TargetChunks)
	if err != nil {
		s.log.Warn("probe failed", "source", src, "err", err)
		writeError(w, http.StatusUnprocessableEntity, "could not probe source: "+err.Error())
		return
	}

	chunks := make([]ledger.Chunk, len(segs))
	totalFrames := 0
	for i, sg := range segs {
		// Floor to the millisecond so the stored start never lands after the
		// keyframe; the worker seeks 1ms early to cover the rest.
		chunks[i] = ledger.Chunk{
			StartMs: int64(math.Floor(sg.StartSec * 1000)),
			EndMs:   int64(math.Floor(sg.EndSec * 1000)),
			Frames:  sg.Frames,
		}
		totalFrames += sg.Frames
	}
	// Priced on the stored millisecond span, rounded up, in integers: float
	// seconds like 4.0000001 would otherwise round up a whole credit.
	spanMs := chunks[len(chunks)-1].EndMs - chunks[0].StartMs
	cost := max(1, (spanMs*s.cfg.CreditsPerMinute+59_999)/60_000)

	// The output path must be a function of the request, or a replay would
	// look like a conflicting reuse of the key.
	sum := sha256.Sum256([]byte(req.AccountID.String() + "\x00" + key))
	out, err := filepath.Abs(filepath.Join(s.cfg.ExportDir, "export-"+hex.EncodeToString(sum[:8])+".mp4"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "resolve export dir")
		return
	}

	res, err := s.ledger.ReserveExport(r.Context(), ledger.ReserveExportParams{
		AccountID:      req.AccountID,
		IdempotencyKey: key,
		CostCredits:    cost,
		Chunks:         chunks,
		InputPath:      src,
		OutputPath:     out,
	})
	switch {
	case errors.Is(err, ledger.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, err.Error())
		return
	case errors.Is(err, ledger.ErrAccountNotFound):
		writeError(w, http.StatusNotFound, err.Error())
		return
	case errors.Is(err, ledger.ErrInsufficientCredits):
		writeError(w, http.StatusPaymentRequired, err.Error())
		return
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	case err != nil:
		s.log.Error("reserve export", "err", err)
		writeError(w, http.StatusInternalServerError, "could not reserve export")
		return
	}

	status := http.StatusCreated
	if res.Replayed {
		status = http.StatusOK
	}
	s.log.Info("export reserved", "job", res.JobID, "replayed", res.Replayed,
		"chunks", len(chunks), "frames", totalFrames, "cost", res.CostCredits)
	writeJSON(w, status, exportResponse{
		JobID:       res.JobID,
		HoldID:      res.HoldID,
		AccountID:   req.AccountID,
		CostCredits: res.CostCredits,
		Chunks:      len(chunks),
		TotalFrames: totalFrames,
		SourcePath:  src,
		OutputPath:  out,
		Replayed:    res.Replayed,
		EventsURL:   "/export/" + res.JobID.String() + "/events",
	})
}

// --- GET /export/{id}/events ----------------------------------------------

type snapshot struct {
	JobID      uuid.UUID `json:"job_id"`
	Status     string    `json:"status"` // export_jobs.status
	LastError  *string   `json:"last_error"`
	ServerTime time.Time `json:"server_time"` // database now(); compare lease expiries to this
	CreatedAt  time.Time `json:"created_at"`
	ElapsedMs  int64     `json:"elapsed_ms"` // wall clock, frozen once the job ends

	// ComputeMs is render time summed over every chunk attempt, including
	// attempts lost to dead workers (up to their last heartbeat).
	ComputeMs        int64   `json:"compute_ms"`
	EstimatedCostUSD float64 `json:"estimated_aws_cost_usd"`
	CostModel        string  `json:"cost_model"`

	Progress progressView `json:"progress"`
	Mux      muxView      `json:"mux"`
	Chunks   []chunkView  `json:"chunks"`
	Account  accountView  `json:"account"`
	Hold     holdView     `json:"hold"`
}

type progressView struct {
	FramesRendered int64   `json:"frames_rendered"` // SUM(frames_rendered)
	TotalFrames    int64   `json:"total_frames"`    // SUM(frames)
	Ratio          float64 `json:"ratio"`
	ChunksDone     int     `json:"chunks_done"`
	TotalChunks    int     `json:"total_chunks"`
}

type muxView struct {
	WorkerID       *string    `json:"worker_id"`
	Attempts       int        `json:"attempts"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at"`
}

type chunkView struct {
	ChunkIndex     int        `json:"chunk_index"`
	Status         string     `json:"status"`    // export_chunks.status
	WorkerID       *string    `json:"worker_id"` // lease_owner: set only while LEASED
	Attempts       int        `json:"attempts"`
	Frames         int        `json:"frames"`
	FramesRendered int        `json:"frames_rendered"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at"`
	LeaseExpired   bool       `json:"lease_expired"`
	ComputeMs      int64      `json:"compute_ms"`
	LastError      *string    `json:"last_error"`
}

type accountView struct {
	ID               uuid.UUID `json:"id"`
	BalanceCredits   int64     `json:"balance_credits"`
	ReservedCredits  int64     `json:"reserved_credits"`
	AvailableCredits int64     `json:"available_credits"`
}

type holdView struct {
	ID        uuid.UUID  `json:"id"`
	Status    string     `json:"status"` // credit_holds.status: HELD, CAPTURED or VOIDED
	Amount    int64      `json:"amount"`
	SettledAt *time.Time `json:"settled_at"`
}

func (s snapshot) terminal() bool {
	switch s.Status {
	case "COMPLETED", "FAILED", "CANCELLED":
		// The hold settles in the same transaction, so this is final.
		return true
	}
	return false
}

var errJobNotFound = errors.New("job not found")

// snapshot reads the job, its chunks, its hold and its account as of one
// instant (a REPEATABLE READ transaction), so the numbers always add up.
func (s *server) snapshot(ctx context.Context, jobID uuid.UUID) (snapshot, error) {
	snap := snapshot{JobID: jobID, Chunks: []chunkView{}}
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			var updatedAt time.Time
			err := tx.QueryRow(ctx, `
				SELECT j.status, j.last_error, now(), j.created_at, j.updated_at, j.total_chunks,
				       j.mux_owner, j.mux_attempts, j.mux_lease_expires_at,
				       h.id, h.status, h.amount, h.settled_at,
				       a.id, a.balance_credits, a.reserved_credits
				  FROM export_jobs j
				  JOIN credit_holds h ON h.job_id = j.id
				  JOIN accounts a ON a.id = j.account_id
				 WHERE j.id = $1`, jobID,
			).Scan(&snap.Status, &snap.LastError, &snap.ServerTime, &snap.CreatedAt, &updatedAt,
				&snap.Progress.TotalChunks,
				&snap.Mux.WorkerID, &snap.Mux.Attempts, &snap.Mux.LeaseExpiresAt,
				&snap.Hold.ID, &snap.Hold.Status, &snap.Hold.Amount, &snap.Hold.SettledAt,
				&snap.Account.ID, &snap.Account.BalanceCredits, &snap.Account.ReservedCredits)
			if errors.Is(err, pgx.ErrNoRows) {
				return errJobNotFound
			}
			if err != nil {
				return fmt.Errorf("load job: %w", err)
			}
			end := snap.ServerTime
			if snap.terminal() {
				end = updatedAt
			}
			snap.ElapsedMs = end.Sub(snap.CreatedAt).Milliseconds()

			// A LEASED chunk's in-flight attempt counts up to its last
			// heartbeat; see migrations/003_progress.sql.
			rows, err := tx.Query(ctx, `
				SELECT chunk_index, status, lease_owner, attempts, frames, frames_rendered,
				       lease_expires_at,
				       status = 'LEASED' AND lease_expires_at < now(),
				       compute_ms + CASE WHEN status = 'LEASED'
				                         THEN greatest(0, (extract(epoch FROM (updated_at - leased_at)) * 1000)::bigint)
				                         ELSE 0 END,
				       last_error
				  FROM export_chunks
				 WHERE job_id = $1
				 ORDER BY chunk_index`, jobID)
			if err != nil {
				return fmt.Errorf("load chunks: %w", err)
			}
			snap.Chunks, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (chunkView, error) {
				var c chunkView
				err := r.Scan(&c.ChunkIndex, &c.Status, &c.WorkerID, &c.Attempts, &c.Frames, &c.FramesRendered,
					&c.LeaseExpiresAt, &c.LeaseExpired, &c.ComputeMs, &c.LastError)
				return c, err
			})
			if err != nil {
				return fmt.Errorf("load chunks: %w", err)
			}
			return nil
		})
	if err != nil {
		return snapshot{}, err
	}

	for _, c := range snap.Chunks {
		snap.Progress.FramesRendered += int64(c.FramesRendered)
		snap.Progress.TotalFrames += int64(c.Frames)
		snap.ComputeMs += c.ComputeMs
		if c.Status == "DONE" {
			snap.Progress.ChunksDone++
		}
	}
	switch {
	case snap.Status == "COMPLETED":
		snap.Progress.Ratio = 1
	case snap.Progress.TotalFrames > 0:
		snap.Progress.Ratio = float64(snap.Progress.FramesRendered) / float64(snap.Progress.TotalFrames)
	case snap.Progress.TotalChunks > 0: // frame counts unknown: fall back to chunks
		snap.Progress.Ratio = float64(snap.Progress.ChunksDone) / float64(snap.Progress.TotalChunks)
	}
	snap.Account.AvailableCredits = snap.Account.BalanceCredits - snap.Account.ReservedCredits
	snap.EstimatedCostUSD = float64(snap.ComputeMs) / float64(time.Hour/time.Millisecond) * s.cfg.AWSUSDPerHour
	snap.CostModel = fmt.Sprintf("%s on-demand @ $%s/h per worker", s.cfg.AWSInstance,
		strconv.FormatFloat(s.cfg.AWSUSDPerHour, 'f', -1, 64))
	return snap, nil
}

// handleEvents streams a "snapshot" event every PollInterval until the job
// ends, then an "end" event. Clients should close on "end": EventSource
// would otherwise reconnect and receive the final snapshot again. A poll that
// fails sends "unavailable" instead, and the stream carries on.
func (s *server) handleEvents(w http.ResponseWriter, r *http.Request) {
	jobID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job id")
		return
	}
	ctx := r.Context()
	snap, err := s.snapshot(ctx, jobID)
	if errors.Is(err, errJobNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		s.log.Error("snapshot", "job", jobID, "err", err)
		writeError(w, http.StatusInternalServerError, "could not load job")
		return
	}

	rc := http.NewResponseController(w)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	healthy := true
	for seq := 1; ; seq++ {
		if err == nil {
			body, _ := json.Marshal(snap)
			if _, werr := fmt.Fprintf(w, "id: %d\nevent: snapshot\ndata: %s\n\n", seq, body); werr != nil {
				return
			}
			if snap.terminal() {
				fmt.Fprint(w, "event: end\ndata: {}\n\n")
				_ = rc.Flush()
				return
			}
		} else {
			// Keep the stream open through a database blip; the client
			// shows the error and the next good poll clears it.
			msg, _ := json.Marshal(map[string]string{"error": "database unavailable"})
			// Not "error": that name is EventSource's own connection-error event.
			if _, werr := fmt.Fprintf(w, "event: unavailable\ndata: %s\n\n", msg); werr != nil {
				return
			}
		}
		if rc.Flush() != nil {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		snap, err = s.snapshot(ctx, jobID)
		if ctx.Err() != nil {
			return
		}
		if err != nil && healthy {
			s.log.Error("snapshot", "job", jobID, "err", err)
		}
		healthy = err == nil
	}
}

// --- GET /accounts/{id} ---------------------------------------------------

// handleAccount returns the account's ledger, so the dashboard can show it
// before any export is running.
func (s *server) handleAccount(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid account id")
		return
	}
	a := accountView{ID: id}
	err = s.pool.QueryRow(r.Context(),
		`SELECT balance_credits, reserved_credits FROM accounts WHERE id = $1`, id,
	).Scan(&a.BalanceCredits, &a.ReservedCredits)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, "account not found")
		return
	}
	if err != nil {
		s.log.Error("load account", "account", id, "err", err)
		writeError(w, http.StatusInternalServerError, "could not load account")
		return
	}
	a.AvailableCredits = a.BalanceCredits - a.ReservedCredits
	writeJSON(w, http.StatusOK, a)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
