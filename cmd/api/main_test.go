package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"muxledger/internal/queue"
	"muxledger/internal/testdb"
)

const (
	srcSeconds = 4
	srcFPS     = 30
	numChunks  = 4
)

type apiFixture struct {
	t    *testing.T
	ctx  context.Context
	pool *pgxpool.Pool
	srv  *httptest.Server
}

func newAPIFixture(t *testing.T) *apiFixture {
	t.Helper()
	for _, bin := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Fatalf("%s not on PATH: POST /export probes real media", bin)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	pool := testdb.New(t, 10)
	dir := t.TempDir()
	s := newServer(pool, config{
		DemoSource:       makeSource(t, ctx, dir),
		ExportDir:        filepath.Join(dir, "exports"),
		DefaultChunks:    numChunks,
		CreditsPerMinute: 60, // 1 credit per second: the 4s source costs 4
		PollInterval:     50 * time.Millisecond,
		AWSInstance:      "c7i.xlarge",
		AWSUSDPerHour:    0.1785,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := s.seed(ctx); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := s.seed(ctx); err != nil { // idempotent
		t.Fatalf("second seed: %v", err)
	}
	if err := s.ensureDemoSource(ctx); err != nil {
		t.Fatalf("ensureDemoSource: %v", err)
	}
	srv := httptest.NewServer(s.routes())
	t.Cleanup(srv.Close)
	return &apiFixture{t: t, ctx: ctx, pool: pool, srv: srv}
}

func makeSource(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	src := filepath.Join(dir, "source.mp4")
	out, err := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", fmt.Sprintf("testsrc=duration=%d:size=320x240:rate=%d", srcSeconds, srcFPS),
		"-c:v", "libx264", "-preset", "ultrafast", "-g", fmt.Sprint(srcFPS), "-pix_fmt", "yuv420p",
		"-y", src,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("generate source: %v\n%s", err, out)
	}
	return src
}

func (f *apiFixture) post(key, body string) (int, map[string]any) {
	f.t.Helper()
	req, _ := http.NewRequestWithContext(f.ctx, http.MethodPost, f.srv.URL+"/export", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatalf("POST /export: %v", err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		f.t.Fatalf("decode response: %v", err)
	}
	return resp.StatusCode, out
}

// sseStream reads Server-Sent Events from an open response.
type sseStream struct {
	t    *testing.T
	r    *bufio.Reader
	body io.Closer
}

func (f *apiFixture) events(jobID string) *sseStream {
	f.t.Helper()
	req, _ := http.NewRequestWithContext(f.ctx, http.MethodGet, f.srv.URL+"/export/"+jobID+"/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatalf("GET events: %v", err)
	}
	f.t.Cleanup(func() { resp.Body.Close() })
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		f.t.Fatalf("GET events: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	return &sseStream{t: f.t, r: bufio.NewReader(resp.Body), body: resp.Body}
}

// next returns the next event's name and data.
func (s *sseStream) next() (event string, data []byte) {
	s.t.Helper()
	for {
		line, err := s.r.ReadBytes('\n')
		if err != nil {
			s.t.Fatalf("read event stream: %v", err)
		}
		line = bytes.TrimRight(line, "\r\n")
		switch {
		case len(line) == 0:
			if event != "" || data != nil {
				return event, data
			}
		case bytes.HasPrefix(line, []byte("event: ")):
			event = string(line[len("event: "):])
		case bytes.HasPrefix(line, []byte("data: ")):
			data = append(data, line[len("data: "):]...)
		}
	}
}

// until reads snapshots until ok returns true.
func (s *sseStream) until(what string, ok func(snapshot) bool) snapshot {
	s.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		event, data := s.next()
		if event != "snapshot" {
			s.t.Fatalf("waiting for %s: got event %q %s", what, event, data)
		}
		var snap snapshot
		if err := json.Unmarshal(data, &snap); err != nil {
			s.t.Fatalf("decode snapshot: %v", err)
		}
		if ok(snap) {
			return snap
		}
	}
	s.t.Fatalf("timed out waiting for %s", what)
	return snapshot{}
}

// End to end without worker processes: reserve an export over HTTP, replay
// it, then drive the queue by hand and watch every step arrive over SSE.
func TestExport_ReserveReplayAndStream(t *testing.T) {
	f := newAPIFixture(t)

	resp, err := http.Get(f.srv.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	page, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !bytes.Contains(page, []byte("EventSource")) {
		t.Fatalf("GET /: %d, %d bytes; want the dashboard", resp.StatusCode, len(page))
	}

	if code, body := f.post("", `{}`); code != http.StatusBadRequest {
		t.Fatalf("POST without Idempotency-Key: %d %v, want 400", code, body)
	}

	key := "demo-" + uuid.NewString()
	code, created := f.post(key, `{}`)
	if code != http.StatusCreated {
		t.Fatalf("POST /export: %d %v, want 201", code, created)
	}
	jobID, _ := created["job_id"].(string)
	if created["chunks"] != float64(numChunks) || created["total_frames"] != float64(srcSeconds*srcFPS) ||
		created["cost_credits"] != float64(srcSeconds) || created["account_id"] != demoAccountID.String() {
		t.Fatalf("POST /export: %v; want %d chunks, %d frames, cost %d, demo account",
			created, numChunks, srcSeconds*srcFPS, srcSeconds)
	}

	code, replay := f.post(key, `{}`)
	if code != http.StatusOK || replay["job_id"] != jobID || replay["replayed"] != true {
		t.Fatalf("replay: %d %v, want 200 with job %s replayed", code, replay, jobID)
	}
	if code, body := f.post(key, `{"target_chunks": 2}`); code != http.StatusUnprocessableEntity {
		t.Fatalf("same key, different request: %d %v, want 422", code, body)
	}
	if code, body := f.post(uuid.NewString(), `{"account_id": "`+uuid.NewString()+`"}`); code != http.StatusNotFound {
		t.Fatalf("unknown account: %d %v, want 404", code, body)
	}
	if code, body := f.post(uuid.NewString(), `{"source_path": "does-not-exist.mp4"}`); code != http.StatusBadRequest {
		t.Fatalf("missing source: %d %v, want 400", code, body)
	}

	var holds int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM credit_holds WHERE account_id = $1`, demoAccountID).Scan(&holds); err != nil {
		t.Fatalf("count holds: %v", err)
	}
	if holds != 1 {
		t.Fatalf("%d credit holds after a request and its replay, want 1", holds)
	}

	stream := f.events(jobID)
	first := stream.until("first snapshot", func(snapshot) bool { return true })
	if first.Status != "PENDING" || first.Hold.Status != "HELD" || len(first.Chunks) != numChunks ||
		first.Progress.TotalFrames != srcSeconds*srcFPS || first.Progress.FramesRendered != 0 ||
		first.Account.ReservedCredits != srcSeconds ||
		first.Account.AvailableCredits != demoStartingCredits-srcSeconds {
		t.Fatalf("first snapshot: %+v", first)
	}

	// A worker claims a chunk and reports progress.
	q := queue.New(f.pool, 3)
	l, err := q.Claim(f.ctx, "w1", time.Minute)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := q.Heartbeat(f.ctx, l, 10, time.Minute); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	snap := stream.until("w1's progress", func(s snapshot) bool { return s.Progress.FramesRendered == 10 })
	c := snap.Chunks[l.ChunkIndex]
	if snap.Status != "RUNNING" || c.Status != "LEASED" || c.WorkerID == nil || *c.WorkerID != "w1" ||
		c.Attempts != 1 || c.LeaseExpiresAt == nil || c.LeaseExpired {
		t.Fatalf("after claim + heartbeat: job %s, chunk %+v", snap.Status, c)
	}

	// w1 dies; w2 reclaims the chunk and every worker finishes.
	if _, err := f.pool.Exec(f.ctx,
		`UPDATE export_chunks SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, l.ChunkID,
	); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	stream.until("the expired lease", func(s snapshot) bool { return s.Chunks[l.ChunkIndex].LeaseExpired })
	for {
		next, err := q.Claim(f.ctx, "w2", time.Minute)
		if errors.Is(err, queue.ErrNoWork) {
			break
		}
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		if _, err := q.Complete(f.ctx, next); err != nil {
			t.Fatalf("Complete: %v", err)
		}
	}
	ml, err := q.ClaimMux(f.ctx, "w2", time.Minute)
	if err != nil {
		t.Fatalf("ClaimMux: %v", err)
	}
	if err := q.FinishMux(f.ctx, ml); err != nil {
		t.Fatalf("FinishMux: %v", err)
	}

	last := stream.until("completion", func(s snapshot) bool { return s.Status == "COMPLETED" })
	reclaimed := last.Chunks[l.ChunkIndex]
	if last.Hold.Status != "CAPTURED" || last.Progress.Ratio != 1 ||
		last.Progress.FramesRendered != srcSeconds*srcFPS || last.Progress.ChunksDone != numChunks ||
		reclaimed.Attempts != 2 || reclaimed.Status != "DONE" ||
		last.Account.BalanceCredits != demoStartingCredits-srcSeconds || last.Account.ReservedCredits != 0 {
		t.Fatalf("final snapshot: %+v", last)
	}
	if event, _ := stream.next(); event != "end" {
		t.Fatalf("after the final snapshot: event %q, want end", event)
	}
}

func TestExport_InsufficientCredits(t *testing.T) {
	f := newAPIFixture(t)
	poor := uuid.New()
	if _, err := f.pool.Exec(f.ctx, `INSERT INTO accounts (id, balance_credits) VALUES ($1, 1)`, poor); err != nil {
		t.Fatalf("insert account: %v", err)
	}
	if code, body := f.post(uuid.NewString(), `{"account_id": "`+poor.String()+`"}`); code != http.StatusPaymentRequired {
		t.Fatalf("POST /export for a 1-credit account: %d %v, want 402", code, body)
	}
}

func TestEvents_UnknownJob(t *testing.T) {
	f := newAPIFixture(t)
	for path, want := range map[string]int{
		"/export/" + uuid.NewString() + "/events": http.StatusNotFound,
		"/export/not-a-uuid/events":               http.StatusBadRequest,
		"/accounts/" + demoAccountID.String():     http.StatusOK,
	} {
		resp, err := http.Get(f.srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s: %d, want %d", path, resp.StatusCode, want)
		}
	}
}

// Until the demo source is generated, a request that relies on it gets 503,
// before anything touches the database.
func TestExport_DemoSourceNotReady(t *testing.T) {
	s := newServer(nil, config{DemoSource: filepath.Join(t.TempDir(), "not-yet.mp4")},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	req := httptest.NewRequest(http.MethodPost, "/export", strings.NewReader(`{}`))
	req.Header.Set("Idempotency-Key", "k")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("POST /export before the demo source exists: %d %s, want 503 with Retry-After", rec.Code, rec.Body)
	}
}
