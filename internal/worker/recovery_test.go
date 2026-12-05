package worker_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"muxledger/internal/ledger"
	"muxledger/internal/media"
	"muxledger/internal/testdb"
)

const (
	startBalance = 1_000
	exportCost   = 100
	srcSeconds   = 30
	srcFPS       = 30
	numChunks    = 4
)

// Two real worker processes share one export. Worker 1 is killed with SIGKILL
// (TerminateProcess on Windows) while FFmpeg is rendering its chunk. Worker 2
// must reclaim that chunk once the 15s lease expires, finish the export, and
// the account must be charged exactly once.
func TestRecovery_KilledWorkerChunkIsReclaimed(t *testing.T) {
	for _, bin := range []string{"ffmpeg", "ffprobe", "go"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Fatalf("%s not on PATH: this end-to-end test needs it", bin)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	pool := testdb.New(t, 10)
	dir := t.TempDir()
	workerBin := buildWorker(t, dir)
	workDir := filepath.Join(dir, "work")
	src := makeSource(t, ctx, dir)
	output := filepath.Join(dir, "exports", "final.mp4")

	segs, err := media.ProbeAndSplit(ctx, src, numChunks)
	if err != nil || len(segs) != numChunks {
		t.Fatalf("ProbeAndSplit: %d segments, err=%v; want %d", len(segs), err, numChunks)
	}
	chunks := make([]ledger.Chunk, len(segs))
	totalFrames := 0
	for i, s := range segs {
		// Floor to the millisecond so the stored start never lands after the keyframe.
		chunks[i] = ledger.Chunk{
			StartMs: int64(math.Floor(s.StartSec * 1000)),
			EndMs:   int64(math.Floor(s.EndSec * 1000)),
			Frames:  s.Frames,
		}
		totalFrames += s.Frames
	}

	accountID := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO accounts (id, balance_credits) VALUES ($1, $2)`,
		accountID, startBalance); err != nil {
		t.Fatalf("insert account: %v", err)
	}

	dbURL := pool.Config().ConnString()
	w1 := startWorker(t, workerBin, "w1", dbURL, workDir)
	w2 := startWorker(t, workerBin, "w2", dbURL, workDir)
	w1.waitFor(t, 30*time.Second, msgIs("worker started"))
	w2.waitFor(t, 30*time.Second, msgIs("worker started"))

	res, err := ledger.New(pool).ReserveExport(ctx, ledger.ReserveExportParams{
		AccountID:      accountID,
		IdempotencyKey: "export-" + uuid.NewString(),
		CostCredits:    exportCost,
		Chunks:         chunks,
		InputPath:      src,
		OutputPath:     output,
	})
	if err != nil {
		t.Fatalf("ReserveExport: %v", err)
	}
	jobID := res.JobID

	// Mid-render: w1 claimed a chunk and FFmpeg has started writing it
	// (x264 emits its first packet only after filling its lookahead).
	claimed := w1.waitFor(t, 30*time.Second, msgIs("chunk claimed"))
	victimIndex := claimed.int("chunk")
	victimFile := claimed.str("output")
	waitUntil(t, 30*time.Second, "w1's FFmpeg to start writing "+victimFile, func() bool {
		fi, err := os.Stat(victimFile)
		return err == nil && fi.Size() > 0
	})
	w1.kill(t)
	killedAt := time.Now()

	var status, owner string
	var attempts int
	if err := pool.QueryRow(ctx, `
		SELECT status, coalesce(lease_owner, ''), attempts
		  FROM export_chunks WHERE job_id = $1 AND chunk_index = $2`, jobID, victimIndex,
	).Scan(&status, &owner, &attempts); err != nil {
		t.Fatalf("load victim chunk: %v", err)
	}
	if status != "LEASED" || owner != "w1" || attempts != 1 {
		t.Fatalf("victim chunk %d after kill: %s owner=%q attempts=%d; want LEASED by w1 on attempt 1 "+
			"(w1 must die mid-render)", victimIndex, status, owner, attempts)
	}
	t.Logf("killed w1 mid-render of chunk %d", victimIndex)

	var jobStatus string
	waitUntil(t, 2*time.Minute, "the job to finish", func() bool {
		if err := pool.QueryRow(ctx, `SELECT status FROM export_jobs WHERE id = $1`, jobID).Scan(&jobStatus); err != nil {
			t.Fatalf("load job: %v", err)
		}
		return jobStatus == "COMPLETED" || jobStatus == "FAILED"
	})
	t.Logf("job %s %v after the kill", jobStatus, time.Since(killedAt).Round(time.Millisecond))
	if jobStatus != "COMPLETED" {
		t.Fatalf("job ended %s, want COMPLETED", jobStatus)
	}

	// w2 reclaimed the victim chunk as attempt 2 and finished it.
	reclaim, ok := w2.find(func(e logEntry) bool {
		return e.str("msg") == "chunk claimed" && e.int("chunk") == victimIndex && e.int("attempt") == 2
	})
	if !ok {
		t.Errorf("w2 never logged reclaiming chunk %d as attempt 2", victimIndex)
	} else if waited := reclaim.time().Sub(killedAt); waited < 10*time.Second {
		t.Errorf("w2 reclaimed chunk %d %v after the kill: before the 15s lease could have expired", victimIndex, waited)
	}
	if err := pool.QueryRow(ctx, `
		SELECT status, attempts FROM export_chunks WHERE job_id = $1 AND chunk_index = $2`, jobID, victimIndex,
	).Scan(&status, &attempts); err != nil {
		t.Fatalf("load victim chunk: %v", err)
	}
	if status != "DONE" || attempts != 2 {
		t.Errorf("victim chunk %d: %s after %d attempts, want DONE after 2", victimIndex, status, attempts)
	}
	if _, ok := w2.find(msgIs("export completed; credits captured")); !ok {
		t.Errorf("w2 never logged completing the export")
	}

	// Charged exactly once.
	var balance, reserved int64
	var captured, held int
	if err := pool.QueryRow(ctx, `
		SELECT a.balance_credits, a.reserved_credits,
		       (SELECT count(*) FROM credit_holds WHERE account_id = a.id AND status = 'CAPTURED'),
		       (SELECT count(*) FROM credit_holds WHERE account_id = a.id AND status = 'HELD')
		  FROM accounts a WHERE a.id = $1`, accountID,
	).Scan(&balance, &reserved, &captured, &held); err != nil {
		t.Fatalf("load account: %v", err)
	}
	if balance != startBalance-exportCost || reserved != 0 || captured != 1 || held != 0 {
		t.Errorf("balance %d reserved %d, holds captured %d held %d; want %d / 0, 1 captured, 0 held",
			balance, reserved, captured, held, startBalance-exportCost)
	}

	// The export is whole: every source frame, the full duration.
	frames, duration := probe(t, ctx, output)
	if frames != totalFrames || totalFrames != srcSeconds*srcFPS {
		t.Errorf("output has %d frames, segments %d, want %d", frames, totalFrames, srcSeconds*srcFPS)
	}
	if math.Abs(duration-srcSeconds) > 1.0/srcFPS {
		t.Errorf("output duration %.4fs, want %ds", duration, srcSeconds)
	}
}

func buildWorker(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "worker")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	args := []string{"build", "-o", bin}
	if raceEnabled {
		args = append(args, "-race") // the worker processes get the race detector too
	}
	out, err := exec.Command("go", append(args, "muxledger/cmd/worker")...).CombinedOutput()
	if err != nil {
		t.Fatalf("build worker: %v\n%s", err, out)
	}
	return bin
}

func makeSource(t *testing.T, ctx context.Context, dir string) string {
	t.Helper()
	src := filepath.Join(dir, "source.mp4")
	out, err := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", fmt.Sprintf("testsrc=duration=%d:size=1280x720:rate=%d", srcSeconds, srcFPS),
		"-c:v", "libx264", "-preset", "veryfast", "-g", strconv.Itoa(srcFPS), "-pix_fmt", "yuv420p",
		"-y", src,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("generate source: %v\n%s", err, out)
	}
	return src
}

func probe(t *testing.T, ctx context.Context, path string) (frames int, duration float64) {
	t.Helper()
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-count_frames", "-select_streams", "v:0",
		"-show_entries", "stream=nb_read_frames:format=duration", "-of", "default=noprint_wrappers=1", path,
	).Output()
	if err != nil {
		t.Fatalf("ffprobe %s: %v", path, err)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		k, v, _ := strings.Cut(strings.TrimSpace(line), "=")
		switch k {
		case "nb_read_frames":
			frames, _ = strconv.Atoi(v)
		case "duration":
			duration, _ = strconv.ParseFloat(v, 64)
		}
	}
	return frames, duration
}

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// workerProc is a running worker binary whose JSON log lines are collected.
type workerProc struct {
	id     string
	cmd    *exec.Cmd
	done   chan struct{} // closed when the log reader finishes
	mu     sync.Mutex
	lines  []string
	parsed []logEntry
	killed bool
}

type logEntry map[string]any

func (e logEntry) str(k string) string { s, _ := e[k].(string); return s }
func (e logEntry) int(k string) int    { f, _ := e[k].(float64); return int(f) }
func (e logEntry) time() time.Time {
	ts, _ := time.Parse(time.RFC3339Nano, e.str("time"))
	return ts
}

func msgIs(msg string) func(logEntry) bool {
	return func(e logEntry) bool { return e.str("msg") == msg }
}

func startWorker(t *testing.T, bin, id, dbURL, workDir string) *workerProc {
	t.Helper()
	cmd := exec.Command(bin, "-db", dbURL, "-id", id, "-work-dir", workDir)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("worker %s stderr: %v", id, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker %s: %v", id, err)
	}
	w := &workerProc{id: id, cmd: cmd, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			var e logEntry
			_ = json.Unmarshal(sc.Bytes(), &e)
			w.mu.Lock()
			w.lines = append(w.lines, sc.Text())
			if e != nil {
				w.parsed = append(w.parsed, e)
			}
			w.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		w.mu.Lock()
		killed := w.killed
		w.mu.Unlock()
		if !killed {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		<-w.done
		if t.Failed() {
			t.Logf("---- %s log ----\n%s", id, strings.Join(w.lines, "\n"))
		}
	})
	return w
}

// kill is kill -9: no signal handler, no deferred cleanup, no lease release.
func (w *workerProc) kill(t *testing.T) {
	t.Helper()
	if err := w.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill %s: %v", w.id, err)
	}
	_ = w.cmd.Wait()
	w.mu.Lock()
	w.killed = true
	w.mu.Unlock()
}

func (w *workerProc) find(pred func(logEntry) bool) (logEntry, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.parsed {
		if pred(e) {
			return e, true
		}
	}
	return nil, false
}

func (w *workerProc) waitFor(t *testing.T, timeout time.Duration, pred func(logEntry) bool) logEntry {
	t.Helper()
	var found logEntry
	waitUntil(t, timeout, w.id+" log event", func() bool {
		e, ok := w.find(pred)
		found = e
		return ok
	})
	return found
}
