package media_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"muxledger/internal/media"
)

const (
	srcSeconds = 30
	srcFPS     = 30
	srcFrames  = srcSeconds * srcFPS
	numChunks  = 4
)

func requireFFmpeg(t *testing.T) {
	t.Helper()
	for _, bin := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Fatalf("%s not on PATH: these integration tests need a real FFmpeg", bin)
		}
	}
}

// makeSource renders the synthetic 30s/30fps clip with a 1s GOP, so there are
// keyframes to split on near every quarter.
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

type probeResult struct {
	frames        int
	duration      float64
	codec         string
	width, height int
}

// probe counts decoded frames (not container metadata) in the output.
func probe(t *testing.T, ctx context.Context, path string) probeResult {
	t.Helper()
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error",
		"-count_frames", "-select_streams", "v:0",
		"-show_entries", "stream=nb_read_frames,codec_name,width,height:format=duration",
		"-of", "default=noprint_wrappers=1", path,
	).Output()
	if err != nil {
		t.Fatalf("ffprobe %s: %v", path, err)
	}
	var r probeResult
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		k, v, _ := strings.Cut(strings.TrimSpace(line), "=")
		switch k {
		case "nb_read_frames":
			r.frames, _ = strconv.Atoi(v)
		case "duration":
			r.duration, _ = strconv.ParseFloat(v, 64)
		case "codec_name":
			r.codec = v
		case "width":
			r.width, _ = strconv.Atoi(v)
		case "height":
			r.height, _ = strconv.Atoi(v)
		}
	}
	return r
}

func TestSplitRenderConcat(t *testing.T) {
	requireFFmpeg(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	src := makeSource(t, ctx, dir)

	segs, err := media.ProbeAndSplit(ctx, src, numChunks)
	if err != nil {
		t.Fatalf("ProbeAndSplit: %v", err)
	}
	if len(segs) != numChunks {
		t.Fatalf("got %d segments, want %d: %+v", len(segs), numChunks, segs)
	}
	totalFrames := 0
	for i, s := range segs {
		t.Logf("segment %d: [%.3f, %.3f) %d frames", s.Index, s.StartSec, s.EndSec, s.Frames)
		if i == 0 && s.StartSec != 0 {
			t.Errorf("segment 0 starts at %.6f, want 0", s.StartSec)
		}
		if i > 0 && s.StartSec != segs[i-1].EndSec {
			t.Errorf("segment %d starts at %.6f, previous ends at %.6f: gap or overlap", i, s.StartSec, segs[i-1].EndSec)
		}
		// GOP-aligned: with a 1s GOP every segment starts on a whole second.
		if frac := math.Abs(s.StartSec - math.Round(s.StartSec)); frac > 1e-3 {
			t.Errorf("segment %d starts at %.6f, not on a keyframe", i, s.StartSec)
		}
		totalFrames += s.Frames
	}
	if last := segs[len(segs)-1].EndSec; math.Abs(last-srcSeconds) > 1e-3 {
		t.Errorf("last segment ends at %.6f, want %d", last, srcSeconds)
	}
	if totalFrames != srcFrames {
		t.Fatalf("segments hold %d frames, want %d", totalFrames, srcFrames)
	}

	// Render all chunks in parallel.
	paths := make([]string, len(segs))
	progress := make([][]int, len(segs))
	errs := make([]error, len(segs))
	var wg sync.WaitGroup
	for i, s := range segs {
		paths[i] = filepath.Join(dir, fmt.Sprintf("chunk-%03d.mp4", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = media.RenderChunk(ctx, media.Chunk{Segment: s, InputPath: src, OutputPath: paths[i]},
				func(n int) { progress[i] = append(progress[i], n) })
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("RenderChunk %d: %v", i, err)
		}
		p := progress[i]
		if len(p) == 0 || p[len(p)-1] != segs[i].Frames {
			t.Errorf("chunk %d progress %v, want it to end at %d", i, p, segs[i].Frames)
		}
		for j := 1; j < len(p); j++ {
			if p[j] < p[j-1] {
				t.Errorf("chunk %d progress went backwards: %v", i, p)
			}
		}
		if got := probe(t, ctx, paths[i]).frames; got != segs[i].Frames {
			t.Errorf("chunk %d file has %d frames, want %d", i, got, segs[i].Frames)
		}
	}

	out := filepath.Join(dir, "final.mp4")
	if err := media.ConcatChunks(ctx, paths, out); err != nil {
		t.Fatalf("ConcatChunks: %v", err)
	}

	r := probe(t, ctx, out)
	t.Logf("final: %+v", r)
	if r.frames != srcFrames {
		t.Errorf("final output has %d frames, want %d", r.frames, srcFrames)
	}
	if math.Abs(r.duration-srcSeconds) > 1.0/srcFPS {
		t.Errorf("final duration %.4fs, want %ds within one frame", r.duration, srcSeconds)
	}
	if r.codec != "h264" || r.width != 1280 || r.height != 720 {
		t.Errorf("final stream %s %dx%d, want h264 1280x720", r.codec, r.width, r.height)
	}
}

// Cancelling a render must kill FFmpeg's process group at once. If the kill
// missed, RenderChunk would only return when the render finished or exec's
// 5s WaitDelay backstop fired.
func TestRenderChunk_CancelKillsFFmpeg(t *testing.T) {
	requireFFmpeg(t)
	dir := t.TempDir()
	src := makeSource(t, context.Background(), dir)
	segs, err := media.ProbeAndSplit(context.Background(), src, 1)
	if err != nil {
		t.Fatalf("ProbeAndSplit: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(300*time.Millisecond, cancel)
	start := time.Now()
	err = media.RenderChunk(ctx, media.Chunk{
		Segment: segs[0], InputPath: src, OutputPath: filepath.Join(dir, "cancelled.mp4"),
	}, nil)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RenderChunk after cancel: got %v, want context.Canceled", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("RenderChunk took %v to return after cancel; the process group was not killed promptly", elapsed)
	}
}
