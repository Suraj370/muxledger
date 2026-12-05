// Package media splits a video into keyframe-aligned segments, renders each
// segment with FFmpeg, and joins the rendered chunks back together.
//
// Segments start on keyframes and carry an exact frame count. RenderChunk
// seeks to the segment start and stops after exactly that many frames, so the
// rendered chunks tile the source with no dropped or duplicated frames.
//
// Chunks are video only; audio is not handled yet.
package media

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ProgressInterval is how often RenderChunk reports progress while rendering.
// The final frame count is always reported when the render ends.
var ProgressInterval = 2 * time.Second

// ErrFrameMismatch means FFmpeg rendered a different number of frames than the
// segment holds, so the chunk would not tile the source exactly.
var ErrFrameMismatch = errors.New("media: rendered frame count does not match segment")

// Segment is a keyframe-aligned span of the source's video stream. Times are
// seconds from the start of the file, as FFmpeg's -ss expects them.
type Segment struct {
	Index    int
	StartSec float64 // a keyframe
	EndSec   float64 // next segment's StartSec, or the end of the stream
	Frames   int     // video frames with StartSec <= pts < EndSec
}

// Chunk is one segment to render from InputPath into OutputPath.
type Chunk struct {
	Segment
	InputPath  string
	OutputPath string
}

// ProbeAndSplit reads the timestamps of every video packet in inputPath and
// returns up to targetChunks contiguous segments, each starting on a
// keyframe, with boundaries as close to equal duration as the keyframes allow.
// It returns fewer segments when the video has fewer keyframes.
func ProbeAndSplit(ctx context.Context, inputPath string, targetChunks int) ([]Segment, error) {
	if targetChunks < 1 {
		return nil, fmt.Errorf("media: targetChunks must be >= 1, got %d", targetChunks)
	}

	// Reading packets (not frames) avoids decoding: the keyframe flag and pts
	// are in the container. Packets arrive in decode order; we sort by pts.
	var (
		startTime float64
		pts       []float64
		keys      []float64
	)
	err := run(ctx, "ffprobe", []string{
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "packet=pts_time,flags:format=start_time",
		"-of", "compact=p=0",
		inputPath,
	}, func(r io.Reader) error {
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			f := parseFields(sc.Text())
			if v, ok := f["start_time"]; ok {
				startTime, _ = strconv.ParseFloat(v, 64) // "N/A" means 0
				continue
			}
			t, err := strconv.ParseFloat(f["pts_time"], 64)
			flags := f["flags"]
			if err != nil || strings.Contains(flags, "D") {
				continue // no pts, or a packet the decoder discards
			}
			pts = append(pts, t)
			if strings.Contains(flags, "K") {
				keys = append(keys, t)
			}
		}
		return sc.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("probe %s: %w", inputPath, err)
	}
	if len(pts) == 0 || len(keys) == 0 {
		return nil, fmt.Errorf("probe %s: no video frames or no keyframes", inputPath)
	}

	for i := range pts {
		pts[i] -= startTime
	}
	for i := range keys {
		keys[i] -= startTime
	}
	sort.Float64s(pts)
	sort.Float64s(keys)

	first, last := pts[0], pts[len(pts)-1]
	end := last
	if n := len(pts); n > 1 {
		end += (last - first) / float64(n-1) // the last frame lasts one average frame
	}

	bounds := splitPoints(keys, first, end, targetChunks)
	segs := make([]Segment, len(bounds)-1)
	for i := range segs {
		lo, hi := bounds[i], bounds[i+1]
		segs[i] = Segment{
			Index:    i,
			StartSec: lo,
			EndSec:   hi,
			Frames:   sort.SearchFloat64s(pts, hi) - sort.SearchFloat64s(pts, lo),
		}
	}
	return segs, nil
}

// splitPoints returns segment boundaries: first, then for each ideal cut at
// k*(end-first)/n the nearest keyframe after the previous cut, then end.
func splitPoints(keys []float64, first, end float64, n int) []float64 {
	bounds := []float64{first}
	step := (end - first) / float64(n)
	for k := 1; k < n; k++ {
		target := first + float64(k)*step
		best := math.NaN()
		for _, key := range keys {
			if key <= bounds[len(bounds)-1] || key >= end {
				continue
			}
			if math.IsNaN(best) || math.Abs(key-target) < math.Abs(best-target) {
				best = key
			}
		}
		if !math.IsNaN(best) {
			bounds = append(bounds, best)
		}
	}
	return append(bounds, end)
}

// RenderChunk encodes the chunk's segment to chunk.OutputPath as H.264.
// onProgress (may be nil) receives the number of frames rendered so far,
// about every ProgressInterval, and once more with the final count.
//
// FFmpeg runs in its own process group; cancelling ctx kills it and anything
// it spawned. The output file is incomplete after a failed or cancelled render.
func RenderChunk(ctx context.Context, chunk Chunk, onProgress func(framesRendered int)) error {
	if chunk.Frames < 1 {
		return fmt.Errorf("media: chunk %d has no frames", chunk.Index)
	}
	args := []string{"-hide_banner", "-nostdin", "-loglevel", "error", "-nostats", "-progress", "pipe:1"}
	// Seek 1ms early: pts_time is printed rounded to the microsecond, and
	// landing just after the keyframe would drop it. No frame is shorter than 1ms.
	if seek := chunk.StartSec - 0.001; seek > 0 {
		args = append(args, "-ss", strconv.FormatFloat(seek, 'f', 6, 64))
	}
	args = append(args,
		"-i", chunk.InputPath,
		"-map", "0:v:0", "-an", "-sn", "-dn",
		"-frames:v", strconv.Itoa(chunk.Frames),
		"-c:v", "libx264", "-preset", "veryfast", "-crf", "20", "-pix_fmt", "yuv420p",
		"-y", chunk.OutputPath,
	)

	var rendered int
	err := run(ctx, "ffmpeg", args, func(r io.Reader) error {
		var lastReport time.Time
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			key, val, _ := strings.Cut(sc.Text(), "=")
			switch key {
			case "frame":
				if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil {
					rendered = n
				}
			case "progress": // closes each progress block
				final := strings.TrimSpace(val) == "end"
				if onProgress != nil && (final || time.Since(lastReport) >= ProgressInterval) {
					onProgress(rendered)
					lastReport = time.Now()
				}
			}
		}
		return sc.Err()
	})
	if err != nil {
		return fmt.Errorf("render chunk %d: %w", chunk.Index, err)
	}
	if rendered != chunk.Frames {
		return fmt.Errorf("render chunk %d: %w: rendered %d, want %d",
			chunk.Index, ErrFrameMismatch, rendered, chunk.Frames)
	}
	return nil
}

// ConcatChunks joins rendered chunks, in order, into outputPath without
// re-encoding. All chunks must share codec parameters, which RenderChunk ensures.
func ConcatChunks(ctx context.Context, chunkPaths []string, outputPath string) error {
	if len(chunkPaths) == 0 {
		return errors.New("media: no chunks to concat")
	}
	list, err := os.CreateTemp("", "muxledger-concat-*.txt")
	if err != nil {
		return fmt.Errorf("concat list: %w", err)
	}
	defer os.Remove(list.Name())

	var b strings.Builder
	for _, p := range chunkPaths {
		abs, err := filepath.Abs(p)
		if err != nil {
			list.Close()
			return fmt.Errorf("concat list: %w", err)
		}
		// Concat-demuxer quoting: inside '...' everything is literal, so a
		// quote is written as '\'' (close, escaped quote, reopen).
		fmt.Fprintf(&b, "file '%s'\n", strings.ReplaceAll(filepath.ToSlash(abs), "'", `'\''`))
	}
	if _, err := list.WriteString(b.String()); err != nil {
		list.Close()
		return fmt.Errorf("concat list: %w", err)
	}
	if err := list.Close(); err != nil {
		return fmt.Errorf("concat list: %w", err)
	}

	if err := run(ctx, "ffmpeg", []string{
		"-hide_banner", "-nostdin", "-loglevel", "error",
		"-f", "concat", "-safe", "0", "-i", list.Name(),
		"-c", "copy",
		"-y", outputPath,
	}, nil); err != nil {
		return fmt.Errorf("concat %d chunks: %w", len(chunkPaths), err)
	}
	return nil
}

// parseFields parses one line of ffprobe's compact output: k=v|k=v|...
func parseFields(line string) map[string]string {
	f := map[string]string{}
	for _, kv := range strings.Split(line, "|") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			f[k] = v
		}
	}
	return f
}
