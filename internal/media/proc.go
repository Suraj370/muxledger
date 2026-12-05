package media

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
)

// waitDelay bounds how long Wait lingers after the process exits (or after
// cancellation) for stdout/stderr to close. It is a backstop only: cancelling
// kills the whole process group, so pipes close immediately.
const waitDelay = 5 * time.Second

// run executes name with args in its own process group. When ctx is cancelled
// the whole group is killed, so no child process outlives the call.
//
// If readStdout is non-nil it is given the process's stdout and runs on the
// calling goroutine; whatever it leaves unread is drained before waiting.
func run(ctx context.Context, name string, args []string, readStdout func(io.Reader) error) error {
	cmd := exec.CommandContext(ctx, name, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.WaitDelay = waitDelay
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("%s: stdout pipe: %w", name, err)
	}

	g, err := newProcGroup(cmd)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	defer g.release()

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", name, err)
	}
	if err := g.adopt(cmd.Process); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return fmt.Errorf("%s: %w", name, err)
	}
	// If ctx was cancelled between Start and adopt, the group kill may have
	// run before the process was in the group. Kill again; it is idempotent.
	if ctx.Err() != nil {
		_ = cmd.Cancel()
	}

	var readErr error
	if readStdout != nil {
		readErr = readStdout(stdout)
	}
	_, _ = io.Copy(io.Discard, stdout) // never leave the process blocked on a full pipe

	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", name, context.Cause(ctx))
	}
	if waitErr != nil {
		return fmt.Errorf("%s: %w: %s", name, waitErr, tail(stderr.String(), 2048))
	}
	return readErr
}

func tail(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		s = "..." + s[len(s)-n:]
	}
	return s
}
