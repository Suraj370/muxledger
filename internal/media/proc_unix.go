//go:build unix

package media

import (
	"os"
	"os/exec"
	"syscall"
)

// procGroup puts the child in a new process group (pgid = its pid) and makes
// context cancellation SIGKILL the whole group, so anything FFmpeg spawned
// dies with it.
type procGroup struct{}

func newProcGroup(cmd *exec.Cmd) (procGroup, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	setParentDeathSignal(cmd.SysProcAttr)
	cmd.Cancel = func() error {
		// Negative pid: signal every process in the group.
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	return procGroup{}, nil
}

// adopt is a no-op: Setpgid already took effect between fork and exec.
func (procGroup) adopt(*os.Process) error { return nil }

func (procGroup) release() {}
