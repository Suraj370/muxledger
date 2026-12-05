//go:build windows

package media

import (
	"fmt"
	"os"
	"os/exec"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Windows has no Setpgid. The equivalent guarantee comes from a Job Object:
// processes in a job (including children they spawn) are terminated together
// by TerminateJobObject, and KILL_ON_JOB_CLOSE kills any survivors when the
// job handle is released.
type procGroup struct {
	job windows.Handle
}

func newProcGroup(cmd *exec.Cmd) (*procGroup, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, fmt.Errorf("create job object: %w", err)
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{
			LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
		},
	}
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		_ = windows.CloseHandle(job)
		return nil, fmt.Errorf("configure job object: %w", err)
	}
	g := &procGroup{job: job}
	cmd.Cancel = func() error { return windows.TerminateJobObject(job, 1) }
	return g, nil
}

// adopt moves the started process into the job. The process gets there a
// moment after it starts; FFmpeg spawns no children that early, and run
// re-issues the kill if cancellation landed in that window.
func (g *procGroup) adopt(p *os.Process) error {
	h, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(p.Pid))
	if err != nil {
		return fmt.Errorf("open process: %w", err)
	}
	defer windows.CloseHandle(h)
	if err := windows.AssignProcessToJobObject(g.job, h); err != nil {
		return fmt.Errorf("assign to job object: %w", err)
	}
	return nil
}

func (g *procGroup) release() { _ = windows.CloseHandle(g.job) }
