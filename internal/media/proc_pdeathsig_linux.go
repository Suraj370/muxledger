package media

import "syscall"

// setParentDeathSignal has the kernel SIGKILL FFmpeg if the worker dies
// without cancelling it (kill -9, OOM). Setpgid alone would leave FFmpeg
// running as an orphan, since it is no longer in the worker's process group.
//
// The signal fires when the OS thread that started FFmpeg exits. The Go
// runtime keeps its threads alive unless a goroutine locked to one exits, and
// nothing in this package locks threads.
func setParentDeathSignal(attr *syscall.SysProcAttr) {
	attr.Pdeathsig = syscall.SIGKILL
}
