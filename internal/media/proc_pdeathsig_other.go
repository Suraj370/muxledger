//go:build unix && !linux

package media

import "syscall"

// setParentDeathSignal is a no-op: only Linux has a parent-death signal. On
// other Unixes, FFmpeg outlives a worker killed with SIGKILL until it finishes
// its chunk; its output goes to a per-attempt path nobody else uses.
func setParentDeathSignal(*syscall.SysProcAttr) {}
