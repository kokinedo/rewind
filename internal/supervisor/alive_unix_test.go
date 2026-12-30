//go:build !windows

package supervisor

import (
	"os"
	"syscall"
)

// processAlive reports whether a process is still running.
func processAlive(p *os.Process) bool {
	return p.Signal(syscall.Signal(0)) == nil
}
