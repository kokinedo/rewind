// Package supervisor starts, kills and restarts child processes. The API
// server uses it to run workers it can kill on request, and the chaos
// harness uses it to kill them at random.
//
// Kill uses os.Process.Kill: SIGKILL on Unix, TerminateProcess on Windows.
// Neither gives the child any chance to clean up, which is the point.
package supervisor

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Info describes a supervised process.
type Info struct {
	ID        string    `json:"id"`
	PID       int       `json:"pid"`
	State     string    `json:"state"` // running, dead, stopped
	StartedAt time.Time `json:"started_at"`
	Starts    int       `json:"starts"`
	Kills     int       `json:"kills"`
}

type proc struct {
	info  Info
	args  []string
	cmd   *exec.Cmd
	stdin io.WriteCloser
	gen   int
	// done is closed once cmd.Wait has returned for the current generation.
	// Nothing outside the waiting goroutine may read cmd.ProcessState.
	done chan struct{}
}

// Supervisor owns a set of child processes of one binary.
type Supervisor struct {
	Binary string
	// LogDir, if set, receives one <id>.log per process (appended).
	LogDir string
	// RestartAfter, if non-nil, restarts a killed or crashed process after
	// the returned delay.
	RestartAfter func() time.Duration
	// OnEvent is called with "started", "killed" or "exited".
	OnEvent func(event, id string)

	mu      sync.Mutex
	procs   map[string]*proc
	stopped bool
}

func (s *Supervisor) emit(event, id string) {
	if s.OnEvent != nil {
		s.OnEvent(event, id)
	}
}

// Start launches a process under an ID. Args are remembered for restarts.
func (s *Supervisor) Start(id string, args ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.procs == nil {
		s.procs = map[string]*proc{}
	}
	p, ok := s.procs[id]
	if !ok {
		p = &proc{info: Info{ID: id}, args: args}
		s.procs[id] = p
	}
	if p.info.State == "running" {
		return fmt.Errorf("process %s is already running", id)
	}
	return s.startLocked(p)
}

func (s *Supervisor) startLocked(p *proc) error {
	if s.stopped {
		return fmt.Errorf("supervisor stopped")
	}
	cmd := exec.Command(s.Binary, p.args...)
	if s.LogDir != "" {
		if err := os.MkdirAll(s.LogDir, 0o755); err != nil {
			return err
		}
		f, err := os.OpenFile(filepath.Join(s.LogDir, p.info.ID+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		cmd.Stdout, cmd.Stderr = f, f
		defer f.Close() // the child has its own handle
	}
	// The child watches its stdin and exits when it closes, so children do
	// not outlive a supervisor that dies without cleaning up.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	p.cmd, p.stdin = cmd, stdin
	p.gen++
	p.info.PID, p.info.State, p.info.StartedAt = cmd.Process.Pid, "running", time.Now()
	p.info.Starts++
	gen, done := p.gen, make(chan struct{})
	p.done = done
	go s.wait(p, cmd, gen, done)
	go s.emit("started", p.info.ID)
	return nil
}

func (s *Supervisor) wait(p *proc, cmd *exec.Cmd, gen int, done chan struct{}) {
	_ = cmd.Wait()
	close(done)
	s.mu.Lock()
	if p.gen != gen {
		s.mu.Unlock()
		return
	}
	if p.info.State == "running" {
		p.info.State = "dead"
	}
	restart := s.RestartAfter != nil && !s.stopped && p.info.State == "dead"
	s.mu.Unlock()
	s.emit("exited", p.info.ID)
	if !restart {
		return
	}
	time.Sleep(s.RestartAfter())
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.gen == gen && p.info.State == "dead" && !s.stopped {
		_ = s.startLocked(p)
	}
}

// Kill terminates a process immediately, with no chance to clean up.
func (s *Supervisor) Kill(id string) error {
	s.mu.Lock()
	p, ok := s.procs[id]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("no process %q", id)
	}
	if p.info.State != "running" {
		s.mu.Unlock()
		return fmt.Errorf("process %s is not running", id)
	}
	err := p.cmd.Process.Kill()
	if err == nil {
		p.info.State = "dead"
		p.info.Kills++
	}
	s.mu.Unlock()
	if err == nil {
		s.emit("killed", id)
	}
	return err
}

// Restart starts a dead process again.
func (s *Supervisor) Restart(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.procs[id]
	if !ok {
		return fmt.Errorf("no process %q", id)
	}
	if p.info.State == "running" {
		return nil
	}
	return s.startLocked(p)
}

// List returns all processes, sorted by ID.
func (s *Supervisor) List() []Info {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Info, 0, len(s.procs))
	for _, p := range s.procs {
		out = append(out, p.info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// StopAll kills every process and prevents restarts.
func (s *Supervisor) StopAll() {
	s.mu.Lock()
	s.stopped = true
	var dones []chan struct{}
	for _, p := range s.procs {
		if p.info.State == "running" {
			p.info.State = "stopped"
			_ = p.cmd.Process.Kill()
			dones = append(dones, p.done)
		}
	}
	s.mu.Unlock()
	// Wait for the children to be reaped, but not forever.
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for _, d := range dones {
		select {
		case <-d:
		case <-deadline.C:
			return
		}
	}
}

// ExitWhenStdinCloses makes the calling process exit when its stdin reaches
// EOF, which happens when the supervisor that started it goes away.
func ExitWhenStdinCloses() {
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(3)
	}()
}
