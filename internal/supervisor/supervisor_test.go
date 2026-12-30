package supervisor

import (
	"os"
	"testing"
	"time"
)

// The test binary doubles as the child process.
func TestMain(m *testing.M) {
	if os.Getenv("REWIND_SUPERVISOR_CHILD") == "1" {
		ExitWhenStdinCloses()
		time.Sleep(time.Hour)
		return
	}
	os.Exit(m.Run())
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func state(s *Supervisor, id string) Info {
	for _, p := range s.List() {
		if p.ID == id {
			return p
		}
	}
	return Info{}
}

func alive(pid int) bool {
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return processAlive(p)
}

func TestKillAndRestart(t *testing.T) {
	t.Setenv("REWIND_SUPERVISOR_CHILD", "1")
	events := make(chan string, 16)
	s := &Supervisor{Binary: os.Args[0], RestartAfter: func() time.Duration { return 50 * time.Millisecond },
		OnEvent: func(ev, id string) { events <- ev + ":" + id }}
	defer s.StopAll()
	if err := s.Start("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Start("a"); err == nil {
		t.Fatal("starting a running process twice should fail")
	}
	first := state(s, "a")
	if first.State != "running" || first.PID == 0 || first.Starts != 1 {
		t.Fatalf("after start: %+v", first)
	}
	if err := s.Kill("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Kill("nope"); err == nil {
		t.Fatal("killing an unknown process should fail")
	}
	// It comes back by itself, as a new process.
	waitFor(t, "restart", func() bool { st := state(s, "a"); return st.State == "running" && st.Starts == 2 })
	second := state(s, "a")
	if second.PID == first.PID || second.Kills != 1 {
		t.Fatalf("after restart: %+v (first pid %d)", second, first.PID)
	}
	waitFor(t, "old process to be gone", func() bool { return !alive(first.PID) })
	s.StopAll()
	waitFor(t, "stop", func() bool { return state(s, "a").State == "stopped" })
	waitFor(t, "child to be gone", func() bool { return !alive(second.PID) })
	if err := s.Start("b"); err == nil {
		t.Fatal("a stopped supervisor must not start processes")
	}
	seen := map[string]bool{}
	for len(events) > 0 {
		seen[<-events] = true
	}
	for _, want := range []string{"started:a", "killed:a", "exited:a"} {
		if !seen[want] {
			t.Errorf("missing event %s (got %v)", want, seen)
		}
	}
}

func TestNoRestartWithoutPolicy(t *testing.T) {
	t.Setenv("REWIND_SUPERVISOR_CHILD", "1")
	s := &Supervisor{Binary: os.Args[0]}
	defer s.StopAll()
	if err := s.Start("a"); err != nil {
		t.Fatal(err)
	}
	_ = s.Kill("a")
	time.Sleep(200 * time.Millisecond)
	if st := state(s, "a"); st.State != "dead" || st.Starts != 1 {
		t.Fatalf("should stay dead: %+v", st)
	}
	if err := s.Restart("a"); err != nil {
		t.Fatal(err)
	}
	if st := state(s, "a"); st.State != "running" || st.Starts != 2 {
		t.Fatalf("after manual restart: %+v", st)
	}
}
