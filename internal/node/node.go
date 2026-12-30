// Package node wires the engine to real dependencies (Postgres, the effect
// service over HTTP, wall-clock time) for a worker process.
package node

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/engine"
)

// Config is everything a worker process needs.
type Config struct {
	WorkerID   string
	EffectsURL string
	Engine     engine.Config
	// ModelLatency is the simulated thinking time of the scripted models.
	ModelLatencyMin, ModelLatencyMax time.Duration
	// StallRate is the per-commit probability that the process freezes for
	// StallFor before committing, heartbeats included. Chaos testing only:
	// it manufactures zombie writers against real Postgres.
	StallRate float64
	StallFor  time.Duration
	// HoldTool and HoldFor make the worker wait HoldFor after executing the
	// named tool and before committing its journal entry. The demo recorder
	// uses it to widen the window between "effect applied" and "step
	// journaled" from about a millisecond to something a kill can hit.
	HoldTool  string
	HoldFor   time.Duration
	ClaudeCmd string // binary for the claude-cli model; empty means "claude"
	Logf      func(format string, args ...any)
}

// Latency returns a deterministic latency function in [lo, hi).
func Latency(lo, hi time.Duration) func(seed int64, seq int) time.Duration {
	if hi <= 0 {
		return nil
	}
	return func(seed int64, seq int) time.Duration {
		if hi <= lo {
			return lo
		}
		sum := sha256.Sum256([]byte(fmt.Sprintf("latency/%d/%d", seed, seq)))
		return lo + time.Duration(binary.BigEndian.Uint64(sum[:8])%uint64(hi-lo))
	}
}

// NewEngine builds the production engine for a worker.
func NewEngine(store core.Store, cfg Config) *engine.Engine {
	clock := engine.RealClock{}
	models := agent.Models(clock, Latency(cfg.ModelLatencyMin, cfg.ModelLatencyMax))
	models[agent.ClaudeCLIName] = agent.ClaudeCLI{Binary: cfg.ClaudeCmd, ModelFlag: os.Getenv("REWIND_CLAUDE_MODEL")}
	fx := &effects.Client{BaseURL: cfg.EffectsURL, HTTP: &http.Client{Timeout: 10 * time.Second}}
	e := &engine.Engine{Store: store, Models: models, Tools: agent.Tools(fx), Clock: clock, Spawn: engine.GoSpawner{}, Cfg: cfg.Engine, Logf: cfg.Logf}
	if cfg.StallRate > 0 {
		st := &staller{rate: cfg.StallRate, dur: cfg.StallFor, store: store, rng: rand.New(rand.NewSource(time.Now().UnixNano()))}
		e.Hooks.Gate = st.gate
	}
	if cfg.HoldTool != "" && cfg.HoldFor > 0 {
		inner := e.Hooks.Gate
		e.Hooks.Gate = func(ctx context.Context, p engine.GatePoint) {
			if inner != nil {
				inner(ctx, p)
			}
			if p.Point == "before_commit" && p.Name == cfg.HoldTool {
				time.Sleep(cfg.HoldFor)
			}
		}
	}
	return e
}

// staller freezes the worker the way a long GC pause, a suspended VM or a
// laptop lid would: every thread stops, including the one sending
// heartbeats, and then everything resumes as if no time had passed.
type staller struct {
	mu    sync.Mutex
	rate  float64
	dur   time.Duration
	until time.Time
	rng   *rand.Rand
	store core.Store
}

func (s *staller) gate(_ context.Context, p engine.GatePoint) {
	point, l := p.Point, p.Lease
	s.mu.Lock()
	if point == "before_commit" && time.Now().After(s.until) && s.rng.Float64() < s.rate {
		s.until = time.Now().Add(s.dur)
		_ = s.store.RecordEvent(context.Background(), core.Event{RunID: l.RunID, Type: core.EvWorkerStalled, WorkerID: l.WorkerID, Fence: l.Fence,
			Data: core.MustJSON(map[string]any{"for_ms": s.dur.Milliseconds()})})
	}
	until := s.until
	s.mu.Unlock()
	if point == "heartbeat" {
		// The heartbeat thread wakes a little after the others, so the
		// stalled commit reaches Postgres and is judged by the fence there
		// instead of being cancelled locally first.
		until = until.Add(300 * time.Millisecond)
	}
	if d := time.Until(until); d > 0 {
		time.Sleep(d) // deliberately not interruptible: the process is "frozen"
	}
}
