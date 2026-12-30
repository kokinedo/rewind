package effects

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
)

// Faults makes the HTTP server misbehave like a real network dependency.
type Faults struct {
	MinLatency, MaxLatency time.Duration
	// FailBefore is the probability of answering 503 without applying.
	FailBefore float64
	// FailAfter is the probability of applying the effect and then answering
	// 503 anyway: the classic "did my request go through?" case that forces
	// the caller to retry something that already happened.
	FailAfter float64
	Seed      int64
}

// Server exposes a Service over HTTP.
type Server struct {
	Svc    *Service
	Faults Faults
	Reset  func(ctx context.Context) error // optional, for POST /v1/admin/reset

	once sync.Once
	mu   sync.Mutex
	rng  *rand.Rand
}

func (s *Server) roll() (latency time.Duration, before, after bool) {
	s.once.Do(func() { s.rng = rand.New(rand.NewSource(s.Faults.Seed)) })
	s.mu.Lock()
	defer s.mu.Unlock()
	latency = s.Faults.MinLatency
	if d := s.Faults.MaxLatency - s.Faults.MinLatency; d > 0 {
		latency += time.Duration(s.rng.Int63n(int64(d)))
	}
	before = s.rng.Float64() < s.Faults.FailBefore
	after = s.rng.Float64() < s.Faults.FailAfter
	return
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "dedupe": s.Svc.Dedupe})
	})
	mux.HandleFunc("POST /v1/effects/{kind}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeJSON(w, 400, map[string]any{"error": err.Error()})
			return
		}
		latency, before, after := s.roll()
		if latency > 0 {
			time.Sleep(latency)
		}
		if before {
			writeJSON(w, 503, map[string]any{"error": "injected fault: not applied"})
			return
		}
		// Not r.Context(): a caller that hangs up (for example because it
		// was killed) must not abort an effect that is being applied.
		rec, replayed, err := s.Svc.Apply(context.WithoutCancel(r.Context()), r.PathValue("kind"), r.Header.Get("Idempotency-Key"), body)
		switch {
		case errors.Is(err, ErrKeyReuse):
			writeJSON(w, 409, map[string]any{"error": err.Error()})
			return
		case errors.Is(err, ErrBadRequest):
			writeJSON(w, 400, map[string]any{"error": err.Error()})
			return
		case err != nil:
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if after {
			writeJSON(w, 503, map[string]any{"error": "injected fault: applied, response dropped"})
			return
		}
		if replayed {
			w.Header().Set("Idempotent-Replayed", "true")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(rec.Response)
	})
	mux.HandleFunc("GET /v1/effects", func(w http.ResponseWriter, r *http.Request) {
		recs, err := s.Svc.Storage.List(r.Context())
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if recs == nil {
			recs = []Record{}
		}
		writeJSON(w, 200, map[string]any{"effects": recs})
	})
	mux.HandleFunc("POST /v1/admin/reset", func(w http.ResponseWriter, r *http.Request) {
		if s.Reset == nil {
			writeJSON(w, 501, map[string]any{"error": "reset not supported"})
			return
		}
		if err := s.Reset(r.Context()); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true})
	})
	return mux
}

// Client is the engine-side half of the idempotency protocol: it sends the
// key and classifies the answer. It never retries by itself; the engine does,
// with the same key.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// Do implements agent.EffectClient.
func (c *Client) Do(ctx context.Context, kind, idemKey string, payload json.RawMessage) (agent.EffectResult, error) {
	var none agent.EffectResult
	req, err := http.NewRequestWithContext(ctx, "POST", c.BaseURL+"/v1/effects/"+kind, bytes.NewReader(payload))
	if err != nil {
		return none, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idemKey)
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return none, err // outcome unknown
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return none, err
	}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return agent.EffectResult{Response: body, Replayed: resp.Header.Get("Idempotent-Replayed") == "true"}, nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return none, &agent.PermanentError{Msg: fmt.Sprintf("effect service %d: %s", resp.StatusCode, bytes.TrimSpace(body))}
	}
	return none, fmt.Errorf("effect service %d: %s", resp.StatusCode, bytes.TrimSpace(body))
}

// List fetches all effect records.
func (c *Client) List(ctx context.Context) ([]Record, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.BaseURL+"/v1/effects", nil)
	if err != nil {
		return nil, err
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out struct {
		Effects []Record `json:"effects"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Effects, nil
}

var _ agent.EffectClient = (*Client)(nil)
