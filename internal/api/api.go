// Package api is the HTTP API: start, inspect, fork and watch runs, and (for
// demos) kill a worker.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/supervisor"
)

// Server serves the API over a Store.
type Server struct {
	Store core.Store
	// Workers is optional. Without it the worker endpoints return 501.
	Workers *supervisor.Supervisor
	// PollEvery is how often the SSE stream checks for new events.
	PollEvery time.Duration
}

// NewID returns a fresh run ID.
func NewID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "run_" + hex.EncodeToString(b[:])
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, core.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, core.ErrInvalid):
		code = http.StatusBadRequest
	case errors.Is(err, core.ErrConflict):
		code = http.StatusConflict
	}
	writeJSON(w, code, map[string]any{"error": err.Error()})
}

// RunView is a run with everything needed to inspect it.
type RunView struct {
	Run     core.Run              `json:"run"`
	Journal []core.Entry          `json:"journal"`
	Events  []core.Event          `json:"events,omitempty"`
	Local   []core.LocalEffectRow `json:"local_effects,omitempty"`
	Forks   []core.Run            `json:"forks,omitempty"`
}

// StartRequest is the body of POST /v1/runs.
type StartRequest struct {
	ID    string          `json:"id,omitempty"`
	Model string          `json:"model"`
	Seed  int64           `json:"seed"`
	Input json.RawMessage `json:"input"`
}

// ForkBody is the body of POST /v1/runs/{id}/fork.
type ForkBody struct {
	ID    string          `json:"id,omitempty"`
	AtSeq int             `json:"at_seq"`
	Model string          `json:"model,omitempty"`
	Seed  *int64          `json:"seed,omitempty"`
	Input json.RawMessage `json:"input,omitempty"`
}

// VerifyResult is the answer of GET /v1/runs/{id}/verify.
type VerifyResult struct {
	RunID    string   `json:"run_id"`
	Entries  int      `json:"entries"`
	Verified int      `json:"model_steps_rederived"`
	Skipped  int      `json:"model_steps_not_scripted"`
	Problems []string `json:"problems"`
	OK       bool     `json:"ok"`
}

// Verify replays a journal without executing anything: for every scripted
// model step it re-derives the decision from the journal prefix and checks it
// equals what was recorded, and for every tool step it checks the idempotency
// key and that the call matches the action that requested it.
func Verify(ctx context.Context, s core.Store, runID string) (VerifyResult, error) {
	res := VerifyResult{RunID: runID, Problems: []string{}}
	journal, err := s.Journal(ctx, runID)
	if err != nil {
		return res, err
	}
	owners := map[string]core.Run{}
	res.Entries = len(journal)
	for i, e := range journal {
		owner, ok := owners[e.RunID]
		if !ok {
			if owner, err = s.GetRun(ctx, e.RunID); err != nil {
				return res, err
			}
			owners[e.RunID] = owner
		}
		switch e.Kind {
		case core.KindModel:
			if !agent.IsScripted(e.Name) {
				res.Skipped++
				continue
			}
			want, err := agent.Decide(e.Name, owner.Seed, owner.Input, journal[:i])
			if err != nil || !core.JSONEqual(core.MustJSON(want), e.Result) {
				res.Problems = append(res.Problems, fmt.Sprintf("step %d: recorded action is not what %s derives from steps 0..%d", i, e.Name, i-1))
			} else {
				res.Verified++
			}
		case core.KindTool:
			if want := core.IdemKey(e.RunID, e.Seq); e.IdemKey != want {
				res.Problems = append(res.Problems, fmt.Sprintf("step %d: idempotency key %s, want %s", i, e.IdemKey, want))
			}
			if i == 0 {
				res.Problems = append(res.Problems, "step 0 is a tool step")
				continue
			}
			act, err := core.ActionOf(journal[i-1])
			if err != nil || act.Tool != e.Name {
				res.Problems = append(res.Problems, fmt.Sprintf("step %d: tool %s was not requested by step %d", i, e.Name, i-1))
			}
		}
	}
	res.OK = len(res.Problems) == 0
	return res, nil
}

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]any{"ok": true}) })

	mux.HandleFunc("POST /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		var req StartRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, fmt.Errorf("%w: %v", core.ErrInvalid, err))
			return
		}
		if req.ID == "" {
			req.ID = NewID()
		}
		if req.Model == "" {
			req.Model = "careful"
		}
		if len(req.Input) == 0 {
			writeErr(w, fmt.Errorf("%w: input is required", core.ErrInvalid))
			return
		}
		run, err := s.Store.CreateRun(r.Context(), core.NewRun{ID: req.ID, Agent: "refund", Model: req.Model, Seed: req.Seed, Input: req.Input})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, run)
	})

	mux.HandleFunc("GET /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = 50
		}
		runs, err := s.Store.ListRuns(r.Context(), core.ListOptions{Status: core.RunStatus(r.URL.Query().Get("status")), Limit: limit})
		if err != nil {
			writeErr(w, err)
			return
		}
		if runs == nil {
			runs = []core.Run{}
		}
		writeJSON(w, 200, map[string]any{"runs": runs})
	})

	mux.HandleFunc("GET /v1/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		run, err := s.Store.GetRun(r.Context(), id)
		if err != nil {
			writeErr(w, err)
			return
		}
		view := RunView{Run: run}
		if view.Journal, err = s.Store.Journal(r.Context(), id); err != nil {
			writeErr(w, err)
			return
		}
		// ?upto=N truncates the journal to its first N steps: the state of
		// the run as it was at step N.
		if v := r.URL.Query().Get("upto"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n >= 0 && n < len(view.Journal) {
				view.Journal = view.Journal[:n]
			}
		}
		view.Events, _ = s.Store.Events(r.Context(), id, 0, 0)
		view.Local, _ = s.Store.LocalEffects(r.Context(), id)
		all, _ := s.Store.ListRuns(r.Context(), core.ListOptions{})
		for _, c := range all {
			if c.ParentID == id {
				view.Forks = append(view.Forks, c)
			}
		}
		if view.Journal == nil {
			view.Journal = []core.Entry{}
		}
		writeJSON(w, 200, view)
	})

	mux.HandleFunc("GET /v1/runs/{id}/verify", func(w http.ResponseWriter, r *http.Request) {
		res, err := Verify(r.Context(), s.Store, r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, res)
	})

	mux.HandleFunc("POST /v1/runs/{id}/fork", func(w http.ResponseWriter, r *http.Request) {
		var body ForkBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeErr(w, fmt.Errorf("%w: %v", core.ErrInvalid, err))
			return
		}
		if body.ID == "" {
			body.ID = NewID()
		}
		run, err := s.Store.ForkRun(r.Context(), core.ForkRequest{NewID: body.ID, ParentID: r.PathValue("id"), AtSeq: body.AtSeq, Model: body.Model, Seed: body.Seed, Input: body.Input})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, run)
	})

	mux.HandleFunc("GET /v1/runs/{id}/events", s.sse)

	mux.HandleFunc("GET /v1/workers", func(w http.ResponseWriter, _ *http.Request) {
		if s.Workers == nil {
			writeJSON(w, http.StatusNotImplemented, map[string]any{"error": "this server does not supervise workers; start it with --workers N"})
			return
		}
		writeJSON(w, 200, map[string]any{"workers": s.Workers.List()})
	})

	mux.HandleFunc("POST /v1/admin/workers/{id}/kill", func(w http.ResponseWriter, r *http.Request) {
		if s.Workers == nil {
			writeJSON(w, http.StatusNotImplemented, map[string]any{"error": "this server does not supervise workers; start it with --workers N"})
			return
		}
		id := r.PathValue("id")
		held := s.heldBy(r.Context(), id)
		if err := s.Workers.Kill(id); err != nil {
			writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
			return
		}
		RecordKill(r.Context(), s.Store, id, held)
		ids := make([]string, 0, len(held))
		for _, run := range held {
			ids = append(ids, run.ID)
		}
		writeJSON(w, 200, map[string]any{"killed": id, "runs_in_flight": ids})
	})
	return mux
}

func (s *Server) heldBy(ctx context.Context, worker string) []core.Run {
	running, _ := s.Store.ListRuns(ctx, core.ListOptions{Status: core.StatusRunning})
	var held []core.Run
	for _, r := range running {
		if r.LeaseOwner == worker {
			held = append(held, r)
		}
	}
	return held
}

// RecordKill writes worker_killed events: one per run the worker was holding
// (so each run's timeline shows it), or a single global one.
func RecordKill(ctx context.Context, st core.Store, worker string, held []core.Run) {
	if len(held) == 0 {
		_ = st.RecordEvent(ctx, core.Event{Type: core.EvWorkerKilled, WorkerID: worker})
		return
	}
	for _, r := range held {
		_ = st.RecordEvent(ctx, core.Event{RunID: r.ID, Seq: r.NextSeq, Type: core.EvWorkerKilled, WorkerID: worker, Fence: r.Fence})
	}
}

// sse streams a run's events as server-sent events. It resumes from the
// Last-Event-ID header or ?after=, and ends with an "end" event once the run
// is terminal and every event has been sent.
func (s *Server) sse(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.Store.GetRun(r.Context(), id); err != nil {
		writeErr(w, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, 500, map[string]any{"error": "streaming unsupported"})
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		after, _ = strconv.ParseInt(v, 10, 64)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(200)
	flusher.Flush()
	poll := s.PollEvery
	if poll <= 0 {
		poll = 150 * time.Millisecond
	}
	// Event IDs come from a sequence, and a transaction that drew a lower ID
	// can commit after one that drew a higher ID. So each poll re-reads a
	// small window behind the cursor and skips what was already sent,
	// instead of trusting "id > last" alone.
	const window = 64
	sent := map[int64]bool{}
	floor := after // the client already has everything up to here
	for {
		// Read the status before the events: if the run was terminal at
		// that point, the events read after it include its final event.
		run, err := s.Store.GetRun(r.Context(), id)
		if err != nil {
			return
		}
		evs, err := s.Store.Events(r.Context(), id, max(after-window, 0), 500)
		if err != nil {
			return
		}
		wrote := false
		for _, ev := range evs {
			if sent[ev.ID] || ev.ID <= floor {
				continue
			}
			sent[ev.ID] = true
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.ID, ev.Type, b)
			after = max(after, ev.ID)
			wrote = true
		}
		for id := range sent {
			if id < after-window {
				delete(sent, id)
			}
		}
		if wrote {
			flusher.Flush()
		}
		if run.Status.Terminal() && len(evs) < 500 {
			fmt.Fprintf(w, "event: end\ndata: {\"status\":%q}\n\n", run.Status)
			flusher.Flush()
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(poll):
		}
	}
}
