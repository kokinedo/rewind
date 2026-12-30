package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/api"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/effects"
	"github.com/kokinedo/rewind/internal/engine"
	"github.com/kokinedo/rewind/internal/store/memstore"
)

type harness struct {
	t     *testing.T
	url   string
	store *memstore.Store
}

func start(t *testing.T) *harness {
	store := memstore.New(nil)
	svc := &effects.Service{Storage: effects.NewMemStorage(nil), Dedupe: true}
	cfg := engine.DefaultConfig()
	cfg.PollEvery = 2 * time.Millisecond
	eng := &engine.Engine{Store: store, Models: agent.Models(engine.RealClock{}, func(int64, int) time.Duration { return 3 * time.Millisecond }),
		Tools: agent.Tools(effects.InProcess{Svc: svc}), Clock: engine.RealClock{}, Spawn: engine.GoSpawner{}, Cfg: cfg}
	ctx, cancel := context.WithCancel(context.Background())
	go eng.RunWorker(ctx, "w1")
	srv := httptest.NewServer((&api.Server{Store: store, PollEvery: 5 * time.Millisecond}).Handler())
	t.Cleanup(func() { cancel(); srv.Close() })
	return &harness{t: t, url: srv.URL, store: store}
}

func (h *harness) do(method, path string, body any, out any) int {
	h.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, h.url+path, rd)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if out != nil && resp.StatusCode < 300 {
		if err := json.Unmarshal(data, out); err != nil {
			h.t.Fatalf("%s %s: %v: %s", method, path, err, data)
		}
	}
	return resp.StatusCode
}

// stream reads a run's SSE stream to its end and returns the event types.
func (h *harness) stream(id, query string) (types []string, ids []int64) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", h.url+"/v1/runs/"+id+"/events"+query, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		h.t.Fatalf("content type %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "event: ") {
			types = append(types, line[7:])
		}
		if strings.HasPrefix(line, "id: ") {
			var id int64
			fmt.Sscan(line[4:], &id)
			ids = append(ids, id)
		}
		if line == "event: end" {
			return
		}
	}
	h.t.Fatalf("stream ended without an end event: %v", sc.Err())
	return
}

func TestRunLifecycleOverHTTP(t *testing.T) {
	h := start(t)
	var run core.Run
	if code := h.do("POST", "/v1/runs", api.StartRequest{Model: "careful", Seed: 1, Input: core.MustJSON(agent.SampleTicket())}, &run); code != 201 {
		t.Fatalf("start: %d", code)
	}
	types, ids := h.stream(run.ID, "")
	if types[0] != core.EvRunCreated || types[len(types)-2] != core.EvRunCompleted || types[len(types)-1] != "end" {
		t.Fatalf("event order: %v", types)
	}
	committed := 0
	for _, ty := range types {
		if ty == core.EvStepCommitted {
			committed++
		}
	}
	if committed != 15 {
		t.Fatalf("%d step_committed events, want 15", committed)
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			t.Fatalf("SSE ids not increasing: %v", ids)
		}
	}
	// Resuming from an event ID returns only what came after it.
	resumed, rids := h.stream(run.ID, fmt.Sprintf("?after=%d", ids[len(ids)-3]))
	if len(rids) != 2 || resumed[len(resumed)-1] != "end" {
		t.Fatalf("resume: %v %v", resumed, rids)
	}

	var view api.RunView
	if code := h.do("GET", "/v1/runs/"+run.ID, nil, &view); code != 200 {
		t.Fatalf("get: %d", code)
	}
	if view.Run.Status != core.StatusCompleted || len(view.Journal) != 15 || len(view.Events) == 0 || len(view.Local) != 2 {
		t.Fatalf("view: status %s, %d entries, %d events, %d local rows", view.Run.Status, len(view.Journal), len(view.Events), len(view.Local))
	}
	// Inspect the run as it was after 6 steps.
	var past api.RunView
	h.do("GET", "/v1/runs/"+run.ID+"?upto=6", nil, &past)
	if len(past.Journal) != 6 || past.Journal[5].Name != "risk.score" {
		t.Fatalf("upto=6: %d entries", len(past.Journal))
	}

	// Fork at step 6 onto the other model.
	var fork core.Run
	if code := h.do("POST", "/v1/runs/"+run.ID+"/fork", api.ForkBody{AtSeq: 6, Model: "fast"}, &fork); code != 201 {
		t.Fatalf("fork: %d", code)
	}
	h.stream(fork.ID, "")
	var fview api.RunView
	h.do("GET", "/v1/runs/"+fork.ID, nil, &fview)
	if fview.Run.ParentID != run.ID || fview.Run.ForkSeq != 6 || fview.Run.Status != core.StatusCompleted || len(fview.Journal) != 13 {
		t.Fatalf("fork view: %+v, %d entries", fview.Run, len(fview.Journal))
	}
	for i, e := range fview.Journal {
		if (i < 6) != (e.RunID == run.ID) {
			t.Fatalf("fork entry %d owned by %s", i, e.RunID)
		}
		if i < 6 && !core.EntryEqual(e, view.Journal[i]) {
			t.Fatalf("fork entry %d differs from the parent's", i)
		}
	}
	if core.JSONEqual(fview.Run.Output, view.Run.Output) {
		t.Fatal("fork onto a different model produced the same output")
	}
	h.do("GET", "/v1/runs/"+run.ID, nil, &view)
	if len(view.Forks) != 1 || view.Forks[0].ID != fork.ID {
		t.Fatalf("parent should list its fork: %+v", view.Forks)
	}

	var ver api.VerifyResult
	if code := h.do("GET", "/v1/runs/"+fork.ID+"/verify", nil, &ver); code != 200 || !ver.OK || ver.Verified != 7 {
		t.Fatalf("verify: %d %+v", code, ver)
	}

	var list struct {
		Runs []core.Run `json:"runs"`
	}
	h.do("GET", "/v1/runs?status=completed", nil, &list)
	if len(list.Runs) != 2 || list.Runs[0].ID != fork.ID {
		t.Fatalf("list: %+v", list.Runs)
	}
}

func TestErrors(t *testing.T) {
	h := start(t)
	for _, tc := range []struct {
		method, path string
		body         any
		want         int
	}{
		{"GET", "/v1/runs/nope", nil, 404},
		{"GET", "/v1/runs/nope/events", nil, 404},
		{"GET", "/v1/runs/nope/verify", nil, 404},
		{"POST", "/v1/runs/nope/fork", api.ForkBody{AtSeq: 0}, 404},
		{"POST", "/v1/runs", map[string]any{"model": "careful"}, 400},
		{"GET", "/v1/workers", nil, 501},
		{"POST", "/v1/admin/workers/w1/kill", nil, 501},
		{"GET", "/healthz", nil, 200},
	} {
		if got := h.do(tc.method, tc.path, tc.body, nil); got != tc.want {
			t.Errorf("%s %s: %d, want %d", tc.method, tc.path, got, tc.want)
		}
	}
	var run core.Run
	h.do("POST", "/v1/runs", api.StartRequest{ID: "fixed", Model: "fast", Input: core.MustJSON(agent.SampleTicket())}, &run)
	if got := h.do("POST", "/v1/runs", api.StartRequest{ID: "fixed", Model: "fast", Input: core.MustJSON(agent.SampleTicket())}, nil); got != 409 {
		t.Errorf("duplicate id: %d", got)
	}
	h.stream("fixed", "")
	if got := h.do("POST", "/v1/runs/fixed/fork", api.ForkBody{AtSeq: 99}, nil); got != 400 {
		t.Errorf("fork beyond the journal: %d", got)
	}
}

// Verify must notice a journal that was tampered with.
func TestVerifyDetectsTampering(t *testing.T) {
	h := start(t)
	var run core.Run
	h.do("POST", "/v1/runs", api.StartRequest{Model: "careful", Seed: 1, Input: core.MustJSON(agent.SampleTicket())}, &run)
	h.stream(run.ID, "")
	st := tampered{Store: h.store}
	res, err := api.Verify(context.Background(), st, run.ID)
	if err != nil || res.OK || len(res.Problems) == 0 {
		t.Fatalf("verify on a tampered journal: %+v %v", res, err)
	}
}

type tampered struct{ core.Store }

func (s tampered) Journal(ctx context.Context, id string) ([]core.Entry, error) {
	j, err := s.Store.Journal(ctx, id)
	if len(j) > 6 {
		// Rewrite history: pretend the model asked to refund more.
		j[6].Result = core.MustJSON(core.Action{Tool: "payments.refund", Args: json.RawMessage(`{"order_id":"ord_1977","customer":"cus_ada","amount_cents":999999}`)})
	}
	return j, err
}
