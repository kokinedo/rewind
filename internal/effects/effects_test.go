package effects

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/pgtest"
)

var ctx = context.Background()

func pgStorage(t *testing.T) *PGStorage {
	t.Helper()
	pool, err := pgxpool.New(ctx, pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := &PGStorage{Pool: pool}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return st
}

func storages(t *testing.T) map[string]func(t *testing.T) Storage {
	return map[string]func(t *testing.T) Storage{
		"mem": func(*testing.T) Storage { return NewMemStorage(nil) },
		"pg":  func(t *testing.T) Storage { return pgStorage(t) },
	}
}

var refund = json.RawMessage(`{"order_id":"o1","customer":"c1","amount_cents":500}`)

func TestApplyDeduplicatesOnKey(t *testing.T) {
	for name, mk := range storages(t) {
		t.Run(name, func(t *testing.T) {
			svc := &Service{Storage: mk(t), Dedupe: true}
			first, replayed, err := svc.Apply(ctx, "refund", "k1", refund)
			if err != nil || replayed {
				t.Fatalf("first: %v %v", replayed, err)
			}
			// Same request again, with keys in a different order.
			again, replayed, err := svc.Apply(ctx, "refund", "k1", json.RawMessage(`{"amount_cents":500, "customer":"c1", "order_id":"o1"}`))
			if err != nil || !replayed {
				t.Fatalf("second: replayed=%v err=%v", replayed, err)
			}
			if again.ID != first.ID || !core.JSONEqual(again.Response, first.Response) || again.Deliveries != 2 {
				t.Fatalf("replay should return the original record: %+v vs %+v", again, first)
			}
			// Same key, different payload: refused.
			_, _, err = svc.Apply(ctx, "refund", "k1", json.RawMessage(`{"order_id":"o1","customer":"c1","amount_cents":999}`))
			if !errors.Is(err, ErrKeyReuse) {
				t.Fatalf("key reuse: %v", err)
			}
			if _, _, err := svc.Apply(ctx, "refund", "", refund); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("missing key: %v", err)
			}
			if _, _, err := svc.Apply(ctx, "refund", "k2", json.RawMessage(`{"order_id":"o1","amount_cents":0}`)); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("bad amount: %v", err)
			}
			if _, _, err := svc.Apply(ctx, "teleport", "k3", refund); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("unknown kind: %v", err)
			}
			recs, _ := svc.Storage.List(ctx)
			if len(recs) != 1 || recs[0].Deliveries != 2 || recs[0].Kind != "refund" {
				t.Fatalf("records: %+v", recs)
			}
		})
	}
}

// Many concurrent deliveries of the same keys: each key must be applied
// exactly once no matter how the requests interleave.
func TestConcurrentDeliveriesApplyOnce(t *testing.T) {
	for name, mk := range storages(t) {
		t.Run(name, func(t *testing.T) {
			svc := &Service{Storage: mk(t), Dedupe: true}
			const keys, per = 25, 8
			var wg sync.WaitGroup
			var mu sync.Mutex
			fresh := map[string]int{}
			for k := 0; k < keys; k++ {
				for i := 0; i < per; i++ {
					wg.Add(1)
					go func(k int) {
						defer wg.Done()
						key := fmt.Sprintf("key-%d", k)
						_, replayed, err := svc.Apply(ctx, "refund", key, refund)
						if err != nil {
							t.Errorf("apply: %v", err)
							return
						}
						if !replayed {
							mu.Lock()
							fresh[key]++
							mu.Unlock()
						}
					}(k)
				}
			}
			wg.Wait()
			recs, _ := svc.Storage.List(ctx)
			if len(recs) != keys {
				t.Fatalf("%d records for %d keys", len(recs), keys)
			}
			for _, r := range recs {
				if r.Deliveries != per {
					t.Errorf("key %s: %d deliveries recorded, want %d", r.Key, r.Deliveries, per)
				}
				if fresh[r.Key] != 1 {
					t.Errorf("key %s: %d callers were told they were first", r.Key, fresh[r.Key])
				}
			}
		})
	}
}

func TestWithoutDedupeDuplicatesAreVisible(t *testing.T) {
	for name, mk := range storages(t) {
		t.Run(name, func(t *testing.T) {
			svc := &Service{Storage: mk(t), Dedupe: false}
			for i := 0; i < 3; i++ {
				if _, replayed, err := svc.Apply(ctx, "refund", "k1", refund); err != nil || replayed {
					t.Fatalf("apply: %v %v", replayed, err)
				}
			}
			recs, _ := svc.Storage.List(ctx)
			if len(recs) != 3 {
				t.Fatalf("want 3 duplicate records, got %d", len(recs))
			}
		})
	}
}

func TestHTTPProtocol(t *testing.T) {
	storage := NewMemStorage(nil)
	srv := httptest.NewServer((&Server{Svc: &Service{Storage: storage, Dedupe: true}}).Handler())
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}

	first, err := c.Do(ctx, "refund", "k1", refund)
	if err != nil || first.Replayed {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := c.Do(ctx, "refund", "k1", refund)
	if err != nil || !second.Replayed || !core.JSONEqual(first.Response, second.Response) {
		t.Fatalf("second: %+v %v", second, err)
	}
	var perm *agent.PermanentError
	if _, err := c.Do(ctx, "refund", "k1", json.RawMessage(`{"order_id":"o1","amount_cents":1}`)); !errors.As(err, &perm) {
		t.Fatalf("key reuse should be permanent: %v", err)
	}
	if _, err := c.Do(ctx, "refund", "k9", json.RawMessage(`{}`)); !errors.As(err, &perm) {
		t.Fatalf("bad request should be permanent: %v", err)
	}
	recs, err := c.List(ctx)
	if err != nil || len(recs) != 1 || recs[0].Deliveries != 2 {
		t.Fatalf("list: %+v %v", recs, err)
	}
}

// With FailAfter=1 the server applies every request and then answers 503.
// The client must see a retryable error, and a retry must not apply twice.
func TestInjectedFaults(t *testing.T) {
	storage := NewMemStorage(nil)
	s := &Server{Svc: &Service{Storage: storage, Dedupe: true}, Faults: Faults{FailAfter: 1}}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	for i := 0; i < 3; i++ {
		_, err := c.Do(ctx, "email", "k1", json.RawMessage(`{"to":"c1","subject":"s"}`))
		var perm *agent.PermanentError
		if err == nil || errors.As(err, &perm) {
			t.Fatalf("want a retryable error, got %v", err)
		}
	}
	recs, _ := storage.List(ctx)
	if len(recs) != 1 || recs[0].Deliveries != 3 {
		t.Fatalf("applied once, delivered three times expected: %+v", recs)
	}

	storage2 := NewMemStorage(nil)
	s2 := &Server{Svc: &Service{Storage: storage2, Dedupe: true}, Faults: Faults{FailBefore: 1}}
	srv2 := httptest.NewServer(s2.Handler())
	defer srv2.Close()
	if _, err := (&Client{BaseURL: srv2.URL}).Do(ctx, "email", "k1", json.RawMessage(`{"to":"c1"}`)); err == nil {
		t.Fatal("want an error")
	}
	if recs, _ := storage2.List(ctx); len(recs) != 0 {
		t.Fatalf("FailBefore must not apply: %+v", recs)
	}
}
