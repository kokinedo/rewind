package pgstore

import (
	"context"
	"testing"
	"time"

	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/pgtest"
	"github.com/kokinedo/rewind/internal/store/storetest"
)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestConformance(t *testing.T) {
	// One database for the whole suite, emptied before each case.
	s := open(t)
	storetest.Run(t, storetest.Harness{
		New: func(t *testing.T) core.Store {
			if err := s.Reset(context.Background()); err != nil {
				t.Fatal(err)
			}
			return s
		},
		Elapse: time.Sleep,
		TTL:    150 * time.Millisecond,
	})
}

func TestMigrateIsIdempotent(t *testing.T) {
	s := open(t)
	for i := 0; i < 3; i++ {
		if err := s.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestJournalRowsAreImmutable(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	if _, err := s.CreateRun(ctx, core.NewRun{ID: "a", Model: "careful", Input: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	l, err := s.Acquire(ctx, "w1", time.Minute)
	if err != nil || l == nil {
		t.Fatal(err)
	}
	e := core.Entry{Seq: 0, Kind: core.KindModel, Name: "careful", Request: []byte(`{}`), Result: []byte(`{}`)}
	if err := s.Append(ctx, *l, e, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE journal SET result = '{"tampered":true}'`); err == nil {
		t.Fatal("UPDATE on journal succeeded")
	}
	if _, err := s.Pool.Exec(ctx, `DELETE FROM journal`); err == nil {
		t.Fatal("DELETE on journal succeeded")
	}
}
