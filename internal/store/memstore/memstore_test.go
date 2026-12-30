package memstore

import (
	"sync"
	"testing"
	"time"

	"github.com/kokinedo/rewind/internal/core"
	"github.com/kokinedo/rewind/internal/store/storetest"
)

func TestConformance(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	storetest.Run(t, storetest.Harness{
		New:    func(*testing.T) core.Store { return New(clock) },
		Elapse: func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() },
		TTL:    time.Second,
	})
}
