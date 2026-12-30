// Package effects is the "external system": a tiny payments and mail
// service that is deliberately separate from the engine. It has its own
// database, speaks HTTP, and knows nothing about runs or journals. All it
// offers the engine is an Idempotency-Key header. Because it records every
// delivery, a duplicated side effect would be visible here.
package effects

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kokinedo/rewind/internal/agent"
	"github.com/kokinedo/rewind/internal/core"
)

// Record is one applied effect.
type Record struct {
	ID          int64           `json:"id"`
	Key         string          `json:"key"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	PayloadHash string          `json:"payload_hash"`
	Response    json.RawMessage `json:"response"`
	// Deliveries counts how many requests arrived for this key. Anything
	// above 1 is a duplicate delivery that deduplication absorbed.
	Deliveries int       `json:"deliveries"`
	CreatedAt  time.Time `json:"created_at"`
}

// ErrKeyReuse means a key was presented again with a different payload.
var ErrKeyReuse = errors.New("idempotency key reused with a different payload")

// ErrBadRequest is a malformed request.
var ErrBadRequest = errors.New("bad request")

// Storage persists effects. Apply must be atomic: when dedupe is true, at
// most one Record may ever exist per key, no matter how requests interleave.
type Storage interface {
	// Apply stores rec if its key is new and returns (stored, false). If the
	// key exists it bumps Deliveries and returns (existing, true), or
	// ErrKeyReuse if the payload hash differs. With dedupe false every call
	// inserts a new row, which is the negative control for the chaos test.
	Apply(ctx context.Context, rec Record, dedupe bool) (Record, bool, error)
	List(ctx context.Context) ([]Record, error)
}

// Service validates requests, builds responses and applies them.
type Service struct {
	Storage Storage
	// Dedupe is on in normal operation. Turning it off removes the receiver
	// half of the idempotency protocol so duplicates become observable.
	Dedupe bool
}

// PayloadHash hashes the canonical form of a payload.
func PayloadHash(payload json.RawMessage) string {
	sum := sha256.Sum256(core.Canonical(payload))
	return hex.EncodeToString(sum[:8])
}

// Apply performs one effect delivery.
func (s *Service) Apply(ctx context.Context, kind, key string, payload json.RawMessage) (Record, bool, error) {
	if key == "" {
		return Record{}, false, fmt.Errorf("%w: Idempotency-Key is required", ErrBadRequest)
	}
	resp, err := respond(kind, key, payload)
	if err != nil {
		return Record{}, false, err
	}
	rec := Record{Key: key, Kind: kind, Payload: core.Canonical(payload), PayloadHash: PayloadHash(payload), Response: resp, Deliveries: 1}
	return s.Storage.Apply(ctx, rec, s.Dedupe)
}

// respond builds the response for an effect. It depends only on the request,
// so every delivery of the same request would compute the same response.
func respond(kind, key string, payload json.RawMessage) (json.RawMessage, error) {
	sum := sha256.Sum256([]byte(key))
	id := hex.EncodeToString(sum[:5])
	switch kind {
	case "refund":
		var p struct {
			OrderID     string `json:"order_id"`
			Customer    string `json:"customer"`
			AmountCents int64  `json:"amount_cents"`
		}
		if err := json.Unmarshal(payload, &p); err != nil || p.OrderID == "" || p.AmountCents <= 0 {
			return nil, fmt.Errorf("%w: refund needs order_id and a positive amount_cents", ErrBadRequest)
		}
		return core.MustJSON(map[string]any{"refund_id": "re_" + id, "status": "succeeded", "order_id": p.OrderID, "amount_cents": p.AmountCents}), nil
	case "email":
		var p struct {
			To      string `json:"to"`
			Subject string `json:"subject"`
		}
		if err := json.Unmarshal(payload, &p); err != nil || p.To == "" {
			return nil, fmt.Errorf("%w: email needs a recipient", ErrBadRequest)
		}
		return core.MustJSON(map[string]any{"message_id": "msg_" + id, "status": "queued", "to": p.To}), nil
	}
	return nil, fmt.Errorf("%w: unknown effect kind %q", ErrBadRequest, kind)
}

// MemStorage is an in-memory Storage, used by the simulator and unit tests.
type MemStorage struct {
	mu     sync.Mutex
	Now    func() time.Time
	recs   []Record
	byKey  map[string]int
	nextID int64
}

// NewMemStorage returns an empty MemStorage.
func NewMemStorage(now func() time.Time) *MemStorage {
	if now == nil {
		now = time.Now
	}
	return &MemStorage{Now: now, byKey: map[string]int{}}
}

func (m *MemStorage) Apply(_ context.Context, rec Record, dedupe bool) (Record, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if dedupe {
		if i, ok := m.byKey[rec.Key]; ok {
			if m.recs[i].PayloadHash != rec.PayloadHash {
				return Record{}, false, ErrKeyReuse
			}
			m.recs[i].Deliveries++
			return m.recs[i], true, nil
		}
	}
	m.nextID++
	rec.ID = m.nextID
	rec.CreatedAt = m.Now()
	m.recs = append(m.recs, rec)
	if dedupe {
		m.byKey[rec.Key] = len(m.recs) - 1
	}
	return rec, false, nil
}

func (m *MemStorage) List(_ context.Context) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := append([]Record(nil), m.recs...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// InProcess calls a Service directly, with no network. It satisfies
// agent.EffectClient and is used by unit tests.
type InProcess struct{ Svc *Service }

// Do applies the effect and returns its response.
func (c InProcess) Do(ctx context.Context, kind, idemKey string, payload json.RawMessage) (agent.EffectResult, error) {
	rec, replayed, err := c.Svc.Apply(ctx, kind, idemKey, payload)
	if errors.Is(err, ErrKeyReuse) || errors.Is(err, ErrBadRequest) {
		return agent.EffectResult{}, &agent.PermanentError{Msg: err.Error()}
	}
	if err != nil {
		return agent.EffectResult{}, err
	}
	return agent.EffectResult{Response: rec.Response, Replayed: replayed}, nil
}
