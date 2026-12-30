package core

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// ValidateFork checks that a run can be forked at atSeq.
func ValidateFork(parent Run, atSeq int) error {
	if atSeq < 0 || atSeq > parent.NextSeq {
		return fmt.Errorf("%w: fork point %d is outside the parent journal (0..%d)", ErrInvalid, atSeq, parent.NextSeq)
	}
	if parent.Status == StatusCompleted && atSeq == parent.NextSeq {
		return fmt.Errorf("%w: fork point %d is after the final step of a completed run", ErrInvalid, atSeq)
	}
	return nil
}

// Canonical re-encodes JSON with sorted object keys and no insignificant
// whitespace, so values can be compared or hashed regardless of how a store
// (for example Postgres jsonb) chose to format them.
func Canonical(b json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(b)) == 0 {
		return json.RawMessage("null")
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return b
	}
	out, err := json.Marshal(v) // maps marshal with sorted keys
	if err != nil {
		return b
	}
	return out
}

// JSONEqual reports whether a and b are the same JSON value.
func JSONEqual(a, b json.RawMessage) bool {
	return bytes.Equal(Canonical(a), Canonical(b))
}

// EntryEqual reports whether two entries are the same committed step,
// comparing JSON fields by value.
func EntryEqual(a, b Entry) bool {
	return a.RunID == b.RunID && a.Seq == b.Seq && a.Kind == b.Kind && a.Name == b.Name &&
		a.IdemKey == b.IdemKey && a.WorkerID == b.WorkerID && a.Fence == b.Fence &&
		JSONEqual(a.Request, b.Request) && JSONEqual(a.Result, b.Result)
}

// ActionOf decodes the action journaled in a model entry.
func ActionOf(e Entry) (Action, error) {
	var a Action
	if e.Kind != KindModel {
		return a, fmt.Errorf("entry %d is not a model entry", e.Seq)
	}
	if err := json.Unmarshal(e.Result, &a); err != nil {
		return a, fmt.Errorf("entry %d: %w", e.Seq, err)
	}
	return a, nil
}
