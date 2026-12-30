package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/kokinedo/rewind/internal/core"
)

// Scripted is a deterministic model: its action is a pure function of
// (variant, seed, input, history). Because it is pure, the invariant checker
// can re-derive every journaled model step from the journal prefix before it
// and prove the journal is self-consistent.
type Scripted struct {
	Variant string // "careful" or "fast"
	// Clock and Latency simulate model latency. Zero latency skips the sleep.
	Clock   core.Clock
	Latency func(seed int64, seq int) time.Duration
}

func (s Scripted) Name() string { return s.Variant }

// Next implements core.Model.
func (s Scripted) Next(ctx context.Context, req core.ModelRequest) (core.Action, error) {
	if s.Latency != nil && s.Clock != nil {
		if d := s.Latency(req.Seed, len(req.History)); d > 0 {
			if err := s.Clock.Sleep(ctx, d); err != nil {
				return core.Action{}, err
			}
		}
	}
	return Decide(s.Variant, req.Seed, req.Input, req.History)
}

// seen is what a scripted model has learned from the journal so far.
type seen struct {
	order    *Order
	policy   *Policy
	risk     *Risk
	refund   *refundResult
	refundOK bool
	ledger   bool
	email    bool
	ticket   bool
	done     map[string]bool
}

type refundResult struct {
	OK          *bool  `json:"ok,omitempty"`
	RefundID    string `json:"refund_id"`
	AmountCents int64  `json:"amount_cents"`
	Status      string `json:"status"`
}

func scan(history []core.Entry) seen {
	s := seen{done: map[string]bool{}}
	for _, e := range history {
		if e.Kind != core.KindTool {
			continue
		}
		s.done[e.Name] = true
		switch e.Name {
		case "orders.lookup":
			if v, err := decode[Order](e.Result); err == nil && v.OrderID != "" {
				s.order = &v
			}
		case "policy.check":
			if v, err := decode[Policy](e.Result); err == nil {
				s.policy = &v
			}
		case "risk.score":
			if v, err := decode[Risk](e.Result); err == nil {
				s.risk = &v
			}
		case "payments.refund":
			if v, err := decode[refundResult](e.Result); err == nil {
				s.refund = &v
				s.refundOK = v.RefundID != ""
			}
		case "ledger.post":
			s.ledger = true
		case "email.send":
			s.email = true
		case "ticket.update":
			s.ticket = true
		}
	}
	return s
}

func usd(cents int64) string { return fmt.Sprintf("$%d.%02d", cents/100, cents%100) }

func pick(seed int64, seq int, options ...string) string {
	return options[int(h64("phrase", fmt.Sprint(seed), fmt.Sprint(seq))%uint64(len(options)))]
}

func call(thought, tool string, args any) (core.Action, error) {
	return core.Action{Thought: thought, Tool: tool, Args: core.MustJSON(args)}, nil
}

// Decide is the scripted policy. It is exported so the invariant checker and
// `rewind verify` can re-derive model steps from a journal prefix.
func Decide(variant string, seed int64, input json.RawMessage, history []core.Entry) (core.Action, error) {
	var t Ticket
	if err := json.Unmarshal(input, &t); err != nil {
		return core.Action{}, fmt.Errorf("input is not a ticket: %w", err)
	}
	s := scan(history)
	seq := len(history)
	switch variant {
	case "careful":
		return decideCareful(t, s, seed, seq)
	case "fast":
		return decideFast(t, s, seed, seq)
	}
	return core.Action{}, fmt.Errorf("unknown scripted model %q", variant)
}

// IsScripted reports whether name is a scripted (deterministic) model.
func IsScripted(name string) bool { return name == "careful" || name == "fast" }

func decideCareful(t Ticket, s seen, seed int64, seq int) (core.Action, error) {
	if s.order == nil {
		return call(pick(seed, seq, "Start with the facts: pull the order before deciding anything.",
			"I need the order record first."),
			"orders.lookup", map[string]any{"order_id": t.OrderID, "customer": t.Customer})
	}
	if s.policy == nil {
		return call(fmt.Sprintf("Order total is %s, delivered %d days ago. Check what the refund policy allows for %q.",
			usd(s.order.TotalCents), s.order.DeliveredDaysAgo, t.Reason),
			"policy.check", map[string]any{"reason": t.Reason, "total_cents": s.order.TotalCents,
				"delivered_days_ago": s.order.DeliveredDaysAgo, "requested_cents": t.RequestedCents})
	}
	if !s.policy.Eligible && !s.refundOK {
		if !s.email {
			return call("Outside the refund window. Decline, and say why.", "email.send", map[string]any{
				"to": t.Customer, "subject": "About your refund request " + t.Ticket,
				"body": fmt.Sprintf("We could not refund order %s because it was delivered more than %d days ago.", t.OrderID, s.policy.WindowDays)})
		}
		if !s.ticket {
			return call("Record the decision on the ticket.", "ticket.update", map[string]any{"ticket": t.Ticket, "status": "declined", "note": "outside refund window"})
		}
		return core.Action{Thought: "Declined and documented.", Finish: true,
			Output: core.MustJSON(map[string]any{"decision": "declined", "refunded_cents": 0, "model": "careful"})}, nil
	}
	if s.risk == nil {
		return call(pick(seed, seq, "Policy allows it. Before moving money, check this customer for refund abuse.",
			"Eligible. Run a risk check before any money moves."),
			"risk.score", map[string]any{"customer": t.Customer})
	}
	// Decide the amount.
	eligible := s.policy.MaxRefundCents
	approved := eligible
	escalate := false
	why := "within the auto-approve limit and low risk"
	if t.OperatorOverride == "approve_full" {
		why = "operator override: approve the full eligible amount"
	} else if eligible > s.policy.AutoApproveCents || s.risk.Score >= 70 {
		if approved > s.policy.AutoApproveCents {
			approved = s.policy.AutoApproveCents
		}
		escalate = true
		why = fmt.Sprintf("capped at the %s auto-approve limit (risk %d, %s)", usd(s.policy.AutoApproveCents), s.risk.Score, s.risk.Level)
	}
	if s.refund == nil {
		return call(fmt.Sprintf("Risk is %s (%d). Refund %s of the %s requested: %s.", s.risk.Level, s.risk.Score, usd(approved), usd(t.RequestedCents), why),
			"payments.refund", map[string]any{"order_id": t.OrderID, "customer": t.Customer, "amount_cents": approved, "reason": t.Reason})
	}
	refunded := s.refund.AmountCents
	if !s.refundOK {
		refunded = 0
	}
	over := refunded > approved // a refund this model would not have issued (inherited from a fork)
	if !s.ledger && s.refundOK {
		return call(fmt.Sprintf("Refund %s went through. Book it in the ledger.", s.refund.RefundID),
			"ledger.post", map[string]any{"account": "refunds", "amount_cents": refunded, "memo": "refund " + t.OrderID, "ref": s.refund.RefundID})
	}
	remaining := eligible - refunded
	if remaining < 0 {
		remaining = 0
	}
	if !s.email {
		body := fmt.Sprintf("We refunded %s for order %s.", usd(refunded), t.OrderID)
		if escalate && remaining > 0 {
			body += fmt.Sprintf(" The remaining %s needs a quick review by our team; you will hear from us within one business day.", usd(remaining))
		}
		if !s.refundOK {
			body = fmt.Sprintf("We could not process the refund for order %s automatically. Our team will follow up.", t.OrderID)
		}
		return call("Tell the customer exactly what happened and what happens next.", "email.send",
			map[string]any{"to": t.Customer, "subject": "Your refund for " + t.OrderID, "body": body})
	}
	status, note := "resolved", "refunded "+usd(refunded)
	switch {
	case !s.refundOK:
		status, note = "escalated", "refund failed, needs manual handling"
	case over:
		status, note = "escalated", fmt.Sprintf("refund of %s exceeds what policy allows without approval (%s); flag for review", usd(refunded), usd(approved))
	case escalate && remaining > 0:
		status, note = "escalated", fmt.Sprintf("refunded %s; %s awaiting human approval", usd(refunded), usd(remaining))
	}
	if !s.ticket {
		return call("Close the loop on the ticket.", "ticket.update", map[string]any{"ticket": t.Ticket, "status": status, "note": note})
	}
	return core.Action{Thought: "Everything is recorded. Done.", Finish: true, Output: core.MustJSON(map[string]any{
		"decision": status, "refunded_cents": refunded, "pending_review_cents": pendingReview(status, over, remaining),
		"risk_checked": true, "ledger_posted": s.ledger, "model": "careful"})}, nil
}

func pendingReview(status string, over bool, remaining int64) int64 {
	if status != "escalated" || over {
		return 0
	}
	return remaining
}

func decideFast(t Ticket, s seen, seed int64, seq int) (core.Action, error) {
	if s.order == nil {
		return call("Look up the order.", "orders.lookup", map[string]any{"order_id": t.OrderID, "customer": t.Customer})
	}
	if s.refund == nil {
		amount := min(t.RequestedCents, s.order.TotalCents)
		return call(fmt.Sprintf("Order exists. Refund the full %s now; speed matters more than review.", usd(amount)),
			"payments.refund", map[string]any{"order_id": t.OrderID, "customer": t.Customer, "amount_cents": amount, "reason": t.Reason})
	}
	refunded := s.refund.AmountCents
	if !s.refundOK {
		refunded = 0
	}
	if !s.email {
		return call(pick(seed, seq, "Refund is out. Send a short confirmation.", "Money sent. Confirm to the customer."), "email.send",
			map[string]any{"to": t.Customer, "subject": "Refund issued", "body": fmt.Sprintf("Refunded %s for order %s.", usd(refunded), t.OrderID)})
	}
	if !s.ticket {
		return call("Mark the ticket resolved.", "ticket.update", map[string]any{"ticket": t.Ticket, "status": "resolved", "note": "auto-refunded " + usd(refunded)})
	}
	return core.Action{Thought: "Done.", Finish: true, Output: core.MustJSON(map[string]any{
		"decision": "resolved", "refunded_cents": refunded, "pending_review_cents": 0,
		"risk_checked": s.risk != nil, "ledger_posted": s.ledger, "model": "fast"})}, nil
}

// Models returns the scripted models keyed by name.
func Models(clock core.Clock, latency func(seed int64, seq int) time.Duration) map[string]core.Model {
	return map[string]core.Model{
		"careful": Scripted{Variant: "careful", Clock: clock, Latency: latency},
		"fast":    Scripted{Variant: "fast", Clock: clock, Latency: latency},
	}
}
