// Package agent holds the demo agent: a customer-refund workflow with seven
// tools across all three effect classes, two scripted models that handle it
// differently, and an optional model that shells out to the claude CLI.
package agent

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/kokinedo/rewind/internal/core"
)

// Ticket is the run input.
type Ticket struct {
	Ticket         string `json:"ticket"`
	Customer       string `json:"customer"`
	OrderID        string `json:"order_id"`
	Reason         string `json:"reason"`
	RequestedCents int64  `json:"requested_cents"`
	// OperatorOverride lets a human change the decision. "approve_full"
	// tells the careful model to refund the full eligible amount instead of
	// capping it. It is the knob the demo turns when forking with a changed
	// input.
	OperatorOverride string `json:"operator_override,omitempty"`
}

// SampleTicket is the ticket used by the CLI default, the demo and the tests:
// a $184.00 damage claim on an order delivered 6 days ago (a $129.00
// keyboard and a $55.00 mouse) from a customer whose risk score is 83. It is
// eligible for a refund but over the $100.00 auto-approve limit, so the two
// scripted models handle it differently.
func SampleTicket() Ticket {
	return Ticket{Ticket: "T-1042", Customer: "cus_ada", OrderID: "ord_1977", Reason: "arrived damaged", RequestedCents: 18400}
}

// EffectClient delivers a side effect to an external system under an
// idempotency key. A returned error means the outcome is unknown and the
// call must be retried with the same key. *PermanentError means the receiver
// rejected the request and retrying will not help.
type EffectClient interface {
	Do(ctx context.Context, kind, idemKey string, payload json.RawMessage) (EffectResult, error)
}

// EffectResult is the receiver's answer to an effect delivery.
type EffectResult struct {
	Response json.RawMessage
	// Replayed means the receiver had already applied this key and returned
	// the response it stored the first time.
	Replayed bool
}

// PermanentError is a definitive rejection from an external system.
type PermanentError struct{ Msg string }

func (p *PermanentError) Error() string { return p.Msg }

func h64(parts ...string) uint64 {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return binary.BigEndian.Uint64(h.Sum(nil)[:8])
}

type funcTool struct {
	spec core.ToolSpec
	fn   func(ctx context.Context, call core.ToolCall) (core.ToolResult, error)
}

func (t funcTool) Spec() core.ToolSpec { return t.spec }
func (t funcTool) Execute(ctx context.Context, call core.ToolCall) (core.ToolResult, error) {
	return t.fn(ctx, call)
}

// Order is the result of orders.lookup.
type Order struct {
	OrderID          string      `json:"order_id"`
	Customer         string      `json:"customer"`
	TotalCents       int64       `json:"total_cents"`
	Items            []OrderItem `json:"items"`
	DeliveredDaysAgo int         `json:"delivered_days_ago"`
}

// OrderItem is one line of an order.
type OrderItem struct {
	SKU        string `json:"sku"`
	Name       string `json:"name"`
	PriceCents int64  `json:"price_cents"`
}

var catalog = []OrderItem{
	{"KB-87", "Mechanical keyboard", 12900}, {"MS-12", "Wireless mouse", 5500}, {"HD-40", "USB-C hub", 4200},
	{"LP-15", "Laptop stand", 6800}, {"WC-22", "Webcam", 8900}, {"CB-03", "Braided cable", 1500},
}

// LookupOrder derives an order from its ID. The same ID always yields the
// same order, so the tool is pure.
func LookupOrder(orderID, customer string) Order {
	h := h64("order", orderID)
	n := 2 + int(h%2)
	o := Order{OrderID: orderID, Customer: customer, DeliveredDaysAgo: 2 + int((h>>8)%36)}
	for i := 0; i < n; i++ {
		it := catalog[int((h>>(16+8*uint(i)))%uint64(len(catalog)))]
		o.Items = append(o.Items, it)
		o.TotalCents += it.PriceCents
	}
	return o
}

// Policy is the result of policy.check.
type Policy struct {
	Eligible         bool   `json:"eligible"`
	WindowDays       int    `json:"window_days"`
	AutoApproveCents int64  `json:"auto_approve_limit_cents"`
	MaxRefundCents   int64  `json:"max_refund_cents"`
	Rule             string `json:"rule"`
}

// Risk is the result of risk.score.
type Risk struct {
	Score   int      `json:"score"`
	Level   string   `json:"level"`
	Signals []string `json:"signals"`
}

// ScoreRisk derives a risk score from the customer ID.
func ScoreRisk(customer string) Risk {
	h := h64("risk", customer)
	r := Risk{Score: int(h % 100)}
	switch {
	case r.Score >= 70:
		r.Level = "high"
		r.Signals = []string{"3 refunds in the last 30 days", "shipping address changed after purchase"}
	case r.Score >= 40:
		r.Level = "medium"
		r.Signals = []string{"1 refund in the last 90 days"}
	default:
		r.Level = "low"
		r.Signals = []string{"account older than 2 years", "no prior refunds"}
	}
	return r
}

func decode[T any](raw json.RawMessage) (T, error) {
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, err
	}
	return v, nil
}

func badArgs(err error) (core.ToolResult, error) {
	// Bad arguments are a permanent failure: journal it so the model sees it.
	return core.ToolResult{Result: core.MustJSON(map[string]any{"ok": false, "error": "bad arguments: " + err.Error()})}, nil
}

// Tools returns the refund agent's tools. External tools deliver through fx.
func Tools(fx EffectClient) map[string]core.Tool {
	ext := func(kind string) func(ctx context.Context, call core.ToolCall) (core.ToolResult, error) {
		return func(ctx context.Context, call core.ToolCall) (core.ToolResult, error) {
			resp, err := fx.Do(ctx, kind, call.IdemKey, call.Args)
			var perm *PermanentError
			if errors.As(err, &perm) {
				return core.ToolResult{Result: core.MustJSON(map[string]any{"ok": false, "error": perm.Msg})}, nil
			}
			if err != nil {
				return core.ToolResult{}, err
			}
			return core.ToolResult{Result: resp.Response, Replayed: resp.Replayed}, nil
		}
	}
	list := []funcTool{
		{core.ToolSpec{Name: "orders.lookup", Effect: core.EffectPure, Description: "Fetch an order by ID.",
			ArgsExample: `{"order_id":"ord_7731","customer":"cus_ada"}`},
			func(_ context.Context, call core.ToolCall) (core.ToolResult, error) {
				a, err := decode[struct {
					OrderID  string `json:"order_id"`
					Customer string `json:"customer"`
				}](call.Args)
				if err != nil || a.OrderID == "" {
					return badArgs(fmt.Errorf("order_id required"))
				}
				return core.ToolResult{Result: core.MustJSON(LookupOrder(a.OrderID, a.Customer))}, nil
			}},
		{core.ToolSpec{Name: "policy.check", Effect: core.EffectPure, Description: "Evaluate the refund policy for an order.",
			ArgsExample: `{"reason":"arrived damaged","total_cents":18400,"delivered_days_ago":6,"requested_cents":18400}`},
			func(_ context.Context, call core.ToolCall) (core.ToolResult, error) {
				a, err := decode[struct {
					Reason           string `json:"reason"`
					TotalCents       int64  `json:"total_cents"`
					DeliveredDaysAgo int    `json:"delivered_days_ago"`
					RequestedCents   int64  `json:"requested_cents"`
				}](call.Args)
				if err != nil {
					return badArgs(err)
				}
				p := Policy{WindowDays: 30, AutoApproveCents: 10000, MaxRefundCents: min(a.RequestedCents, a.TotalCents)}
				p.Eligible = a.DeliveredDaysAgo <= p.WindowDays
				p.Rule = "refunds within 30 days of delivery; amounts over $100.00 need human approval"
				if !p.Eligible {
					p.MaxRefundCents = 0
				}
				return core.ToolResult{Result: core.MustJSON(p)}, nil
			}},
		{core.ToolSpec{Name: "risk.score", Effect: core.EffectPure, Description: "Score refund-abuse risk for a customer (0-100).",
			ArgsExample: `{"customer":"cus_ada"}`},
			func(_ context.Context, call core.ToolCall) (core.ToolResult, error) {
				a, err := decode[struct {
					Customer string `json:"customer"`
				}](call.Args)
				if err != nil {
					return badArgs(err)
				}
				return core.ToolResult{Result: core.MustJSON(ScoreRisk(a.Customer))}, nil
			}},
		{core.ToolSpec{Name: "payments.refund", Effect: core.EffectExternal, Description: "Issue a refund through the payments service. Moves money.",
			ArgsExample: `{"order_id":"ord_7731","customer":"cus_ada","amount_cents":10000,"reason":"arrived damaged"}`},
			ext("refund")},
		{core.ToolSpec{Name: "email.send", Effect: core.EffectExternal, Description: "Queue an email to the customer through the mail service.",
			ArgsExample: `{"to":"cus_ada","subject":"Your refund","body":"..."}`},
			ext("email")},
		{core.ToolSpec{Name: "ledger.post", Effect: core.EffectLocal, Description: "Post an entry to the internal ledger (same database as the journal).",
			ArgsExample: `{"account":"refunds","amount_cents":10000,"memo":"refund ord_7731","ref":"re_..."}`},
			func(_ context.Context, call core.ToolCall) (core.ToolResult, error) {
				a, err := decode[struct {
					Account     string `json:"account"`
					AmountCents int64  `json:"amount_cents"`
					Memo        string `json:"memo"`
					Ref         string `json:"ref"`
				}](call.Args)
				if err != nil || a.Account == "" {
					return badArgs(fmt.Errorf("account required"))
				}
				return core.ToolResult{
					Result: core.MustJSON(map[string]any{"ok": true, "posted": true, "account": a.Account, "amount_cents": a.AmountCents}),
					Local:  []core.LocalEffect{{Kind: "ledger", Data: core.MustJSON(a)}},
				}, nil
			}},
		{core.ToolSpec{Name: "ticket.update", Effect: core.EffectLocal, Description: "Set the support ticket status (same database as the journal).",
			ArgsExample: `{"ticket":"T-1042","status":"resolved","note":"..."}`},
			func(_ context.Context, call core.ToolCall) (core.ToolResult, error) {
				a, err := decode[struct {
					Ticket string `json:"ticket"`
					Status string `json:"status"`
					Note   string `json:"note"`
				}](call.Args)
				if err != nil || a.Ticket == "" {
					return badArgs(fmt.Errorf("ticket required"))
				}
				return core.ToolResult{
					Result: core.MustJSON(map[string]any{"ok": true, "ticket": a.Ticket, "status": a.Status}),
					Local:  []core.LocalEffect{{Kind: "ticket", Data: core.MustJSON(a)}},
				}, nil
			}},
	}
	out := make(map[string]core.Tool, len(list))
	for _, t := range list {
		out[t.spec.Name] = t
	}
	return out
}

// EffectClassOf returns the effect class of a tool by name, or "" if unknown.
func EffectClassOf(tool string) core.EffectClass {
	for name, t := range Tools(nil) {
		if name == tool {
			return t.Spec().Effect
		}
	}
	return ""
}
