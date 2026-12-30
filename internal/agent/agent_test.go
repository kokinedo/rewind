package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/kokinedo/rewind/internal/core"
)

type nopFx struct{ n int }

func (f *nopFx) Do(_ context.Context, kind, key string, payload json.RawMessage) (EffectResult, error) {
	f.n++
	var p struct {
		AmountCents int64 `json:"amount_cents"`
	}
	_ = json.Unmarshal(payload, &p)
	if kind == "refund" {
		return EffectResult{Response: core.MustJSON(map[string]any{"refund_id": "re_" + key, "status": "succeeded", "amount_cents": p.AmountCents})}, nil
	}
	return EffectResult{Response: core.MustJSON(map[string]any{"message_id": "msg_" + key, "status": "queued"})}, nil
}

// play runs a scripted model to completion in memory, with no engine.
func play(t *testing.T, variant string, tk Ticket, prefix []core.Entry) ([]core.Entry, map[string]any) {
	t.Helper()
	tools := Tools(&nopFx{})
	input := core.MustJSON(tk)
	history := append([]core.Entry(nil), prefix...)
	for len(history) < 40 {
		act, err := Decide(variant, 1, input, history)
		if err != nil {
			t.Fatal(err)
		}
		if err := act.Validate(); err != nil {
			t.Fatal(err)
		}
		history = append(history, core.Entry{Seq: len(history), Kind: core.KindModel, Name: variant, Result: core.MustJSON(act)})
		if act.Finish {
			var out map[string]any
			_ = json.Unmarshal(act.Output, &out)
			return history, out
		}
		tool, ok := tools[act.Tool]
		if !ok {
			t.Fatalf("model asked for unknown tool %q", act.Tool)
		}
		res, err := tool.Execute(context.Background(), core.ToolCall{Seq: len(history), IdemKey: fmt.Sprint(len(history)), Args: act.Args, Input: input})
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, core.Entry{Seq: len(history), Kind: core.KindTool, Name: act.Tool, Result: res.Result})
	}
	t.Fatal("model did not finish")
	return nil, nil
}

func names(h []core.Entry) []string {
	var out []string
	for _, e := range h {
		if e.Kind == core.KindTool {
			out = append(out, e.Name)
		}
	}
	return out
}

func TestSampleTicketFixture(t *testing.T) {
	tk := SampleTicket()
	o := LookupOrder(tk.OrderID, tk.Customer)
	if o.TotalCents != 18400 || o.DeliveredDaysAgo != 6 || len(o.Items) != 2 {
		t.Fatalf("order fixture drifted: %+v", o)
	}
	if r := ScoreRisk(tk.Customer); r.Score != 83 || r.Level != "high" {
		t.Fatalf("risk fixture drifted: %+v", r)
	}
}

func TestCarefulAndFastHandleTheSameTicketDifferently(t *testing.T) {
	ch, co := play(t, "careful", SampleTicket(), nil)
	fh, fo := play(t, "fast", SampleTicket(), nil)
	if got := fmt.Sprint(names(ch)); got != "[orders.lookup policy.check risk.score payments.refund ledger.post email.send ticket.update]" {
		t.Errorf("careful plan: %s", got)
	}
	if got := fmt.Sprint(names(fh)); got != "[orders.lookup payments.refund email.send ticket.update]" {
		t.Errorf("fast plan: %s", got)
	}
	if co["refunded_cents"].(float64) != 10000 || co["pending_review_cents"].(float64) != 8400 || co["decision"] != "escalated" {
		t.Errorf("careful output: %v", co)
	}
	if fo["refunded_cents"].(float64) != 18400 || fo["decision"] != "resolved" {
		t.Errorf("fast output: %v", fo)
	}
}

func TestOperatorOverrideApprovesFullAmount(t *testing.T) {
	tk := SampleTicket()
	tk.OperatorOverride = "approve_full"
	_, out := play(t, "careful", tk, nil)
	if out["refunded_cents"].(float64) != 18400 || out["decision"] != "resolved" || out["risk_checked"] != true {
		t.Errorf("override output: %v", out)
	}
}

func TestCarefulDeclinesOutsideTheWindow(t *testing.T) {
	// Find an order delivered more than 30 days ago.
	tk := SampleTicket()
	for i := 0; ; i++ {
		tk.OrderID = fmt.Sprintf("ord_old_%d", i)
		if LookupOrder(tk.OrderID, tk.Customer).DeliveredDaysAgo > 30 {
			break
		}
	}
	h, out := play(t, "careful", tk, nil)
	if got := fmt.Sprint(names(h)); got != "[orders.lookup policy.check email.send ticket.update]" || out["decision"] != "declined" {
		t.Errorf("declined plan: %s, output %v", got, out)
	}
}

// Any prefix of one model's run must be a valid starting point for the
// other, because that is what a fork onto a different model does.
func TestEitherModelCanContinueFromAnyPrefixOfTheOther(t *testing.T) {
	for _, pair := range [][2]string{{"careful", "fast"}, {"fast", "careful"}} {
		base, _ := play(t, pair[0], SampleTicket(), nil)
		for at := 0; at < len(base); at++ {
			h, out := play(t, pair[1], SampleTicket(), base[:at])
			refunds := 0
			for _, n := range names(h) {
				if n == "payments.refund" {
					refunds++
				}
			}
			if refunds != 1 {
				t.Errorf("%s forked onto %s at %d: %d refunds, want exactly 1", pair[0], pair[1], at, refunds)
			}
			if out["model"] != pair[1] {
				t.Errorf("fork at %d finished as %v", at, out["model"])
			}
		}
	}
	// careful taking over after fast already over-refunded must notice.
	base, _ := play(t, "fast", SampleTicket(), nil)
	_, out := play(t, "careful", SampleTicket(), base[:4]) // lookup + refund done
	if out["decision"] != "escalated" || out["refunded_cents"].(float64) != 18400 {
		t.Errorf("careful after an inherited full refund: %v", out)
	}
}

func TestDecideIsAPureFunction(t *testing.T) {
	h, _ := play(t, "careful", SampleTicket(), nil)
	in := core.MustJSON(SampleTicket())
	for i := range h {
		if h[i].Kind != core.KindModel {
			continue
		}
		a, _ := Decide("careful", 1, in, h[:i])
		b, _ := Decide("careful", 1, in, h[:i])
		if !core.JSONEqual(core.MustJSON(a), core.MustJSON(b)) || !core.JSONEqual(core.MustJSON(a), h[i].Result) {
			t.Fatalf("step %d is not reproducible", i)
		}
	}
	a, _ := Decide("careful", 1, in, nil)
	b, _ := Decide("careful", 2, in, nil)
	if a.Tool != b.Tool {
		t.Fatal("the seed must not change which tool is called")
	}
}

func TestParseAction(t *testing.T) {
	a, err := ParseAction("Sure, here you go:\n```json\n{\"thought\":\"x\",\"tool\":\"risk.score\",\"args\":{\"customer\":\"c\"}}\n```")
	if err != nil || a.Tool != "risk.score" || !core.JSONEqual(a.Args, json.RawMessage(`{"customer":"c"}`)) {
		t.Fatalf("parse: %+v %v", a, err)
	}
	if _, err := ParseAction("no json here"); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := ParseAction(`{"thought":"neither"}`); err == nil {
		t.Fatal("an action with neither tool nor finish must be rejected")
	}
	if p := Prompt(core.ModelRequest{Input: core.MustJSON(SampleTicket()), Tools: []core.ToolSpec{{Name: "risk.score"}}}); len(p) < 200 {
		t.Fatal("prompt too short")
	}
}
