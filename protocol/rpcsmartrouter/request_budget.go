package rpcsmartrouter

import (
	"context"
	"time"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

type requestBudgetKey struct{}

// requestBudget is what one dispatch knows of the request's budget: when it ends (BudgetEnds) and the
// last moment a copy may go out with its whole attempt window inside the router's budget (SendBy), as
// the state machine's instruction carries them. A zero time is not known, and limits nothing.
type requestBudget struct {
	ends   time.Time
	sendBy time.Time
}

// withRequestBudget carries, on one dispatch's context, the request's budget as the instruction
// carries it (relaycore.RelayStateSendInstructions.BudgetEnds and SendBy). A budget that knows neither
// is not carried.
func withRequestBudget(ctx context.Context, budget requestBudget) context.Context {
	if budget.ends.IsZero() && budget.sendBy.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, requestBudgetKey{}, budget)
}

// requestBudgetOf is the request's budget as its dispatch's context carries it; zero when it carries
// none, as for the router's own init relays and probes (sendRelayWithRetries).
func requestBudgetOf(ctx context.Context) requestBudget {
	budget, _ := ctx.Value(requestBudgetKey{}).(requestBudget)
	return budget
}

// noCopyLeavesAt reports whether a copy of this dispatch leaving at now would leave too late: once the
// request's budget has ended, or after its SendBy, with less than one attempt window of the router's
// budget left: on the clock for a retry, and on the window ticker's schedule for a hedge. A copy goes
// out only within the router timeout (rulebook Part I R-Q), and only with its whole window inside it
// (MAG-6428). The relay loop asks this when it takes an instruction (runRelayTasks), and the dispatcher
// asks it again where the copies would leave (sendRelayToDirectEndpoints), because the cache lookup,
// session selection and the consistency fallback's re-selection run between the two.
func (budget requestBudget) noCopyLeavesAt(now time.Time) bool {
	return relaycore.BudgetSpent(budget.ends, now) || !relaycore.WindowFits(budget.sendBy, now)
}
