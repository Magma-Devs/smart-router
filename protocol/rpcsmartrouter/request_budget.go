package rpcsmartrouter

import (
	"context"
	"time"
)

type requestBudgetEndsKey struct{}

// withRequestBudgetEnds carries, on one dispatch's context, when the request's budget ends
// (relaycore.RelayStateSendInstructions.BudgetEnds). A zero end is not carried.
func withRequestBudgetEnds(ctx context.Context, ends time.Time) context.Context {
	if ends.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, requestBudgetEndsKey{}, ends)
}

// requestBudgetEndsOf is when the request's budget ends, as its dispatch's context carries it; zero
// when it carries none, as for the router's own health check.
func requestBudgetEndsOf(ctx context.Context) time.Time {
	ends, _ := ctx.Value(requestBudgetEndsKey{}).(time.Time)
	return ends
}

// budgetSpentWhileOut is one attempt's reading of whether the request ran out of budget while the
// attempt was out (relayInnerDirect's budgetExpired): the request stopped on its budget
// (requestRanOutOfRoad of stopReason, asked once the attempt has ended), and the attempt was sent
// before then. A copy still silent when the budget ends is a timeout for its endpoint (rulebook Part
// I, R-Q), but an attempt sent after the budget had ended was never a copy within it: it keeps the
// cancellation exemption, and counts against its endpoint in no way (MAG-6428).
func budgetSpentWhileOut(sentAfterBudget bool, stopReason func() string) func() bool {
	return func() bool {
		return !sentAfterBudget && requestRanOutOfRoad(stopReason())
	}
}
