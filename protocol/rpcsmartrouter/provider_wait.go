package rpcsmartrouter

import (
	"context"
	"sync"
	"time"
)

// providerWait adds up how long a client request waited on its providers: the time at least one
// attempt was out, from its send until its reply was read. Attempts that overlap (a hedge, a
// broadcast, a cross-validated round) count once. What is left of the request's time is the router's
// own (smartrouter_own_latency_milliseconds).
//
// An attempt can outlive the request: a hedge's loser, a cross-validation straggler, a write still
// being delivered. stop ends the count, and an attempt that ends after it changes nothing. A nil
// providerWait counts nothing, which is what the router's own health check has.
type providerWait struct {
	mu       sync.Mutex
	inFlight int
	since    time.Time // when inFlight last left zero
	total    time.Duration
	stopped  bool
}

func (w *providerWait) begin(now time.Time) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inFlight == 0 {
		w.since = now
	}
	w.inFlight++
}

func (w *providerWait) end(now time.Time) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.inFlight--
	if w.inFlight == 0 && !w.stopped {
		w.total += now.Sub(w.since)
	}
}

// stop ends the count at now, when the router has the answer it will give: what the attempts still
// out do after it is not what the client waits for. It returns the total, the same on every call.
func (w *providerWait) stop(now time.Time) time.Duration {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.stopped {
		w.stopped = true
		if w.inFlight > 0 {
			w.total += now.Sub(w.since)
		}
	}
	return w.total
}

type providerWaitKey struct{}

// withProviderWait returns ctx carrying the request's providerWait, which its attempts count on.
func withProviderWait(ctx context.Context) (context.Context, *providerWait) {
	wait := &providerWait{}
	return context.WithValue(ctx, providerWaitKey{}, wait), wait
}

func providerWaitFrom(ctx context.Context) *providerWait {
	wait, _ := ctx.Value(providerWaitKey{}).(*providerWait)
	return wait
}

// providerCall is one exchange with a provider, from its start until end.
type providerCall struct {
	wait  *providerWait
	start time.Time
}

func beginProviderCall(ctx context.Context) providerCall {
	call := providerCall{wait: providerWaitFrom(ctx), start: time.Now()}
	call.wait.begin(call.start)
	return call
}

// end counts the exchange on its request's providerWait and returns how long it took.
func (c providerCall) end() time.Duration {
	now := time.Now()
	c.wait.end(now)
	return now.Sub(c.start)
}
