package chainlib

import (
	"context"
	"sync"
	"time"
)

// SubscriptionRelayReporter is implemented by a relay sender that records each subscription request
// a listener hands to a subscription manager instead of SendParsedRelay: a WebSocket subscribe,
// unsubscribe or unsubscribe-all frame, and the open of a gRPC server stream. The listener calls it
// once per request, after the manager returns, with what the manager returned.
type SubscriptionRelayReporter interface {
	ReportSubscriptionRelay(ctx context.Context, protocolMessage ProtocolMessage, start time.Time, err error)
}

// SubscriptionUpstream is what a subscription manager did upstream for one subscription request. The
// listener attaches one to the request's context with WithSubscriptionUpstream before handing the
// request over; the manager records on it, and the request's report reads it. A nil one records
// nothing, so a manager can record on whatever SubscriptionUpstreamFrom returns.
type SubscriptionUpstream struct {
	lock   sync.Mutex
	record SubscriptionUpstreamRecord
}

// SubscriptionUpstreamRecord is what a SubscriptionUpstream holds.
type SubscriptionUpstreamRecord struct {
	// Upstream names the provider that served the request: the one it went to, or the one whose
	// open subscription it joined.
	Upstream string
	// Joined: answered from a subscription already open upstream. Nothing was sent for the join
	// itself, but a request sent before it that failed is kept (Sent): the last chance, where a
	// client that could not open a subscription of its own joins one open on another node.
	Joined bool
	// Sent: a request went to SentTo at SentAt and ended Latency later, with Err.
	Sent    bool
	SentTo  string
	SentAt  time.Time
	Latency time.Duration
	Err     error
	// Tries counts the requests recorded as sent (Sent): a subscribe that fails over to another
	// endpoint (subscribeWithFailover) sends one per endpoint, and the record keeps the last. Above
	// one, an earlier try went to another endpoint and failed, and may have reached its node.
	Tries int
}

// Joined records that the request was answered from upstream's open subscription. A request
// recorded as sent before it stays recorded: it is the attempt that failed before the join.
func (s *SubscriptionUpstream) Joined(upstream string) {
	if s == nil {
		return
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	sent := s.record
	s.record = SubscriptionUpstreamRecord{Upstream: upstream, Joined: true}
	if sent.Sent {
		s.record.Sent, s.record.SentTo, s.record.SentAt, s.record.Latency, s.record.Err = true, sent.SentTo, sent.SentAt, sent.Latency, sent.Err
		s.record.Tries = sent.Tries
	}
}

// Sent records the request sent to upstream at sentAt, which ended latency later with err. It
// replaces an earlier try's record and counts the try (Tries).
func (s *SubscriptionUpstream) Sent(upstream string, sentAt time.Time, latency time.Duration, err error) {
	if s == nil {
		return
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	s.record = SubscriptionUpstreamRecord{Upstream: upstream, Sent: true, SentTo: upstream, SentAt: sentAt, Latency: latency, Err: err, Tries: s.record.Tries + 1}
}

// TookOver records the tries of walk, another request's record, as this request's own: the walk of a
// replacement the router opened in the background, which this request waited on and goes on from
// where it ended. Its last try that was sent stands as this request's, as an earlier try of its own
// would, until a try of its own replaces it (Sent), and its tries are counted with this request's.
// A walk that sent nothing records nothing.
func (s *SubscriptionUpstream) TookOver(walk SubscriptionUpstreamRecord) {
	if s == nil || !walk.Sent {
		return
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	s.record = SubscriptionUpstreamRecord{
		Upstream: walk.SentTo, Sent: true, SentTo: walk.SentTo, SentAt: walk.SentAt, Latency: walk.Latency, Err: walk.Err,
		Tries: s.record.Tries + walk.Tries,
	}
}

// Record returns what was recorded; the zero record when nothing was.
func (s *SubscriptionUpstream) Record() SubscriptionUpstreamRecord {
	if s == nil {
		return SubscriptionUpstreamRecord{}
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.record
}

type subscriptionUpstreamCtxKey struct{}

// WithSubscriptionUpstream attaches a fresh SubscriptionUpstream to ctx.
func WithSubscriptionUpstream(ctx context.Context) context.Context {
	return context.WithValue(ctx, subscriptionUpstreamCtxKey{}, &SubscriptionUpstream{})
}

// SubscriptionUpstreamFrom returns the SubscriptionUpstream attached to ctx, or nil.
func SubscriptionUpstreamFrom(ctx context.Context) *SubscriptionUpstream {
	upstream, _ := ctx.Value(subscriptionUpstreamCtxKey{}).(*SubscriptionUpstream)
	return upstream
}
