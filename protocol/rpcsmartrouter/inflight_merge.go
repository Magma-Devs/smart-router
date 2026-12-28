package rpcsmartrouter

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// The in-flight merge inside one router process (--inflight-merge). Requests for one cache key that
// no cache tier served share one provider call: the first leads, the ones that arrive while it is
// out wait for its answer, for a bounded time, and are answered with what the leader's cache write
// decided to keep. Every other ending sends a request to a provider, as a miss does without the
// merge. The table holds one flight per key being fetched and nothing once the flights end.

const (
	// A key whose flight ended with nothing is not joined for mergeHold, and for twice as long each
	// time it happens again, up to mergeMaxHold: callers that poll for something that is not there
	// yet would otherwise lose the leader's time on every poll and save nothing.
	mergeHold    = time.Second
	mergeMaxHold = 30 * time.Second
	// A flight that shared stays in the table until its cache write returns, and never longer than
	// the write's own time limit, or than the cache would keep the entry when that is shorter
	// (lingerOf).
	mergeLinger = common.CacheWriteTimeout
	// mergeMaxHeldKeys bounds the keys held at once. Past it a key that ends with nothing is not
	// held, which costs its next duplicate one wait.
	mergeMaxHeldKeys = 16384
)

// mergeKey is the cache key a flight is for: the whole request hash and the block the key holds.
type mergeKey struct {
	hash  string
	block int64
}

// mergedEntry is what a flight shares: the entry the leader's cache write kept, as a lookup would
// return it. Nothing hands out reply itself; entryFor gives each request its own.
type mergedEntry struct {
	reply      *pairingtypes.RelayReply
	seenBlock  int64 // the entry's seen block, as the store computes it
	statusCode int
}

// entryFor is one request's own copy of the entry. The path that serves a cache hit reassigns Data,
// Metadata and Trailers on the reply it is given, so the struct is copied and both lists cloned.
// The body's bytes are shared: nothing writes into them in place (cacheWriteReplySnapshot).
func (e *mergedEntry) entryFor() *pairingtypes.CacheRelayReply {
	reply := *e.reply
	reply.Metadata = slices.Clone(e.reply.Metadata)
	reply.Trailers = slices.Clone(e.reply.Trailers)
	return &pairingtypes.CacheRelayReply{Reply: &reply, SeenBlock: e.seenBlock, StatusCode: e.statusCode}
}

type mergeFlight struct {
	key     mergeKey
	leader  string // the leading request's GUID, "" when it has none
	started time.Time
	done    chan struct{} // closed once the flight shared or ended
	// Guarded by inflightMerge.mu until done closes, read-only after.
	closed   bool
	shared   *mergedEntry // nil when the flight ended with nothing
	sharedAt time.Time
	linger   time.Duration // how long after sharedAt the flight answers new arrivals
	waiters  int
}

type mergeRole int

const (
	mergeLead mergeRole = iota
	mergeWait
	// Neither leads nor waits: the request goes to a provider.
	mergeKeyHeld // the key is held
	mergeTooOld  // the flight is older than the request's limit
)

// mergeHeld is a key's hold: until it ends no request joins the key, and span is how long it was.
type mergeHeld struct {
	until time.Time
	span  time.Duration
}

// inflightMerge is the router's table of flights.
type inflightMerge struct {
	wait time.Duration // a flight takes waiters, and they wait, until it is this old
	now  func() time.Time
	// store joins this table's leaders with the other router processes on the cache store
	// (--inflight-merge store), nil when the merge stays inside this process.
	store *storeMerge

	mu      sync.Mutex
	flights map[mergeKey]*mergeFlight
	held    map[mergeKey]mergeHeld
	swept   time.Time // when held was last cleared of the holds that no longer count
}

func newInflightMerge(wait time.Duration) *inflightMerge {
	return &inflightMerge{wait: wait, now: time.Now, flights: map[mergeKey]*mergeFlight{}, held: map[mergeKey]mergeHeld{}}
}

// limitFor is the longest a request with this attempt window waits: the merge's wait, and never
// more than half the window, so the request's hedge fires when it would have without the merge.
func (m *inflightMerge) limitFor(attemptWindow time.Duration) time.Duration {
	if attemptWindow <= 0 {
		return m.wait
	}
	return min(m.wait, attemptWindow/2)
}

// join takes the request's place under key: the lead when no flight is out, a wait on the flight
// that is, or neither when the key is held or the flight is older than limit. leader names the
// request, for the requests that wait on it.
func (m *inflightMerge) join(key mergeKey, leader string, limit time.Duration) (*mergeFlight, mergeRole) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if hold, held := m.held[key]; held && now.Before(hold.until) {
		return nil, mergeKeyHeld
	}
	if flight, flying := m.flights[key]; flying {
		switch {
		case !flight.closed:
			if now.Sub(flight.started) >= limit {
				return nil, mergeTooOld
			}
			flight.waiters++
			return flight, mergeWait
		case now.Sub(flight.sharedAt) < flight.linger:
			// Shared, and kept until its cache write returns: the answer is on its way to the
			// store, where a lookup does not find it yet.
			return flight, mergeWait
		}
		delete(m.flights, key)
	}
	flight := &mergeFlight{key: key, leader: leader, started: now, done: make(chan struct{})}
	m.flights[key] = flight
	return flight, mergeLead
}

// await blocks until flight shares or ends, until it is as old as limit, or until ctx ends. It
// returns the shared entry with common.CacheMergeServed, and nil with the ending otherwise.
func (m *inflightMerge) await(ctx context.Context, flight *mergeFlight, limit time.Duration) (*mergedEntry, string) {
	select {
	case <-flight.done:
	default:
		left := limit - m.now().Sub(flight.started)
		if left <= 0 {
			m.leave(flight)
			return nil, common.CacheMergeWaitedOut
		}
		timer := time.NewTimer(left)
		defer timer.Stop()
		select {
		case <-flight.done:
		case <-timer.C:
			select {
			case <-flight.done: // it ended as the limit came
			default:
				m.leave(flight)
				return nil, common.CacheMergeWaitedOut
			}
		case <-ctx.Done():
			m.leave(flight)
			return nil, common.CacheMergeCancelled
		}
	}
	if flight.shared == nil {
		return nil, common.CacheMergeNotShared
	}
	return flight.shared, common.CacheMergeServed
}

// leave is a request that stops waiting on a flight still out.
func (m *inflightMerge) leave(flight *mergeFlight) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !flight.closed {
		flight.waiters--
	}
}

// endUnasked ends flight without a hold when no request waits on it, and reports whether the flight
// is over. The leader calls it with a reply only its size keeps out of the cache: with nobody
// waiting, the checks that read the body are not run for it.
func (m *inflightMerge) endUnasked(flight *mergeFlight) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if flight.closed {
		return true
	}
	if flight.waiters > 0 {
		return false
	}
	flight.closed = true
	close(flight.done)
	if m.flights[flight.key] == flight {
		delete(m.flights, flight.key)
	}
	return true
}

// share ends flight with entry, which every request waiting on it is answered with. The flight then
// stays in the table, answering new arrivals, until landed is called and for linger at most; with
// none it is gone at once. False when the flight already shared or ended.
func (m *inflightMerge) share(flight *mergeFlight, entry *mergedEntry, linger time.Duration) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if flight.closed {
		return false
	}
	flight.closed, flight.shared, flight.sharedAt, flight.linger = true, entry, m.now(), linger
	close(flight.done)
	delete(m.held, flight.key)
	if linger <= 0 && m.flights[flight.key] == flight {
		delete(m.flights, flight.key)
	}
	return true
}

// landed removes a flight that shared and stayed: its cache write returned, so from here a lookup
// finds the entry, or the write failed and the next request leads again.
func (m *inflightMerge) landed(flight *mergeFlight) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.flights[flight.key] == flight {
		delete(m.flights, flight.key)
	}
}

// end is the leader's request ending. A flight that has not shared ends with nothing: the requests
// waiting on it go to a provider themselves, and the key is held.
func (m *inflightMerge) end(flight *mergeFlight) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if flight.closed {
		return
	}
	flight.closed = true
	close(flight.done)
	// A flight a reset took out of the table ends without a hold: the reset is a clean start.
	if m.flights[flight.key] == flight {
		delete(m.flights, flight.key)
		m.hold(flight.key, m.now())
	}
}

// reset empties the table: no key is held, and the next request for any key leads. A flight that
// is out stays with its leader and with the requests already waiting on it, which are answered as
// they would have been; it takes no new arrival and leaves no hold. The debug resets call it.
func (m *inflightMerge) reset() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.flights = map[mergeKey]*mergeFlight{}
	m.held = map[mergeKey]mergeHeld{}
	m.swept = time.Time{}
}

// hold keeps key from being joined: for mergeHold, or for twice the last hold when the key ended
// with nothing again within mergeMaxHold of it. Called with mu held.
func (m *inflightMerge) hold(key mergeKey, now time.Time) {
	if now.Sub(m.swept) >= mergeHold {
		for held, last := range m.held {
			if now.Sub(last.until) > mergeMaxHold {
				delete(m.held, held)
			}
		}
		m.swept = now
	}
	span := mergeHold
	if last, again := m.held[key]; again {
		span = min(2*last.span, mergeMaxHold)
	} else if len(m.held) >= mergeMaxHeldKeys {
		return
	}
	m.held[key] = mergeHeld{until: now.Add(span), span: span}
}

// mergeSeat is one client request's part in the merge across its attempts: whether it has been
// through the join, which happens once, the flight it leads, the claim it holds for that flight in
// the cache store, and the wait it made. A nil mergeSeat, which a request has while the merge is
// off, takes no part.
type mergeSeat struct {
	merge  *inflightMerge
	mu     sync.Mutex
	joined bool
	flight *mergeFlight
	claim  *mergeClaim
	waited common.CacheMerge
}

type mergeSeatCtxKey struct{}

func mergeSeatFrom(ctx context.Context) *mergeSeat {
	seat, _ := ctx.Value(mergeSeatCtxKey{}).(*mergeSeat)
	return seat
}

// firstJoin is true once, on the request's first call.
func (s *mergeSeat) firstJoin() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.joined {
		return false
	}
	s.joined = true
	return true
}

func (s *mergeSeat) lead(flight *mergeFlight) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flight = flight
}

// led is the flight the request leads, nil when it leads none.
func (s *mergeSeat) led() *mergeFlight {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flight
}

// leading is the flight the request leads under key, nil when it leads none or another: a request
// re-parsed onto another key after it joined shares nothing.
func (s *mergeSeat) leading(key mergeKey) *mergeFlight {
	flight := s.led()
	if flight == nil || flight.key != key {
		return nil
	}
	return flight
}

func (s *mergeSeat) hold(claim *mergeClaim) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claim = claim
}

// held is the claim the request holds for the flight it leads, nil when it holds none.
func (s *mergeSeat) held() *mergeClaim {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.claim
}

func (s *mergeSeat) noteWait(waited common.CacheMerge) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waited = waited
}

// wait is the wait the request made, the zero value when it made none.
func (s *mergeSeat) wait() common.CacheMerge {
	if s == nil {
		return common.CacheMerge{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waited
}

// end is the request ending: a flight it leads and has not shared ends with nothing, and so does a
// claim whose entry no write is carrying.
func (s *mergeSeat) end() {
	flight := s.led()
	if flight == nil {
		return
	}
	s.merge.end(flight)
	if claim := s.held(); claim != nil {
		claim.requestEnded()
	}
}
