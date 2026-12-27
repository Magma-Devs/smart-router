package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils"
)

// defaultUpstreamDialTimeout bounds one dial of a pooled upstream connection: the gRPC stream
// pool's default ConnectionTimeout, and the WebSocket pool's bound. Without it a WebSocket dial
// to a node that accepts TCP and never answers the upgrade held the pool lock for as long as the
// caller's context allowed, which for a subscription is its whole life.
const defaultUpstreamDialTimeout = 30 * time.Second

// pooledConn is what connPool needs from a connection: its health, a way to close it, and the
// count of subscriptions or streams it carries (its slots).
type pooledConn interface {
	comparable
	IsHealthy() bool
	Close() error
	slots() int32
	addSlots(delta int32) int32
}

// poolVocabulary is how a pool names itself and its slots in log lines.
type poolVocabulary struct {
	name     string // "WebSocket" or "gRPC"
	slotAttr string // log attribute for a connection's slot count
}

// reconnectPolicy is where the WebSocket and gRPC pools reconnect differently. Each field is a
// behaviour one of them has and the other does not; none was unified, because each decides when
// an upstream that just failed is dialed again.
type reconnectPolicy struct {
	// skipWhenHealthy returns from a reconnect at once when the pool already holds a healthy
	// connection (WebSocket). Otherwise every reconnect dials one more connection (gRPC).
	skipWhenHealthy bool
	// retryOnFreshLadder keeps one reconnect dialing on a fresh copy of the ladder until a dial
	// succeeds or the ladder runs out (WebSocket). Otherwise a reconnect waits once on the pool's
	// shared ladder and dials once (gRPC); that ladder is reset only by a successful dial, and
	// past its last rung it returns no wait at all.
	retryOnFreshLadder bool
	// dropUnhealthyOnReconnect closes and drops the pool's unhealthy connections when a
	// reconnect succeeds (WebSocket). Otherwise the new connection is only added.
	dropUnhealthyOnReconnect bool
	// waitersJudgeByHealth answers a caller that waited on another caller's reconnect by whether
	// the pool then holds a healthy connection, and never retries an abandoned attempt
	// (WebSocket). Otherwise it gets the attempt's own outcome, and dials itself when the
	// attempt was abandoned (gRPC).
	waitersJudgeByHealth bool
	// pruneDeadOnPick closes and drops connections marked unhealthy before picking one for a new
	// slot (WebSocket, whose listeners mark a dead connection with MarkUnhealthy).
	pruneDeadOnPick bool
}

// connPool is one upstream endpoint's pool of connections, shared by the WebSocket and gRPC
// subscription paths. It scales between minConnections and maxConnections, aiming at perConn
// slots per connection, and reconnects after an outage by the pool's reconnectPolicy.
//
// A connection is never closed under the pool lock: closing a WebSocket waits on the socket,
// and every pick and release on the endpoint needs that lock meanwhile.
type connPool[C pooledConn] struct {
	vocabulary poolVocabulary
	// sanitizedURL is the url's host and port, for the text of the pool's errors, which the
	// managers name the node in as relay_end does.
	sanitizedURL string
	// url is the node url as configured. nodeName names the node in an error the pool logs, as
	// relay_end names it, and logName names it in the pool's log lines (nameAs).
	url, nodeName, logName string

	dial   func(context.Context) (C, error)
	policy reconnectPolicy

	connections []C
	backoff     *ExponentialBackoff
	lock        sync.RWMutex
	closed      atomic.Bool
	// reconnectAttempt is the ReconnectWithBackoff attempt in flight, nil when none. The
	// caller that installs it dials; every other caller waits on it.
	reconnectAttempt atomic.Pointer[reconnectAttempt]
	// lastReconnectErr is the shared ladder's previous failed dial, so the next reconnect's
	// wait honours a Retry-After that dial carried. Guarded by lock.
	lastReconnectErr error
	onReconnect      func() // called after a successful reconnect (to restore subscriptions)
	onClose          func() // called once, as Close begins
	// departed reports whether the endpoint has left both of its manager's tiers. Nil means
	// it never does. See maybeScaleDown.
	departed func() bool
	// slotsHeld counts the slots taken and not yet released, on every connection the pool
	// handed one out on. Unlike totalSlots it includes a connection the pool has since
	// dropped as dead, whose subscription is restoring and still holds its slot there.
	// Taken under lock; released without it.
	slotsHeld atomic.Int32
	// dialing is the dial in flight to add a connection for a new slot, nil when none. Guarded
	// by lock. See take.
	dialing *slotDial[C]

	minConnections int
	maxConnections int
	perConn        int // target slots per connection

	// exclusive gives each slot a connection of its own (takeExclusive), and closes it when the
	// slot is released (retire), for an upstream whose pushes do not say which subscription they
	// belong to. Set when the pool is made, before its first take.
	exclusive bool
	// exclusiveDials counts an exclusive pool's dials in flight for new slots. Each holds a place in
	// the pool while it runs, off the lock (takeExclusive). Guarded by lock.
	exclusiveDials int
}

// ErrNoFreeUpstreamConnection is an exclusive pool's refusal of a slot when every connection it
// may open already carries one. The router refuses the subscription itself, before anything is
// sent upstream.
var ErrNoFreeUpstreamConnection = errors.New("every upstream connection the pool may open already carries a subscription")

// ErrUpstreamConnectionsKeptFree is an exclusive pool's refusal of a slot that must leave places
// free (takeLeaving) when no more than those are left. It is ErrNoFreeUpstreamConnection to
// everything that reads one (errors.Is): the router refuses the subscription itself, before
// anything is sent upstream, and the url is passed for want of room.
var ErrUpstreamConnectionsKeptFree error = connectionsKeptFreeError{}

type connectionsKeptFreeError struct{}

func (connectionsKeptFreeError) Error() string {
	return "the upstream connections the pool may still open are kept for subscriptions to streams"
}

func (connectionsKeptFreeError) Is(target error) bool { return target == ErrNoFreeUpstreamConnection }

func newConnPool[C pooledConn](
	vocabulary poolVocabulary,
	url string,
	dial func(context.Context) (C, error),
	policy reconnectPolicy,
	minConnections, maxConnections, perConn int,
) *connPool[C] {
	return &connPool[C]{
		vocabulary:     vocabulary,
		sanitizedURL:   sanitizeEndpointURL(url),
		url:            url,
		nodeName:       metrics.URLFingerprint(url),
		logName:        metrics.NodeLogName("", url),
		dial:           dial,
		policy:         policy,
		connections:    make([]C, 0),
		backoff:        NewWebSocketBackoff(),
		minConnections: minConnections,
		maxConnections: maxConnections,
		perConn:        perConn,
	}
}

func (p *connPool[C]) logPrefix() string {
	return p.vocabulary.name + " pool: "
}

// SetReconnectCallback sets a callback to be called after a successful reconnection, to
// restore the subscriptions that ran on the connections the outage took.
func (p *connPool[C]) SetReconnectCallback(callback func()) {
	p.lock.Lock()
	defer p.lock.Unlock()
	p.onReconnect = callback
}

// take returns the connection for a new slot, and with reserve also counts the slot on it.
//
// The reservation is made under the pool lock, with the pick: counted any later, the
// connection looks unused in the meantime, and maybeScaleDown closes a connection past
// minConnections that carries no counted slot (MAG-4177, MAG-4278 item 11). The caller releases
// a reserved slot with release, including when opening the subscription fails.
//
// A connection the pick has to add is dialed off the lock (dialLocked), and take waits for that
// dial, until ctx ends. A dial can take up to its timeout, and every pick and release on the
// endpoint needs the lock meanwhile: dialed under it, the subscriptions to every feed on an
// endpoint that hangs were served one dial timeout after another. A take that needs a connection
// while one is dialing waits for that dial rather than start another, so subscriptions arriving
// together share one dial, and picks again once it ends. The take that started the dial gets the
// connection it added, its slot counted with the addition (runDial). When the dial a take waited
// for failed, its next pick dials no more: it uses a connection the pool holds, or fails with the
// dial's error. The exception is a dial that gave up on the node's first failed connection attempt
// (withDialGivingUpOnFailure), waited for by a take that waits for the node, such as a walk's last
// attempt: that take dials again, as it would have had no dial been in flight, so a node that comes
// back within the connect timeout still takes its subscription.
func (p *connPool[C]) take(ctx context.Context, reserve bool) (C, error) {
	var none C
	if p.exclusive {
		if p.closed.Load() {
			return none, fmt.Errorf("pool is closed")
		}
		return p.takeExclusive(ctx, false, 0)
	}
	var dialErr error
	for {
		if p.closed.Load() {
			return none, fmt.Errorf("pool is closed")
		}

		p.lock.Lock()
		// Checked again under the lock: a Close that ran between the check above and the lock
		// has already taken the connection list, so a connection reserved now would be on a
		// closed pool.
		if p.closed.Load() {
			p.lock.Unlock()
			return none, fmt.Errorf("pool is closed")
		}
		var dropped []C
		if p.policy.pruneDeadOnPick {
			dropped = p.dropUnhealthyLocked()
		}
		inFlight := p.dialing
		conn, dial, err := p.pickConnectionLocked(ctx, dialErr)
		if err == nil && dial == nil && reserve {
			conn.addSlots(1)
			p.slotsHeld.Add(1)
		}
		started := dial != nil && dial != inFlight
		if started {
			dial.forReserve = reserve
		}
		p.lock.Unlock()

		closeConns(dropped)
		if dial == nil {
			return conn, err
		}
		select {
		case <-dial.done:
			if started && p.claimDialed(dial) {
				return dial.conn, nil
			}
			if dial.err != nil && dial.givesUpOnFailure && !dialGivesUpOnFailure(ctx) {
				continue // a dial that gave up at once: this take waits for the node (above)
			}
			dialErr = dial.err
		case <-ctx.Done():
			if started && p.claimDialed(dial) {
				p.release(dial.conn) // the slot counted for this caller, which left
			}
			return none, ctx.Err()
		}
	}
}

// claimDialed takes the slot runDial counted on dial's connection for the take that started the
// dial, and reports whether there was one. A starter that claims nothing because the dial has not
// ended yet marks itself gone, so runDial counts no slot for it. Takes the lock.
func (p *connPool[C]) claimDialed(dial *slotDial[C]) bool {
	p.lock.Lock()
	defer p.lock.Unlock()
	held := dial.held
	dial.held = false
	dial.starterGone = true
	return held
}

// takeReplacement is take for a slot that replaces one the caller holds on this pool and
// releases once it has this one, as a restore does. On an exclusive pool the held slot's place is
// this one's (takeExclusive). A shared pool never refuses a slot for room, so there it is take.
func (p *connPool[C]) takeReplacement(ctx context.Context) (C, error) {
	if p.exclusive {
		var none C
		if p.closed.Load() {
			return none, fmt.Errorf("pool is closed")
		}
		return p.takeExclusive(ctx, true, 0)
	}
	return p.take(ctx, true)
}

// takeLeaving is take, reserving, for a slot that must leave free places of an exclusive pool
// free once it holds its own: refused when no more than free places are left (takeExclusive). A
// shared pool never refuses a slot for room, so there it is take.
func (p *connPool[C]) takeLeaving(ctx context.Context, free int) (C, error) {
	if p.exclusive {
		var none C
		if p.closed.Load() {
			return none, fmt.Errorf("pool is closed")
		}
		return p.takeExclusive(ctx, false, free)
	}
	return p.take(ctx, true)
}

// takeExclusive is take for an exclusive pool, which always reserves. It dials a new connection for
// every slot, and refuses with ErrNoFreeUpstreamConnection when every place in the pool is taken. It
// never hands out a connection the pool holds: each is added with its slot counted, and leaves the
// pool when the slot is released (retire), so one that carries no slot is one leaving. A place is a slot held, on a
// connection the pool still has or on one it dropped as dead while its subscription restores, or
// a dial in flight; maxConnections bounds them.
//
// The dial runs off the pool lock and holds its place while it runs, so dials to one url run side
// by side, and a node slow to answer the upgrade holds up no other take, and no release, which
// takes the lock to retire a connection. Room is decided before the dial, by the place the dial
// holds, so no other take can claim it meanwhile; what can change while it runs is the pool
// closing, which is checked again once it is up.
//
// replacing says the caller holds a slot on the pool that it releases once it has this one (a
// restore). The new connection takes that slot's place: it is neither counted against the pool's
// room nor refused for it, so every subscription of a full pool restores, however many restore at
// once, as a node restart that drops every socket has them do. Its dial is retried on the pool's
// ladder (dialReplacement).
//
// free is how many places the slot must leave free once it holds its own (takeLeaving): with no
// more than free places left, it is refused with ErrUpstreamConnectionsKeptFree, which is
// ErrNoFreeUpstreamConnection to its readers. Those places are taken only by a slot that leaves
// fewer. A replacement leaves none: it takes no place of its own.
func (p *connPool[C]) takeExclusive(ctx context.Context, replacing bool, free int) (C, error) {
	var none C

	p.lock.Lock()
	// Checked under the lock, as take checks it: a Close that ran meanwhile has taken the
	// connection list already.
	if p.closed.Load() {
		p.lock.Unlock()
		return none, fmt.Errorf("pool is closed")
	}
	var dropped []C
	if p.policy.pruneDeadOnPick {
		dropped = p.dropUnhealthyLocked()
	}
	if taken := int(p.slotsHeld.Load()) + p.exclusiveDials; !replacing && taken+max(0, free) >= p.maxConnections {
		p.lock.Unlock()
		closeConns(dropped)
		// The endpoint is logged, not put in the error: the error can reach the client. At debug:
		// the subscribe that was refused warns once, with its request's GUID.
		if taken < p.maxConnections {
			utils.FormatDebug(p.logPrefix()+"the connections left are kept free, refusing a subscription that may not take them",
				utils.LogAttr("endpoint", p.logName),
				utils.LogAttr("maxConnections", p.maxConnections),
				utils.LogAttr("keptFree", free),
			)
			return none, ErrUpstreamConnectionsKeptFree
		}
		utils.FormatDebug(p.logPrefix()+"every connection carries a subscription, refusing another",
			utils.LogAttr("endpoint", p.logName),
			utils.LogAttr("maxConnections", p.maxConnections),
		)
		return none, ErrNoFreeUpstreamConnection
	}
	if !replacing {
		p.exclusiveDials++
	}
	p.lock.Unlock()
	closeConns(dropped)

	var conn C
	var err error
	if replacing {
		conn, err = p.dialReplacement(ctx)
	} else {
		conn, err = p.dial(ctx)
	}

	p.lock.Lock()
	if !replacing {
		p.exclusiveDials--
	}
	if err != nil {
		p.lock.Unlock()
		return none, err
	}
	if p.closed.Load() {
		p.lock.Unlock()
		conn.Close()
		return none, fmt.Errorf("pool is closed")
	}
	p.connections = append(p.connections, conn)
	p.backoff.Reset()
	conn.addSlots(1)
	p.slotsHeld.Add(1)
	total := len(p.connections)
	p.lock.Unlock()

	utils.FormatDebug(p.logPrefix()+"connection added",
		utils.LogAttr("endpoint", p.logName),
		utils.LogAttr("totalConnections", total),
	)
	return conn, nil
}

// dialReplacement dials the connection a restore takes in its old one's place, on a fresh copy of
// the pool's ladder, as the WebSocket pool's reconnect dials (reconnectOnFreshLadder): a node that
// dropped the old connection may refuse the first dials while it comes back. It waits between
// failed dials, floored by a Retry-After a dial carried, and gives up when the ladder runs out, ctx
// ends or the pool closes. Called off the pool lock.
func (p *connPool[C]) dialReplacement(ctx context.Context) (C, error) {
	var none C
	ladder := p.backoff.Clone()
	for {
		conn, err := p.dial(ctx)
		if err == nil {
			return conn, nil
		}
		delay, retry := ladder.NextBackoff()
		if !retry {
			return none, fmt.Errorf("max retries (%d) exceeded for endpoint %s: %w", ladder.MaxRetries, p.sanitizedURL, err)
		}
		delay = reconnectDelay(delay, err)
		utils.FormatDebug(p.logPrefix()+"a restore's dial failed, retrying",
			utils.LogAttr("endpoint", p.logName),
			utils.LogAttr("attempt", ladder.Attempt()),
			utils.LogAttr("next_delay", delay),
			utils.LogAttr("error", p.namedError(err).Error()),
		)
		select {
		case <-ctx.Done():
			return none, err
		case <-time.After(delay):
		}
		if p.closed.Load() {
			return none, fmt.Errorf("pool is closed")
		}
	}
}

// fullLeaving reports whether an exclusive pool has no place left for another slot that must leave
// free places free (takeExclusive); with free 0, whether every place is taken. A shared pool is
// never full: it puts the next slot on its least loaded connection.
func (p *connPool[C]) fullLeaving(free int) bool {
	if !p.exclusive {
		return false
	}
	p.lock.RLock()
	defer p.lock.RUnlock()
	return int(p.slotsHeld.Load())+p.exclusiveDials+max(0, free) >= p.maxConnections
}

// pickConnectionLocked chooses the connection for a new slot, or returns the dial to wait for when
// the pool has to add one (dialLocked). dialErr is the failure of the dial the caller last waited
// for: then the pool adds no connection, and the pick uses one it holds or fails with dialErr.
// Caller holds p.lock.
func (p *connPool[C]) pickConnectionLocked(ctx context.Context, dialErr error) (C, *slotDial[C], error) {
	var none C
	// Find the best connection (healthy with the lowest slot count)
	var bestConn C
	found := false
	var lowestSlots int32 = int32(p.perConn + 1) // Start higher than target

	for _, conn := range p.connections {
		if conn.IsHealthy() {
			slots := conn.slots()
			if slots < lowestSlots {
				lowestSlots = slots
				bestConn = conn
				found = true
			}
		}
	}

	// If we have a connection with capacity, use it
	if found && lowestSlots < int32(p.perConn) {
		return bestConn, nil, nil
	}

	// Need to scale up if possible
	if len(p.connections) < p.maxConnections {
		if dialErr == nil {
			return none, p.dialLocked(ctx), nil
		}
		// If we can't create a new connection but have an existing one, use it
		if found {
			utils.FormatWarning(p.logPrefix()+"failed to scale up, using existing connection", p.namedError(dialErr),
				utils.LogAttr("endpoint", p.logName),
				utils.LogAttr("currentConnections", len(p.connections)),
				utils.LogAttr(p.vocabulary.slotAttr, lowestSlots),
			)
			return bestConn, nil, nil
		}
		return none, nil, fmt.Errorf("failed to create connection: %w", dialErr)
	}

	// At max connections - use the one with the fewest slots even if over target
	if found {
		return bestConn, nil, nil
	}

	// No healthy connections - try to create one
	if dialErr == nil {
		return none, p.dialLocked(ctx), nil
	}
	return none, nil, dialErr
}

// slotDial is a dial take runs to add a connection. done closes once err, and conn when the dial
// added one, hold its outcome.
type slotDial[C pooledConn] struct {
	done chan struct{}
	err  error
	conn C
	// givesUpOnFailure is whether the dial gives up on the node's first failed connection attempt,
	// as the take that started it asked (withDialGivingUpOnFailure). Set before the dial starts.
	givesUpOnFailure bool

	// The fields below are guarded by the pool lock. forReserve is whether the take that started
	// the dial counts a slot on the connection, and starterGone whether that take has stopped
	// waiting for it. held is whether conn carries that take's slot and the take has not claimed it
	// yet (claimDialed): runDial counts it as it adds conn, so maybeScaleDown, which closes a
	// connection past minConnections that carries no slot, never sees conn without it.
	forReserve  bool
	starterGone bool
	held        bool
}

// dialLocked returns the dial in flight to add a connection, starting one when none is. The dial
// runs on its own goroutine, off the lock, bounded by the pool's dial timeout (the dial func's)
// rather than by the context of the take that started it: every take waiting for it shares its
// outcome, and the connection it adds is the pool's, not that caller's. It keeps that context's
// values, so it gives up on the node's first failed connection attempt when that take asked it to
// (withDialGivingUpOnFailure). Caller holds p.lock.
func (p *connPool[C]) dialLocked(ctx context.Context) *slotDial[C] {
	if p.dialing != nil {
		return p.dialing
	}
	dial := &slotDial[C]{done: make(chan struct{}), givesUpOnFailure: dialGivesUpOnFailure(ctx)}
	p.dialing = dial
	go p.runDial(context.WithoutCancel(ctx), dial)
	return dial
}

// runDial dials, adds the connection to the pool unless the pool closed meanwhile, and wakes every
// take waiting for the dial. Close marks the pool closed before it takes the lock, so checked under
// the lock the new connection is either closed here or among those Close releases. The slot of the
// take that started the dial is counted in the same locked step as the connection is added.
func (p *connPool[C]) runDial(ctx context.Context, dial *slotDial[C]) {
	conn, err := p.dial(ctx)

	p.lock.Lock()
	p.dialing = nil
	discarded := false
	if err == nil && p.closed.Load() {
		err, discarded = fmt.Errorf("pool is closed"), true
	} else if err == nil {
		p.connections = append(p.connections, conn)
		p.backoff.Reset()
		dial.conn = conn
		if dial.forReserve && !dial.starterGone {
			conn.addSlots(1)
			p.slotsHeld.Add(1)
			dial.held = true
		}
	}
	total := len(p.connections)
	dial.err = err
	p.lock.Unlock()
	close(dial.done)

	if discarded {
		conn.Close()
		return
	}
	if err == nil {
		utils.FormatInfo(p.logPrefix()+"scaled up",
			utils.LogAttr("endpoint", p.logName),
			utils.LogAttr("totalConnections", total),
			utils.LogAttr("reason", "no connection had room for a new slot"),
		)
	}
}

// discardIfIdle takes conn out of the pool and closes it when it carries no slot, and reports
// whether it did. It is for a connection the node may still send something on that nothing will
// read: closing the socket ends every subscription the node holds on it. Checked and removed under
// the lock every take reserves under, so no slot lands on it meanwhile. Closed off the lock, as
// maybeScaleDown closes.
func (p *connPool[C]) discardIfIdle(conn C) bool {
	p.lock.Lock()
	held := false
	kept := make([]C, 0, len(p.connections))
	for _, candidate := range p.connections {
		if candidate == conn {
			held = true
			continue
		}
		kept = append(kept, candidate)
	}
	if !held || conn.slots() > 0 {
		p.lock.Unlock()
		return false
	}
	p.connections = kept
	p.lock.Unlock()

	go closeConns([]C{conn})
	return true
}

// dropUnhealthyLocked removes the connections marked unhealthy from the pool and returns them
// for the caller to close once it has released the lock. Caller holds p.lock.
func (p *connPool[C]) dropUnhealthyLocked() []C {
	var dropped []C
	kept := make([]C, 0, len(p.connections))
	for _, conn := range p.connections {
		if conn.IsHealthy() {
			kept = append(kept, conn)
			continue
		}
		dropped = append(dropped, conn)
		utils.FormatDebug(p.logPrefix()+"dropped a dead connection",
			utils.LogAttr("endpoint", p.logName),
			utils.LogAttr("remainingConnections", len(kept)),
		)
	}
	p.connections = kept
	return dropped
}

// release gives back a slot taken on conn, and lets the pool scale down if connections are
// underused.
func (p *connPool[C]) release(conn C) {
	var none C
	if conn == none {
		return
	}

	if p.exclusive {
		p.retire(conn)
		return
	}

	conn.addSlots(-1)
	p.slotsHeld.Add(-1)

	// Consider scaling down if we have excess connections with no slots
	p.maybeScaleDown()
}

// retire releases the one slot of an exclusive pool's conn and takes conn out of the pool, in one
// step under the pool lock, then closes it. Nothing in a push on it says which subscription it is
// for, so a connection handed to the next subscription delivers whatever the node still sends on it
// for the last one: a stream the node went on with after it refused the unsubscribe or never
// answered it, or frames it queued before it applied one. Closing the socket ends every
// subscription the node held on it. The slot's place is free only once conn is out of the pool,
// and the next slot dials a connection of its own (takeExclusive), the pool's first one included.
func (p *connPool[C]) retire(conn C) {
	p.lock.Lock()
	conn.addSlots(-1)
	p.slotsHeld.Add(-1)
	kept := make([]C, 0, len(p.connections))
	for _, held := range p.connections {
		if held != conn {
			kept = append(kept, held)
		}
	}
	p.connections = kept
	p.lock.Unlock()

	// Closed off the lock, as maybeScaleDown closes: closing a socket waits on it.
	go closeConns([]C{conn})
}

// maybeScaleDown removes empty connections if we have more than minConnections.
//
// Once the endpoint has departed and its last subscription has left, the floor is no
// connection at all. Its manager places no new subscription there, so minConnections only kept
// sockets open to an upstream the router no longer serves, for the life of the process
// (MAG-4924). While any subscription holds a slot, the floor stays: a restore that dropped its
// dead connection has re-dialed one it has not taken a slot on yet, and the WebSocket waiters
// on that reconnect judge it by whether the pool still holds a healthy connection. A
// subscription that lands here afterwards dials one again, as one would after boot.
func (p *connPool[C]) maybeScaleDown() {
	departed := p.departed != nil && p.departed()

	p.lock.Lock()
	defer p.lock.Unlock()

	// Read under the lock, which every take holds while it counts its slot.
	floor := p.minConnections
	if departed && p.slotsHeld.Load() <= 0 {
		floor = 0
	}

	if len(p.connections) <= floor {
		return
	}

	// Find connections with no slots (excluding the first floor connections)
	var toRemove []C
	kept := make([]C, 0, len(p.connections))

	for i, conn := range p.connections {
		if i < floor {
			// Keep minimum connections
			kept = append(kept, conn)
		} else if conn.slots() == 0 && !conn.IsHealthy() {
			// Remove unhealthy empty connections
			toRemove = append(toRemove, conn)
		} else if conn.slots() == 0 {
			// Mark for potential removal (only if we have excess)
			if len(kept)+len(p.connections)-i-1 >= floor {
				toRemove = append(toRemove, conn)
			} else {
				kept = append(kept, conn)
			}
		} else {
			kept = append(kept, conn)
		}
	}

	if len(toRemove) > 0 {
		p.connections = kept

		// Close removed connections asynchronously
		go func(conns []C) {
			closeConns(conns)
			utils.FormatDebug(p.logPrefix()+"scaled down",
				utils.LogAttr("endpoint", p.logName),
				utils.LogAttr("removedConnections", len(conns)),
				utils.LogAttr("remainingConnections", len(kept)),
			)
		}(toRemove)
	}
}

// reconnectAttempt is one ReconnectWithBackoff attempt. done closes once err and abandoned
// hold its outcome, so every caller waiting on the attempt wakes as it ends.
type reconnectAttempt struct {
	done chan struct{}
	err  error
	// abandoned is set when the attempt ended because its own caller's context ended, not
	// because the dial failed. That says nothing about the upstream, so a waiter whose
	// context is still live tries again rather than giving up on it.
	abandoned bool
}

// ReconnectWithBackoff reconnects the pool after an outage.
//
// A connection that dies fails every subscription on it at once, and each of them restores
// through here. One caller dials; the others wait for that attempt and are answered by the
// pool's reconnectPolicy, then open their subscriptions on what the pool holds.
//
// The attempt runs on the dialing caller's context. When that context ends first (its
// subscription's last client left), the attempt is abandoned rather than failed.
func (p *connPool[C]) ReconnectWithBackoff(ctx context.Context) error {
	for {
		if inFlight := p.reconnectAttempt.Load(); inFlight != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-inFlight.done:
			}
			if p.policy.waitersJudgeByHealth {
				if p.IsHealthy() {
					return nil
				}
				return fmt.Errorf("reconnection failed")
			}
			if inFlight.abandoned {
				continue
			}
			if inFlight.err != nil {
				return fmt.Errorf("the reconnect this caller waited for failed: %w", inFlight.err)
			}
			return nil
		}

		attempt := &reconnectAttempt{done: make(chan struct{})}
		if !p.reconnectAttempt.CompareAndSwap(nil, attempt) {
			continue // another caller installed its attempt first: wait for that one
		}
		err := p.reconnect(ctx)
		p.endReconnect(attempt, err, err != nil && ctx.Err() != nil)
		return err
	}
}

// endReconnect records attempt's outcome and wakes every caller waiting on it. The attempt
// is uninstalled before the wake, so a waiter that retries an abandoned attempt finds none
// in flight and dials itself.
func (p *connPool[C]) endReconnect(attempt *reconnectAttempt, err error, abandoned bool) {
	attempt.err, attempt.abandoned = err, abandoned
	p.reconnectAttempt.CompareAndSwap(attempt, nil)
	close(attempt.done)
}

// reconnect is the dialing caller's half of ReconnectWithBackoff.
func (p *connPool[C]) reconnect(ctx context.Context) error {
	if p.policy.skipWhenHealthy && p.IsHealthy() {
		return nil // At least one connection is healthy
	}
	if p.policy.retryOnFreshLadder {
		return p.reconnectOnFreshLadder(ctx)
	}
	return p.reconnectOnSharedLadder(ctx)
}

// reconnectOnFreshLadder dials until a dial succeeds, waiting between failures on a fresh copy
// of the ladder, and gives up when the ladder runs out.
func (p *connPool[C]) reconnectOnFreshLadder(ctx context.Context) error {
	ladder := p.backoff.Clone()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Dialed outside the pool lock: every subscription opened or released on this
		// endpoint needs that lock meanwhile.
		conn, err := p.dial(ctx)
		if err == nil {
			return p.adoptReconnected(conn, utils.LogAttr("attempts", ladder.Attempt()))
		}

		delay, shouldRetry := ladder.NextBackoff()
		if !shouldRetry {
			return fmt.Errorf("max retries (%d) exceeded for endpoint %s: %w",
				ladder.MaxRetries, p.sanitizedURL, err)
		}
		delay = reconnectDelay(delay, err)

		utils.FormatDebug(p.logPrefix()+"reconnect failed, retrying",
			utils.LogAttr("endpoint", p.logName),
			utils.LogAttr("attempt", ladder.Attempt()),
			utils.LogAttr("next_delay", delay),
			utils.LogAttr("error", p.namedError(err).Error()),
		)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

// reconnectOnSharedLadder waits on the pool's ladder, floored by the Retry-After the previous
// failed dial carried, and dials once. Past the ladder's last rung it keeps waiting that rung:
// NextBackoff answers no wait there, and a restore after the tenth failure in a row used to redial
// at once (MAG-4873).
func (p *connPool[C]) reconnectOnSharedLadder(ctx context.Context) error {
	delay, onLadder := p.backoff.NextBackoff()
	if !onLadder {
		delay = p.backoff.LastBackoff()
	}
	p.lock.RLock()
	delay = reconnectDelay(delay, p.lastReconnectErr)
	p.lock.RUnlock()

	utils.FormatDebug(p.logPrefix()+"waiting before reconnect",
		utils.LogAttr("endpoint", p.logName),
		utils.LogAttr("backoff", delay),
	)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
	}

	// Dialed outside the pool lock: a dial can take up to its timeout, and every subscription
	// opened or released on this endpoint needs that lock meanwhile.
	conn, err := p.dial(ctx)
	if err != nil {
		p.lock.Lock()
		p.lastReconnectErr = err
		p.lock.Unlock()
		return fmt.Errorf("failed to reconnect: %w", err)
	}
	return p.adoptReconnected(conn)
}

// adoptReconnected adds a connection a reconnect dialed, unless the pool closed while it was
// dialing: Close marks the pool closed before it takes the lock, so checked under the lock the
// new connection is either closed here or among those Close releases.
func (p *connPool[C]) adoptReconnected(conn C, logAttrs ...utils.Attribute) error {
	p.lock.Lock()
	if p.closed.Load() {
		p.lock.Unlock()
		conn.Close()
		return fmt.Errorf("pool closed while reconnecting")
	}
	var dropped []C
	if p.policy.dropUnhealthyOnReconnect {
		dropped = p.dropUnhealthyLocked()
	}
	p.connections = append(p.connections, conn)
	p.backoff.Reset()
	p.lastReconnectErr = nil
	total := len(p.connections)
	callback := p.onReconnect
	p.lock.Unlock()

	closeConns(dropped)

	utils.FormatInfo(p.logPrefix()+"reconnected successfully",
		append([]utils.Attribute{
			utils.LogAttr("endpoint", p.logName),
			utils.LogAttr("totalConnections", total),
		}, logAttrs...)...,
	)

	// Call the reconnect callback (e.g., to restore subscriptions)
	if callback != nil {
		callback()
	}

	return nil
}

// reconnectDelay floors the backoff ladder's delay with a rate-limited dial's
// Retry-After: an upstream that named its own wait must not be re-dialed at the
// 100ms–30s cadence. Any other failure keeps the ladder's delay.
func reconnectDelay(base time.Duration, err error) time.Duration {
	if retryAfter, ok := common.RetryAfterFrom(err); ok && retryAfter > base {
		return retryAfter
	}
	return base
}

// Close closes the pool and every connection in it. The connections are closed after the lock
// is released.
func (p *connPool[C]) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil // Already closed
	}
	if p.onClose != nil {
		p.onClose()
	}

	p.lock.Lock()
	conns := p.connections
	p.connections = nil
	p.lock.Unlock()

	closeConns(conns)

	utils.FormatDebug(p.logPrefix()+"closed",
		utils.LogAttr("endpoint", p.logName),
		utils.LogAttr("closedConnections", len(conns)),
	)

	return nil
}

// IsHealthy returns true if the pool has at least one healthy connection
func (p *connPool[C]) IsHealthy() bool {
	if p.closed.Load() {
		return false
	}

	p.lock.RLock()
	defer p.lock.RUnlock()

	for _, conn := range p.connections {
		if conn.IsHealthy() {
			return true
		}
	}
	return false
}

// nameAs names the pool's node: name as relay_end names it, in the errors the pool logs, and
// logName in its log lines (subscriptionEndpointNames). The manager calls it before the pool's
// first dial; a pool it is not called on names the node by its url's fingerprint.
func (p *connPool[C]) nameAs(name, logName string) {
	p.nodeName, p.logName = name, logName
}

// namedError is err with the node named as relay_end names it (common.WithNodeAddressAs).
func (p *connPool[C]) namedError(err error) error {
	return common.WithNodeAddressAs(err, p.url, p.nodeName)
}

// GetEndpoint returns the sanitized endpoint URL
func (p *connPool[C]) GetEndpoint() string {
	return p.sanitizedURL
}

// ConnectionCount returns the current number of connections in the pool
func (p *connPool[C]) ConnectionCount() int {
	p.lock.RLock()
	defer p.lock.RUnlock()
	return len(p.connections)
}

// totalSlots returns the number of slots taken across all connections
func (p *connPool[C]) totalSlots() int32 {
	p.lock.RLock()
	defer p.lock.RUnlock()

	var total int32
	for _, conn := range p.connections {
		total += conn.slots()
	}
	return total
}

func closeConns[C pooledConn](conns []C) {
	for _, conn := range conns {
		conn.Close()
	}
}
