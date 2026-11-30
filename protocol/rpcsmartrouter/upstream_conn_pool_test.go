package rpcsmartrouter

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakePooledConn is a pooledConn with no socket behind it. A non-nil closeGate makes Close wait
// until the test closes the gate, and closing signals closing as Close begins.
type fakePooledConn struct {
	healthy   atomic.Bool
	closed    atomic.Bool
	count     atomic.Int32
	closeGate chan struct{}
	closing   chan struct{}
}

func newFakePooledConn() *fakePooledConn {
	conn := &fakePooledConn{}
	conn.healthy.Store(true)
	return conn
}

func (c *fakePooledConn) IsHealthy() bool { return c.healthy.Load() && !c.closed.Load() }

func (c *fakePooledConn) Close() error {
	if c.closing != nil {
		close(c.closing)
	}
	if c.closeGate != nil {
		<-c.closeGate
	}
	c.closed.Store(true)
	return nil
}

func (c *fakePooledConn) slots() int32 { return c.count.Load() }

func (c *fakePooledConn) addSlots(delta int32) int32 { return c.count.Add(delta) }

func newFakeConnPool(policy reconnectPolicy, dial func(context.Context) (*fakePooledConn, error)) *connPool[*fakePooledConn] {
	return newConnPool(poolVocabulary{name: "test", slotAttr: "existingSlots"}, "ws://upstream.test", dial, policy, 1, 5, 100)
}

// TestConnPool_TheSharedLadderWaitsOutTheRetryAfterTheLastDialNamed pins the Retry-After floor
// on the gRPC pool's reconnect, which only the WebSocket pool's had. That reconnect waits
// once on the shared ladder and dials once, so the Retry-After a failed dial carried is honoured
// by the next reconnect's wait rather than by a retry inside the same call.
func TestConnPool_TheSharedLadderWaitsOutTheRetryAfterTheLastDialNamed(t *testing.T) {
	const retryAfter = time.Second
	var dials atomic.Int32
	var secondDialAt atomic.Int64
	pool := newFakeConnPool(grpcReconnectPolicy, func(context.Context) (*fakePooledConn, error) {
		if dials.Add(1) == 1 {
			return nil, &common.RateLimitedError{RetryAfter: retryAfter}
		}
		secondDialAt.Store(time.Now().UnixNano())
		return newFakePooledConn(), nil
	})

	require.Error(t, pool.ReconnectWithBackoff(context.Background()))

	start := time.Now()
	require.NoError(t, pool.ReconnectWithBackoff(context.Background()))
	waited := time.Duration(secondDialAt.Load() - start.UnixNano())
	assert.GreaterOrEqual(t, waited, retryAfter,
		"the upstream named its wait; the ladder's own second rung is far shorter")
	assert.Equal(t, 1, pool.ConnectionCount())
}

// TestConnPool_CloseDoesNotHoldThePoolLockWhileConnectionsClose pins the gRPC pool's Close,
// which the WebSocket pool's lacked: closing a WebSocket waits on the socket, and the
// WebSocket pool did it under the pool lock, so every pick and release on the endpoint waited
// for the slowest socket to go.
func TestConnPool_CloseDoesNotHoldThePoolLockWhileConnectionsClose(t *testing.T) {
	pool := newFakeConnPool(wsReconnectPolicy, func(context.Context) (*fakePooledConn, error) {
		return nil, errors.New("not dialed in this test")
	})
	slow := newFakePooledConn()
	slow.closeGate = make(chan struct{})
	slow.closing = make(chan struct{})
	pool.connections = []*fakePooledConn{slow}

	closed := make(chan struct{})
	go func() {
		_ = pool.Close()
		close(closed)
	}()
	receiveWithin(t, slow.closing, "the pool to start closing its connection")

	counted := make(chan struct{})
	go func() {
		pool.ConnectionCount()
		close(counted)
	}()
	receiveWithin(t, counted, "the pool lock while a connection is still closing")

	close(slow.closeGate)
	receiveWithin(t, closed, "Close to return")
}

// TestConnPool_ReleaseOfANilConnectionIsANoOp keeps the guard both pools had: a subscription
// that never got a connection still releases its slot on cleanup.
func TestConnPool_ReleaseOfANilConnectionIsANoOp(t *testing.T) {
	pool := newFakeConnPool(grpcReconnectPolicy, nil)
	pool.release(nil)
	assert.Zero(t, pool.totalSlots())
}

// newDepartureTestPool is a pool whose dial hands out fake connections, one slot per
// connection, so each take lands on a connection of its own.
func newDepartureTestPool(departed bool) *connPool[*fakePooledConn] {
	pool := newFakeConnPool(wsReconnectPolicy, func(context.Context) (*fakePooledConn, error) {
		return newFakePooledConn(), nil
	}) // minConnections 1
	pool.perConn = 1
	pool.departed = func() bool { return departed }
	return pool
}

// TestConnPool_ADepartedEndpointClosesItsConnectionsWithItsLastSubscription pins the floor of
// an endpoint that left its manager's tiers. While a subscription remains, the pool scales
// down as before; once the last one leaves, its last connection closes too. minConnections
// kept that one open to an upstream nothing is placed on any more, for the life of the process
// (MAG-4924). An endpoint still served keeps its minimum.
func TestConnPool_ADepartedEndpointClosesItsConnectionsWithItsLastSubscription(t *testing.T) {
	for _, tc := range []struct {
		name     string
		departed bool
		kept     int
	}{
		{name: "still served", departed: false, kept: 1},
		{name: "departed", departed: true, kept: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := newDepartureTestPool(tc.departed)
			first, err := pool.take(context.Background(), true)
			require.NoError(t, err)
			second, err := pool.take(context.Background(), true)
			require.NoError(t, err)
			require.NotSame(t, first, second)

			pool.release(second)
			require.Equal(t, 1, pool.ConnectionCount(),
				"the connection still carrying a subscription stays, departed or not")
			require.Eventually(t, second.closed.Load, time.Second, time.Millisecond)

			pool.release(first)
			require.Equal(t, tc.kept, pool.ConnectionCount())
			if tc.departed {
				require.Eventually(t, first.closed.Load, time.Second, time.Millisecond)
			} else {
				require.False(t, first.closed.Load())
			}
		})
	}
}

// TestConnPool_ADepartedEndpointKeepsTheConnectionARestoreReopened: a subscription on a departed
// endpoint loses its connection and restores. The reconnect drops the dead connection, which
// the subscription still holds its slot on, and dials one the restore has not taken a slot on
// yet. A scale-down in that window must leave the new connection alone: the WebSocket waiters on
// the reconnect judge it by whether the pool holds a healthy connection, and would end their
// subscriptions on finding none.
func TestConnPool_ADepartedEndpointKeepsTheConnectionARestoreReopened(t *testing.T) {
	pool := newDepartureTestPool(true)
	dead, err := pool.take(context.Background(), true)
	require.NoError(t, err)

	dead.healthy.Store(false)
	require.NoError(t, pool.ReconnectWithBackoff(context.Background()))
	require.Equal(t, 1, pool.ConnectionCount(), "the reconnect replaced the dead connection")

	pool.maybeScaleDown()
	require.True(t, pool.IsHealthy(), "the restore's subscription still holds a slot")

	restored, err := pool.take(context.Background(), true)
	require.NoError(t, err)
	pool.release(dead)
	require.Equal(t, 1, pool.ConnectionCount())
	require.False(t, restored.closed.Load())

	pool.release(restored)
	require.Equal(t, 0, pool.ConnectionCount(), "the last subscription left")
	require.Eventually(t, restored.closed.Load, time.Second, time.Millisecond)
}

// An exclusive pool gives each slot a connection of its own: it opens a new one for each slot, and
// refuses a slot once every connection it may open carries one, where the shared pick doubles up on
// the least loaded. A connection whose slot is released is closed and leaves the pool rather than
// carrying the next slot: nothing in a push says which subscription it is for, so whatever the node
// still sent on it for the last one would reach the next. The next slot dials a connection of its
// own.
func TestConnPool_AnExclusivePoolNeverPutsTwoSlotsOnAConnection(t *testing.T) {
	var dials atomic.Int32
	pool := newConnPool(poolVocabulary{name: "test", slotAttr: "existingSlots"}, "ws://upstream.test",
		func(context.Context) (*fakePooledConn, error) {
			dials.Add(1)
			return newFakePooledConn(), nil
		}, wsReconnectPolicy, 1, 2, 100)
	pool.exclusive = true
	ctx := context.Background()

	first, err := pool.take(ctx, true)
	require.NoError(t, err)
	second, err := pool.take(ctx, true)
	require.NoError(t, err)
	require.NotSame(t, first, second)
	require.EqualValues(t, 1, first.slots())
	require.EqualValues(t, 1, second.slots())

	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)
	require.EqualValues(t, 2, dials.Load())

	pool.release(first)
	require.Eventually(t, first.closed.Load, time.Second, time.Millisecond, "a connection whose slot was released is closed")
	require.Equal(t, 1, pool.ConnectionCount(), "and leaves the pool")
	third, err := pool.take(ctx, true)
	require.NoError(t, err)
	require.NotSame(t, first, third, "the next slot does not inherit it")
	require.EqualValues(t, 3, dials.Load(), "it dials a connection of its own")
	require.EqualValues(t, 1, third.slots())
}

// newExclusiveTestPool is an exclusive pool that may open maxConnections connections, each dialed
// by dial.
func newExclusiveTestPool(maxConnections int, dial func(context.Context) (*fakePooledConn, error)) *connPool[*fakePooledConn] {
	pool := newConnPool(poolVocabulary{name: "test", slotAttr: "existingSlots"}, "ws://upstream.test", dial, wsReconnectPolicy, 1, maxConnections, 100)
	pool.exclusive = true
	return pool
}

// An exclusive pool dials off its lock. A dial the node is slow to answer holds up neither another
// slot's dial nor a release, which takes the lock to retire its connection. Each dial holds a place
// while it runs, so the slots held and the dials in flight never pass maxConnections between them:
// a take that finds every place taken is refused at once.
func TestConnPool_AnExclusivePoolDialsOffItsLock(t *testing.T) {
	gate := make(chan struct{})
	var gated atomic.Bool
	var inDial atomic.Int32
	pool := newExclusiveTestPool(3, func(ctx context.Context) (*fakePooledConn, error) {
		if gated.Load() {
			inDial.Add(1)
			defer inDial.Add(-1)
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return newFakePooledConn(), nil
	})
	ctx := context.Background()

	held, err := pool.take(ctx, true)
	require.NoError(t, err)
	gated.Store(true)
	dialed := make(chan *fakePooledConn, 2)
	for range 2 {
		go func() {
			conn, err := pool.take(ctx, true)
			assert.NoError(t, err)
			dialed <- conn
		}()
	}
	require.Eventually(t, func() bool { return inDial.Load() == 2 }, 2*time.Second, time.Millisecond, "the two dials run side by side")

	refused := make(chan error, 1)
	go func() {
		_, err := pool.take(ctx, true)
		refused <- err
	}()
	select {
	case err := <-refused:
		require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "a slot held and two dials in flight take every place")
	case <-time.After(2 * time.Second):
		t.Fatal("a take waited on another's dial")
	}

	released := make(chan struct{})
	go func() {
		pool.release(held)
		close(released)
	}()
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("a release waited on another's dial")
	}
	require.Eventually(t, held.closed.Load, time.Second, time.Millisecond)

	close(gate)
	first, second := <-dialed, <-dialed
	require.NotSame(t, first, second)
	require.EqualValues(t, 1, first.slots())
	require.EqualValues(t, 1, second.slots())
	require.Equal(t, 2, pool.ConnectionCount())
}

// A dial that ends after the pool closed brings back a connection nobody will release: it is
// closed, and the take fails.
func TestConnPool_ADialThatOutlivesItsPoolIsClosed(t *testing.T) {
	gate := make(chan struct{})
	started := make(chan struct{})
	dialedConn := newFakePooledConn()
	pool := newExclusiveTestPool(1, func(context.Context) (*fakePooledConn, error) {
		close(started)
		<-gate
		return dialedConn, nil
	})
	result := make(chan error, 1)
	go func() {
		_, err := pool.take(context.Background(), true)
		result <- err
	}()
	<-started
	require.NoError(t, pool.Close())
	close(gate)
	require.ErrorContains(t, <-result, "pool is closed")
	require.True(t, dialedConn.closed.Load())
	require.Zero(t, pool.ConnectionCount())
}

// A slot that replaces one its holder releases afterwards, as a restore's does, takes the held
// slot's place: a full exclusive pool serves it, and no other take can claim the place between the
// replacement and the release.
func TestConnPool_AReplacementTakesTheReplacedSlotsPlace(t *testing.T) {
	pool := newExclusiveTestPool(1, func(context.Context) (*fakePooledConn, error) { return newFakePooledConn(), nil })
	ctx := context.Background()

	old, err := pool.take(ctx, true)
	require.NoError(t, err)
	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)

	replacement, err := pool.takeReplacement(ctx)
	require.NoError(t, err, "the replacement takes the held slot's place")
	require.NotSame(t, old, replacement)
	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "no other take claims the place before the release")

	pool.release(old)
	require.Eventually(t, old.closed.Load, time.Second, time.Millisecond)
	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "the replacement holds the one place")
	pool.release(replacement)
	_, err = pool.take(ctx, true)
	require.NoError(t, err)
}

// A connection that died keeps its place while its slot is held: its subscription is restoring and
// takes a connection in that place. The pool drops the dead connection, but no other take gets its
// place.
func TestConnPool_ADeadConnectionKeepsItsPlaceWhileItsSlotIsHeld(t *testing.T) {
	var dials atomic.Int32
	pool := newExclusiveTestPool(1, func(context.Context) (*fakePooledConn, error) {
		dials.Add(1)
		return newFakePooledConn(), nil
	})
	ctx := context.Background()

	dead, err := pool.take(ctx, true)
	require.NoError(t, err)
	dead.healthy.Store(false)
	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)
	require.EqualValues(t, 1, dials.Load(), "nothing was dialed into the dead connection's place")
	require.Zero(t, pool.ConnectionCount(), "the dead connection left the pool")

	restored, err := pool.takeReplacement(ctx)
	require.NoError(t, err, "the restore takes the place")
	pool.release(dead)
	require.EqualValues(t, 1, restored.slots())
	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection)
}

// Every slot of a full exclusive pool can be replaced at once, as the restores a node restart starts
// together replace theirs: each replacement takes its own held slot's place. With one place more
// than the pool's for every replacement together, all but one were refused.
func TestConnPool_EverySlotOfAFullExclusivePoolIsReplacedAtOnce(t *testing.T) {
	const size = 3
	pool := newExclusiveTestPool(size, func(context.Context) (*fakePooledConn, error) { return newFakePooledConn(), nil })
	ctx := context.Background()
	held := make([]*fakePooledConn, 0, size)
	for range size {
		conn, err := pool.take(ctx, true)
		require.NoError(t, err)
		conn.healthy.Store(false) // the node dropped them all
		held = append(held, conn)
	}

	results := make(chan error, size)
	for range size {
		go func() {
			_, err := pool.takeReplacement(ctx)
			results <- err
		}()
	}
	for range size {
		require.NoError(t, <-results)
	}
	_, err := pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "a new slot still finds the pool full")
	for _, conn := range held {
		pool.release(conn)
	}
	_, err = pool.take(ctx, true)
	require.ErrorIs(t, err, ErrNoFreeUpstreamConnection, "the replacements hold every place")
}

// A replacement's dial is tried again on the pool's ladder: a node that refuses one dial as it comes
// back does not cost the slot.
func TestConnPool_AReplacementDialsAgainAfterAFailedDial(t *testing.T) {
	var dials atomic.Int32
	pool := newExclusiveTestPool(1, func(context.Context) (*fakePooledConn, error) {
		if dials.Add(1) == 2 { // the first is the slot's own; the second, the replacement's first
			return nil, errors.New("connection refused")
		}
		return newFakePooledConn(), nil
	})
	ctx := context.Background()
	old, err := pool.take(ctx, true)
	require.NoError(t, err)
	old.healthy.Store(false)

	replacement, err := pool.takeReplacement(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, dials.Load(), "dialed again after the failed dial")
	require.EqualValues(t, 1, replacement.slots())
}

// windowConn is a pooledConn whose slot release can be held open: addSlots(-1) signals inWindow and
// waits for resume, so a take can be run while a release is under way.
type windowConn struct {
	healthy  atomic.Bool
	closed   atomic.Bool
	count    atomic.Int32
	inWindow chan struct{}
	resume   chan struct{}
}

func newWindowConn() *windowConn {
	conn := &windowConn{}
	conn.healthy.Store(true)
	return conn
}

func (c *windowConn) IsHealthy() bool { return c.healthy.Load() && !c.closed.Load() }
func (c *windowConn) Close() error    { c.closed.Store(true); return nil }
func (c *windowConn) slots() int32    { return c.count.Load() }
func (c *windowConn) addSlots(delta int32) int32 {
	n := c.count.Add(delta)
	if delta < 0 && c.inWindow != nil {
		close(c.inWindow)
		<-c.resume
	}
	return n
}

// A take that runs while a release of an exclusive pool's connection is under way waits for it, and
// never gets that connection: the release counts the slot off and takes the connection out of the
// pool in one step, so the place is free only once the connection is out. A take in between was
// handed the connection the release then closed, with the new subscription's slot on it.
func TestConnPool_ATakeDuringAnExclusiveReleaseNeverGetsTheConnectionLeaving(t *testing.T) {
	pool := newConnPool(poolVocabulary{name: "test", slotAttr: "existingSlots"}, "ws://upstream.test",
		func(context.Context) (*windowConn, error) { return newWindowConn(), nil }, wsReconnectPolicy, 1, 1, 100)
	pool.exclusive = true
	ctx := context.Background()

	old, err := pool.take(ctx, true)
	require.NoError(t, err)
	old.inWindow = make(chan struct{})
	old.resume = make(chan struct{})
	released := make(chan struct{})
	go func() { pool.release(old); close(released) }()
	<-old.inWindow // the release is under way

	taken := make(chan *windowConn, 1)
	go func() {
		conn, err := pool.take(ctx, true)
		assert.NoError(t, err)
		taken <- conn
	}()
	select {
	case next := <-taken:
		t.Fatalf("a take completed while the release was under way, with the connection leaving (%v)", next == old)
	case <-time.After(100 * time.Millisecond):
	}
	close(old.resume)
	<-released
	next := <-taken
	require.NotSame(t, old, next, "the new slot was handed the connection leaving the pool")
	require.False(t, next.closed.Load())
	require.Eventually(t, old.closed.Load, time.Second, time.Millisecond)
	require.Equal(t, 1, pool.ConnectionCount())
}

// An exclusive pool never hands out a connection it holds, one that carries no slot included: each
// is added with its slot counted and leaves the pool with it, so one without a slot is leaving.
func TestConnPool_AnExclusivePoolNeverHandsOutAConnectionItHolds(t *testing.T) {
	pool := newExclusiveTestPool(2, func(context.Context) (*fakePooledConn, error) { return newFakePooledConn(), nil })
	leaving := newFakePooledConn()
	pool.lock.Lock()
	pool.connections = append(pool.connections, leaving)
	pool.lock.Unlock()

	conn, err := pool.take(context.Background(), true)
	require.NoError(t, err)
	require.NotSame(t, leaving, conn)
	require.Zero(t, leaving.slots())
}

// Under takes and releases racing on one exclusive pool, no slot is handed a connection that a
// release closes while the slot is held.
func TestConnPool_NoExclusiveSlotIsClosedUnderItsHolder(t *testing.T) {
	pool := newExclusiveTestPool(4, func(context.Context) (*fakePooledConn, error) { return newFakePooledConn(), nil })
	ctx := context.Background()
	var closedWhileHeld, takes atomic.Int64
	deadline := time.Now().Add(2 * time.Second)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				conn, err := pool.take(ctx, true)
				if errors.Is(err, ErrNoFreeUpstreamConnection) {
					runtime.Gosched()
					continue
				}
				if !assert.NoError(t, err) {
					return
				}
				takes.Add(1)
				for range 50 {
					runtime.Gosched()
				}
				if conn.closed.Load() {
					closedWhileHeld.Add(1)
				}
				pool.release(conn)
			}
		}()
	}
	wg.Wait()
	require.Positive(t, takes.Load())
	require.Zero(t, closedWhileHeld.Load(), "of %d slots, some were closed under their holders", takes.Load())
}
