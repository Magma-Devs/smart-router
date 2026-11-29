package rpcsmartrouter

import (
	"context"
	"errors"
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

// gatedDial is a pool dial that waits for the test to open its gate, and counts its calls.
type gatedDial struct {
	gate  chan struct{}
	calls atomic.Int32
	err   error
}

func newGatedDial() *gatedDial { return &gatedDial{gate: make(chan struct{})} }

func (d *gatedDial) dial(context.Context) (*fakePooledConn, error) {
	d.calls.Add(1)
	<-d.gate
	if d.err != nil {
		return nil, d.err
	}
	return newFakePooledConn(), nil
}

// TestConnPool_ATakeDialsOffThePoolLock: a take that has to add a connection dials off the pool
// lock. A dial can take up to its timeout, and dialed under the lock, every pick and release on
// the endpoint waited behind it, so the subscriptions to every feed on an endpoint that hangs were
// served one dial timeout after another. While the dial is out, a slot freed on the connection the
// pool holds is taken at once.
func TestConnPool_ATakeDialsOffThePoolLock(t *testing.T) {
	dial := newGatedDial()
	pool := newFakeConnPool(grpcReconnectPolicy, dial.dial)
	pool.perConn = 1
	held := newFakePooledConn()
	held.addSlots(1)
	pool.connections = []*fakePooledConn{held}

	dialed := make(chan error, 1)
	go func() {
		_, err := pool.take(context.Background(), true)
		dialed <- err
	}()
	require.Eventually(t, func() bool { return dial.calls.Load() == 1 }, 5*time.Second, time.Millisecond,
		"the connection the pool holds is full, so the take dials")

	counted := make(chan int, 1)
	go func() { counted <- pool.ConnectionCount() }()
	select {
	case count := <-counted:
		require.Equal(t, 1, count)
	case <-time.After(time.Second):
		t.Fatal("the pool lock is held while a take dials")
	}

	pool.release(held)
	taken := make(chan *fakePooledConn, 1)
	go func() {
		conn, err := pool.take(context.Background(), true)
		assert.NoError(t, err)
		taken <- conn
	}()
	select {
	case conn := <-taken:
		require.Same(t, held, conn, "the slot freed on the held connection is taken without waiting for the dial")
	case <-time.After(time.Second):
		t.Fatal("a take that needs no dial waited for another take's dial")
	}

	close(dial.gate)
	require.NoError(t, <-dialed)
	require.Equal(t, 2, pool.ConnectionCount())
}

// TestConnPool_TakesThatNeedAConnectionShareOneDial: takes that need a connection while one is
// dialing wait for that dial rather than start more, so subscriptions arriving together at an
// endpoint that hangs cost it one connection and wait one dial timeout, together.
func TestConnPool_TakesThatNeedAConnectionShareOneDial(t *testing.T) {
	dial := newGatedDial()
	pool := newFakeConnPool(grpcReconnectPolicy, dial.dial)

	const takes = 5
	conns := make(chan *fakePooledConn, takes)
	for range takes {
		go func() {
			conn, err := pool.take(context.Background(), true)
			assert.NoError(t, err)
			conns <- conn
		}()
	}
	require.Eventually(t, func() bool { return dial.calls.Load() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond) // every take has reached the pool by now
	close(dial.gate)

	first := <-conns
	for range takes - 1 {
		require.Same(t, first, <-conns, "every take is on the one connection dialed")
	}
	require.Equal(t, int32(1), dial.calls.Load(), "one dial for all of them")
	require.Equal(t, int32(takes), first.slots())
}

// TestConnPool_ATakeWhoseDialFailedDialsNoMore: the takes that waited for a dial that failed get
// its error, and do not dial again on their own: each would wait another dial timeout at an
// endpoint that just failed one.
func TestConnPool_ATakeWhoseDialFailedDialsNoMore(t *testing.T) {
	dial := newGatedDial()
	dial.err = errors.New("the node did not answer the upgrade")
	pool := newFakeConnPool(grpcReconnectPolicy, dial.dial)

	const takes = 3
	errs := make(chan error, takes)
	for range takes {
		go func() {
			_, err := pool.take(context.Background(), true)
			errs <- err
		}()
	}
	require.Eventually(t, func() bool { return dial.calls.Load() == 1 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	close(dial.gate)
	for range takes {
		require.ErrorIs(t, <-errs, dial.err)
	}
	require.Equal(t, int32(1), dial.calls.Load())
	require.Zero(t, pool.ConnectionCount())
}

// TestConnPool_ATakeWaitingForADialEndsWithItsContext: a take waiting for a dial returns when its
// caller leaves. The dial is the pool's, so it goes on, and the connection it adds stays.
func TestConnPool_ATakeWaitingForADialEndsWithItsContext(t *testing.T) {
	dial := newGatedDial()
	pool := newFakeConnPool(grpcReconnectPolicy, dial.dial)

	ctx, leave := context.WithCancel(context.Background())
	taken := make(chan error, 1)
	go func() {
		_, err := pool.take(ctx, true)
		taken <- err
	}()
	require.Eventually(t, func() bool { return dial.calls.Load() == 1 }, 5*time.Second, time.Millisecond)
	leave()
	select {
	case err := <-taken:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("the take kept waiting for the dial after its caller left")
	}

	close(dial.gate)
	require.Eventually(t, func() bool { return pool.ConnectionCount() == 1 }, 5*time.Second, time.Millisecond)
	assert.Zero(t, pool.totalSlots(), "no slot was counted for the caller that left")
}

// TestConnPool_ADialThatOutlivesThePoolLeavesNoConnection: a take's dial that completes once the
// pool has closed closes its connection rather than add it to the closed pool.
func TestConnPool_ADialThatOutlivesThePoolLeavesNoConnection(t *testing.T) {
	var dialed atomic.Pointer[fakePooledConn]
	gate := make(chan struct{})
	pool := newFakeConnPool(grpcReconnectPolicy, func(context.Context) (*fakePooledConn, error) {
		<-gate
		conn := newFakePooledConn()
		dialed.Store(conn)
		return conn, nil
	})

	taken := make(chan error, 1)
	go func() {
		_, err := pool.take(context.Background(), true)
		taken <- err
	}()
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, pool.Close())
	close(gate)

	require.Error(t, <-taken)
	require.Zero(t, pool.ConnectionCount())
	require.Eventually(t, func() bool { conn := dialed.Load(); return conn != nil && conn.closed.Load() },
		5*time.Second, time.Millisecond, "the connection dialed while the pool closed was never closed")
}

// TestConnPool_DiscardIfIdleClosesOnlyAConnectionThatCarriesNothing: a connection is discarded
// only while no slot is counted on it, so a subscription on it is never cut.
func TestConnPool_DiscardIfIdleClosesOnlyAConnectionThatCarriesNothing(t *testing.T) {
	pool := newFakeConnPool(grpcReconnectPolicy, nil)
	busy, idle := newFakePooledConn(), newFakePooledConn()
	busy.addSlots(1)
	pool.connections = []*fakePooledConn{busy, idle}

	require.False(t, pool.discardIfIdle(busy), "a connection carrying a slot stays")
	require.True(t, pool.discardIfIdle(idle))
	require.False(t, pool.discardIfIdle(idle), "a connection the pool no longer holds is not closed twice")
	require.Equal(t, 1, pool.ConnectionCount())
	require.Eventually(t, idle.closed.Load, time.Second, time.Millisecond)
	require.False(t, busy.closed.Load())
}

// TestConnPool_AConnectionADialAddsCarriesItsStartersSlotFromTheStart: the take that started a dial
// has its slot counted on the new connection in the same locked step that adds it. Between that
// step and the take's return the lock is free, and a release elsewhere runs maybeScaleDown, which
// closes a connection past minConnections that carries no slot: added with none, the connection a
// take had just paid a dial for could be closed before the take got it.
func TestConnPool_AConnectionADialAddsCarriesItsStartersSlotFromTheStart(t *testing.T) {
	added := newFakePooledConn()
	pool := newFakeConnPool(grpcReconnectPolicy, func(context.Context) (*fakePooledConn, error) { return added, nil })
	pool.perConn = 1
	full := newFakePooledConn()
	full.addSlots(1)
	pool.connections = []*fakePooledConn{full} // minConnections is 1, so a second connection is past it

	dial := &slotDial[*fakePooledConn]{done: make(chan struct{}), forReserve: true}
	pool.dialing = dial
	pool.runDial(context.Background(), dial)

	pool.maybeScaleDown() // a release on another connection, before the starter is back
	require.Equal(t, 2, pool.ConnectionCount(), "the connection the dial added survives the scale-down")
	require.False(t, added.closed.Load())
	require.Equal(t, int32(1), added.slots(), "it carries the starter's slot")
	require.True(t, pool.claimDialed(dial), "the starter gets the slot counted for it")
	require.False(t, pool.claimDialed(dial), "once")

	// A starter that has left releases the slot counted for it.
	pool.release(added)
	require.Zero(t, added.slots())
}

// TestConnPool_AStarterThatLeftBeforeTheDialEndedGetsNoSlot: the take that started a dial leaves
// before the dial ends. The dial still adds its connection, with no slot counted for anyone.
func TestConnPool_AStarterThatLeftBeforeTheDialEndedGetsNoSlot(t *testing.T) {
	added := newFakePooledConn()
	pool := newFakeConnPool(grpcReconnectPolicy, func(context.Context) (*fakePooledConn, error) { return added, nil })

	dial := &slotDial[*fakePooledConn]{done: make(chan struct{}), forReserve: true}
	pool.dialing = dial
	require.False(t, pool.claimDialed(dial), "nothing to claim while the dial runs")
	pool.runDial(context.Background(), dial)

	require.Equal(t, 1, pool.ConnectionCount())
	require.Zero(t, added.slots())
	require.Zero(t, pool.slotsHeld.Load())
}
