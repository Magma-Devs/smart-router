package rpcsmartrouter

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// The flights table alone, on a clock the test moves.

type mergeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *mergeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mergeClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func mergeTable(wait time.Duration) (*inflightMerge, *mergeClock) {
	clock := &mergeClock{now: time.Unix(1_800_000_000, 0)}
	merge := newInflightMerge(wait)
	merge.now = clock.Now
	return merge, clock
}

var keyA = mergeKey{hash: "a", block: 100}

func sharedBalance() *mergedEntry {
	return &mergedEntry{
		reply:     &pairingtypes.RelayReply{Data: []byte(`{"result":"0x10"}`), Metadata: []pairingtypes.Metadata{{Name: "a", Value: "b"}}},
		seenBlock: 100, statusCode: 200,
	}
}

func waitersOf(merge *inflightMerge, flight *mergeFlight) int {
	merge.mu.Lock()
	defer merge.mu.Unlock()
	return flight.waiters
}

type mergeAwaited struct {
	entry  *mergedEntry
	ending string
}

func TestMergeTable_LeadWaitShare(t *testing.T) {
	merge, _ := mergeTable(time.Second)
	leader, role := merge.join(keyA, "7", time.Second)
	require.Equal(t, mergeLead, role)
	waiter, role := merge.join(keyA, "8", time.Second)
	require.Equal(t, mergeWait, role)
	require.Same(t, leader, waiter)
	require.Equal(t, "7", waiter.leader, "a waiter reads the leading request's GUID off the flight")
	require.Equal(t, 1, waitersOf(merge, leader))

	got := make(chan mergeAwaited)
	go func() {
		entry, ending := merge.await(context.Background(), waiter, time.Second)
		got <- mergeAwaited{entry, ending}
	}()
	shared := sharedBalance()
	require.True(t, merge.share(leader, shared, 0))
	require.Equal(t, mergeAwaited{shared, common.CacheMergeServed}, <-got)
	require.False(t, merge.share(leader, shared, 0), "a flight shares once")
	require.Empty(t, merge.flights)

	// Another key, and the same hash at another block, are other flights.
	_, role = merge.join(mergeKey{hash: "b", block: 100}, "", time.Second)
	require.Equal(t, mergeLead, role)
	_, role = merge.join(mergeKey{hash: "a", block: 101}, "", time.Second)
	require.Equal(t, mergeLead, role)
}

func TestMergeTable_EachRequestItsOwnEntry(t *testing.T) {
	shared := sharedBalance()
	one, two := shared.entryFor(), shared.entryFor()
	require.Equal(t, int64(100), one.SeenBlock)
	require.Equal(t, 200, one.StatusCode)
	require.False(t, one.IsNodeError)
	one.Reply.Data = []byte("changed")
	one.Reply.Metadata[0].Value = "changed"
	one.Reply.Metadata = append(one.Reply.Metadata, pairingtypes.Metadata{Name: "x"})
	require.Equal(t, `{"result":"0x10"}`, string(two.Reply.Data))
	require.Equal(t, "b", two.Reply.Metadata[0].Value)
	require.Equal(t, "b", shared.reply.Metadata[0].Value)
	require.Len(t, shared.reply.Metadata, 1)
}

func TestMergeTable_AFlightPastTheLimitTakesNoWaiters(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	leader, _ := merge.join(keyA, "", time.Second)
	clock.add(999 * time.Millisecond)
	_, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeWait, role)
	// A request whose own limit is shorter does not wait on a flight that old.
	_, role = merge.join(keyA, "", 500*time.Millisecond)
	require.Equal(t, mergeTooOld, role)
	clock.add(time.Millisecond)
	_, role = merge.join(keyA, "", time.Second)
	require.Equal(t, mergeTooOld, role, "at the limit: neither waits nor leads")

	// A waiter that joined in time does not wait past the limit either, and is no longer counted.
	entry, ending := merge.await(context.Background(), leader, time.Second)
	require.Nil(t, entry)
	require.Equal(t, common.CacheMergeWaitedOut, ending)
	require.Zero(t, waitersOf(merge, leader))
}

func TestMergeTable_AWaitEndsWhenItsTimeIsUp(t *testing.T) {
	merge := newInflightMerge(20 * time.Millisecond)
	leader, _ := merge.join(keyA, "", 20*time.Millisecond)
	waiter, role := merge.join(keyA, "", 20*time.Millisecond)
	require.Equal(t, mergeWait, role)
	start := time.Now()
	entry, ending := merge.await(context.Background(), waiter, 20*time.Millisecond)
	require.Nil(t, entry)
	require.Equal(t, common.CacheMergeWaitedOut, ending)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Zero(t, waitersOf(merge, leader))
}

func TestMergeTable_TheLimitIsHalfTheAttemptWindow(t *testing.T) {
	merge, _ := mergeTable(time.Second)
	require.Equal(t, time.Second, merge.limitFor(10*time.Second))
	require.Equal(t, time.Second, merge.limitFor(2*time.Second))
	require.Equal(t, 500*time.Millisecond, merge.limitFor(time.Second))
	require.Equal(t, 150*time.Millisecond, merge.limitFor(300*time.Millisecond))
	require.Equal(t, time.Second, merge.limitFor(0), "a request with no window of its own takes the merge's")
}

func TestMergeTable_EndingWithNothingHoldsTheKeyLongerEachTime(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	for _, span := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		leader, role := merge.join(keyA, "", time.Second)
		require.Equal(t, mergeLead, role)
		waiter, _ := merge.join(keyA, "", time.Second)
		merge.end(leader)
		entry, ending := merge.await(context.Background(), waiter, time.Second)
		require.Nil(t, entry, "its waiters are let go with nothing")
		require.Equal(t, common.CacheMergeNotShared, ending)
		clock.add(span - time.Millisecond)
		_, role = merge.join(keyA, "", time.Second)
		require.Equal(t, mergeKeyHeld, role, "held for %s", span)
		clock.add(time.Millisecond)
	}
	// One shared answer and the key starts over.
	leader, _ := merge.join(keyA, "", time.Second)
	require.True(t, merge.share(leader, sharedBalance(), 0))
	leader, _ = merge.join(keyA, "", time.Second)
	merge.end(leader)
	clock.add(time.Second)
	_, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeLead, role)
}

func TestMergeTable_AHoldLongPastStartsOver(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	for range 3 {
		leader, _ := merge.join(keyA, "", time.Second)
		merge.end(leader)
		clock.add(4 * time.Second)
	}
	// The key was last held for 4 s. Past mergeMaxHold after that hold, it is a key like any other.
	clock.add(mergeMaxHold + time.Second)
	other, _ := merge.join(mergeKey{hash: "b", block: 1}, "", time.Second)
	merge.end(other)
	require.NotContains(t, merge.held, keyA, "the next hold recorded clears the ones that no longer count")
	leader, _ := merge.join(keyA, "", time.Second)
	merge.end(leader)
	require.Equal(t, mergeHold, merge.held[keyA].span)
}

func TestMergeTable_TheHeldKeysAreBounded(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	for i := range mergeMaxHeldKeys {
		leader, role := merge.join(mergeKey{hash: strconv.Itoa(i), block: 1}, "", time.Second)
		require.Equal(t, mergeLead, role)
		merge.end(leader)
	}
	require.Len(t, merge.held, mergeMaxHeldKeys)

	// A full table records no new hold: the key's next request leads again.
	leader, _ := merge.join(keyA, "", time.Second)
	merge.end(leader)
	require.Len(t, merge.held, mergeMaxHeldKeys)
	leader, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeLead, role)
	merge.end(leader)

	// A key already held is still held for longer.
	first := mergeKey{hash: "0", block: 1}
	clock.add(time.Second)
	leader, role = merge.join(first, "", time.Second)
	require.Equal(t, mergeLead, role)
	merge.end(leader)
	require.Equal(t, 2*mergeHold, merge.held[first].span)

	// Once the holds no longer count they are cleared, and the table takes new ones.
	clock.add(mergeMaxHold + 3*time.Second)
	leader, _ = merge.join(mergeKey{hash: "new", block: 1}, "", time.Second)
	merge.end(leader)
	require.Len(t, merge.held, 1)
	require.Empty(t, merge.flights)
}

func TestMergeTable_ASharedFlightStaysUntilItsWriteReturns(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	leader, _ := merge.join(keyA, "", time.Second)
	shared := sharedBalance()
	require.True(t, merge.share(leader, shared, mergeLinger))
	clock.add(3 * time.Second) // a slow write: the flight's age no longer matters
	late, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeWait, role)
	entry, ending := merge.await(context.Background(), late, time.Second)
	require.Same(t, shared, entry)
	require.Equal(t, common.CacheMergeServed, ending)
	merge.landed(leader)
	_, role = merge.join(keyA, "", time.Second)
	require.Equal(t, mergeLead, role, "once the write returned the next request leads")
}

func TestMergeTable_ASharedFlightDoesNotOutliveItsWrite(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	leader, _ := merge.join(keyA, "", time.Second)
	require.True(t, merge.share(leader, sharedBalance(), mergeLinger))
	clock.add(mergeLinger - time.Millisecond)
	_, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeWait, role)
	// landed never came: at the write's own time limit the flight answers nobody.
	clock.add(time.Millisecond)
	next, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeLead, role)
	require.NotSame(t, leader, next)
	// The late landed of the old flight leaves the new one alone.
	merge.landed(leader)
	require.Same(t, next, merge.flights[keyA])
}

// A flight whose entry the cache would keep for less than the write's time limit answers new requests
// for that long only, however long the write is out.
func TestMergeTable_ASharedFlightDoesNotOutliveItsEntry(t *testing.T) {
	merge, clock := mergeTable(time.Second)
	leader, _ := merge.join(keyA, "", time.Second)
	const lifetime = 500 * time.Millisecond
	require.True(t, merge.share(leader, sharedBalance(), lifetime))
	clock.add(lifetime - time.Millisecond)
	_, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeWait, role)
	clock.add(time.Millisecond)
	_, role = merge.join(keyA, "", time.Second)
	require.Equal(t, mergeLead, role)
}

// The linger is the entry's lifetime where the cache applies it: the backend's own, or a cache
// server's defaults, and the write's time limit when the entry lives longer or for good.
func TestLingerOf(t *testing.T) {
	latest := &pairingtypes.RelayCacheSet{AverageBlockTime: int64(12 * time.Second)}
	settled := &pairingtypes.RelayCacheSet{AverageBlockTime: int64(12 * time.Second), Finalized: true}
	held := &pairingtypes.RelayCacheSet{AverageBlockTime: int64(12 * time.Second), KeepFor: int64(3 * time.Second)}
	resp := func(policy core.Policy) performance.CacheBackend {
		store, err := redisstore.New(redisstore.Config{Addresses: []string{miniredis.RunT(t).Addr()}})
		require.NoError(t, err)
		cache := performance.NewRespCache(store, policy)
		t.Cleanup(func() { _ = cache.Close() })
		return cache
	}
	short := resp(core.Policy{Finalized: 2 * time.Second, NonFinalized: 100 * time.Millisecond, NodeErrors: 50 * time.Millisecond})
	forGood := resp(core.Policy{})

	require.Equal(t, 1500*time.Millisecond, lingerOf(short, latest), "an eighth of the block time")
	require.Equal(t, 2*time.Second, lingerOf(short, settled), "the backend's own lifetime")
	require.Equal(t, 2*time.Second, lingerOf(short, held), "the writer's ask, within the longest lifetime")
	require.Equal(t, 1500*time.Millisecond, lingerOf((*performance.Cache)(nil), latest), "a cache server's default")
	require.Equal(t, 3*time.Second, lingerOf((*performance.Cache)(nil), held))
	require.Equal(t, mergeLinger, lingerOf((*performance.Cache)(nil), settled), "an hour in the cache, but no longer than the write")
	require.Equal(t, mergeLinger, lingerOf(forGood, settled), "an entry that never expires")
}

func TestMergeTable_AWaiterWhoseCallerLeaves(t *testing.T) {
	merge, _ := mergeTable(time.Minute)
	leader, _ := merge.join(keyA, "", time.Minute)
	waiter, _ := merge.join(keyA, "", time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	entry, ending := merge.await(ctx, waiter, time.Minute)
	require.Nil(t, entry)
	require.Equal(t, common.CacheMergeCancelled, ending)
	require.Zero(t, waitersOf(merge, leader), "a request that left is not waited for")
}

func TestMergeTable_AFlightNobodyWaitsOnEndsUnheld(t *testing.T) {
	merge, _ := mergeTable(time.Second)
	leader, _ := merge.join(keyA, "", time.Second)
	waiter, _ := merge.join(keyA, "", time.Second)
	require.False(t, merge.endUnasked(leader), "a request waits: the flight stays out")
	select {
	case <-leader.done:
		t.Fatal("the flight ended under its waiter")
	default:
	}
	merge.leave(waiter)

	require.True(t, merge.endUnasked(leader))
	require.NotContains(t, merge.held, keyA, "nothing failed: the key is not held")
	require.True(t, merge.endUnasked(leader), "an ended flight is over")
	merge.end(leader)
	require.NotContains(t, merge.held, keyA, "the request's own ending adds no hold after it")
	_, role := merge.join(keyA, "", time.Second)
	require.Equal(t, mergeLead, role)
}

func TestMergeTable_ALateEndOrShareChangesNothing(t *testing.T) {
	merge, _ := mergeTable(time.Second)
	first, _ := merge.join(keyA, "", time.Second)
	merge.end(first)
	require.False(t, merge.share(first, sharedBalance(), mergeLinger), "the request ended: a write that comes later shares nothing")
	merge.landed(first)

	// The seat of a request that leads nothing ends without a trace; a nil seat too.
	var none *mergeSeat
	none.end()
	require.False(t, none.firstJoin())
	require.Nil(t, none.led())
	require.Nil(t, none.leading(keyA))
	require.False(t, none.wait().Waited())
	seat := &mergeSeat{merge: merge}
	require.True(t, seat.firstJoin())
	require.False(t, seat.firstJoin())
	seat.end()
}

// A reset empties the table. A held key leads again at once. A flight that shared and stays for
// its write takes no new arrival. A flight still out answers the requests already waiting on it,
// takes no new one, and leaves no hold when it ends with nothing.
func TestMergeTable_AResetEmptiesIt(t *testing.T) {
	merge, _ := mergeTable(time.Second)

	held, _ := merge.join(keyA, "1", time.Second)
	merge.end(held)
	_, role := merge.join(keyA, "2", time.Second)
	require.Equal(t, mergeKeyHeld, role, "held before the reset")
	merge.reset()
	again, role := merge.join(keyA, "3", time.Second)
	require.Equal(t, mergeLead, role, "a held key leads again")

	require.True(t, merge.share(again, sharedBalance(), mergeLinger))
	_, role = merge.join(keyA, "4", time.Second)
	require.Equal(t, mergeWait, role, "a shared flight stays until its write returns")
	merge.reset()
	out, role := merge.join(keyA, "5", time.Second)
	require.Equal(t, mergeLead, role, "and is gone after a reset")

	waiting, role := merge.join(keyA, "6", time.Second)
	require.Equal(t, mergeWait, role)
	require.Same(t, out, waiting)
	merge.reset()
	fresh, role := merge.join(keyA, "7", time.Second)
	require.Equal(t, mergeLead, role, "a flight still out takes no new arrival")
	require.NotSame(t, out, fresh)
	require.True(t, merge.share(out, sharedBalance(), 0))
	entry, ending := merge.await(context.Background(), waiting, time.Second)
	require.Equal(t, common.CacheMergeServed, ending, "the request already waiting is answered")
	require.NotNil(t, entry)

	keyB := mergeKey{hash: "b", block: 100}
	leaving, _ := merge.join(keyB, "8", time.Second)
	merge.reset()
	merge.end(leaving)
	_, role = merge.join(keyB, "9", time.Second)
	require.Equal(t, mergeLead, role, "a flight the reset took out ends without a hold")

	var off *inflightMerge
	off.reset()
}

// After a reset a key can have two flights out: the one from before it, which only its leader and
// the requests already waiting hold, and the one the next request leads. Nothing the old one does
// reaches the new one: it stays in the table, takes the next arrival, and its key is not held.
func TestMergeTable_AFlightFromBeforeAResetLeavesTheNewOneAlone(t *testing.T) {
	endings := map[string]func(merge *inflightMerge, old *mergeFlight){
		"shares": func(merge *inflightMerge, old *mergeFlight) {
			require.True(t, merge.share(old, sharedBalance(), 0))
		},
		"shares and its write lands": func(merge *inflightMerge, old *mergeFlight) {
			require.True(t, merge.share(old, sharedBalance(), mergeLinger))
			merge.landed(old)
		},
		"ends with nothing":      func(merge *inflightMerge, old *mergeFlight) { merge.end(old) },
		"ends with nobody asked": func(merge *inflightMerge, old *mergeFlight) { require.True(t, merge.endUnasked(old)) },
	}
	for name, ending := range endings {
		t.Run(name, func(t *testing.T) {
			merge, _ := mergeTable(time.Second)
			old, role := merge.join(keyA, "1", time.Second)
			require.Equal(t, mergeLead, role)
			merge.reset()
			fresh, role := merge.join(keyA, "2", time.Second)
			require.Equal(t, mergeLead, role)

			ending(merge, old)

			joined, role := merge.join(keyA, "3", time.Second)
			require.Equal(t, mergeWait, role, "the new flight is still out, and its key is not held")
			require.Same(t, fresh, joined)
			require.Equal(t, 1, waitersOf(merge, fresh))
		})
	}

	// A shared flight kept for its write is not put back by a reset's old flight sharing.
	merge, _ := mergeTable(time.Second)
	old, _ := merge.join(keyA, "1", time.Second)
	merge.reset()
	require.True(t, merge.share(old, sharedBalance(), mergeLinger))
	_, role := merge.join(keyA, "2", time.Second)
	require.Equal(t, mergeLead, role, "a flight outside the table takes no arrival while its write is out")
}

func TestMergeTable_ASeatLeadsOneKey(t *testing.T) {
	merge, _ := mergeTable(time.Second)
	seat := &mergeSeat{merge: merge}
	flight, _ := merge.join(keyA, "", time.Second)
	seat.lead(flight)
	require.Same(t, flight, seat.leading(keyA))
	require.Nil(t, seat.leading(mergeKey{hash: "a", block: 101}), "a write under another key shares nothing")
	waiter, _ := merge.join(keyA, "", time.Second)
	seat.end()
	_, ending := merge.await(context.Background(), waiter, time.Second)
	require.Equal(t, common.CacheMergeNotShared, ending)
	require.Contains(t, merge.held, keyA)
}

func TestMergeTable_ManyAtOnce(t *testing.T) {
	merge, _ := mergeTable(time.Minute)
	const requests = 200
	var wait sync.WaitGroup
	served := make(chan *pairingtypes.RelayReply, requests)
	leaders := make(chan *mergeFlight, requests)
	for range requests {
		wait.Add(1)
		go func() {
			defer wait.Done()
			flight, role := merge.join(keyA, "", time.Minute)
			if role == mergeLead {
				leaders <- flight
				return
			}
			if shared, _ := merge.await(context.Background(), flight, time.Minute); shared != nil {
				reply := shared.entryFor().Reply
				reply.Metadata = append(reply.Metadata, pairingtypes.Metadata{Name: "mine"})
				reply.Data = append([]byte(nil), reply.Data...)
				served <- reply
			}
		}()
	}
	leader := <-leaders
	require.Eventually(t, func() bool { return waitersOf(merge, leader) == requests-1 }, 5*time.Second, time.Millisecond)
	require.True(t, merge.share(leader, sharedBalance(), 0))
	wait.Wait()
	require.Len(t, served, requests-1)
	require.Empty(t, leaders, "one leader")
}
