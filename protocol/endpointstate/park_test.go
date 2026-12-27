package endpointstate

// Tests for parked backups (park.go): which urls a plan parks, the gate and its heartbeat, when a
// reading stops counting as evidence, and the poll a request that picks a parked backup makes. The
// polls run through a REAL tracker (the poll_now_test harness).

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestResolveParkConfig(t *testing.T) {
	const flat = 30 * time.Second
	for _, tc := range []struct {
		name                    string
		after, interval         time.Duration
		wantAfter, wantInterval time.Duration
	}{
		{"off by default", 0, 0, 0, 0},
		{"off keeps the heartbeat out too", 0, time.Minute, 0, 0},
		{"below the minimum reverts to off", MinIdleAfter - 1, time.Minute, 0, 0},
		{"negative reverts to off", -time.Hour, time.Minute, 0, 0},
		{"no heartbeat set takes the default", time.Hour, 0, time.Hour, DefaultParkPollInterval},
		{"a negative heartbeat takes the default", time.Hour, -1, time.Hour, DefaultParkPollInterval},
		{"a heartbeat faster than the cadence is raised to it", time.Hour, time.Second, time.Hour, flat},
		{"both kept", time.Hour, 2 * time.Minute, time.Hour, 2 * time.Minute},
		{"a long heartbeat is kept", time.Hour, 15 * time.Minute, time.Hour, 15 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			after, interval := resolveParkConfig(tc.after, tc.interval, flat, "ETH1", spectypes.APIInterfaceJsonRPC)
			require.Equal(t, tc.wantAfter, after)
			require.Equal(t, tc.wantInterval, interval)
		})
	}
}

// TestResolveParkConfig_WarnsOnALongHeartbeat: an alert on a block that stands still for 10 minutes
// stays quiet up to 8m between heartbeats, and the router says so over that.
func TestResolveParkConfig_WarnsOnALongHeartbeat(t *testing.T) {
	const words = "stands still for 10 minutes"
	for interval, warns := range map[time.Duration]bool{0: false, 8 * time.Minute: false, 8*time.Minute + time.Second: true} {
		var log bytes.Buffer
		restore := utils.SetStdLogger(zerolog.New(&log))
		resolveParkConfig(time.Hour, interval, 30*time.Second, "ETH1", spectypes.APIInterfaceJsonRPC)
		restore()
		require.Equal(t, warns, strings.Contains(log.String(), words), "%s: %s", interval, log.String())
	}
}

// TestPlanParking pins which urls a plan parks. The rule that matters most is that two providers
// stay polled: with fewer, a primary that freezes has nothing to be compared with.
func TestPlanParking(t *testing.T) {
	primary := func(name string) parkURL { return parkURL{url: "http://" + name, owners: []string{name}, votes: true} }
	backup := func(name string) parkURL {
		u := primary(name)
		u.quietBackup = true
		return u
	}
	silent := func(u parkURL) parkURL { u.votes = false; return u }
	slow := func(u parkURL) parkURL { u.slow = true; return u }
	at := func(u parkURL, url string) parkURL { u.url = url; return u }
	for _, tc := range []struct {
		name string
		urls []parkURL
		want []string
	}{
		{"two primaries: every quiet backup parks", []parkURL{primary("p1"), primary("p2"), backup("b1"), backup("b2")}, []string{"http://b1", "http://b2"}},
		{"one primary: the first backup by name stays polled", []parkURL{primary("p1"), backup("b2"), backup("b1"), backup("b3")}, []string{"http://b2", "http://b3"}},
		{"one primary and one backup: nothing parks", []parkURL{primary("p1"), backup("b1")}, nil},
		{"no primary answers: two backups stay polled", []parkURL{silent(primary("p1")), backup("b1"), backup("b2"), backup("b3")}, []string{"http://b3"}},
		{"a primary that stops answering brings a backup back", []parkURL{primary("p1"), silent(primary("p2")), backup("b1"), backup("b2")}, []string{"http://b2"}},
		{"a backup in use counts as polled", []parkURL{primary("p1"), primary("b1"), backup("b2")}, []string{"http://b2"}},
		{"a backup that does not answer is not parked, and is no comparison", []parkURL{primary("p1"), silent(backup("b1")), backup("b2"), backup("b3")}, []string{"http://b3"}},
		{"two urls of one provider are one provider", []parkURL{primary("p1"), at(primary("p1"), "wss://p1"), backup("b1"), backup("b2")}, []string{"http://b2"}},
		{"the backup kept keeps one url", []parkURL{primary("p1"), backup("b1"), at(backup("b1"), "wss://b1"), backup("b2")}, []string{"http://b2", "wss://b1"}},
		{"a slow WebSocket url does not keep the vote of a primary that stopped answering", []parkURL{silent(primary("p1")), slow(at(primary("p1"), "wss://p1")), backup("b1"), backup("b2"), backup("b3")}, []string{"http://b3"}},
		{"the backup kept is kept by the url that votes, whichever sorts first", []parkURL{primary("p1"), backup("b1"), slow(at(backup("b1"), "a-wss://b1")), backup("b2")}, []string{"a-wss://b1", "http://b2"}},
		{"nothing configured", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 5 { // the plan does not depend on the order urls come in
				var got []string
				for url := range planParking(tc.urls) {
					got = append(got, url)
				}
				slices.Sort(got)
				require.Equal(t, tc.want, got)
				if len(tc.urls) > 0 {
					tc.urls = append(slices.Clone(tc.urls[1:]), tc.urls[0])
				}
			}
		})
	}
}

// parkChain is a monitor with real trackers: a primary p1 and backups b1, b2 and b3, all answering.
// b1 is the backup a plan keeps polled.
type parkChain struct {
	*EndpointMonitor
	conns  map[string]*pollNowConn
	events *idleEvents
}

const parkWindow = time.Hour

func newParkChain(t *testing.T, blockTime, idleAfter time.Duration) *parkChain {
	t.Helper()
	ensureRandSeeded()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := &parkChain{conns: make(map[string]*pollNowConn), events: &idleEvents{}}
	c.EndpointMonitor = NewEndpointMonitor(ctx, EndpointChainTrackerConfig{
		ChainParser:      newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC),
		ChainID:          "ETH1",
		ApiInterface:     spectypes.APIInterfaceJsonRPC,
		AverageBlockTime: blockTime,
		BlocksToSave:     1,
		IdleAfter:        idleAfter,
		ParkBackupsAfter: parkWindow,
		OnGateSkip:       c.events.onSkip,
	})
	t.Cleanup(c.Stop)
	for _, provider := range []string{"p1", "b1", "b2", "b3"} {
		url := c.url(t, provider)
		conn := &pollNowConn{url: url}
		conn.block.Store(1000)
		c.conns[provider] = conn
		_, err := c.GetOrCreateTracker(provider, &routersession.Endpoint{NetworkAddress: url, Enabled: true}, conn)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			state, _, exists := c.GetTrackerState(url)
			return exists && state == EndpointChainTrackerPolling
		}, 10*time.Second, 5*time.Millisecond)
	}
	return c
}

// url is unique per test: the tip store is process-wide.
func (c *parkChain) url(t *testing.T, provider string) string {
	return fmt.Sprintf("http://%s.%s:8545", provider, t.Name())
}

func (c *parkChain) plan(t *testing.T, now time.Time) {
	var candidates []ParkCandidate
	for provider := range c.conns {
		candidates = append(candidates, ParkCandidate{URL: c.url(t, provider), Provider: provider, Backup: provider != "p1", Usable: true})
	}
	c.UpdateParking(candidates, now)
}

// quiet makes every backup unused for longer than the window, and plans.
func (c *parkChain) quiet(t *testing.T) {
	now := time.Now()
	for provider := range c.conns {
		if provider != "p1" {
			c.NoteProviderUse(provider, now.Add(-2*parkWindow))
		}
	}
	c.NoteProviderUse("p1", now)
	c.plan(t, now)
}

func (c *parkChain) parked(t *testing.T) (names []string) {
	for provider := range c.conns {
		if c.IsParked(c.url(t, provider), time.Now()) {
			names = append(names, provider)
		}
	}
	slices.Sort(names)
	return names
}

// TestParking_OffByDefault: nothing is planned, stamped, gated or checked.
func TestParking_OffByDefault(t *testing.T) {
	m := newIdleMonitor(t, 0, 0, nil)
	const url = "http://ep:8545"
	m.NoteProviderUse("b1", time.Now().Add(-24*time.Hour))
	m.UpdateParking([]ParkCandidate{{URL: url, Provider: "b1", Backup: true, Usable: true}}, time.Now())
	require.False(t, m.ParkingEnabled())
	require.False(t, m.IsParked(url, time.Now()))
	require.False(t, m.parkGate(url, time.Now(), 0))
	require.False(t, m.ReadingPredatesPark(url))
	require.Nil(t, m.CheckParked(url, time.Now()))
	require.Zero(t, m.AnswerGap(url))
	require.False(t, (*EndpointMonitor)(nil).ParkingEnabled())
}

func TestParking_PlanAndUse(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)

	c.plan(t, time.Now())
	require.Empty(t, c.parked(t), "a new process parks nothing for one window")

	c.quiet(t)
	require.Equal(t, []string{"b2", "b3"}, c.parked(t), "b1 stays polled beside the only primary")

	c.NoteProviderUse("b2", time.Now())
	require.Equal(t, []string{"b3"}, c.parked(t), "a use unparks at once, without waiting for a plan")
	require.Positive(t, c.AnswerGap(c.url(t, "b3")))
	require.Zero(t, c.AnswerGap(c.url(t, "p1")), "a primary's answers are not stretched")
}

// TestParking_FailingBackupIsNotParked: a backup whose last poll failed goes back to the normal
// cadence, so its recovery is noticed as it is for any url.
func TestParking_FailingBackupIsNotParked(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	c.conns["b3"].fail.Store(true)
	_, _, err := c.PollNow(t.Context(), c.url(t, "b3"))
	require.Error(t, err)
	c.plan(t, time.Now())
	require.Equal(t, []string{"b2"}, c.parked(t))

	c.conns["b3"].fail.Store(false)
	_, _, err = c.PollNow(t.Context(), c.url(t, "b3"))
	require.NoError(t, err)
	c.plan(t, time.Now())
	require.Equal(t, []string{"b2", "b3"}, c.parked(t))
}

// freeze gives a provider a head that last went up long before its next answer, which repeats it.
func (c *parkChain) freeze(t *testing.T, provider string) {
	t.Helper()
	url := c.url(t, provider)
	gen, ok := c.ObservationGeneration(url)
	require.True(t, ok)
	block := c.conns[provider].block.Add(1)
	c.RecordRelayObservation(url, gen, block, time.Now().Add(-c.StallGrace()-time.Second))
	c.poll(t, provider)
}

func (c *parkChain) poll(t *testing.T, provider string) {
	t.Helper()
	_, _, err := c.PollNow(t.Context(), c.url(t, provider))
	require.NoError(t, err)
}

// TestUpdateParking_AStillHeadIsNoVoter: a provider that answers but whose head stands still cannot
// show that the chain moved, so it does not count as one of the two polled. When both freeze together
// two parked backups come back, and once the heads move again they are parked again.
func TestUpdateParking_AStillHeadIsNoVoter(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	require.Equal(t, []string{"b2", "b3"}, c.parked(t))

	c.freeze(t, "p1")
	c.plan(t, time.Now())
	require.Equal(t, []string{"b3"}, c.parked(t), "b2 is polled in place of the primary")

	c.freeze(t, "b1")
	c.plan(t, time.Now())
	require.Empty(t, c.parked(t), "b2 and b3 in place of both")

	for _, provider := range []string{"p1", "b1"} {
		c.conns[provider].block.Add(1)
		c.poll(t, provider)
	}
	c.plan(t, time.Now())
	require.Equal(t, []string{"b2", "b3"}, c.parked(t))
}

// TestUpdateParking_ParkedBackupHeads: a parked backup's head stands still because nobody asks it,
// which says nothing about its node, until a heartbeat it answers with the same block.
func TestUpdateParking_ParkedBackupHeads(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	url := c.url(t, "b3")
	require.True(t, c.parkGate(url, time.Now(), 0))
	c.plan(t, time.Now().Add(100*c.StallGrace()))
	require.Contains(t, c.parked(t), "b3", "nobody asked it")

	c.freeze(t, "b3")
	require.True(t, c.parkGate(url, time.Now(), 0), "still parked by the last plan, and past its heartbeat")
	c.plan(t, time.Now())
	require.Equal(t, []string{"b2"}, c.parked(t), "polled at the normal cadence, where the head-stall rule judges it")
}

// TestUpdateParking_ASlowWebSocketURLIsNoVoter: the plan asks the monitor which urls are polled
// slowly. The primary's HTTP url stops answering while its WebSocket url goes on.
func TestUpdateParking_ASlowWebSocketURLIsNoVoter(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	c.conns["p1"].fail.Store(true)
	_, _, err := c.PollNow(t.Context(), c.url(t, "p1"))
	require.Error(t, err)
	// b1's url stands in for the primary's WebSocket url.
	candidates := []ParkCandidate{
		{URL: c.url(t, "p1"), Provider: "p1", Usable: true},
		{URL: c.url(t, "b1"), Provider: "p1", Usable: true},
		{URL: c.url(t, "b2"), Provider: "b2", Backup: true, Usable: true},
		{URL: c.url(t, "b3"), Provider: "b3", Backup: true, Usable: true},
	}
	c.UpdateParking(candidates, time.Now())
	require.Equal(t, []string{"b3"}, c.parked(t), "a url that votes stands for the primary")
	c.slowPolled.Store(&map[string]struct{}{c.url(t, "b1"): {}})
	c.UpdateParking(candidates, time.Now())
	require.Empty(t, c.parked(t), "a slow one does not")
}

func TestParkGate(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	url, now := c.url(t, "b2"), time.Now()

	require.False(t, c.parkGate(url, now, c.ParkPollInterval()), "heartbeat due")
	require.False(t, c.ReadingPredatesPark(url), "no poll skipped yet: the reading is current")
	require.True(t, c.parkGate(url, now, c.ParkPollInterval()-1))
	require.True(t, c.ReadingPredatesPark(url))
	require.Equal(t, []string{metrics.TrackerGateSkipSourceParked}, c.events.snapshot())
	require.False(t, c.parkGate(c.url(t, "p1"), now, 0), "a primary is never gated")
	require.False(t, c.parkGate(c.url(t, "b1"), now, 0), "the backup kept for comparison is never gated")

	c.NoteProviderUse("b2", now)
	require.False(t, c.parkGate(url, now, 0), "in use")
	require.True(t, c.ReadingPredatesPark(url), "a use is no reading")
}

// TestParkGate_ThroughTheTracker: the gate is wired into the trackers with idle mode off, and a
// parked url stops being polled while the others go on.
func TestParkGate_ThroughTheTracker(t *testing.T) {
	c := newParkChain(t, 100*time.Millisecond, 0)
	c.quiet(t)
	require.Eventually(t, func() bool {
		return c.ReadingPredatesPark(c.url(t, "b2")) && c.ReadingPredatesPark(c.url(t, "b3"))
	}, 5*time.Second, 5*time.Millisecond)
	for _, conn := range c.conns {
		conn.block.Store(2000)
	}
	latest := func(provider string) int64 {
		obs, _ := c.GetObservation(c.url(t, provider))
		return obs.LatestBlock
	}
	require.Eventually(t, func() bool { return latest("p1") == 2000 && latest("b1") == 2000 }, 5*time.Second, 5*time.Millisecond)
	require.Never(t, func() bool { return latest("b2") != 1000 || latest("b3") != 1000 }, 300*time.Millisecond, 20*time.Millisecond)

	c.NoteProviderUse("b2", time.Now())
	require.Eventually(t, func() bool { return latest("b2") == 2000 }, 5*time.Second, 5*time.Millisecond, "polled again once in use")
	require.False(t, c.ReadingPredatesPark(c.url(t, "b2")))
}

// TestParkGate_IdleChainIsIdleModes: while the whole chain is idle, idle mode paces every url and
// parking marks nothing.
func TestParkGate_IdleChainIsIdleModes(t *testing.T) {
	c := newParkChain(t, 100*time.Millisecond, MinIdleAfter)
	c.forceIdleForTest(2 * MinIdleAfter)
	c.quiet(t)
	require.Eventually(t, func() bool { return len(c.events.snapshot()) >= 8 }, 5*time.Second, 5*time.Millisecond)
	require.NotContains(t, c.events.snapshot(), metrics.TrackerGateSkipSourceParked)
}

// TestReadingPredatesPark_EndsWithEvidence: an answer ends it, whoever got it, and so do two failed
// polls in a row. One failed poll does not: it can be a blip, and the block it would judge the
// backup by is as old as the heartbeat.
func TestReadingPredatesPark_EndsWithEvidence(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	url := c.url(t, "b2")
	mark := func() {
		t.Helper()
		require.True(t, c.parkGate(url, time.Now(), 0))
	}
	gen, ok := c.ObservationGeneration(url)
	require.True(t, ok)

	mark()
	_, _, err := c.PollNow(t.Context(), url)
	require.NoError(t, err)
	require.False(t, c.ReadingPredatesPark(url), "an answered poll")

	mark()
	c.RecordRelayObservation(url, gen, 1001, time.Now())
	require.False(t, c.ReadingPredatesPark(url), "a relay's block")

	mark()
	c.recordPeerObservation(url, gen, 1002, time.Now())
	require.False(t, c.ReadingPredatesPark(url), "another pod's poll")

	mark()
	c.conns["b2"].fail.Store(true)
	_, _, err = c.PollNow(t.Context(), url)
	require.Error(t, err)
	require.True(t, c.ReadingPredatesPark(url), "one failed poll")
	_, _, err = c.PollNow(t.Context(), url)
	require.Error(t, err)
	require.False(t, c.ReadingPredatesPark(url), "two in a row")
}

// TestCheckParked: requests that pick a parked backup together share one poll, and its answer is the
// url's reading.
func TestCheckParked(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	url := c.url(t, "b2")
	require.Nil(t, c.CheckParked(url, time.Now()), "the reading is current: nothing to check")
	require.True(t, c.parkGate(url, time.Now(), 0))

	conn := c.conns["b2"]
	conn.block.Store(2000)
	conn.delayNanos.Store(int64(200 * time.Millisecond))
	first := c.CheckParked(url, time.Now())
	require.NotNil(t, first)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if check := c.CheckParked(url, time.Now()); check != first {
				t.Error("a request started a second poll")
			}
		}()
	}
	wg.Wait()
	<-first.Done()
	require.Equal(t, metrics.ParkedCheckAnswered, first.Result())
	obs, _ := c.GetObservation(url)
	require.Equal(t, int64(2000), obs.LatestBlock)
	require.Nil(t, c.CheckParked(url, time.Now()), "current again")

	require.True(t, c.parkGate(url, time.Now(), 0))
	conn.delayNanos.Store(0)
	conn.fail.Store(true)
	failed := c.CheckParked(url, time.Now())
	<-failed.Done()
	require.Equal(t, metrics.ParkedCheckFailed, failed.Result())
	require.NotNil(t, c.CheckParked(url, time.Now()), "still no reading: the next request polls again")
}

// TestCheckParked_RateLimited: a url held off after a rate limit is not polled, and its old reading
// stays no evidence against it.
func TestCheckParked_RateLimited(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	url := c.url(t, "b2")
	holdoff.Shared.RecordRateLimit(url, url, 0)
	t.Cleanup(func() { holdoff.Shared.RecordAnswer(url, url) })
	require.True(t, c.parkGate(url, time.Now(), 0))
	check := c.CheckParked(url, time.Now())
	<-check.Done()
	require.Equal(t, metrics.ParkedCheckRateLimited, check.Result())
	require.True(t, c.ReadingPredatesPark(url))
}

// TestUpdateParking_ForgetsAURLThatLeft: a url dropped from the config leaves no state behind.
func TestUpdateParking_ForgetsAURLThatLeft(t *testing.T) {
	c := newParkChain(t, time.Minute, 0)
	c.quiet(t)
	url := c.url(t, "b3")
	require.True(t, c.parkGate(url, time.Now(), 0))
	delete(c.conns, "b3")
	c.plan(t, time.Now())
	require.False(t, c.ReadingPredatesPark(url))
	require.False(t, c.IsParked(url, time.Now()))
}
