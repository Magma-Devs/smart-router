package holdoff

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A vendor's per-second quota answers a burst with many 429s inside one window. Each used to add
// a strike, so seven 429s in one second escalated a 30 s hold-off to the 30-minute cap
// (MAG-4386, measured on QuickNode: 28 real 429s in ~2 s held the url off for 31-35 min). A 429
// that lands while the url is already held off adds nothing: the burst is one strike, and the
// hold-off still ends when the first one said.
func TestBurstWithinOneHoldoffIsOneStrike(t *testing.T) {
	r, now := newTestRegistry(t0)

	first := r.RecordRateLimit("vendor", "u", 0)
	require.Equal(t, InitialHoldoff, first)

	for i := 1; i < 7; i++ {
		*now = t0.Add(time.Duration(i) * 100 * time.Millisecond)
		remaining := r.RecordRateLimit("vendor", "u", 0)
		require.Equal(t, t0.Add(InitialHoldoff).Sub(*now), remaining,
			"429 #%d inside the window reports what is left of the hold-off, not a new one", i+1)
	}
	require.Equal(t, t0.Add(InitialHoldoff), r.ReadyAt("vendor", "u"),
		"the burst did not move the end of the hold-off")

	// The window passes; the next 429 is the second strike, not the eighth.
	*now = t0.Add(InitialHoldoff + time.Second)
	require.Equal(t, 2*InitialHoldoff, r.RecordRateLimit("vendor", "u", 0))
}

// An upstream that asks for longer than what is left gets it, and that is still not a strike.
func TestLongerRetryAfterInsideTheWindowExtendsWithoutAStrike(t *testing.T) {
	r, now := newTestRegistry(t0)
	r.RecordRateLimit("vendor", "u", 0) // strike 1: 30 s

	*now = t0.Add(time.Second)
	require.Equal(t, 5*time.Minute, r.RecordRateLimit("vendor", "u", 5*time.Minute))
	require.Equal(t, t0.Add(time.Second+5*time.Minute), r.ReadyAt("vendor", "u"))

	// A shorter ask inside the window never shortens it.
	*now = t0.Add(2 * time.Second)
	require.Equal(t, 5*time.Minute-time.Second, r.RecordRateLimit("vendor", "u", time.Second))
	require.Equal(t, t0.Add(time.Second+5*time.Minute), r.ReadyAt("vendor", "u"))

	// Past it, the next 429 is the second strike: the extension did not count as one.
	*now = t0.Add(time.Second + 5*time.Minute + time.Second)
	require.Equal(t, 2*InitialHoldoff, r.RecordRateLimit("vendor", "u", 0))
}

// A 429 that changes nothing is not a recorded hold-off: the burst shows once on the
// recorded counter and once in the duration histogram, an extension shows as one more.
func TestMetrics_BurstRecordsOneHoldoff(t *testing.T) {
	r, now := newTestRegistry(t0)
	base := eventCount(t, "vendorBurst", eventRecorded)

	r.RecordRateLimit("vendorBurst", "u", 0)
	for i := 1; i < 7; i++ {
		*now = t0.Add(time.Duration(i) * 100 * time.Millisecond)
		r.RecordRateLimit("vendorBurst", "u", 0)
	}
	require.Equal(t, base+1, eventCount(t, "vendorBurst", eventRecorded))

	r.RecordRateLimit("vendorBurst", "u", 10*time.Minute)
	require.Equal(t, base+2, eventCount(t, "vendorBurst", eventRecorded), "an extension is a hold-off applied")
}

// The 429s that land inside a standing hold-off change nothing, but they are counted: they show
// how hard the vendor kept refusing while the router was already backing off (MAG-5061 item 6).
// 28 429s within one second are one hold-off and 27 suppressed, as Part I R-H's acceptance case
// says ({event="recorded"} +1, {event="suppressed"} +27). An extending Retry-After
// inside the window is one more arrival during it and one more recorded hold-off.
func TestMetrics_429sDuringAHoldoffAreCounted(t *testing.T) {
	r, now := newTestRegistry(t0)
	recorded := eventCount(t, "vendorPushback", eventRecorded)
	during := eventCount(t, "vendorPushback", eventSuppressed)

	for i := 0; i < 28; i++ {
		*now = t0.Add(time.Duration(i) * 35 * time.Millisecond) // 28 within 945 ms
		r.RecordRateLimit("vendorPushback", "u", 0)
	}
	require.Equal(t, recorded+1, eventCount(t, "vendorPushback", eventRecorded), "one hold-off")
	require.Equal(t, during+27, eventCount(t, "vendorPushback", eventSuppressed), "the 27 that arrived during it")
	require.Equal(t, t0.Add(InitialHoldoff), r.ReadyAt("vendorPushback", "u"), "counting does not move the hold-off")

	r.RecordRateLimit("vendorPushback", "u", 10*time.Minute)
	require.Equal(t, recorded+2, eventCount(t, "vendorPushback", eventRecorded), "an extension is a hold-off applied")
	require.Equal(t, during+28, eventCount(t, "vendorPushback", eventSuppressed), "and an arrival during the one it extends")

	// Past the hold-off, the next 429 starts a new one and is not an arrival during one.
	*now = r.ReadyAt("vendorPushback", "u").Add(time.Second)
	r.RecordRateLimit("vendorPushback", "u", 0)
	require.Equal(t, recorded+3, eventCount(t, "vendorPushback", eventRecorded))
	require.Equal(t, during+28, eventCount(t, "vendorPushback", eventSuppressed))
}

// A provider-wide escalation holds every url of the entry off, the urls that never answered 429
// themselves included (HeldOff, ReadyAt). A 429 from one of those arrives while its endpoint is
// already held off, so it is counted as suppressed too. What it does to the hold-off is
// unchanged: the url had no hold-off of its own, so the 429 starts one, a recorded hold-off as
// before (MAG-5061 item 6).
func TestMetrics_429DuringAProviderEscalationIsCounted(t *testing.T) {
	r, now := newTestRegistry(t0)
	recorded := eventCount(t, "vendorEscalated", eventRecorded)
	during := eventCount(t, "vendorEscalated", eventSuppressed)

	r.RecordRateLimit("vendorEscalated", "a", 0)
	*now = t0.Add(time.Second)
	r.RecordRateLimit("vendorEscalated", "b", 0)
	require.True(t, r.HeldOff("vendorEscalated", "c"), "two held urls escalate to the provider entry")
	require.Equal(t, during, eventCount(t, "vendorEscalated", eventSuppressed), "neither 429 arrived during a hold-off")

	*now = t0.Add(2 * time.Second)
	r.RecordRateLimit("vendorEscalated", "c", 0)
	require.Equal(t, during+1, eventCount(t, "vendorEscalated", eventSuppressed), "c was held off by the escalation when its 429 arrived")
	require.Equal(t, recorded+3, eventCount(t, "vendorEscalated", eventRecorded), "c's own hold-off is recorded, as before")
	require.Equal(t, t0.Add(2*time.Second+InitialHoldoff), r.ReadyAt("vendorEscalated", "c"), "counting does not move the hold-off")

	// Once an answer drops the escalation, a 429 from a url with no hold-off of its own is not one.
	r.RecordAnswer("vendorEscalated", "a")
	r.RecordAnswer("vendorEscalated", "b")
	r.RecordAnswer("vendorEscalated", "c")
	*now = t0.Add(3 * time.Second)
	r.RecordRateLimit("vendorEscalated", "d", 0)
	require.Equal(t, during+1, eventCount(t, "vendorEscalated", eventSuppressed))
}
