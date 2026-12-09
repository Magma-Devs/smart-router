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
// themselves included (HeldOff, ReadyAt). A 429 from one of those arrives while the provider is
// already paused, so Part I R-H applies to it as to any other: "C4 replies that arrive while the
// provider is already paused add no strike and do not restart or extend the pause. They are
// counted (smartrouter_rate_limit_holdoffs_total{event="suppressed"}), not punished." Main gave
// such a url a strike and a hold-off of its own (MAG-5061 item 6).
func TestRH_A429DuringAProviderEscalationIsSuppressed(t *testing.T) {
	r, now := newTestRegistry(t0)
	recorded := eventCount(t, "vendorEscalated", eventRecorded)
	suppressed := eventCount(t, "vendorEscalated", eventSuppressed)

	r.RecordRateLimit("vendorEscalated", "a", 0)
	*now = t0.Add(time.Second)
	r.RecordRateLimit("vendorEscalated", "b", 0)
	escalationEnd := t0.Add(time.Second + InitialHoldoff)
	require.Equal(t, escalationEnd, r.ReadyAt("vendorEscalated", "c"), "two held urls escalate to the provider entry")
	require.Equal(t, suppressed, eventCount(t, "vendorEscalated", eventSuppressed), "neither 429 arrived during a pause")

	*now = t0.Add(2 * time.Second)
	held := r.RecordRateLimit("vendorEscalated", "c", 0)
	require.Equal(t, suppressed+1, eventCount(t, "vendorEscalated", eventSuppressed), "c was paused by the escalation when its 429 arrived")
	require.Equal(t, recorded+2, eventCount(t, "vendorEscalated", eventRecorded), "no hold-off of c's own is recorded")
	require.Equal(t, escalationEnd.Sub(*now), held, "the return is what is left of the pause")
	require.Equal(t, escalationEnd, r.ReadyAt("vendorEscalated", "c"), "the pause neither restarts nor extends")

	// Past the escalation c is free, and its next 429 is its first hold-off: the suppressed one
	// added no strike.
	*now = escalationEnd.Add(time.Second)
	require.False(t, r.HeldOff("vendorEscalated", "c"))
	require.Equal(t, InitialHoldoff, r.RecordRateLimit("vendorEscalated", "c", 0), "no strike from the suppressed 429")
}

// R-H's one exception: a Retry-After longer than the remaining pause extends it, bounded at 1 h, and
// the extension is recorded ("an extension by Retry-After is recorded"). It still adds no strike, and
// it holds during an escalation as during the url's own hold-off.
func TestRH_ALongerRetryAfterDuringAnEscalationExtendsThePause(t *testing.T) {
	r, now := newTestRegistry(t0)
	recorded := eventCount(t, "vendorEscalatedRA", eventRecorded)
	suppressed := eventCount(t, "vendorEscalatedRA", eventSuppressed)

	r.RecordRateLimit("vendorEscalatedRA", "a", 0)
	r.RecordRateLimit("vendorEscalatedRA", "b", 0)
	*now = t0.Add(time.Second)
	held := r.RecordRateLimit("vendorEscalatedRA", "c", 5*time.Minute)
	require.Equal(t, 5*time.Minute, held)
	require.Equal(t, suppressed+1, eventCount(t, "vendorEscalatedRA", eventSuppressed))
	require.Equal(t, recorded+3, eventCount(t, "vendorEscalatedRA", eventRecorded), "the extension is recorded")
	require.Equal(t, t0.Add(time.Second+5*time.Minute), r.ReadyAt("vendorEscalatedRA", "c"))

	// An ask past the 1 h bound is held to it.
	*now = t0.Add(2 * time.Second)
	require.Equal(t, maxUpstreamHoldoff, r.RecordRateLimit("vendorEscalatedRA", "d", 3*time.Hour))

	// Past c's extended pause, c's next 429 is its first hold-off: the extension was no strike.
	*now = t0.Add(time.Second + 5*time.Minute + time.Second)
	r.RecordAnswer("vendorEscalatedRA", "d") // drops the escalation d's hour kept up
	require.Equal(t, InitialHoldoff, r.RecordRateLimit("vendorEscalatedRA", "c", 0))
}

// Retry-After stays the url's floor inside an escalation (MAG-5061 round 4): a 429 whose ask is shorter
// than the escalation is suppressed and recorded nothing, but it moves the url's own hold-off to the ask.
// A sibling's answer drops the escalation (RecordAnswer), and the url stays held to the vendor's wait,
// as on main. Whether the url had a shorter hold-off of its own or none, it is held to the ask, with no
// strike: the next 429 past the ask is the url's next step, not a doubling for the suppressed one.
func TestRH_ARetryAfterInsideAnEscalationStaysTheURLsFloorAfterItClears(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ownFirst bool // c took a 30 s hold-off of its own before the escalation
		next     time.Duration
	}{
		{"no hold-off of its own", false, InitialHoldoff},
		{"a shorter hold-off of its own", true, 2 * InitialHoldoff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := "vendorFloor/" + tc.name
			r, now := newTestRegistry(t0)
			if tc.ownFirst {
				require.Equal(t, InitialHoldoff, r.RecordRateLimit(provider, "c", 0))
			}
			r.RecordRateLimit(provider, "a", 5*time.Minute)
			r.RecordRateLimit(provider, "b", 5*time.Minute)
			require.True(t, r.HeldOff(provider, "c"))
			recorded := eventCount(t, provider, eventRecorded)
			suppressed := eventCount(t, provider, eventSuppressed)

			*now = t0.Add(time.Second)
			require.Equal(t, 5*time.Minute-time.Second, r.RecordRateLimit(provider, "c", 2*time.Minute), "the escalation is the longer pause")
			require.Equal(t, suppressed+1, eventCount(t, provider, eventSuppressed))
			require.Equal(t, recorded, eventCount(t, provider, eventRecorded), "the ask does not extend the pause")

			*now = t0.Add(2 * time.Second)
			r.RecordAnswer(provider, "b") // drops the escalation
			*now = t0.Add(10 * time.Second)
			require.True(t, r.HeldOff(provider, "c"), "held to the vendor's ask after the escalation cleared")
			require.Equal(t, t0.Add(time.Second+2*time.Minute), r.ReadyAt(provider, "c"))

			// a answers too, so c's next 429 meets no second held url and no new escalation.
			r.RecordAnswer(provider, "a")
			*now = t0.Add(time.Second + 2*time.Minute + time.Second)
			require.False(t, r.HeldOff(provider, "c"))
			require.Equal(t, tc.next, r.RecordRateLimit(provider, "c", 0), "the suppressed 429 added no strike")
		})
	}
}

// Part I R-H's acceptance case: "Given a provider answers 28 × 429 within one second, When the router
// records them, Then one 30 s pause, no strike; smartrouter_rate_limit_holdoffs_total{event="recorded"}
// +1, {event="suppressed"} +27". The registry has no strike event (the rulebook's {event="strike"} +0 is
// not on main); no strike shows as the next pause: the first reply after the pause ends is a 429 again,
// and that is the first doubling, 60 s ("Given the first reply after the pause ends is a 429 again,
// Then strike 1 (the first doubling) and a 60 s pause").
func TestRH_Acceptance_28429sInOneSecondAreOnePauseAndNoStrike(t *testing.T) {
	r, now := newTestRegistry(t0)
	recorded := eventCount(t, "vendorRH", eventRecorded)
	suppressed := eventCount(t, "vendorRH", eventSuppressed)
	for i := 0; i < 28; i++ {
		*now = t0.Add(time.Duration(i) * 35 * time.Millisecond)
		r.RecordRateLimit("vendorRH", "u", 0)
	}
	require.Equal(t, recorded+1, eventCount(t, "vendorRH", eventRecorded))
	require.Equal(t, suppressed+27, eventCount(t, "vendorRH", eventSuppressed))
	require.Equal(t, t0.Add(InitialHoldoff), r.ReadyAt("vendorRH", "u"), "one 30 s pause")

	*now = t0.Add(InitialHoldoff + time.Millisecond)
	require.Equal(t, 2*InitialHoldoff, r.RecordRateLimit("vendorRH", "u", 0), "the first doubling: the burst added no strike")
}
