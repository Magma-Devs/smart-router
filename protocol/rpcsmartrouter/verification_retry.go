package rpcsmartrouter

import (
	"context"
	"math/rand"
	"slices"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// Verification retries (MAG-3950): each check a provider is failing is retried on its
// own backoff rather than at a fixed interval or the next epoch, and a retry re-runs
// only the checks that are due.
const (
	defaultVerificationRetryDelay    = 30 * time.Second
	defaultVerificationRetryMaxDelay = 15 * time.Minute
	// verificationRetryJitter extends each wait by up to +20%, as the rate-limit
	// hold-off does, so routers that lost the same vendor do not retry it in step.
	verificationRetryJitter = 0.2
)

// VerificationRetryDelay is how long a check a provider is failing waits for its first
// retry. Every pass that still finds it failing doubles the wait, up to
// VerificationRetryMaxDelay; a pass that finds it passing clears it. Flag-bound
// (--verification-retry-delay); tests shorten it. A chain's retry schedule reads it once,
// when the schedule is made (retryIntervals).
var VerificationRetryDelay = defaultVerificationRetryDelay

// VerificationRetryMaxDelay caps the doubling (--verification-retry-max-delay). The
// periodic re-verifier passes at the same cadence by default, and a pass of either counts
// as an attempt, so at the cap a failing check is re-run about once an interval.
var VerificationRetryMaxDelay = defaultVerificationRetryMaxDelay

// retryIntervals is the waits a chain's verification retries run on: a failing check's
// own backoff (VerificationRetryDelay doubling to VerificationRetryMaxDelay) and the dark
// cadence (retryDarkBaseInterval backing off to retryMaxInterval). A schedule reads them
// once, when it is made, and its retry loop and the retries that loop starts read the
// schedule's copy, never the variables (MAG-6224). That loop runs in a goroutine
// nothing waits for, so a read of a variable from there can come after the test that
// shortened it has set it back, and the race detector fails the test for it.
type retryIntervals struct {
	delay, maxDelay   time.Duration
	darkBase, darkMax time.Duration
}

// currentRetryIntervals reads the retry intervals as they are set now.
func currentRetryIntervals() retryIntervals {
	return retryIntervals{
		delay:    VerificationRetryDelay,
		maxDelay: VerificationRetryMaxDelay,
		darkBase: retryDarkBaseInterval,
		darkMax:  retryMaxInterval,
	}
}

// delayFor is the wait after the attempts-th pass in a row that found a check failing:
// delay, doubled for each pass after the first, capped at maxDelay, then extended by
// jitter (0 to 1) times 20%.
func (r retryIntervals) delayFor(attempts int, jitter float64) time.Duration {
	delay := r.delay
	if delay <= 0 {
		delay = defaultVerificationRetryDelay
	}
	ceiling := max(r.maxDelay, delay)
	for i := 1; i < attempts && delay < ceiling; i++ {
		delay *= 2
	}
	delay = min(delay, ceiling)
	return delay + time.Duration(jitter*verificationRetryJitter*float64(delay))
}

// retrySchedule is one chain's pending verification retries, one entry per provider,
// tier and failing check: each check waits on its own backoff, and a retry re-runs only
// the checks that are due (MAG-4505 C4). Its own lock, not the router's: the retry loop
// reads it while it sleeps. A caller that holds the router lock may take it, never the
// other way round.
type retrySchedule struct {
	mu      sync.Mutex
	entries map[retryEntryKey]*retryEntry
	// running is the providers whose retry is in flight (begin, finish). The loop starts
	// no other retry of one until it ends, so no provider is probed by two retries at
	// once (MAG-5727). True when its checks were asked to be brought forward while it
	// ran: finish reports that, for the retry's caller to do once the retry has moved
	// them.
	running map[retryProvider]bool
	// dark is the chain's dark cadence while it serves nothing, for /debug/verification
	// (MAG-5728). The entries do not move meanwhile: dark passes count as no attempt.
	dark darkCadence
	// wake is signalled whenever an entry is added or brought forward, or a retry ends, so
	// a sleeping loop re-reads the earliest due time instead of sleeping past it.
	wake   chan struct{}
	now    func() time.Time
	jitter func() float64
	// intervals is the retry intervals as they were when the schedule was made. It never
	// changes, so it is read without the lock.
	intervals retryIntervals
}

// darkCadence is a dark chain's verification cadence: since when it has served nothing,
// how many dark passes have started since, and when the next one starts, the zero time
// while one is in progress. The zero value is a chain that is not dark.
type darkCadence struct {
	since  time.Time
	passes int
	next   time.Time
}

// darkNext records that the chain is dark and that its next dark pass starts at next.
func (s *retrySchedule) darkNext(next time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dark.since.IsZero() {
		s.dark.since = s.now()
	}
	s.dark.next = next
}

// darkPassStarted records that a dark pass started.
func (s *retrySchedule) darkPassStarted() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dark.since.IsZero() {
		s.dark.since = s.now()
	}
	s.dark.passes++
	s.dark.next = time.Time{}
}

// clearDark records that the chain serves again.
func (s *retrySchedule) clearDark() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dark = darkCadence{}
}

// darkState is the chain's dark cadence, false when it is not dark.
func (s *retrySchedule) darkState() (darkCadence, bool) {
	if s == nil {
		return darkCadence{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dark, !s.dark.since.IsZero()
}

// retryProvider is one provider on the schedule.
type retryProvider struct {
	tier reverifyTier
	name string
}

// retryEntryKey is one provider's check on the schedule. The whole pass (the zero
// CheckID) stands for a failure no single check owns: a provider whose pass gave no
// verdicts to read. A url that could not be dialed has an entry of its own, its dial
// (CheckConnect), so its retry dials that url alone.
type retryEntryKey struct {
	tier  reverifyTier
	name  string
	check chainlib.CheckID
}

// retryEntry is one check's place on the schedule.
type retryEntry struct {
	retryEntryKey
	// attempts is how many passes in a row have found the check failing.
	attempts int
	// since is when it started failing; due is when it is next retried.
	since, due time.Time
}

func newRetrySchedule() *retrySchedule {
	return &retrySchedule{
		entries: map[retryEntryKey]*retryEntry{},
		running: map[retryProvider]bool{},
		wake:    make(chan struct{}, 1),
		now:     time.Now,
		jitter:  rand.Float64,
		// Read here, in the goroutine that makes the schedule, not by its loop: see
		// retryIntervals.
		intervals: currentRetryIntervals(),
	}
}

func retryKey(tier reverifyTier, name string) string { return tier.String() + "|" + name }

// reconcile moves a provider's checks on the schedule after a pass that ran the checks
// in ran, all of them when ran is nil, and found the checks in failing failing.
//
// A check the pass ran that still fails waits longer (attempts doubles its delay), and
// one it ran that passes leaves the schedule. A failing check the pass did not run kept
// its verdict from an earlier pass and keeps its place; one not on the schedule yet
// joins it. With count false, a pass that ran everything does not push back the checks
// already waiting: the dark-chain passes do not count as attempts. No check is retried
// before notBefore, when a rate-limit hold-off ends.
//
// The checks a pass reschedules share one jitter, so the checks that failed together
// stay due together and are retried in one pass, until their attempts part.
func (s *retrySchedule) reconcile(tier reverifyTier, name string, ran, failing []chainlib.CheckID, notBefore time.Time, count bool) {
	if s == nil {
		return
	}
	if slices.ContainsFunc(ran, chainlib.CheckID.WholePass) {
		ran = nil // the whole pass ran every check
	}
	s.mu.Lock()
	now, jitter := s.now(), s.jitter()
	schedule := func(check chainlib.CheckID, again bool) {
		key := retryEntryKey{tier: tier, name: name, check: check}
		entry := s.entries[key]
		if entry != nil && !again {
			return
		}
		if entry == nil {
			entry = &retryEntry{retryEntryKey: key, since: now}
			s.entries[key] = entry
		}
		entry.attempts++
		entry.due = now.Add(s.intervals.delayFor(entry.attempts, jitter))
		if notBefore.After(entry.due) {
			entry.due = notBefore
		}
	}
	for key := range s.entries {
		if key.tier != tier || key.name != name || slices.Contains(failing, key.check) {
			continue
		}
		if ran == nil || slices.Contains(ran, key.check) {
			delete(s.entries, key)
		}
	}
	for _, check := range failing {
		schedule(check, (ran == nil && count) || slices.Contains(ran, check))
	}
	s.mu.Unlock()
	s.signal()
}

// postpone pushes back a provider's checks in ran, all of them when ran is nil, after a
// pass a rate limit kept from answering: each counts an attempt, and none is retried
// before notBefore. A provider with nothing on the schedule joins it with the whole pass.
func (s *retrySchedule) postpone(tier reverifyTier, name string, ran []chainlib.CheckID, notBefore time.Time) {
	if s == nil {
		return
	}
	checks := ran
	if len(checks) == 0 || slices.ContainsFunc(checks, chainlib.CheckID.WholePass) {
		checks = s.checksOf(tier, name)
	}
	if len(checks) == 0 {
		checks = []chainlib.CheckID{{}}
	}
	s.reconcile(tier, name, checks, checks, notBefore, true)
}

// checksOf lists a provider's checks on the schedule.
func (s *retrySchedule) checksOf(tier reverifyTier, name string) []chainlib.CheckID {
	s.mu.Lock()
	defer s.mu.Unlock()
	var checks []chainlib.CheckID
	for key := range s.entries {
		if key.tier == tier && key.name == name {
			checks = append(checks, key.check)
		}
	}
	return checks
}

// ensure puts a provider on the schedule with the whole pass, due now, unless it has a
// check on it already or its retry is in flight: that retry puts back what still fails.
func (s *retrySchedule) ensure(tier reverifyTier, name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if _, running := s.running[retryProvider{tier: tier, name: name}]; running {
		s.mu.Unlock()
		return
	}
	for key := range s.entries {
		if key.tier == tier && key.name == name {
			s.mu.Unlock()
			return
		}
	}
	now := s.now()
	key := retryEntryKey{tier: tier, name: name}
	s.entries[key] = &retryEntry{retryEntryKey: key, since: now, due: now}
	s.mu.Unlock()
	s.signal()
}

// bringForward makes every check of a provider due now, or puts the provider on the schedule with
// the whole pass, due now, when it has none. Each still counts as an attempt when its pass runs.
// A provider whose retry is in flight is left to it: the retry may have probed before what
// brought its checks forward, and moving them is the last thing it does. finish reports
// the request, and the retry's caller brings them forward then if what asked for it
// still holds.
func (s *retrySchedule) bringForward(tier reverifyTier, name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if _, running := s.running[retryProvider{tier: tier, name: name}]; running {
		s.running[retryProvider{tier: tier, name: name}] = true
		s.mu.Unlock()
		return
	}
	now, found := s.now(), false
	for key, entry := range s.entries {
		if key.tier == tier && key.name == name {
			found = true
			entry.due = now
		}
	}
	s.mu.Unlock()
	if !found {
		s.ensure(tier, name)
		return
	}
	s.signal()
}

// forget drops every check of a provider.
func (s *retrySchedule) forget(tier reverifyTier, name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	for key := range s.entries {
		if key.tier == tier && key.name == name {
			delete(s.entries, key)
		}
	}
	s.mu.Unlock()
}

// begin marks a provider's retry in flight. Until finish, due and next leave out its
// checks, and ensure leaves it as it is.
func (s *retrySchedule) begin(tier reverifyTier, name string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.running[retryProvider{tier: tier, name: name}] = false
	s.mu.Unlock()
}

// finish marks a provider's retry ended, and wakes the loop: a check of the provider that
// came due while it ran waited for it. It reports whether the provider's checks were
// asked to be brought forward while it ran (bringForward).
func (s *retrySchedule) finish(tier reverifyTier, name string) (broughtForward bool) {
	if s == nil {
		return false
	}
	key := retryProvider{tier: tier, name: name}
	s.mu.Lock()
	broughtForward = s.running[key]
	delete(s.running, key)
	s.mu.Unlock()
	s.signal()
	return broughtForward
}

// notRunning is the providers of a tier whose retry is not in flight.
func (s *retrySchedule) notRunning(tier reverifyTier, providers []*routersession.RPCStaticProviderEndpoint) []*routersession.RPCStaticProviderEndpoint {
	if s == nil {
		return providers
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*routersession.RPCStaticProviderEndpoint
	for _, p := range providers {
		if _, running := s.running[retryProvider{tier: tier, name: p.Name}]; !running {
			out = append(out, p)
		}
	}
	return out
}

// anyRunning reports whether any of the providers has its retry in flight.
func (s *retrySchedule) anyRunning(providers []retryProvider) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range providers {
		if _, running := s.running[p]; running {
			return true
		}
	}
	return false
}

// due lists, per tier and provider, the checks whose retry is due, but none of a provider
// whose retry is in flight.
func (s *retrySchedule) due() dueChecks {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	out := dueChecks{}
	for key, entry := range s.entries {
		if _, running := s.running[retryProvider{tier: key.tier, name: key.name}]; running || entry.due.After(now) {
			continue
		}
		if out[key.tier] == nil {
			out[key.tier] = map[string][]chainlib.CheckID{}
		}
		out[key.tier][key.name] = append(out[key.tier][key.name], key.check)
	}
	return out
}

// dueChecks is, per tier and provider, the checks whose retry is due.
type dueChecks map[reverifyTier]map[string][]chainlib.CheckID

// of is one tier's due checks by provider, nil when none is due.
func (d dueChecks) of(tier reverifyTier) map[string][]chainlib.CheckID { return d[tier] }

// next is how long until the earliest retry is due, and false when nothing is pending.
// A provider whose retry is in flight has nothing pending until it ends.
func (s *retrySchedule) next() (time.Duration, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var earliest time.Time
	for key, entry := range s.entries {
		if _, running := s.running[retryProvider{tier: key.tier, name: key.name}]; running {
			continue
		}
		if earliest.IsZero() || entry.due.Before(earliest) {
			earliest = entry.due
		}
	}
	if earliest.IsZero() {
		return 0, false
	}
	return max(0, earliest.Sub(s.now())), true
}

// snapshot copies the schedule, for the debug endpoint.
func (s *retrySchedule) snapshot() []retryEntry {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]retryEntry, 0, len(s.entries))
	for _, entry := range s.entries {
		out = append(out, *entry)
	}
	return out
}

func (s *retrySchedule) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// heldOffUntil is when the first of a provider's dialed urls (reverifyNodeUrls) comes out of its rate-limit
// hold-off, the zero time when one is not held off. A retry is never sent before it: a
// pass asks only the urls that are not held (MAG-4733), and skips a provider whose every
// url is.
func heldOffUntil(registry *holdoff.Registry, p *routersession.RPCStaticProviderEndpoint, chainParser chainlib.ChainParser) time.Time {
	if registry == nil {
		registry = holdoff.Shared
	}
	var first time.Time
	for _, entry := range holdoffEntries(holdoff.ProviderKey(p.ChainID, p.ApiInterface, p.Name), p, chainParser) {
		ready := registry.ReadyAt(entry.provider, entry.url)
		if ready.IsZero() {
			return time.Time{}
		}
		if first.IsZero() || ready.Before(first) {
			first = ready
		}
	}
	return first
}

// runVerificationRetries retries one chain's failing verifications for the life of the
// process (MAG-3950). Each check a provider is failing, in the pairing or out of it, is
// retried on its own backoff (retrySchedule), and a retry re-runs only the provider's
// checks that are due. While the chain has no url in rotation (servesNothing: nothing in
// the pairing, or only providers served by urls held for checks that decided nothing,
// MAG-6424), the whole failed list and those held-only providers are verified whole on the
// dark cadence instead: a dark chain cannot serve but from a route's last url, if at all,
// so every second of delay is downtime, and those passes do not push a check's own retry
// back.
//
// Each provider's retry runs on its own and applies its own verdicts (MAG-5727): it starts
// when its checks are due, whatever another provider's retry on the chain is doing, and a
// provider that passes is readmitted when its own probe ends. An upstream that holds the
// request holds only its own provider's retry, up to the check deadline. A provider has
// one retry in flight at most: a check of it that comes due meanwhile waits for that one
// to end. At most SpecReVerifyConcurrency of the chain's retries probe at once, as in the
// batches they replace, so retries whose upstreams hold the request delay the others
// only once they hold every slot. Each still waits for a full pass in flight on the chain
// (lockBetweenFullPasses). A dark pass starts a whole retry of each provider out of the
// pairing, and of each held-only one in it, the same way, but of none whose retry is in
// flight, and the next one starts once they have all ended, as when the loop ran the pass
// itself.
//
// It runs from boot whether or not boot had failures, so a provider the epoch demotes
// later is retried too; the loop it replaces ran only after a boot with failures and
// stopped once its lists were empty. It returns once its context has ended and the
// retries it started have returned.
func (rpsr *RPCSmartRouter) runVerificationRetries(
	ctx context.Context,
	chainKey string,
	chainParser chainlib.ChainParser,
	rpcEndpoint *routersession.RPCEndpoint,
	convertProvidersToSessions func([]*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ConsumerSessionsWithProvider,
) {
	schedule := rpsr.retryScheduleFor(chainKey)
	if schedule == nil {
		// A chain whose inputs are not registered (unit tests) keeps its own.
		schedule = newRetrySchedule()
	}
	// A url held for want of a method definition is verified again as soon as the chain's store
	// gains one (MAG-5134), not on the held check's own backoff (30 s, doubling to 15 min): at boot
	// verification runs before any connection exists, so a url whose node gives no definition is
	// held even when a sibling's does, and the sibling's connection adds it only once built.
	gained := chainlib.GrpcChainDescriptors(chainParser).Gained()
	slots := make(chan struct{}, max(1, SpecReVerifyConcurrency))
	var retries sync.WaitGroup
	defer retries.Wait()
	// start runs one provider's retry of its checks in due, its whole pass when due names
	// none: out of the pairing, in it, or both one after the other, as the batch did for a
	// provider a full pass moved between the two lists while the loop read them.
	start := func(tier reverifyTier, p *routersession.RPCStaticProviderEndpoint, outOfPairing, paired bool, due dueChecks, countAttempt bool) {
		only := dueChecks{tier: {p.Name: due[tier][p.Name]}}
		static, backup := []*routersession.RPCStaticProviderEndpoint{p}, []*routersession.RPCStaticProviderEndpoint(nil)
		if tier == reverifyTierBackup {
			static, backup = nil, static
		}
		schedule.begin(tier, p.Name)
		retries.Add(1)
		go func() {
			defer retries.Done()
			defer func() {
				// A bring-forward asked for while it ran is done now if what asked for it
				// still holds, as bringForwardHeld does after a batch: the retry may have
				// found the definition it was waiting for.
				if schedule.finish(tier, p.Name) && rpsr.awaitsDefinition(chainKey, p) {
					schedule.bringForward(tier, p.Name)
				}
			}()
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-slots }()
			if outOfPairing {
				rpsr.retryOutOfPairing(ctx, chainKey, chainParser, rpcEndpoint, convertProvidersToSessions, static, backup, only, countAttempt)
			}
			if paired {
				rpsr.retryPaired(ctx, chainKey, static, backup, only, countAttempt)
			}
		}()
	}
	darkBase, darkMax := schedule.intervals.darkBase, schedule.intervals.darkMax
	darkBackoff := darkBase
	// darkPass is the providers the dark pass in progress started. It has ended once none
	// of them is in flight, and the next one starts darkBackoff later, at darkAt.
	var darkPass []retryProvider
	var darkAt time.Time
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		dark, waiting, wait, pending := rpsr.nextVerificationRetry(chainKey, schedule)
		idle := !pending
		switch {
		case !dark:
			// The chain serves: a later dark spell starts its cadence over, its first pass a
			// base dark backoff after it went dark, not after the backoff this one doubled to.
			darkPass, darkAt, darkBackoff = nil, time.Time{}, darkBase
			schedule.clearDark()
		case schedule.anyRunning(darkPass):
			idle = true
		default:
			if len(darkPass) > 0 || darkAt.IsZero() {
				darkPass, darkAt = nil, time.Now().Add(darkBackoff)
			}
			schedule.darkNext(darkAt)
			// A provider whose own retry is in flight is left to it: with every one in
			// flight, the loop waits for one to end.
			wait, idle = max(0, time.Until(darkAt)), waiting == 0
		}
		var fire <-chan time.Time
		if !idle {
			timer.Reset(wait)
			fire = timer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-schedule.wake:
			timer.Stop()
			continue
		case <-gained:
			timer.Stop()
			if !definitionsSettled(ctx, gained) {
				return
			}
			rpsr.bringForwardHeld(chainKey, schedule)
			continue
		case <-fire:
		}
		if dark {
			// Each provider out of the pairing, and each one in it served only by held urls, is
			// verified whole, and the pass does not push a check's own retry back. The pass is
			// recorded before its retries start, so /debug/verification never shows one of them
			// probing in a pass it has not counted.
			static, backup := rpsr.failedProvidersOf(chainKey, nil)
			heldStatic, heldBackup := rpsr.heldOnlyProvidersOf(chainKey)
			type darkRetry struct {
				tier                 reverifyTier
				p                    *routersession.RPCStaticProviderEndpoint
				outOfPairing, paired bool
			}
			var pass []darkRetry
			for _, tier := range []struct {
				tier      reverifyTier
				out, held []*routersession.RPCStaticProviderEndpoint
			}{{reverifyTierStatic, static, heldStatic}, {reverifyTierBackup, backup, heldBackup}} {
				for _, p := range schedule.notRunning(tier.tier, tier.out) {
					pass = append(pass, darkRetry{tier: tier.tier, p: p, outOfPairing: true, paired: slices.ContainsFunc(tier.held, sameName(p))})
				}
				for _, p := range schedule.notRunning(tier.tier, tier.held) {
					if !slices.ContainsFunc(tier.out, sameName(p)) {
						pass = append(pass, darkRetry{tier: tier.tier, p: p, paired: true})
					}
				}
			}
			if len(pass) > 0 {
				darkBackoff = min(2*darkBackoff, darkMax)
				schedule.darkPassStarted()
			}
			for _, r := range pass {
				start(r.tier, r.p, r.outOfPairing, r.paired, nil, false)
				darkPass = append(darkPass, retryProvider{tier: r.tier, name: r.p.Name})
			}
			darkAt = time.Time{}
			continue
		}
		darkBackoff = darkBase
		due := schedule.due()
		static, backup := rpsr.failedProvidersOf(chainKey, due)
		pairedStatic, pairedBackup := rpsr.pairedProvidersOf(chainKey, due)
		// A due entry neither out of the pairing nor in it is not configured any more.
		for tier, names := range due {
			for name := range names {
				if !containsName(static, backup, tier, name) && !containsName(pairedStatic, pairedBackup, tier, name) {
					schedule.forget(tier, name)
				}
			}
		}
		for _, tier := range []struct {
			tier        reverifyTier
			out, paired []*routersession.RPCStaticProviderEndpoint
		}{{reverifyTierStatic, static, pairedStatic}, {reverifyTierBackup, backup, pairedBackup}} {
			for _, p := range tier.out {
				start(tier.tier, p, true, slices.ContainsFunc(tier.paired, sameName(p)), due, true)
			}
			for _, p := range tier.paired {
				if !slices.ContainsFunc(tier.out, sameName(p)) {
					start(tier.tier, p, false, true, due, true)
				}
			}
		}
	}
}

// sameName matches the providers named as p is.
func sameName(p *routersession.RPCStaticProviderEndpoint) func(*routersession.RPCStaticProviderEndpoint) bool {
	return func(q *routersession.RPCStaticProviderEndpoint) bool { return q.Name == p.Name }
}

// heldVerifySettle is how long the chain's store must gain nothing before its held urls are verified
// again: a connection's warm-up adds its node's services one by one, and one pass after they land
// costs the held node one check, where a pass per service would cost it one each. heldVerifySettleMax
// bounds the wait while services keep landing. Tests shorten both.
var (
	heldVerifySettle    = time.Second
	heldVerifySettleMax = 5 * time.Second
)

// definitionsSettled waits until gained has been quiet for heldVerifySettle, or until
// heldVerifySettleMax has passed. It is false when ctx ends first.
func definitionsSettled(ctx context.Context, gained <-chan struct{}) bool {
	quiet := time.NewTimer(heldVerifySettle)
	defer quiet.Stop()
	limit := time.NewTimer(heldVerifySettleMax)
	defer limit.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-gained:
			// Reset drops a firing not yet received (Go 1.23 timers).
			quiet.Reset(heldVerifySettle)
		case <-quiet.C:
			return true
		case <-limit.C:
			return true
		}
	}
}

// bringForwardHeld makes due now the checks of every provider of the chain a check of which could not
// run for want of a method definition, holding a url or refusing a url's add-on service
// (ProviderAdmission.AwaitsDefinition, MAG-5134), so a definition the chain's store gained is used
// on its next pass.
func (rpsr *RPCSmartRouter) bringForwardHeld(chainKey string, schedule *retrySchedule) {
	type heldProvider struct {
		tier reverifyTier
		name string
	}
	var held []heldProvider
	rpsr.mu.Lock()
	if inputs := rpsr.reverifyInputs[chainKey]; inputs != nil && inputs.admissionFor != nil {
		for _, tier := range []reverifyTier{reverifyTierStatic, reverifyTierBackup} {
			for _, p := range inputs.configuredFor(tier) {
				if inputs.admissionFor(p).AwaitsDefinition() {
					held = append(held, heldProvider{tier: tier, name: p.Name})
				}
			}
		}
	}
	rpsr.mu.Unlock()
	for _, p := range held {
		schedule.bringForward(p.tier, p.name)
	}
}

// awaitsDefinition reports whether a check of the provider could not run for want of a
// method definition (ProviderAdmission.AwaitsDefinition, MAG-5134), as bringForwardHeld
// reads it.
func (rpsr *RPCSmartRouter) awaitsDefinition(chainKey string, p *routersession.RPCStaticProviderEndpoint) bool {
	rpsr.mu.Lock()
	defer rpsr.mu.Unlock()
	inputs := rpsr.reverifyInputs[chainKey]
	return inputs != nil && inputs.admissionFor != nil && inputs.admissionFor(p).AwaitsDefinition()
}

// pairedProvidersOf is the configured providers in the due set that are in the pairing.
func (rpsr *RPCSmartRouter) pairedProvidersOf(chainKey string, due dueChecks) (static, backup []*routersession.RPCStaticProviderEndpoint) {
	rpsr.mu.Lock()
	defer rpsr.mu.Unlock()
	inputs := rpsr.reverifyInputs[chainKey]
	if inputs == nil {
		return nil, nil
	}
	pick := func(tier reverifyTier, sessions map[uint64]*routersession.ConsumerSessionsWithProvider) []*routersession.RPCStaticProviderEndpoint {
		active := byName(sessions)
		var out []*routersession.RPCStaticProviderEndpoint
		for _, p := range inputs.configuredFor(tier) {
			_, isDue := due[tier][p.Name]
			_, isActive := active[p.Name]
			if isDue && isActive {
				out = append(out, p)
			}
		}
		return out
	}
	return pick(reverifyTierStatic, rpsr.providerSessions[chainKey]), pick(reverifyTierBackup, rpsr.backupProviderSessions[chainKey])
}

// retryPaired re-verifies providers that serve with something failing — a refused
// service or url, a url on its first strike, a failed pass under the demote grace, urls
// held for checks that decided nothing — and applies the verdicts as the full pass does,
// without waiting for it. Each provider re-runs only its checks in due, and keeps its other
// verdicts; one due names no check of is verified whole (a dark pass). The probes run
// without the router lock, as the full pass's do: at a retry's cadence holding it
// would stall every chain behind one provider's timeout. The verdicts are
// applied under it (decideReverification), and the pairing is pushed only when it moved:
// UpdateAllProviders resets the session manager's per-epoch state. A retry waits for a
// full pass in flight on the chain, and drops its verdicts when one starts while it
// probes (lockBetweenFullPasses). With countAttempt false, a whole pass does not push back
// the checks already waiting, as a dark pass of a provider out of the pairing does not.
func (rpsr *RPCSmartRouter) retryPaired(ctx context.Context, chainKey string, static, backup []*routersession.RPCStaticProviderEndpoint, due dueChecks, countAttempt bool) {
	passes, ok := rpsr.lockBetweenFullPasses(ctx, chainKey)
	if !ok {
		return
	}
	inputs := rpsr.reverifyInputs[chainKey]
	var lastStatic, lastBackup map[string]chainlib.ProviderAdmission
	if inputs != nil {
		lastStatic, lastBackup = inputs.lastPassesOf(reverifyTierStatic, static), inputs.lastPassesOf(reverifyTierBackup, backup)
	}
	rpsr.mu.Unlock()
	if inputs == nil {
		return
	}
	reverifyCtx := withCheckRefusalSink(common.WithErrorSource(ctx, common.ErrorSourceReverify), rpsr.checkRefusalSink(chainKey))
	probedStatic := probeReverification(reverifyCtx, inputs, static, due.of(reverifyTierStatic), lastStatic)
	probedBackup := probeReverification(reverifyCtx, inputs, backup, due.of(reverifyTierBackup), lastBackup)

	rpsr.mu.Lock()
	if ctx.Err() != nil || inputs.fullPassSince(passes) {
		rpsr.mu.Unlock()
		return
	}
	epoch := rpsr.servingEpochLocked(chainKey)
	nextStatic, demotedStatic, promotedStatic := decideReverification(inputs, rpsr.providerSessions[chainKey], reverifyTierStatic, epoch, probedStatic, true, countAttempt)
	nextBackup, demotedBackup, promotedBackup := decideReverification(inputs, rpsr.backupProviderSessions[chainKey], reverifyTierBackup, epoch, probedBackup, true, countAttempt)
	// A provider a full pass demoted after the loop listed it as paired is promoted here
	// when its retry passes, and leaves the failed list as a full-pass promotion does.
	pruneRestoredFromFailed(rpsr.failedStaticProviders, chainKey, nameSet(promotedStatic))
	pruneRestoredFromFailed(rpsr.failedBackupProviders, chainKey, nameSet(promotedBackup))
	queueDemoted(&rpsr.failedStaticProviders, chainKey, inputs.configuredStatic, demotedStatic, promotedStatic)
	queueDemoted(&rpsr.failedBackupProviders, chainKey, inputs.configuredBackup, demotedBackup, promotedBackup)
	if len(demotedStatic)+len(demotedBackup)+len(promotedStatic)+len(promotedBackup) == 0 {
		// Nothing moved in the pairing; what a provider is failing may have.
		rpsr.publishVerificationFailedLocked(chainKey, inputs)
		rpsr.mu.Unlock()
		return
	}
	after, err := rpsr.commitPairingLocked(chainKey, epoch, nextStatic, nextBackup, slices.Concat(demotedStatic, demotedBackup))
	rpsr.mu.Unlock()
	if err != nil {
		utils.FormatWarning("retry: failed to update the pairing", err, utils.LogAttr("chainKey", chainKey))
	}
	after()
}

// lastPassesOf is, by name, the pass that failed each of these providers when it is the
// provider's last one: a provider still serving under the demote grace failed its last
// pass, and a retry keeps its verdicts from that pass, not from the older admission it
// serves on. Callers hold RPCSmartRouter.mu.
func (inputs *chainReverifyInputs) lastPassesOf(tier reverifyTier, providers []*routersession.RPCStaticProviderEndpoint) map[string]chainlib.ProviderAdmission {
	passes := map[string]chainlib.ProviderAdmission{}
	for _, p := range providers {
		if pass, ok := inputs.lastPass[retryKey(tier, p.Name)]; ok {
			passes[p.Name] = pass
		}
	}
	return passes
}

// lockBetweenFullPasses takes rpsr.mu once no full pass is in flight on the chain, and
// returns with it held and the count of passes started so far. A retry reads the
// verdicts it keeps under that hold, so it keeps the pass's, as it did when the pass held
// the lock across its probes (MAG-5318), and compares the count when it applies its own
// (fullPassSince). Only the chain's retries wait: the debug routes and the pass itself
// wait on no probe. ok is false, and the lock not held, when ctx ends first.
func (rpsr *RPCSmartRouter) lockBetweenFullPasses(ctx context.Context, chainKey string) (passes uint64, ok bool) {
	for {
		rpsr.mu.Lock()
		if ctx.Err() != nil {
			rpsr.mu.Unlock()
			return 0, false
		}
		inputs := rpsr.reverifyInputs[chainKey]
		if inputs == nil || inputs.fullPassDone == nil {
			if inputs != nil {
				passes = inputs.fullPasses
			}
			return passes, true
		}
		done := inputs.fullPassDone
		rpsr.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return 0, false
		}
	}
}

// retryScheduleFor is a chain's retry schedule, nil before its inputs are registered.
func (rpsr *RPCSmartRouter) retryScheduleFor(chainKey string) *retrySchedule {
	rpsr.mu.Lock()
	defer rpsr.mu.Unlock()
	if inputs := rpsr.reverifyInputs[chainKey]; inputs != nil {
		return inputs.retries
	}
	return nil
}

// nextVerificationRetry reads what the loop has to do next. dark is whether the chain has
// no url in rotation (servesNothing) and providers out of the pairing or served only by
// held urls (heldOnlyPaired, MAG-6424), which the loop then verifies on the dark cadence,
// and waiting how many of those have no retry in flight. wait is how long until the
// schedule's earliest retry is due, and pending false when nothing is. Every provider out
// of the pairing is put on the schedule here, whatever left it out, but one whose last
// pass left nothing to retry because it was refused for its configuration alone
// (refusedForConfigOnly, MAG-5730): no retry can readmit it.
func (rpsr *RPCSmartRouter) nextVerificationRetry(chainKey string, schedule *retrySchedule) (dark bool, waiting int, wait time.Duration, pending bool) {
	rpsr.mu.Lock()
	failedStatic, failedBackup := rpsr.failedStaticProviders[chainKey], rpsr.failedBackupProviders[chainKey]
	inputs := rpsr.reverifyInputs[chainKey]
	static, backup := rpsr.providerSessions[chainKey], rpsr.backupProviderSessions[chainKey]
	dark = inputs.servesNothing(static, backup)
	heldStatic, heldBackup := inputs.heldOnlyPaired(reverifyTierStatic, static), inputs.heldOnlyPaired(reverifyTierBackup, backup)
	for _, out := range []struct {
		tier      reverifyTier
		providers []*routersession.RPCStaticProviderEndpoint
	}{{reverifyTierStatic, failedStatic}, {reverifyTierBackup, failedBackup}} {
		for _, p := range out.providers {
			if !inputs.refusedForConfigOnly(out.tier, p.Name) {
				schedule.ensure(out.tier, p.Name)
			}
		}
	}
	rpsr.mu.Unlock()
	dark = dark && len(failedStatic)+len(failedBackup)+len(heldStatic)+len(heldBackup) > 0
	if dark {
		waiting = len(schedule.notRunning(reverifyTierStatic, slices.Concat(failedStatic, heldStatic))) +
			len(schedule.notRunning(reverifyTierBackup, slices.Concat(failedBackup, heldBackup)))
	}
	wait, pending = schedule.next()
	return dark, waiting, wait, pending
}

// heldOnlyProvidersOf is, per tier, the chain's providers in the pairing that their admission
// serves only on urls held for checks that decided nothing (heldOnlyPaired, MAG-6424).
func (rpsr *RPCSmartRouter) heldOnlyProvidersOf(chainKey string) (static, backup []*routersession.RPCStaticProviderEndpoint) {
	rpsr.mu.Lock()
	defer rpsr.mu.Unlock()
	inputs := rpsr.reverifyInputs[chainKey]
	return inputs.heldOnlyPaired(reverifyTierStatic, rpsr.providerSessions[chainKey]), inputs.heldOnlyPaired(reverifyTierBackup, rpsr.backupProviderSessions[chainKey])
}

// failedProvidersOf copies a chain's failed lists, only the providers in due when it is
// non-nil.
func (rpsr *RPCSmartRouter) failedProvidersOf(chainKey string, due dueChecks) (static, backup []*routersession.RPCStaticProviderEndpoint) {
	rpsr.mu.Lock()
	defer rpsr.mu.Unlock()
	pick := func(tier reverifyTier, failed []*routersession.RPCStaticProviderEndpoint) []*routersession.RPCStaticProviderEndpoint {
		var out []*routersession.RPCStaticProviderEndpoint
		for _, p := range failed {
			if due == nil {
				out = append(out, p)
				continue
			}
			if _, isDue := due[tier][p.Name]; isDue {
				out = append(out, p)
			}
		}
		return out
	}
	return pick(reverifyTierStatic, rpsr.failedStaticProviders[chainKey]), pick(reverifyTierBackup, rpsr.failedBackupProviders[chainKey])
}

func containsName(static, backup []*routersession.RPCStaticProviderEndpoint, tier reverifyTier, name string) bool {
	list := static
	if tier == reverifyTierBackup {
		list = backup
	}
	for _, p := range list {
		if p.Name == name {
			return true
		}
	}
	return false
}

// retryOutOfPairing re-verifies providers that are out of the pairing and re-admits the
// ones that pass. Each provider re-runs only its checks in due, and keeps its other
// verdicts from the pass that refused it; with due nil, every provider is verified
// whole. revalidateTier moves each one on the schedule. A dark-chain pass (countAttempt
// false) does not push back the checks already waiting.
func (rpsr *RPCSmartRouter) retryOutOfPairing(
	ctx context.Context,
	chainKey string,
	chainParser chainlib.ChainParser,
	rpcEndpoint *routersession.RPCEndpoint,
	convertProvidersToSessions func([]*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ConsumerSessionsWithProvider,
	static, backup []*routersession.RPCStaticProviderEndpoint,
	due dueChecks,
	countAttempt bool,
) {
	utils.FormatDebug("Retrying failed providers",
		utils.LogAttr("chain", rpcEndpoint.ChainID),
		utils.LogAttr("apiInterface", rpcEndpoint.ApiInterface),
		utils.LogAttr("failedStatic", len(static)),
		utils.LogAttr("failedBackup", len(backup)),
	)
	reverifyCtx := withCheckRefusalSink(common.WithErrorSource(ctx, common.ErrorSourceReverify), rpsr.checkRefusalSink(chainKey))
	primary := rpsr.probeFailedTier(reverifyCtx, static, chainParser, rpcEndpoint, reverifyTierStatic, due.of(reverifyTierStatic))
	standby := rpsr.probeFailedTier(reverifyCtx, backup, chainParser, rpcEndpoint, reverifyTierBackup, due.of(reverifyTierBackup))
	rpsr.mu.Lock()
	if ctx.Err() != nil {
		rpsr.mu.Unlock()
		return
	}
	inputs := rpsr.reverifyInputs[chainKey]
	recoveredStatic, _ := primary.applyLocked(inputs, rpcEndpoint, reverifyTierStatic, countAttempt)
	recoveredBackup, _ := standby.applyLocked(inputs, rpcEndpoint, reverifyTierBackup, countAttempt)
	after := rpsr.readmitRecoveredProvidersLocked(chainKey, rpcEndpoint, convertProvidersToSessions, recoveredStatic, recoveredBackup)
	rpsr.mu.Unlock()
	if after != nil {
		after()
	}
}

// queueDemoted adds the providers a full pass demoted to a chain's failed list. A
// session the pass rebuilt is in demoted too, and in promoted: it is not out.
func queueDemoted(
	failedByChain *map[string][]*routersession.RPCStaticProviderEndpoint,
	chainKey string,
	configured []*routersession.RPCStaticProviderEndpoint,
	demoted []*routersession.ConsumerSessionsWithProvider,
	promoted []string,
) {
	rebuilt := nameSet(promoted)
	queued := map[string]struct{}{}
	for _, p := range (*failedByChain)[chainKey] {
		queued[p.Name] = struct{}{}
	}
	for _, s := range demoted {
		name := s.PublicAddress
		if _, back := rebuilt[name]; back {
			continue
		}
		if _, already := queued[name]; already {
			continue
		}
		for _, p := range configured {
			if p.Name == name {
				if *failedByChain == nil {
					*failedByChain = map[string][]*routersession.RPCStaticProviderEndpoint{}
				}
				(*failedByChain)[chainKey] = append((*failedByChain)[chainKey], p)
				queued[name] = struct{}{}
				break
			}
		}
	}
}
