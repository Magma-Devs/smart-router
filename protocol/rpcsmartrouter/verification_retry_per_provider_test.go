package rpcsmartrouter

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// MAG-5727: each provider's verification retry runs on its own. Before, the chain's loop
// ran every retry that was due as one batch and read the schedule again only once the
// whole batch had returned, so a retry that came due while another provider's hung waited
// for it, up to the check deadline.

// setDue makes a provider's checks due at at, the one named, or all of them with no check.
func setDue(s *retrySchedule, tier reverifyTier, name string, at time.Time, check ...chainlib.CheckID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, entry := range s.entries {
		if key.tier == tier && key.name == name && (len(check) == 0 || key.check == check[0]) {
			entry.due = at
		}
	}
}

// raise sets peak to v when v is higher.
func raise(peak *atomic.Int32, v int32) {
	for {
		old := peak.Load()
		if v <= old || peak.CompareAndSwap(old, v) {
			return
		}
	}
}

// firstRequest waits for the url at path to get a request past the first asked, and
// returns when it did, to within the poll.
func firstRequest(t *testing.T, up *fakeUpstreams, path string, asked int, within time.Duration, what string) time.Time {
	t.Helper()
	var at time.Time
	require.Eventually(t, func() bool {
		if len(up.methods("http", path)) > asked {
			at = time.Now()
			return true
		}
		return false
	}, within, time.Millisecond, what)
	return at
}

// MAG-5727's repro, on real verification against fake upstreams. Two providers of a
// chain fail the archive check, and the first one's node then holds every request. The
// second one's retry comes due while the first one's hangs: its first call reaches its
// node at its due time, and its verdict applies while the other retry still hangs. On
// main it waited for the hung retry to give up, about the whole deadline.
func TestVerificationRetries_ARetryStartsOnTimeWhileAnotherProvidersRetryHangs(t *testing.T) {
	const deadline = 3 * time.Second
	shortenVerifyDeadlines(t, deadline)
	for _, tc := range []struct {
		name         string
		outOfPairing bool
	}{{"in the pairing", false}, {"out of the pairing", true}} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstreams(t)
			hungPath, latePath := "/pp/"+tc.name+"/h/node", "/pp/"+tc.name+"/l/node"
			up.become(hungPath, upPruned)
			up.become(latePath, upPruned)
			hung := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL(hungPath), Addons: []string{"archive"}})
			hung.Name = "hung"
			late := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL(latePath), Addons: []string{"archive"}})
			late.Name = "late"
			steady := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/pp/" + tc.name + "/s/" + upArchive)})
			steady.Name = "steady"
			rig := newPairedRetryRig(t, steady, hung, late)
			schedule := rig.inputs.retries
			require.NotEmpty(t, schedule.checksOf(reverifyTierStatic, hung.Name), "boot refused archive on the pruned node")
			require.NotEmpty(t, schedule.checksOf(reverifyTierStatic, late.Name))
			if tc.outOfPairing {
				rig.rpsr.mu.Lock()
				sessions := map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeReverifySession(steady.Name, 0)}
				rig.rpsr.providerSessions[rig.chainKey] = sessions
				rig.rpsr.failedStaticProviders[rig.chainKey] = []*routersession.RPCStaticProviderEndpoint{hung, late}
				rig.rpsr.mu.Unlock()
				// As the loop puts a provider out of the pairing on the schedule: its whole pass.
				for _, name := range []string{hung.Name, late.Name} {
					schedule.forget(reverifyTierStatic, name)
					failingWhole(schedule, reverifyTierStatic, name, time.Time{})
				}
			}
			up.become(hungPath, upHang)
			up.become(latePath, upArchive)
			hungDue := time.Now().Add(200 * time.Millisecond)
			lateDue := hungDue.Add(400 * time.Millisecond)
			setDue(schedule, reverifyTierStatic, hung.Name, hungDue)
			setDue(schedule, reverifyTierStatic, late.Name, lateDue)
			askedHung, askedLate := len(up.methods("http", hungPath)), len(up.methods("http", latePath))

			runRetryLoopWithParser(t, rig.rpsr, rig.chainKey, rig.inputs.chainParser, rig.endpoint, fakeConvertSessions(0))
			hungAt := firstRequest(t, up, hungPath, askedHung, 2*time.Second, "hung's retry reaches its node")
			lateAt := firstRequest(t, up, latePath, askedLate, 2*deadline, "late's retry reaches its node")
			require.Less(t, lateAt.Sub(lateDue), time.Second, "late's retry starts at its due time, not when hung's gives up")
			require.Less(t, time.Since(hungAt), deadline, "while hung's retry still hangs")

			back := func() bool {
				if tc.outOfPairing {
					_, ok := byName(rig.rpsrSessions())[late.Name]
					return ok
				}
				return len(rig.admissions.admissionFor(late).Refused()) == 0
			}
			require.Eventually(t, back, deadline/2, 5*time.Millisecond, "late's own verdict applies while hung's retry still hangs")
			require.Less(t, time.Since(hungAt), deadline)
		})
	}
}

// rpsrSessions is the chain's static pairing.
func (r *pairedRetryRig) rpsrSessions() map[uint64]*routersession.ConsumerSessionsWithProvider {
	r.rpsr.mu.Lock()
	defer r.rpsr.mu.Unlock()
	return r.rpsr.providerSessions[r.chainKey]
}

// outOfPairingRig is a BSC chain with steady serving and the named providers out of the
// pairing, whose retries the test answers through validate: it sees the checks each
// retry re-runs.
type outOfPairingRig struct {
	rpsr     *RPCSmartRouter
	chainKey string
	endpoint *routersession.RPCEndpoint
	inputs   *chainReverifyInputs
}

func newOutOfPairingRig(t *testing.T, static, backup []string, validate func(context.Context, *routersession.RPCStaticProviderEndpoint, []chainlib.CheckID) error) *outOfPairingRig {
	t.Helper()
	rand.InitRandomSeed()
	prev := retryValidateFn
	retryValidateFn = func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, _ chainlib.ChainParser, _ chainlib.ProviderAdmission, only []chainlib.CheckID) (chainlib.ProviderAdmission, error) {
		return chainlib.ProviderAdmission{}, validate(ctx, p, only)
	}
	// Registered before the loop runs, so it is restored once the loop and its retries
	// have ended.
	t.Cleanup(func() { retryValidateFn = prev })
	rpsr := createTestRPCSmartRouter()
	sm, endpoint := createTestSessionManager("BSC", "jsonrpc")
	chainKey := endpoint.Key()
	rpsr.sessionManagers[chainKey] = sm
	rpsr.providerSessions[chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{0: createTestProviderSession("steady", 1)}
	failedStatic, failedBackup := bootTestProviders(static...), bootTestProviders(backup...)
	rpsr.failedStaticProviders[chainKey] = failedStatic
	if len(failedBackup) > 0 {
		rpsr.failedBackupProviders[chainKey] = failedBackup
	}
	inputs := &chainReverifyInputs{
		rpcEndpoint:      endpoint,
		configuredStatic: append(bootTestProviders("steady"), failedStatic...),
		configuredBackup: failedBackup,
		retries:          newRetrySchedule(),
	}
	inputs.retries.jitter = func() float64 { return 0 }
	rpsr.reverifyInputs = map[string]*chainReverifyInputs{chainKey: inputs}
	return &outOfPairingRig{rpsr: rpsr, chainKey: chainKey, endpoint: endpoint, inputs: inputs}
}

func (r *outOfPairingRig) run(t *testing.T) {
	t.Helper()
	runRetryLoop(t, r.rpsr, r.chainKey, r.endpoint, fakeConvertSessions(1))
}

func (r *outOfPairingRig) serving(tier reverifyTier, name string) bool {
	r.rpsr.mu.Lock()
	defer r.rpsr.mu.Unlock()
	sessions := r.rpsr.providerSessions[r.chainKey]
	if tier == reverifyTierBackup {
		sessions = r.rpsr.backupProviderSessions[r.chainKey]
	}
	_, ok := byName(sessions)[name]
	return ok
}

// A backup provider whose retry comes due with a static one's starts beside it. The batch
// ran the static tier, then the backup tier, in the out-of-pairing retry and in the paired
// one alike, so the backup waited for the static's hang even at the same due time.
func TestVerificationRetries_ABackupRetryDoesNotWaitForAStaticOne(t *testing.T) {
	gate := newProbeGate()
	var lateStarted atomic.Int64
	rig := newOutOfPairingRig(t, []string{"hung"}, []string{"late"}, func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		if p.Name == "hung" {
			_ = gate.wait(ctx)
			return errors.New("timed out")
		}
		lateStarted.Store(time.Now().UnixNano())
		return nil
	})
	t.Cleanup(gate.open)
	due := time.Now().Add(100 * time.Millisecond)
	failingWhole(rig.inputs.retries, reverifyTierStatic, "hung", time.Time{})
	failingWhole(rig.inputs.retries, reverifyTierBackup, "late", time.Time{})
	setDue(rig.inputs.retries, reverifyTierStatic, "hung", due)
	setDue(rig.inputs.retries, reverifyTierBackup, "late", due)

	rig.run(t)
	waitFor(t, gate.entered, "hung's retry to probe")
	require.Eventually(t, func() bool { return rig.serving(reverifyTierBackup, "late") }, 2*time.Second, 5*time.Millisecond,
		"late is probed and readmitted while hung's retry hangs")
	require.Less(t, time.Unix(0, lateStarted.Load()).Sub(due), time.Second, "at its due time")
	require.False(t, rig.serving(reverifyTierStatic, "hung"))
}

// A provider has one retry in flight at most. Its check that comes due while its retry
// hangs is not started beside it, nor over and over, even when another provider's retry
// wakes the loop meanwhile: it runs once that retry has ended.
func TestVerificationRetries_AProvidersCheckDueDuringItsRetryWaitsForIt(t *testing.T) {
	archive := chainlib.CheckID{Name: "pruning", Extension: "archive"}
	chainID := chainlib.CheckID{Name: "chain-id"}
	gate := newProbeGate()
	var mu sync.Mutex
	var calls [][]chainlib.CheckID
	var inFlight, peak, otherCalls atomic.Int32
	rig := newOutOfPairingRig(t, []string{"hung", "other"}, nil, func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, only []chainlib.CheckID) error {
		if p.Name == "other" {
			otherCalls.Add(1)
			return errors.New("still failing")
		}
		raise(&peak, inFlight.Add(1))
		defer inFlight.Add(-1)
		mu.Lock()
		calls = append(calls, only)
		first := len(calls) == 1
		mu.Unlock()
		if first {
			_ = gate.wait(ctx)
		}
		return errors.New("still failing")
	})
	t.Cleanup(gate.open)
	rig.inputs.retries.reconcile(reverifyTierStatic, "hung", nil, []chainlib.CheckID{chainID, archive}, time.Time{}, true)
	failingWhole(rig.inputs.retries, reverifyTierStatic, "other", time.Time{})
	now := time.Now()
	setDue(rig.inputs.retries, reverifyTierStatic, "hung", now.Add(50*time.Millisecond), chainID)
	setDue(rig.inputs.retries, reverifyTierStatic, "hung", now.Add(250*time.Millisecond), archive)
	setDue(rig.inputs.retries, reverifyTierStatic, "other", now.Add(400*time.Millisecond))

	rig.run(t)
	waitFor(t, gate.entered, "the chain-id retry to probe")
	// other is due after archive, so once other's retry has run, archive has come due and the
	// loop has read the schedule past it. Waiting on the call rather than a fixed sleep keeps a
	// slow runner from failing the test.
	require.Eventually(t, func() bool { return otherCalls.Load() >= 1 }, 2*time.Second, 5*time.Millisecond,
		"other's retry runs meanwhile")
	require.Equal(t, int32(1), otherCalls.Load(), "once: it fails onto its own backoff")
	mu.Lock()
	require.Len(t, calls, 1, "archive waits for the retry in flight")
	mu.Unlock()
	gate.open()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(calls) == 2
	}, 2*time.Second, 5*time.Millisecond, "archive runs once the retry in flight has ended")
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []chainlib.CheckID{chainID}, calls[0])
	require.Equal(t, []chainlib.CheckID{archive}, calls[1], "and re-runs only archive, which chain-id's retry did not move")
	require.Equal(t, int32(1), peak.Load(), "never two retries of one provider at once")
}

// The #750 rule holds for each provider's retry: one that comes due while a full pass is
// in flight on the chain waits for the pass before it probes.
func TestVerificationRetries_ARetryStillWaitsForAFullPassInFlight(t *testing.T) {
	var probed atomic.Bool
	rig := newOutOfPairingRig(t, []string{"flaky"}, nil, func(context.Context, *routersession.RPCStaticProviderEndpoint, []chainlib.CheckID) error {
		probed.Store(true)
		return nil
	})
	failingWhole(rig.inputs.retries, reverifyTierStatic, "flaky", time.Time{})
	setDue(rig.inputs.retries, reverifyTierStatic, "flaky", time.Now())
	rig.rpsr.mu.Lock()
	rig.inputs.beginFullPass()
	rig.rpsr.mu.Unlock()
	ended := false
	t.Cleanup(func() {
		if !ended {
			rig.rpsr.mu.Lock()
			rig.inputs.endFullPass()
			rig.rpsr.mu.Unlock()
		}
	})

	rig.run(t)
	require.Never(t, probed.Load, 300*time.Millisecond, 10*time.Millisecond, "no probe while the full pass is in flight")
	rig.rpsr.mu.Lock()
	rig.inputs.endFullPass()
	ended = true
	rig.rpsr.mu.Unlock()
	require.Eventually(t, func() bool { return rig.serving(reverifyTierStatic, "flaky") }, 2*time.Second, 5*time.Millisecond,
		"the retry probes once the pass has committed")
}

// At most SpecReVerifyConcurrency retries of a chain probe at once, as in the batch: a
// provider due beyond that starts when one of them ends.
func TestVerificationRetries_AtMostSpecReVerifyConcurrencyRetriesProbeAtOnce(t *testing.T) {
	prev := SpecReVerifyConcurrency
	SpecReVerifyConcurrency = 2
	t.Cleanup(func() { SpecReVerifyConcurrency = prev })
	names := []string{"a", "b", "c", "d"}
	gates := map[string]*probeGate{}
	for _, name := range names {
		gates[name] = newProbeGate()
	}
	var inFlight, peak, started atomic.Int32
	rig := newOutOfPairingRig(t, names, nil, func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		started.Add(1)
		raise(&peak, inFlight.Add(1))
		defer inFlight.Add(-1)
		_ = gates[p.Name].wait(ctx)
		return errors.New("timed out")
	})
	t.Cleanup(func() {
		for _, gate := range gates {
			gate.open()
		}
	})
	for _, name := range names {
		failingWhole(rig.inputs.retries, reverifyTierStatic, name, time.Time{})
		setDue(rig.inputs.retries, reverifyTierStatic, name, time.Now())
	}

	rig.run(t)
	require.Eventually(t, func() bool { return started.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	require.Never(t, func() bool { return started.Load() > 2 }, 300*time.Millisecond, 10*time.Millisecond, "two probe, two wait")
	for _, name := range names {
		select {
		case <-gates[name].entered:
			gates[name].open()
			require.Eventually(t, func() bool { return started.Load() == 3 }, 2*time.Second, 5*time.Millisecond, "a slot that frees starts the next")
			require.Equal(t, int32(2), peak.Load())
			return
		default:
		}
	}
	t.Fatal("no probe entered its gate")
}

// While a chain serves nothing, the dark pass verifies its failed list whole, and leaves a
// provider whose own retry is in flight to that retry: it is never probed twice at once.
func TestVerificationRetries_TheDarkPassLeavesARetryInFlightAlone(t *testing.T) {
	shortenRetryIntervals(t)
	gate := newProbeGate()
	var hungCalls, otherCalls atomic.Int32
	rig := newOutOfPairingRig(t, []string{"hung", "other"}, nil, func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		if p.Name == "hung" {
			hungCalls.Add(1)
			_ = gate.wait(ctx)
		} else {
			otherCalls.Add(1)
		}
		return errors.New("still down")
	})
	t.Cleanup(gate.open)
	failingWhole(rig.inputs.retries, reverifyTierStatic, "hung", time.Time{})
	failingWhole(rig.inputs.retries, reverifyTierStatic, "other", time.Time{})
	setDue(rig.inputs.retries, reverifyTierStatic, "hung", time.Now())
	setDue(rig.inputs.retries, reverifyTierStatic, "other", time.Now().Add(time.Hour))

	rig.run(t)
	waitFor(t, gate.entered, "hung's retry to probe")
	// steady is demoted: the chain goes dark.
	rig.rpsr.mu.Lock()
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{}
	rig.rpsr.mu.Unlock()
	rig.inputs.retries.signal()

	require.Eventually(t, func() bool { return otherCalls.Load() >= 2 }, 5*time.Second, 5*time.Millisecond, "the dark passes verify other")
	require.Equal(t, int32(1), hungCalls.Load(), "and leave hung to its retry in flight")
	gate.open()
	require.Eventually(t, func() bool { return hungCalls.Load() >= 2 }, 5*time.Second, 5*time.Millisecond,
		"once it ends, hung is in the dark passes again")
}

// The loop returns only once the retries it started have returned, so none applies a
// verdict after its chain's loop is gone.
func TestVerificationRetries_TheLoopReturnsAfterItsRetries(t *testing.T) {
	entered := make(chan struct{})
	var once sync.Once
	var returned atomic.Bool
	rig := newOutOfPairingRig(t, []string{"slow"}, nil, func(context.Context, *routersession.RPCStaticProviderEndpoint, []chainlib.CheckID) error {
		once.Do(func() { close(entered) })
		time.Sleep(300 * time.Millisecond) // a probe that does not watch its context
		returned.Store(true)
		return errors.New("timed out")
	})
	failingWhole(rig.inputs.retries, reverifyTierStatic, "slow", time.Time{})
	setDue(rig.inputs.retries, reverifyTierStatic, "slow", time.Now())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		rig.rpsr.runVerificationRetries(ctx, rig.chainKey, nil, rig.endpoint, fakeConvertSessions(1))
	}()
	waitFor(t, entered, "the retry to probe")
	cancel()
	waitFor(t, done, "the loop to return")
	require.True(t, returned.Load(), "after its retry did")
}

// A provider whose retry is in flight has nothing due until it ends, so the loop neither
// starts it again nor spins on it, and ensure leaves it to the retry. A bring-forward asked
// for meanwhile leaves its checks where they are: finish reports it, for the retry's caller
// to decide once the retry has moved them.
func TestRetrySchedule_AProviderWhoseRetryIsInFlight(t *testing.T) {
	schedule := newRetrySchedule()
	now := time.Now()
	schedule.now = func() time.Time { return now }
	schedule.jitter = func() float64 { return 0 }
	dueOf := func(name string) time.Time {
		for _, entry := range schedule.snapshot() {
			if entry.name == name {
				return entry.due
			}
		}
		return time.Time{}
	}
	held := chainlib.CheckID{Name: "grpc-descriptors"}
	schedule.reconcile(reverifyTierStatic, "llama", nil, []chainlib.CheckID{held}, time.Time{}, true)
	failingWhole(schedule, reverifyTierStatic, "other", time.Time{})
	setDue(schedule, reverifyTierStatic, "other", now.Add(time.Minute))
	<-schedule.wake

	schedule.begin(reverifyTierStatic, "llama")
	setDue(schedule, reverifyTierStatic, "llama", now) // came due while its retry runs
	require.Empty(t, schedule.due()[reverifyTierStatic]["llama"], "not due while its retry runs")
	wait, pending := schedule.next()
	require.True(t, pending, "other is pending")
	require.Equal(t, time.Minute, wait, "and next is other's, not the running one's past due time")
	schedule.ensure(reverifyTierStatic, "llama")
	require.Equal(t, []chainlib.CheckID{held}, schedule.checksOf(reverifyTierStatic, "llama"), "ensure adds no whole pass")
	require.Empty(t, schedule.notRunning(reverifyTierStatic, bootTestProviders("llama")))
	require.True(t, schedule.anyRunning([]retryProvider{{tier: reverifyTierStatic, name: "llama"}}))

	setDue(schedule, reverifyTierStatic, "llama", now.Add(time.Hour))
	schedule.bringForward(reverifyTierStatic, "llama")
	require.Equal(t, now.Add(time.Hour), dueOf("llama"), "a bring-forward leaves a provider in flight to its retry")
	// The retry ends: it still found the check failing, and moved it back.
	schedule.reconcile(reverifyTierStatic, "llama", []chainlib.CheckID{held}, []chainlib.CheckID{held}, time.Time{}, true)
	<-schedule.wake
	require.True(t, schedule.finish(reverifyTierStatic, "llama"), "finish reports the bring-forward asked for meanwhile")
	select {
	case <-schedule.wake:
	default:
		t.Fatal("finish wakes the loop")
	}
	require.Equal(t, now.Add(2*VerificationRetryDelay), dueOf("llama"), "and leaves the check where the retry moved it")
	require.False(t, schedule.anyRunning([]retryProvider{{tier: reverifyTierStatic, name: "llama"}}))
	schedule.bringForward(reverifyTierStatic, "llama")
	require.Equal(t, []chainlib.CheckID{held}, schedule.due()[reverifyTierStatic]["llama"], "once it has ended, a bring-forward makes it due")

	schedule.begin(reverifyTierStatic, "llama")
	require.False(t, schedule.finish(reverifyTierStatic, "llama"), "a retry nothing asked to bring forward reports none")
	require.True(t, slices.ContainsFunc(schedule.snapshot(), func(e retryEntry) bool { return e.name == "other" }))
}

// heldAdmission is a real pass of a node that gives no definition of the method its chain's
// check calls: the url is held, and the pass awaits a definition (MAG-5134).
func heldAdmission(t *testing.T) chainlib.ProviderAdmission {
	t.Helper()
	parser, err := chainlib.NewChainParser("grpc")
	require.NoError(t, err)
	endpoint := routersession.RPCEndpoint{ChainID: "GRPCHELD", ApiInterface: "grpc"}
	_, err = staticspec.Load(t.Context(), parser, []string{heightCheckSpecFile(t)}, endpoint, "", "")
	require.NoError(t, err)
	provider := &routersession.RPCStaticProviderEndpoint{
		Name: "held", ChainID: "GRPCHELD", ApiInterface: "grpc",
		NodeUrls: []commonlib.NodeUrl{startBlockNode(t, false, commonlib.GrpcConfig{})},
	}
	admission, err := validateProviderCollections(t.Context(), provider, parser, 10*time.Second)
	require.NoError(t, err)
	require.True(t, admission.AwaitsDefinition(), "setup: the node gives no definition of the check's method")
	return admission
}

// A bring-forward asked for while a provider's retry runs, because the chain gained a method
// definition (MAG-5134), is done once the retry ends if the provider still awaits one: the
// retry may have probed before the definition landed. One that no longer awaits a definition
// keeps its backoff, as when the loop brought providers forward after a batch.
func TestVerificationRetries_ABringForwardDuringARetryIsDoneOnceItEnds(t *testing.T) {
	held := heldAdmission(t)
	for _, tc := range []struct {
		name   string
		awaits bool
	}{{"still awaiting a definition", true}, {"no longer awaiting one", false}} {
		t.Run(tc.name, func(t *testing.T) {
			gate := newProbeGate()
			var calls atomic.Int32
			rig := newOutOfPairingRig(t, []string{"held"}, nil, func(ctx context.Context, _ *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
				if calls.Add(1) == 1 {
					_ = gate.wait(ctx)
				}
				return errors.New("still failing")
			})
			t.Cleanup(gate.open)
			rig.inputs.admissionFor = func(p *routersession.RPCStaticProviderEndpoint) chainlib.ProviderAdmission {
				if tc.awaits && p.Name == "held" {
					return held
				}
				return chainlib.ProviderAdmission{}
			}
			failingWhole(rig.inputs.retries, reverifyTierStatic, "held", time.Time{})
			setDue(rig.inputs.retries, reverifyTierStatic, "held", time.Now())

			rig.run(t)
			waitFor(t, gate.entered, "the retry to probe")
			rig.inputs.retries.bringForward(reverifyTierStatic, "held") // the chain gained a definition meanwhile
			gate.open()
			if tc.awaits {
				require.Eventually(t, func() bool { return calls.Load() == 2 }, 2*time.Second, 5*time.Millisecond,
					"retried again as soon as its retry ended")
				return
			}
			require.Never(t, func() bool { return calls.Load() > 1 }, 500*time.Millisecond, 10*time.Millisecond, "left on its backoff")
		})
	}
}

// darkRig is outOfPairingRig with nothing serving: the chain is dark.
func darkRig(t *testing.T, names []string, validate func(context.Context, *routersession.RPCStaticProviderEndpoint, []chainlib.CheckID) error) *outOfPairingRig {
	t.Helper()
	rig := newOutOfPairingRig(t, names, nil, validate)
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{}
	return rig
}

// A dark chain serves again as soon as one provider's dark retry passes, while another's
// still hangs. The dark pass applied its verdicts once every probe of its tier had ended, so
// the chain stayed dark up to the deadline, and the backup tier's probes after that.
func TestVerificationRetries_ADarkChainServesAsSoonAsOneProviderPasses(t *testing.T) {
	shortenRetryIntervals(t)
	gate := newProbeGate()
	rig := darkRig(t, []string{"hung", "back"}, func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		if p.Name == "hung" {
			_ = gate.wait(ctx)
			return errors.New("timed out")
		}
		return nil
	})
	t.Cleanup(gate.open)

	rig.run(t)
	waitFor(t, gate.entered, "the dark pass to probe hung")
	require.Eventually(t, func() bool { return rig.serving(reverifyTierStatic, "back") }, 2*time.Second, 5*time.Millisecond,
		"back serves while hung's probe hangs")
}

// The next dark pass starts once every retry of the last one has ended, a dark backoff
// later, as when the loop ran the pass itself: a provider that fails fast is not verified
// again at every backoff while another's retry hangs.
func TestVerificationRetries_TheNextDarkPassWaitsForTheLastOne(t *testing.T) {
	shortenRetryIntervals(t)
	gate := newProbeGate()
	var fastCalls atomic.Int32
	rig := darkRig(t, []string{"hung", "fast"}, func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		if p.Name == "hung" {
			_ = gate.wait(ctx)
		} else {
			fastCalls.Add(1)
		}
		return errors.New("still down")
	})
	t.Cleanup(gate.open)

	rig.run(t)
	waitFor(t, gate.entered, "the dark pass to probe hung")
	require.Eventually(t, func() bool { return fastCalls.Load() >= 1 }, 2*time.Second, 5*time.Millisecond,
		"the dark pass verifies fast")
	require.Never(t, func() bool { return fastCalls.Load() > 1 }, 300*time.Millisecond, 10*time.Millisecond,
		"fast is verified once while the pass lasts, over thirty times the first dark backoff")
	gate.open()
	require.Eventually(t, func() bool { return fastCalls.Load() >= 2 }, 2*time.Second, 5*time.Millisecond,
		"and again in the next pass, once hung's retry has ended")
}

// A dark pass's retries take the chain's slots too: a chain that goes dark while retries are
// in flight still probes at most SpecReVerifyConcurrency providers at once.
func TestVerificationRetries_ADarkPassKeepsToTheCap(t *testing.T) {
	shortenRetryIntervals(t)
	prev := SpecReVerifyConcurrency
	SpecReVerifyConcurrency = 2
	t.Cleanup(func() { SpecReVerifyConcurrency = prev })
	gate := newProbeGate()
	var inFlight, peak, started atomic.Int32
	rig := newOutOfPairingRig(t, []string{"a", "b", "c", "d"}, nil, func(ctx context.Context, _ *routersession.RPCStaticProviderEndpoint, _ []chainlib.CheckID) error {
		started.Add(1)
		raise(&peak, inFlight.Add(1))
		defer inFlight.Add(-1)
		_ = gate.wait(ctx)
		return errors.New("still down")
	})
	t.Cleanup(gate.open)
	now := time.Now()
	for _, name := range []string{"a", "b", "c", "d"} {
		failingWhole(rig.inputs.retries, reverifyTierStatic, name, time.Time{})
		setDue(rig.inputs.retries, reverifyTierStatic, name, now.Add(time.Hour))
	}
	setDue(rig.inputs.retries, reverifyTierStatic, "a", now)
	setDue(rig.inputs.retries, reverifyTierStatic, "b", now)

	rig.run(t)
	require.Eventually(t, func() bool { return started.Load() == 2 }, 2*time.Second, 5*time.Millisecond, "a and b probe")
	// steady is demoted: the chain goes dark, and its dark pass starts c and d.
	rig.rpsr.mu.Lock()
	rig.rpsr.providerSessions[rig.chainKey] = map[uint64]*routersession.ConsumerSessionsWithProvider{}
	rig.rpsr.mu.Unlock()
	rig.inputs.retries.signal()
	require.Never(t, func() bool { return started.Load() > 2 }, 300*time.Millisecond, 10*time.Millisecond, "c and d wait for a slot")
	gate.open()
	require.Eventually(t, func() bool { return started.Load() >= 4 }, 2*time.Second, 5*time.Millisecond, "and probe once a and b end")
	require.Equal(t, int32(2), peak.Load())
}
