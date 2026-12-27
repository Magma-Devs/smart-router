package endpointstate

import (
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils"
)

// Parked backups (MAG-4275): poll a backup nobody uses on a slow heartbeat.
//
// Idle mode (idle.go) covers a chain with no traffic at all. On a busy chain every backup is still
// polled at full cadence although the router asks a backup only once every primary has been tried.
// A backup whose provider has served nothing for ParkBackupsAfter is parked: its tracker polls once
// per ParkPollInterval, and the request that picks it polls it first.
//
// Three rules keep parking invisible to callers:
//
//   - Two providers whose head moves stay polled (planParking). A primary that lags or freezes is
//     found only by comparing it with another url, so a chain with one healthy primary keeps one
//     backup polled, and two polled providers that freeze together bring two more back.
//   - A skipped poll is never evidence. While a url's newest reading was taken before polls that
//     parking skipped (ReadingPredatesPark), nothing may judge the url by that reading: not the lag
//     check, the probe's score, the head-stall rule or the sync score.
//   - A backup that fails a poll, or answers its heartbeat with a head that stood still, is not
//     parked: it is polled at the normal cadence until it is well, or the head-stall rule takes it out.
//
// The state is per pod, like idle mode's. A url is polled slowly only once every pod has parked it.

// ParkBackupsAfterFlagName turns parking on: how long a backup provider must go unused before its
// urls are parked. 0 (the default) parks nothing.
const ParkBackupsAfterFlagName = "chain-tracker-park-backups-after"

// ParkPollIntervalFlagName sets how often a parked backup is still polled.
const ParkPollIntervalFlagName = "chain-tracker-park-poll-interval"

// DefaultParkPollInterval is the heartbeat of a parked backup when none is set. Unlike idle mode's,
// it cannot be turned off: a backup that dies unused has to be noticed before it is needed.
const DefaultParkPollInterval = 5 * time.Minute

// parkPollIntervalLimit is the longest heartbeat that keeps an alert on a provider standing still
// quiet: one that fires once a block has not moved for 10 minutes, a 5m window and a 5m hold. A poll
// goes out up to a tracker interval after the heartbeat is due, a minute at most, and the rest is
// margin for the scrape. Over it the router warns and does not cap: the alert is the operator's.
const parkPollIntervalLimit = 8 * time.Minute

// minParkVoters is how many providers stay polled on a chain: the fewest that can show one of them
// is behind. They are also the whole electorate for the chain's height. Two that agree on a wrong
// block are a majority, and the parked backups that would have outvoted or tied them are not asked
// (docs/PARKED-BACKUPS.md, Limits).
const minParkVoters = 2

// parkFailedPollsToJudge is how many polls in a row must fail before a parked backup is judged on
// its old block again. One failed poll can be a blip, and the old block is as old as the heartbeat.
const parkFailedPollsToJudge = 2

// resolveParkConfig validates the two knobs once per chain, like resolveIdleConfig. It returns
// (0, 0), parking off, unless parkAfter is usable.
func resolveParkConfig(parkAfter, parkPollInterval, flatPollInterval time.Duration, chainID, apiInterface string) (time.Duration, time.Duration) {
	if parkAfter == 0 {
		return 0, 0
	}
	if parkAfter < MinIdleAfter {
		utils.FormatWarning("--"+ParkBackupsAfterFlagName+" below the minimum; backups are not parked", nil,
			utils.LogAttr("provided", parkAfter),
			utils.LogAttr("minimum", MinIdleAfter),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface),
		)
		return 0, 0
	}
	if parkPollInterval < 0 {
		utils.FormatWarning("--"+ParkPollIntervalFlagName+" is negative; using the default", nil,
			utils.LogAttr("provided", parkPollInterval),
			utils.LogAttr("default", DefaultParkPollInterval),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface),
		)
		parkPollInterval = 0
	}
	if parkPollInterval == 0 {
		parkPollInterval = DefaultParkPollInterval
	}
	if parkPollInterval > parkPollIntervalLimit {
		utils.FormatWarning("--"+ParkPollIntervalFlagName+" is long enough for an alert on a provider whose block stands still for 10 minutes to fire on every parked backup", nil,
			utils.LogAttr("provided", parkPollInterval),
			utils.LogAttr("limit", parkPollIntervalLimit),
			utils.LogAttr("chainID", chainID),
			utils.LogAttr("apiInterface", apiInterface),
		)
	}
	return parkAfter, max(parkPollInterval, chaintracker.HealthyPollInterval(flatPollInterval))
}

// ParkCandidate is one configured endpoint as the router sees it when it plans parking. A url
// listed by several providers, or twice by one, comes as several candidates.
type ParkCandidate struct {
	URL      string
	Provider string
	Backup   bool
	// Usable is Endpoint.IsUsable: in rotation, with no state reason holding it out.
	Usable bool
}

// parkURL is one url of the chain, its candidates merged with what its polls show.
type parkURL struct {
	url    string
	owners []string // provider names, sorted, unique
	// votes is whether the url's polls are evidence about the chain's head: in rotation, tracked,
	// has answered with a block, its last poll did not fail, and its head moves (headStoodStill).
	votes bool
	// slow is a WebSocket url polled slowly beside the url that reads its provider's head
	// (IsSlowPolled). The consensus leaves it out, so it does not keep its provider's vote.
	slow bool
	// quietBackup is whether every provider that lists the url lists it as a backup and has gone
	// unused for the window.
	quietBackup bool
}

// planParking picks the urls to park: every quiet backup whose polls are evidence, except the ones
// needed to keep minParkVoters providers polled. The backups kept are the first by provider name and
// url, so every pod keeps the same ones and the fleet gate shares their polls.
func planParking(urls []parkURL) map[string]struct{} {
	polled := make(map[string]struct{}) // voters that stay polled, by first owner: one per provider
	var parkable []parkURL
	for _, u := range urls {
		if len(u.owners) == 0 || !u.votes {
			continue
		}
		if u.quietBackup {
			parkable = append(parkable, u)
			continue
		}
		if !u.slow {
			polled[u.owners[0]] = struct{}{}
		}
	}
	sort.Slice(parkable, func(i, j int) bool {
		if parkable[i].owners[0] != parkable[j].owners[0] {
			return parkable[i].owners[0] < parkable[j].owners[0]
		}
		return parkable[i].url < parkable[j].url
	})
	parked := make(map[string]struct{}, len(parkable))
	for _, u := range parkable {
		if _, counted := polled[u.owners[0]]; !counted && !u.slow && len(polled) < minParkVoters {
			polled[u.owners[0]] = struct{}{}
			continue
		}
		parked[u.url] = struct{}{}
	}
	return parked
}

// parkState is the monitor's parking state. mu is a leaf lock: nothing else is taken under it.
type parkState struct {
	after        time.Duration
	pollInterval time.Duration

	// lastUsed holds provider name -> *atomic.Int64, the unix-nano stamp of its last use. A
	// provider first seen by a plan is stamped then, so a new process parks nothing for one window.
	lastUsed sync.Map

	mu sync.Mutex
	// owners is each planned url's providers: the gate re-reads their stamps, so a use unparks a
	// url at once and not at the next plan.
	owners map[string][]string
	parked map[string]struct{}
	// backupOnly is every url only backups list, parked or not (AnswerGap).
	backupOnly map[string]struct{}
	// predates is every url whose newest reading was taken before a poll that parking skipped.
	predates map[string]struct{}
	checks   map[string]*ParkCheck
}

// ParkingEnabled reports whether quiet backups are parked on this chain+interface.
func (m *EndpointMonitor) ParkingEnabled() bool { return m != nil && m.park.after > 0 }

// ParkPollInterval is the heartbeat of a parked backup; 0 when parking is off.
func (m *EndpointMonitor) ParkPollInterval() time.Duration { return m.park.pollInterval }

// NoteProviderUse stamps a provider as in use, which unparks its urls. It is on the relay path: with
// parking off it returns at once, otherwise it is one map read and one atomic store.
func (m *EndpointMonitor) NoteProviderUse(provider string, now time.Time) {
	if !m.ParkingEnabled() {
		return
	}
	if stamp, seen := m.park.useStamp(provider); seen {
		stamp.Store(now.UnixNano())
		return
	}
	fresh := new(atomic.Int64)
	fresh.Store(now.UnixNano())
	if _, raced := m.park.lastUsed.LoadOrStore(provider, fresh); raced {
		if stamp, seen := m.park.useStamp(provider); seen {
			stamp.Store(now.UnixNano())
		}
	}
}

// useStamp returns provider's last-use stamp, if it has one.
func (p *parkState) useStamp(provider string) (*atomic.Int64, bool) {
	value, seen := p.lastUsed.Load(provider)
	if !seen {
		return nil, false
	}
	stamp, ok := value.(*atomic.Int64)
	return stamp, ok
}

// providerQuiet reports whether provider has gone unused for longer than the window.
func (m *EndpointMonitor) providerQuiet(provider string, now time.Time) bool {
	stamp, seen := m.park.useStamp(provider)
	if !seen {
		m.NoteProviderUse(provider, now)
		return false
	}
	return now.Sub(time.Unix(0, stamp.Load())) > m.park.after
}

// headStoodStill reports whether a url's last answered poll came StallGrace or more after its highest
// block last went up. That is the clock of the head-stall rule, without the chain tip above the url
// that the rule also needs: when every polled url freezes together, only a parked one can raise the tip.
//
// It must do so before the chain is OutlierThreshold blocks ahead. Past that distance a parked
// backup's answer reads as an outlier. Two frozen urls that outvote the one backup left to bring back
// are a majority, which ChainState never overrules (MAG-4632): they hold the tip and are never marked.
// Against two backups it is a tie, and the tip follows the backups after about 30 s more.
//
// It is counted up to the last answer and not up to now, so a parked backup, or a url whose polls
// other pods make, never stands still because nobody asked it.
func (m *EndpointMonitor) headStoodStill(obs EndpointObservation) bool {
	return obs.LastSuccessfulPoll.Sub(obs.HighestBlockSince) >= m.StallGrace()
}

// UpdateParking plans parking again from the chain's current endpoints. The probe loop calls it once
// per cycle, after it has settled which endpoints are in rotation.
func (m *EndpointMonitor) UpdateParking(candidates []ParkCandidate, now time.Time) {
	if !m.ParkingEnabled() {
		return
	}
	byURL := make(map[string]*parkURL, len(candidates))
	for _, c := range candidates {
		u := byURL[c.URL]
		if u == nil {
			u = &parkURL{url: c.URL, quietBackup: true}
			byURL[c.URL] = u
		}
		u.owners = append(u.owners, c.Provider)
		u.votes = u.votes || c.Usable
		u.quietBackup = u.quietBackup && c.Backup
	}
	urls := make([]parkURL, 0, len(byURL))
	owners := make(map[string][]string, len(byURL))
	backupOnly := make(map[string]struct{}, len(byURL))
	for url, u := range byURL {
		slices.Sort(u.owners)
		u.owners = slices.Compact(u.owners)
		if u.quietBackup {
			backupOnly[url] = struct{}{}
		}
		for _, provider := range u.owners {
			if !m.providerQuiet(provider, now) {
				u.quietBackup = false
			}
		}
		_, tracked := m.GetTracker(url)
		obs, _ := m.GetObservation(url)
		u.votes = u.votes && tracked && obs.LatestBlock > 0 && obs.ConsecutivePollFailures == 0 && !m.headStoodStill(obs)
		u.slow = m.IsSlowPolled(url)
		owners[url] = u.owners
		urls = append(urls, *u)
	}
	parked := planParking(urls)

	m.park.mu.Lock()
	before := len(m.park.parked)
	m.park.owners, m.park.parked, m.park.backupOnly = owners, parked, backupOnly
	for url := range m.park.predates {
		if _, listed := byURL[url]; !listed {
			delete(m.park.predates, url)
		}
	}
	m.park.mu.Unlock()
	if len(parked) != before {
		utils.FormatInfo("parked backups changed: a parked backup is polled on the slow heartbeat until a request uses it",
			utils.LogAttr("chainID", m.chainID),
			utils.LogAttr("apiInterface", m.apiInterface),
			utils.LogAttr("parked", len(parked)),
			utils.LogAttr("before", before),
			utils.LogAttr("urls", len(urls)),
		)
	}
}

// IsParked reports whether the url is parked at now: the last plan parked it, and no provider that
// lists it has been used since.
func (m *EndpointMonitor) IsParked(endpointURL string, now time.Time) bool {
	if !m.ParkingEnabled() {
		return false
	}
	m.park.mu.Lock()
	_, parked := m.park.parked[endpointURL]
	owners := m.park.owners[endpointURL]
	m.park.mu.Unlock()
	if !parked {
		return false
	}
	for _, provider := range owners {
		if !m.providerQuiet(provider, now) {
			return false
		}
	}
	return true
}

// parkGate is the per-cycle decision for a parked url: skip the cycle unless the heartbeat is due. A
// skip marks the url's reading as predating skipped polls.
func (m *EndpointMonitor) parkGate(endpointURL string, now time.Time, sinceLastRealPoll time.Duration) bool {
	if !m.IsParked(endpointURL, now) || sinceLastRealPoll >= m.park.pollInterval {
		return false
	}
	m.park.mu.Lock()
	if m.park.predates == nil {
		m.park.predates = make(map[string]struct{})
	}
	m.park.predates[endpointURL] = struct{}{}
	m.park.mu.Unlock()
	m.noteGateSkip(endpointURL, metrics.TrackerGateSkipSourceParked)
	return true
}

// ReadingPredatesPark reports whether the url's newest reading was taken before a poll that parking
// skipped. Such a reading shows when the url was last asked, not where its node is, so nothing may
// call the url behind, dead or stuck on it. It turns false with the next answer, or once
// parkFailedPollsToJudge polls in a row have failed.
func (m *EndpointMonitor) ReadingPredatesPark(endpointURL string) bool {
	if !m.ParkingEnabled() {
		return false
	}
	m.park.mu.Lock()
	defer m.park.mu.Unlock()
	_, predates := m.park.predates[endpointURL]
	return predates
}

// noteReading ends ReadingPredatesPark for a url that has a new reading.
func (m *EndpointMonitor) noteReading(endpointURL string) {
	if !m.ParkingEnabled() {
		return
	}
	m.park.mu.Lock()
	delete(m.park.predates, endpointURL)
	m.park.mu.Unlock()
}

// AnswerGap is the longest a healthy url goes between two answered polls because of parking: 0 for a
// url that is never parked. It covers every backup, parked or not, since the last poll before a url
// is parked has to cover the wait for the first heartbeat.
func (m *EndpointMonitor) AnswerGap(endpointURL string) time.Duration {
	if !m.ParkingEnabled() {
		return 0
	}
	m.park.mu.Lock()
	defer m.park.mu.Unlock()
	if _, backup := m.park.backupOnly[endpointURL]; !backup {
		return 0
	}
	// The heartbeat runs on the first tracker cycle past the interval.
	return m.park.pollInterval + m.PollInterval()
}

// ParkCheck is one poll of a url made because a request picked it. Requests that pick the url while
// the poll runs share it.
type ParkCheck struct {
	StartedAt time.Time
	done      chan struct{}
	result    string
}

// Done is closed when the poll has finished.
func (c *ParkCheck) Done() <-chan struct{} { return c.done }

// Result is how the poll ended (metrics.ParkedCheck*). Read it only after Done is closed.
func (c *ParkCheck) Result() string { return c.result }

// CheckParked polls a url whose reading predates skipped polls, or joins the poll already running
// for it. It returns nil when the url's reading is current and there is nothing to check.
//
// The poll runs under the monitor's context, so a request that stops waiting leaves it to finish and
// record. It always asks the node and never borrows a peer pod's reading: it also proves that this
// pod reaches the url.
func (m *EndpointMonitor) CheckParked(endpointURL string, now time.Time) *ParkCheck {
	if !m.ReadingPredatesPark(endpointURL) {
		return nil
	}
	m.park.mu.Lock()
	defer m.park.mu.Unlock()
	if check := m.park.checks[endpointURL]; check != nil {
		return check
	}
	check := &ParkCheck{StartedAt: now, done: make(chan struct{})}
	if m.park.checks == nil {
		m.park.checks = make(map[string]*ParkCheck)
	}
	m.park.checks[endpointURL] = check
	go m.runParkCheck(endpointURL, check)
	return check
}

func (m *EndpointMonitor) runParkCheck(endpointURL string, check *ParkCheck) {
	ctx, cancel := context.WithTimeout(m.ctx, chaintracker.FetchTimeout()+pollNowUnstartedGrace+time.Second)
	defer cancel()
	ran, err := m.triggerPoll(ctx, endpointURL, true)
	switch {
	case ran && err == nil:
		check.result = metrics.ParkedCheckAnswered
	case ran:
		check.result = metrics.ParkedCheckFailed
	case errors.Is(err, chaintracker.ErrorPollNowHeldOff):
		check.result = metrics.ParkedCheckRateLimited
	default:
		check.result = metrics.ParkedCheckNotRun
	}
	m.park.mu.Lock()
	delete(m.park.checks, endpointURL)
	m.park.mu.Unlock()
	close(check.done)
}
