package endpointstate

import (
	"maps"
	"slices"
	"time"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// Slow polls of a WebSocket url (MAG-6734).
//
// A ws/wss url takes no relay (routersession.Endpoint.ServesDirectRelays): it is there for
// subscriptions. When its provider also has a url that takes relays and has a tracker, that url
// reads the node's head at the chain's interval, and the WebSocket url is asked only often enough to
// say whether it answers: a refusal opens the provider's refusal episode, a 429 holds the url off for
// new subscriptions too, a dead url shows in the failed polls, and its same-block count goes on.
//
// A slow reading is older than the windows that read it on a fast chain, so a url polled slowly is
// judged by its answers alone: it is left out of its provider's probe sample and out of the
// consensus vote (rpcsmartrouter). Its block still feeds the chain tip when it arrives.

// WebSocketPollInterval is how long a tracker waits between two polls of a slowly polled url. It is
// the router's first wait on a url that refuses it or limits it (holdoff.InitialHoldoff), and half of
// the longest wait between two polls of a failing one (chaintracker.BACKOFF_MAX_TIME).
const WebSocketPollInterval = 30 * time.Second

// ReviewWebSocketPolls decides which urls are polled slowly, from every endpoint of the pairing. The
// router calls it on each reconcile pass, so a url follows a change of the pairing within one: the
// answer is read again each time a tracker schedules its next poll.
//
// The decision is per url, and one url can be listed by two providers: it is polled slowly only when
// every provider that lists it also has a relay url with a tracker. On a chain whose own interval is
// WebSocketPollInterval or longer no url is: there is nothing to slow.
func (m *EndpointMonitor) ReviewWebSocketPolls(endpoints []*routersession.EndpointWithDirectConnection) {
	if m == nil {
		return
	}
	slow := map[string]struct{}{}
	if m.PollInterval() < WebSocketPollInterval {
		slow = m.webSocketURLsBesideATrackedURL(endpoints)
	}
	previous := m.slowPolled.Swap(&slow)
	if previous != nil && maps.Equal(*previous, slow) || previous == nil && len(slow) == 0 {
		return
	}
	names := make([]string, 0, len(slow))
	for url := range slow {
		names = append(names, metrics.NodeLogName("", url))
	}
	slices.Sort(names)
	utils.FormatInfo("websocket urls polled slowly: another url of their provider reads the head",
		utils.LogAttr("chainID", m.chainID),
		utils.LogAttr("apiInterface", m.apiInterface),
		utils.LogAttr("slowPollInterval", WebSocketPollInterval),
		utils.LogAttr("pollInterval", m.PollInterval()),
		utils.LogAttr("endpoints", names),
	)
}

// webSocketURLsBesideATrackedURL returns the urls that take no relay and whose every provider entry
// in endpoints has a url that takes relays and has a tracker.
func (m *EndpointMonitor) webSocketURLsBesideATrackedURL(endpoints []*routersession.EndpointWithDirectConnection) map[string]struct{} {
	// A provider name can stand in both tiers, as two entries.
	type entry struct {
		provider string
		backup   bool
	}
	readsHead := map[entry]bool{}
	m.mu.RLock()
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil || !ep.Endpoint.ServesDirectRelays() {
			continue
		}
		if _, tracked := m.trackers[ep.Endpoint.NetworkAddress]; tracked {
			readsHead[entry{ep.ProviderAddress, ep.Backup}] = true
		}
	}
	m.mu.RUnlock()

	slow, needed := map[string]struct{}{}, map[string]struct{}{}
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil || ep.Endpoint.ServesDirectRelays() {
			continue
		}
		if readsHead[entry{ep.ProviderAddress, ep.Backup}] {
			slow[ep.Endpoint.NetworkAddress] = struct{}{}
		} else {
			needed[ep.Endpoint.NetworkAddress] = struct{}{}
		}
	}
	for url := range needed {
		delete(slow, url)
	}
	return slow
}

// IsSlowPolled reports whether the url is polled every WebSocketPollInterval (ReviewWebSocketPolls).
// Its last reading can then be that old while the url is fine, so no rule that reads a block's age,
// or compares it with the chain's head, may judge the url by it.
func (m *EndpointMonitor) IsSlowPolled(endpointURL string) bool {
	if m == nil {
		return false
	}
	slow := m.slowPolled.Load()
	if slow == nil {
		return false
	}
	_, found := (*slow)[endpointURL]
	return found
}

// pollIntervalFloor is the tracker's PollIntervalFloor for the url: WebSocketPollInterval while it is
// polled slowly, no floor otherwise. MinPollInterval, the lower limit of every url's interval, is
// already in the interval the tracker is given.
func (m *EndpointMonitor) pollIntervalFloor(endpointURL string) time.Duration {
	if m.IsSlowPolled(endpointURL) {
		return WebSocketPollInterval
	}
	return 0
}
