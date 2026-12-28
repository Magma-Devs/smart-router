package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	rpcInterfaceMessages "github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	rpcclient "github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// Note: Configuration constants are now in WebsocketConfig (websocket_config.go)

// directActiveSubscription holds state for an active upstream subscription
type directActiveSubscription struct {
	// Upstream connection info
	upstreamPool         *UpstreamWSPool
	upstreamConnection   *UpstreamWSConnection // The specific connection used for this subscription
	upstreamSubscription *rpcclient.ClientSubscription
	upstreamID           string // ID returned by upstream node; on an XRP Ledger chain, whose nodes return none, the subscription's key (upstreamSubscriptionID)

	// provider names upstreamPool's url, as the router's per-provider series do (upstreamNameOf).
	// Fixed with the pool when the subscription is created, so the listener reads it unlocked.
	provider string
	// upstreamCount is the subscription's place in smartrouter_upstream_subscriptions_active,
	// counted from registerSubscriptionLocked to retireSubscriptionLocked. Guarded by dwsm.lock.
	upstreamCount upstreamSubscriptionCount

	// Router-generated info - each client gets their own router ID
	// that maps to the shared upstream ID. This enables proper deduplication
	// where multiple clients can share one upstream subscription while each
	// having their own unique subscription ID for unsubscribe operations.
	clientRouterIDs map[string]string // clientKey -> routerID

	// hashedParams is the key activeSubscriptions holds this subscription under, fixed when it
	// is registered. Every goroutine, deferred cleanup and watcher carries this key, so it
	// must never change: a key that moved would leave each of them looking at whichever
	// subscription held the key afterwards, or at none.
	hashedParams string

	// paramsHash is what a client subscribing to this method with these params hashes to, and
	// the key of the joinableSubscriptions entry that sends such a client here. It is the same
	// string as hashedParams, except for a subscription registered while a displaced one still
	// held the params key (registerSubscriptionLocked).
	paramsHash string

	// Subscription params for restoration after reconnect, and on an XRP Ledger chain the
	// subscription's name on unsubscribe (see rippledConvention)
	subscriptionParams []byte // Original subscription params (JSON)
	subscribeMethod    string // Method name (e.g., "eth_subscribe", "subscribe")

	// isWrite is read once from the API's spec category when the subscription is created.
	// It marks a subscribe method whose params are a write — Substrate's
	// author_submitAndWatchExtrinsic and transactionWatch_v1_submitAndWatch are the only
	// ones in the catalogue today — rather than a subscription request that merely asks to
	// be told about something.
	//
	// handleUpstreamDisconnect reads it before ever touching the reconnect/restore path: a
	// restore replays subscriptionParams to the node verbatim, and for a write that is the
	// client's signed extrinsic, so the replay is a second submission of something that may
	// already have executed. relaypolicy's ordinary relay path refuses to retry a write for
	// exactly this reason (relaypolicy/policy.go's stateful guard); nothing on the
	// subscription path had carried the same rule until now (MAG-5331). A write subscription
	// that drops is ended, never restored, whatever the cause.
	isWrite bool

	// pushMethod is the method of the pushes the node has sent on a write subscription
	// (author_extrinsicUpdate for author_submitAndWatchExtrinsic), recorded from the first one.
	// endWriteSubscription names its final frame with it: a client library routes a push by that
	// name plus the subscription id (polkadot.js keys its handler author_extrinsicUpdate::<id>),
	// so a frame named after the subscribe call never reaches the caller. Nil until the first
	// push; only a write subscription records it.
	pushMethod atomic.Pointer[string]

	// unsubscribeMethod is what the node is told to drop this subscription with on the paths
	// where no client message names the method: the teardown that runs when the last client
	// goes, a failed restore's cleanup, and the discard of a subscription a restore re-opened
	// onto an entry that had gone. It is resolved from the spec once, when the subscription is
	// created (resolveTeardownUnsubscribeMethod), rather than derived at each call site by
	// string surgery whose fallback was the literal "unsubscribe" — a method only Tendermint
	// has, so every other non-EVM chain rejected the call and kept publishing into the pooled
	// connection (MAG-4278 item 1, the MAG-3366 leak shape).
	//
	// Empty when the spec declares no unsubscribe this subscription can be dropped with. The
	// node is then told nothing, because a call it does not answer to cannot stop it.
	//
	// A restore keeps it: it re-subscribes with the same method, so the pairing still holds.
	unsubscribeMethod string

	// numericIDs records that this chain numbers its subscriptions rather than naming
	// them, read once from the subscribe response the node actually sent. It is a property
	// of the chain, so it survives a reconnect even though upstreamID does not.
	//
	// It is the ONLY source of this fact. Every site that renders an id for the wire — the
	// subscribe reply, a joining client's reply, the per-frame rewrite, the param sent
	// upstream on teardown — reads it rather than re-sniffing whatever JSON is nearest,
	// because re-deriving invites the sites to disagree: an upstream that numbers the
	// subscribe result but quotes the id in its pushes would otherwise hand the client a
	// number at subscribe time and quoted ids in every frame after.
	numericIDs bool

	// Client tracking - multiple clients can share one upstream subscription
	connectedClients map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]

	// clientDetached is closed for a client the moment it leaves this subscription by
	// any path, so its disconnect watcher can stop waiting on a socket that may stay
	// open for days after the client unsubscribed.
	clientDetached map[string]chan struct{}

	// holders counts each holder's attached clients (subscriptionHolder: a client's address, the
	// same on every connection it opens), and clientHolders is each attached client's
	// holder. Kept with connectedClients by attachClientLocked and releaseClientLocked, for the
	// per-client cap on XRP Ledger subscriptions (reserveSubscriptionPlace).
	holders       map[string]int
	clientHolders map[string]string

	// streams is the stream subscription this is, on an XRP Ledger chain, when it follows streams
	// and nothing else (xrplStreamVersion): several client subscriptions share it, each handed the
	// frames of its own streams. Nil for every other subscription. Set when the subscription is
	// created, from its params, and never changed.
	streams *xrplStreamVersion

	// clientStreamSubscribes is, on a stream subscription, the client subscriptions each attached
	// client holds on it: one for each subscribe of the client's that it serves (xrplStreamSubscribe).
	// A client's pushes are counted from them (xrplFrameCopies), and an unsubscribe names one of
	// them. Kept by attachClientLocked's callers and releaseClientLocked, under dwsm.lock.
	clientStreamSubscribes map[string][]xrplStreamSubscribe

	// clientRecords is what each attached client's subscription_end reports, and clientEndReasons
	// why a client is about to leave; releaseClientLocked reports the end through onClientEnd, which
	// the manager sets on the subscriptions it opens (subscription_end.go).
	clientRecords    map[string]*subscriptionClient
	clientEndReasons map[string]string
	onClientEnd      func(client *subscriptionClient, reason string)

	// First reply cached for deduplication
	firstReply *pairingtypes.RelayReply

	// Original result from upstream for Tendermint (stores {"query":"..."} format) and XRP
	// Ledger (the node's answer to the subscribe). Used when joining clients need the original
	// response format
	originalResult json.RawMessage

	// Lifecycle
	ctx          context.Context
	cancel       context.CancelFunc
	closeSubChan chan struct{}
	closeSubOnce sync.Once
	messagesChan chan *rpcclient.JsonrpcMessage

	// endReason is why the subscription itself is ending, set by the path that ends it before it
	// drops the subscription's clients: each client still attached reports it as its end_reason.
	endReason atomic.Pointer[string]

	// Restoration state
	restoring atomic.Bool // Prevents concurrent restoration attempts

	// restoresWithoutProgress counts restores since the last progress: a restored
	// subscription that stayed up for restoreStableAfter. Past maxRestoresWithoutProgress
	// the subscription is given up.
	//
	// Each WS restore spawns a fresh listener, whose own failure spawns the next restore, so
	// without a bound a node that accepts a subscribe and drops it immediately is
	// re-subscribed for the life of the process — one round trip per cycle, on every
	// subscription it does this to. The gRPC manager has carried this bound since MAG-4177;
	// this is the WebSocket side catching up (MAG-4278 item 11).
	restoresWithoutProgress atomic.Int32

	// lastRestoredAt is when the last restore committed, in unix nanoseconds; 0 for none.
	lastRestoredAt atomic.Int64
}

// attachClientLocked registers a client, of holder, on the subscription. The caller holds
// dwsm.lock, or owns the subscription exclusively as StartSubscription does before publishing it.
func (s *directActiveSubscription) attachClientLocked(clientKey, holder, routerID string, sender *common.SafeChannelSender[*pairingtypes.RelayReply]) {
	s.connectedClients[clientKey] = sender
	s.clientRouterIDs[clientKey] = routerID
	if s.clientDetached == nil {
		s.clientDetached = make(map[string]chan struct{})
	}
	s.clientDetached[clientKey] = make(chan struct{})
	if _, counted := s.clientHolders[clientKey]; !counted {
		if s.holders == nil {
			s.holders = make(map[string]int)
			s.clientHolders = make(map[string]string)
		}
		s.clientHolders[clientKey] = holder
		s.holders[holder]++
	}
}

// releaseClientLocked takes a client off the subscription: it closes the client's reply
// channel so the ingress forwarder goroutine ranging over it ends, drops the client's
// bookkeeping, and wakes the client's disconnect watcher. It is the one place a client
// leaves through, whatever the reason, so no path can forget one of those steps again
// (MAG-3722). Idempotent. Returns the client's router id, "" when it was not attached.
func (s *directActiveSubscription) releaseClientLocked(clientKey string) (routerID string, wasAttached bool) {
	sender, wasAttached := s.connectedClients[clientKey]
	if wasAttached {
		sender.Close()
		delete(s.connectedClients, clientKey)
	}
	routerID = s.clientRouterIDs[clientKey]
	delete(s.clientRouterIDs, clientKey)
	delete(s.clientStreamSubscribes, clientKey)
	if detached, ok := s.clientDetached[clientKey]; ok {
		close(detached)
		delete(s.clientDetached, clientKey)
	}
	if holder, counted := s.clientHolders[clientKey]; counted {
		delete(s.clientHolders, clientKey)
		if s.holders[holder]--; s.holders[holder] <= 0 {
			delete(s.holders, holder)
		}
	}
	s.reportClientEndLocked(clientKey)
	return routerID, wasAttached
}

// detachedSignal returns the channel closed when clientKey leaves this subscription. A nil
// channel never fires, which is the right answer for a client that is not attached.
func (s *directActiveSubscription) detachedSignal(clientKey string) <-chan struct{} {
	return s.clientDetached[clientKey]
}

// stopUpstreamListener ends listenForUpstreamMessages. Safe to call more than once.
func (s *directActiveSubscription) stopUpstreamListener() {
	s.closeSubOnce.Do(func() {
		if s.closeSubChan != nil {
			close(s.closeSubChan)
		}
	})
}

// pendingSubscriptionsBroadcastManager handles synchronization for concurrent subscription requests
type pendingSubscriptionsBroadcastManager struct {
	broadcastChannelList []chan bool
	// missed is the failed attempts of a replacement whose walk opened nothing (replaceInBackground),
	// set before the entry is settled, so the clients that waited on it go on from where it ended
	// (selectPastWalk). Nil for a client's open, and for a replacement that tried nothing.
	missed *missedWalk
}

func (psbm *pendingSubscriptionsBroadcastManager) broadcastToChannelList(value bool) {
	for _, ch := range psbm.broadcastChannelList {
		ch <- value
	}
}

// DirectWSSubscriptionManager manages WebSocket subscriptions directly to upstream endpoints
// without going through a provider-relay network. It implements chainlib.WSSubscriptionManager.
//
// The gRPC counterpart is DirectGRPCSubscriptionManager, which follows the same shape:
// one upstream stream per distinct subscription, fanned out to per-client channels.
type DirectWSSubscriptionManager struct {
	// Client-facing (reuse existing patterns)
	connectedClients map[string]map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]
	// First key: clientKey (dappID:ip:wsUID), Second key: hashedParams

	// Active subscriptions keyed by hashedParams
	activeSubscriptions map[string]*directActiveSubscription

	// joinableSubscriptions is the subscription a client arriving with these params joins,
	// keyed by the hash of the method and params it sent. It is the whole of the lookup a
	// subscribe does; activeSubscriptions is the lifecycle record that every sweep, scan and
	// teardown works through.
	//
	// They are separate because a subscription can keep serving the clients it has while
	// taking no new ones. One whose url the router took out of rotation is dropped from here
	// and stays in activeSubscriptions under its own key, which no arriving client can hash to
	// (displaceSubscriptionLocked, MAG-5405). Presence in activeSubscriptions must never be
	// read as "a client may join this": a subscription being torn down is in there too.
	// Guarded by lock.
	joinableSubscriptions map[string]*directActiveSubscription

	// displacedSubscriptions counts how many subscriptions this manager has displaced, so a
	// subscription registered while a displaced one holds the params key takes a key of its
	// own. Guarded by lock.
	displacedSubscriptions uint64

	// liveSubscriptions is every live subscription by the hash of the method and params a client
	// sends for it, oldest first: the one joinableSubscriptions holds and every displaced one. It
	// keeps a displaced subscription within reach of a join (joinableNowLocked,
	// joinLiveSubscriptionOn, openFailed, MAG-5405). Written only where a subscription is
	// registered and retired, so it holds exactly the subscriptions activeSubscriptions holds.
	// Guarded by lock.
	liveSubscriptions map[string][]*directActiveSubscription

	// streamVersions holds, on an XRP Ledger chain, each stream subscription a subscribe has chosen
	// and not yet attached its client to or failed on (chooseStreamVersion), keyed by its params
	// key, so a subscribe arriving while it opens sees it as it sees a live one. Guarded by lock.
	streamVersions map[string]*xrplStreamVersion

	// errorFrameReporter writes the relay_end of an error frame a node sends on an open
	// subscription (SetErrorFrameReporter; PRD §5.7, MAG-5598). Nil until the server sets it.
	errorFrameReporter atomic.Pointer[subscriptionErrorFrameReporter]
	// refusalObserver gets every failed connect or subscribe attempt, with its url, for the
	// listener's refusal path (subscriptionRefusalObserver, MAG-6269).
	refusalObserver atomic.Pointer[subscriptionRefusalObserver]

	// Pending subscriptions for deduplication
	pendingSubscriptions map[string]*pendingSubscriptionsBroadcastManager

	// closed is set by Close, so a replacement whose open ends after it registers nothing
	// (replaceInBackground). Guarded by lock.
	closed bool

	// replacements is the context a replacement opened in the background walks under
	// (replaceInBackground), and Close ends it with stopReplacements: a walk in flight stops
	// where it is, as the gRPC manager's ends with its context, rather than move on after Close
	// to the next url, through a pool Close no longer holds and so never closes. Set once, by
	// NewDirectWSSubscriptionManager.
	replacements     context.Context
	stopReplacements context.CancelFunc

	// endErrors holds why the manager ended a subscription of a connection, keyed by client key:
	// chainlib.ErrSubscriptionClientTooSlow when dropSlowClient dropped the client,
	// chainlib.ErrSubscriptionUpstreamLost when the router gave the subscription up
	// (giveUpSubscription), and chainlib.ErrSubscriptionUpstreamLeftRotation when it ended one whose
	// url left rotation (EndSubscriptionsOutOfRotation). An entry stays until the ingress reads it (SubscriptionEndError) and
	// closes the client's socket, or the connection ends (forgetClientLocked). The gRPC manager
	// keeps its end reasons the same way (DirectGRPCSubscriptionManager.endErrors). Guarded by lock.
	endErrors map[string]error

	// leftRotationOwed is the read subscriptions the last EndSubscriptionsOutOfRotation cycle left
	// live though their url's wait had passed, because a client connection of theirs carried a live
	// write subscription that their end would have closed with it (MAG-5868). The next cycle ends
	// each one whose connections carry none by then, while its url is still out of rotation with
	// another url to take it, whatever its url's wait says. Guarded by leftRotationOwedLock, a leaf
	// lock: nothing else is taken while it is held.
	leftRotationOwedLock sync.Mutex
	leftRotationOwed     map[*directActiveSubscription]struct{}

	// beforeRestoreCommit, when set, runs in handleUpstreamDisconnect after the node has
	// answered the re-subscribe and before the result is committed under dwsm.lock. Nil
	// outside tests; tests use it to hold a restore at exactly that point.
	beforeRestoreCommit func()

	// beforeRestoreReserve, when set, runs in handleUpstreamDisconnect once the pool has
	// reconnected and before the restore reserves its new connection. Nil outside tests; tests use
	// it to subscribe in that window.
	beforeRestoreReserve func()

	// beforeUnsubscribeRelease, when set, runs in Unsubscribe after its first critical section
	// has released dwsm.lock and before the node is called and the client released under it
	// again. Nil outside tests; tests use it to act in the window between the two.
	beforeUnsubscribeRelease func()

	// Upstream connection pools keyed by endpoint URL
	upstreamPools map[string]*UpstreamWSPool

	// Subscription ID mapping
	idMapper *SubscriptionIDMapper

	// Dependencies
	metricsManager metrics.ConsumerMetricsManagerInf
	// connObservers is what is told about the connections of each provider's pools (SetConnObservers).
	connObservers  func(providerName string, secure bool) common.UpstreamConnObserver
	connectionType string
	chainID        string
	apiInterface   string

	// Upstream endpoint tiers, the optimizer, sticky sessions and endpoint selection, shared
	// with the gRPC manager. Two-tier separation matches the HTTP backup model: the backup
	// tier is only consulted when primary is exhausted.
	subscriptionEndpoints

	// Configuration - all configurable parameters
	config *WebsocketConfig

	// clientSendGrace is how long a push waits for room in a client's full reply channel before
	// the client is dropped as a slow consumer. NewDirectWSSubscriptionManager sets it to
	// subscriptionClientSendGrace; a test may raise it before the first subscription starts.
	clientSendGrace time.Duration

	// Rate limiting - per-client subscription rate limits
	rateLimiter *ClientRateLimiter

	// Total subscription counter for global limit tracking
	totalSubscriptions atomic.Int64

	// ownSubscriptions numbers the subscriptions no other client may join (ownSubscriptionKey).
	ownSubscriptions atomic.Uint64

	// subscriptionHoldoff holds a url off for this manager's subscriptions alone, after its node
	// said it serves as many subscribing clients as it allows (NODE_SUBSCRIPTION_CAPACITY). Nothing
	// else reads it, so the url's relays and its chain tracker's poll, which read the shared
	// registry, go on. Read through subscriptionHoldoffs.
	subscriptionHoldoff     *holdoff.Registry
	subscriptionHoldoffOnce sync.Once

	// opening counts, by holder, the subscribes that hold a place under the per-client cap on XRP
	// Ledger subscriptions and have not attached their client yet (reserveSubscriptionPlace).
	// Guarded by lock.
	opening map[string]int

	// routerStopping is the Done channel of the context Start was given, which the router's stop
	// cancels and the listener closes its connections on. Nil, never ready, on a manager that was
	// not started. Guarded by lock.
	routerStopping <-chan struct{}

	lock sync.RWMutex
}

// WebSocketEndpointOptimizer is an interface for selecting WebSocket endpoints
// This allows using ProviderOptimizer or a simple round-robin fallback
type WebSocketEndpointOptimizer interface {
	// ChooseUpstream selects the best endpoint(s) from available addresses
	ChooseUpstream(ctx context.Context, allAddresses []string, ignoredProviders map[string]struct{}, cu uint64, requestedBlock int64) (addresses []string)
	// AppendRelayData updates metrics after successful relay
	AppendRelayData(provider string, latency time.Duration, cu, syncBlock uint64)
	// AppendRelayFailure updates metrics after failed relay
	AppendRelayFailure(providerAddress string)
}

// NewDirectWSSubscriptionManager creates a new direct WebSocket subscription manager.
// If config is nil, DefaultWebsocketConfig() will be used.
//
// wsEndpoints is the primary tier — selectEndpoint serves these first.
// wsBackupEndpoints is the backup tier — only consulted when primary is exhausted.
// Either slice may be nil or empty; both must not be empty for selection to succeed.
func NewDirectWSSubscriptionManager(
	metricsManager metrics.ConsumerMetricsManagerInf,
	connectionType string,
	chainID string,
	apiInterface string,
	wsEndpoints []*common.NodeUrl,
	wsBackupEndpoints []*common.NodeUrl,
	optimizer WebSocketEndpointOptimizer,
	config *WebsocketConfig,
) *DirectWSSubscriptionManager {
	// Use default config if none provided
	if config == nil {
		config = DefaultWebsocketConfig()
	}

	dwsm := &DirectWSSubscriptionManager{
		connectedClients:      make(map[string]map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]),
		activeSubscriptions:   make(map[string]*directActiveSubscription),
		joinableSubscriptions: make(map[string]*directActiveSubscription),
		liveSubscriptions:     make(map[string][]*directActiveSubscription),
		pendingSubscriptions:  make(map[string]*pendingSubscriptionsBroadcastManager),
		endErrors:             make(map[string]error),
		upstreamPools:         make(map[string]*UpstreamWSPool),
		idMapper:              NewSubscriptionIDMapper(),
		metricsManager:        metrics.SafeMetrics(metricsManager),
		connectionType:        connectionType,
		chainID:               chainID,
		apiInterface:          apiInterface,
		subscriptionEndpoints: newSubscriptionEndpoints("DirectWS",
			"no WebSocket endpoints available (primary and backup both exhausted)", chainID,
			wsEndpoints, wsBackupEndpoints, optimizer),
		config:          config,
		rateLimiter:     NewClientRateLimiter(config),
		clientSendGrace: subscriptionClientSendGrace,
		opening:         make(map[string]int),
	}
	dwsm.refusing = dwsm.refusesSubscription
	dwsm.heldOffForSubscriptions = func(url string) bool { return dwsm.subscriptionHoldoffs().HeldOff(url, url) }
	dwsm.replacements, dwsm.stopReplacements = context.WithCancel(context.Background())
	return dwsm
}

// SetEndpointNames gives the manager its endpoints' provider names, by URL, which relay_end writes
// for the upstream a subscription request went to.
func (dwsm *DirectWSSubscriptionManager) SetEndpointNames(names map[string]string) {
	dwsm.endpointNames.set(names)
}

// SetConnObservers gives the manager what is told about the connections its pools open, by provider
// name and whether the url uses TLS. Call it before the manager serves.
func (dwsm *DirectWSSubscriptionManager) SetConnObservers(observers func(providerName string, secure bool) common.UpstreamConnObserver) {
	dwsm.connObservers = observers
}

// SetErrorFrameReporter gives the manager what writes the relay_end of an error frame a node sends
// on an open subscription.
func (dwsm *DirectWSSubscriptionManager) SetErrorFrameReporter(reporter subscriptionErrorFrameReporter) {
	if reporter == nil {
		dwsm.errorFrameReporter.Store(nil)
		return
	}
	dwsm.errorFrameReporter.Store(&reporter)
}

// SetRefusalObserver gives the manager what reads its failed attempts for a refusal of the router.
func (dwsm *DirectWSSubscriptionManager) SetRefusalObserver(observer subscriptionRefusalObserver) {
	if observer == nil {
		dwsm.refusalObserver.Store(nil)
		return
	}
	dwsm.refusalObserver.Store(&observer)
}

// countRefusedSubscribe counts a subscribe the node refused with a JSON-RPC error (PRD §5.7). A
// transport failure is the connection's and is not counted here.
func (dwsm *DirectWSSubscriptionManager) countRefusedSubscribe(method string, isWrite bool, err error) {
	var nodeErr *rpcclient.JsonError
	if errors.As(err, &nodeErr) {
		countSubscriptionNodeError(dwsm.chainID, dwsm.apiInterface, method, isWrite, nodeErr)
	}
}

// countErrorFrame counts an error frame the node sent on activeSub, and writes its relay_end
// (PRD §5.7). The subscription still ends as before.
func (dwsm *DirectWSSubscriptionManager) countErrorFrame(activeSub *directActiveSubscription, nodeErr *rpcclient.JsonError) {
	routerError := countSubscriptionNodeError(dwsm.chainID, dwsm.apiInterface, activeSub.subscribeMethod, activeSub.isWrite, nodeErr)
	reporter := dwsm.errorFrameReporter.Load()
	if reporter == nil {
		return
	}
	dwsm.lock.RLock()
	upstream := dwsm.upstreamNameOf(activeSub)
	dwsm.lock.RUnlock()
	(*reporter)(activeSub.subscribeMethod, upstream, nodeErr, routerError)
}

// upstreamNameOf names the provider of activeSub's upstream.
func (dwsm *DirectWSSubscriptionManager) upstreamNameOf(activeSub *directActiveSubscription) string {
	if activeSub == nil || activeSub.upstreamPool == nil || activeSub.upstreamPool.nodeUrl == nil {
		return ""
	}
	return dwsm.endpointNames.name(activeSub.upstreamPool.nodeUrl.Url)
}

// SetEndpoints replaces both tiers with the currently-serving WebSocket endpoints and
// reports whether anything actually changed. See subscriptionEndpoints.setEndpoints.
func (dwsm *DirectWSSubscriptionManager) SetEndpoints(wsEndpoints, wsBackupEndpoints []*common.NodeUrl) (changed bool) {
	if !dwsm.setEndpoints(wsEndpoints, wsBackupEndpoints) {
		return false
	}
	dwsm.lock.RLock()
	scaleDownDepartedPools(&dwsm.subscriptionEndpoints, dwsm.upstreamPools)
	dwsm.lock.RUnlock()
	return true
}

// Start starts the background cleanup goroutine for the DirectWSSubscriptionManager.
// This should be called once after creating the manager.
func (dwsm *DirectWSSubscriptionManager) Start(ctx context.Context) {
	dwsm.lock.Lock()
	dwsm.routerStopping = ctx.Done()
	dwsm.lock.Unlock()
	go dwsm.cleanupStaleSubscriptions(ctx)
	utils.FormatInfo("DirectWS: started subscription manager",
		utils.LogAttr("chainID", dwsm.chainID),
		utils.LogAttr("cleanupInterval", dwsm.config.CleanupInterval),
		utils.LogAttr("maxSubsPerClient", dwsm.config.MaxSubscriptionsPerClient),
		utils.LogAttr("maxTotalSubscriptions", dwsm.config.MaxTotalSubscriptions),
		utils.LogAttr("subscriptionsPerMinutePerClient", dwsm.config.SubscriptionsPerMinutePerClient),
	)
}

// cleanupStaleSubscriptions periodically removes stale subscriptions with cancelled contexts.
func (dwsm *DirectWSSubscriptionManager) cleanupStaleSubscriptions(ctx context.Context) {
	ticker := time.NewTicker(dwsm.config.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			utils.FormatDebug("DirectWS: cleanup goroutine stopped")
			return
		case <-ticker.C:
			dwsm.performCleanup()
		}
	}
}

// performCleanup removes subscriptions with cancelled contexts and cleans up orphaned clients
// dropSubscriptionLocked releases every client on the subscription (their reply channels close
// and their watchers wake), forgets its ids and retires it, telling the node. Used by the
// periodic sweep and by cleanupSubscription. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) dropSubscriptionLocked(hashedParams string, activeSub *directActiveSubscription) {
	if reason := activeSub.endReason.Load(); reason != nil {
		activeSub.noteEndOfAllLocked(*reason)
	}
	for clientKey := range activeSub.connectedClients {
		activeSub.releaseClientLocked(clientKey)
		dwsm.forgetSubscriptionForClientLocked(clientKey, hashedParams, false)
	}
	dwsm.idMapper.RemoveAllForUpstream(activeSub.upstreamID)
	dwsm.teardownSubscriptionLocked(hashedParams, activeSub, true)
}

func (dwsm *DirectWSSubscriptionManager) performCleanup() {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	removedSubs := 0
	removedClients := 0

	// Clean up subscriptions with no connected clients or cancelled contexts
	for hashedParams, activeSub := range dwsm.activeSubscriptions {
		// Check if subscription context is done
		select {
		case <-activeSub.ctx.Done():
			// Context cancelled, clean up
			utils.FormatDebug("DirectWS: cleaning up subscription with cancelled context",
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			)
			dwsm.dropSubscriptionLocked(hashedParams, activeSub)
			removedSubs++
			continue
		default:
			// Context still active
		}

		// Remove clients with closed/cancelled contexts
		// Note: We can't check if SafeChannelSender is closed directly,
		// so we rely on the subscription context and client disconnect handlers

		// If no clients left, close the subscription, unless it is a replacement kept for the
		// next client of a feed whose clients are still on a displaced subscription.
		if len(activeSub.connectedClients) == 0 && !dwsm.keepsForClientsLocked(activeSub) {
			utils.FormatDebug("DirectWS: cleaning up subscription with no clients",
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			)
			dwsm.dropSubscriptionLocked(hashedParams, activeSub)
			removedSubs++
		}
	}

	// Rate limiters for clients that never got a subscription registered (a failed
	// subscribe, or a client that only unsubscribed) have no disconnect hook of their
	// own; an entry idle for longer than its refill time is indistinguishable from a
	// fresh one, so it can go.
	dwsm.rateLimiter.SweepIdle(time.Now())

	// Clean up orphaned client entries (clients with no subscriptions)
	for clientKey, subs := range dwsm.connectedClients {
		// Check if subscriptions still exist in activeSubscriptions
		for hashedParams := range subs {
			if _, exists := dwsm.activeSubscriptions[hashedParams]; !exists {
				delete(subs, hashedParams)
			}
		}
		if len(subs) == 0 {
			delete(dwsm.connectedClients, clientKey)
			dwsm.stickyStore.Delete(clientKey)
			removedClients++
		}
	}

	// Log warning if subscription count is high
	totalSubs := len(dwsm.activeSubscriptions)
	if totalSubs > dwsm.config.MaxTotalSubscriptions {
		utils.FormatWarning("DirectWS: subscription count high, potential memory issue", nil,
			utils.LogAttr("current", totalSubs),
			utils.LogAttr("threshold", dwsm.config.MaxTotalSubscriptions),
		)
	}

	if removedSubs > 0 || removedClients > 0 {
		utils.FormatDebug("DirectWS: cleanup completed",
			utils.LogAttr("removedSubscriptions", removedSubs),
			utils.LogAttr("removedClients", removedClients),
			utils.LogAttr("activeSubscriptions", len(dwsm.activeSubscriptions)),
			utils.LogAttr("connectedClients", len(dwsm.connectedClients)),
		)
	}
}

// noteSubscribeFailure applies a failed connect/subscribe attempt's consequences. A
// rate-limited attempt is held off instead of scored — the endpoint is busy, not broken,
// and an availability sample of 0 is the demotion the rate-limit contract forbids
// (docs/RATE-LIMIT-HOLDOFF.md). A node that answered the subscribe with a JSON-RPC error
// refused it: that is its answer, read by the registry like any node error
// (subscribeRefusalVerdict), and scored only when the registry puts the endpoint at fault. A
// node that serves as many subscribing clients as it allows is held off for subscriptions alone
// (holdOffSubscriptionsOn), so the url's chain tracker, which reads the shared registry, goes on
// polling it. A subscribe that never reached the node (subscribeNeverSent) says nothing about it
// and books nothing, one the url's full pool refused included: selection leaves that url out
// while its pool stays full (refusesSubscription), so nothing is held against it. An upgrade the
// node refused with HTTP 401, 402 or 403 is a refusal of the router: the listener's refusal path
// counts it and probes the url, and it is neither scored nor held off (rulebook Part I R-I, "For
// this request: like C3 - retry elsewhere, not scored, no pause"; MAG-6269). Any other failure,
// where no answer came back, penalizes the optimizer as before. An attempt the router sent for
// itself (sentForRouter) is held off the same way and penalizes nothing: it gives no score sample.
// The WS path works on bare node URLs with no provider name in scope, so the URL keys both registry
// tiers — WS hold-offs are per-URL and do not escalate across a vendor.
func (dwsm *DirectWSSubscriptionManager) noteSubscribeFailure(url string, err error, sender attemptSender) {
	if subscribeNeverSent(err) {
		return
	}
	// An upgrade the node refused with HTTP 401, 402 or 403 is a refusal of the router, which the
	// listener's refusal path counts and probes (rulebook Part I R-I; MAG-6269).
	if observer := dwsm.refusalObserver.Load(); observer != nil {
		(*observer)(url, err)
	}
	if status, ok := rpcclient.HandshakeStatusCode(err); ok && common.RESTStatusRefusesRouter(status) {
		// Not scored, no pause: the refusal is about the router's key, plan or address, which the
		// refusal path handles, not about whether the url serves.
		return
	}
	if errors.Is(err, common.StatusCodeError429) {
		retryAfter, _ := common.RetryAfterFrom(err)
		dwsm.holdOffSubscribeEndpoint(url, retryAfter)
		return
	}
	scores := dwsm.optimizer != nil && sender == sentForClient
	if verdict, refused := dwsm.subscribeRefusalVerdict(err); refused {
		switch {
		case verdict == common.RouterErrorNodeSubscriptionCapacity:
			dwsm.holdOffSubscriptionsOn(url)
		case verdict.IsRateLimited():
			dwsm.holdOffSubscribeEndpoint(url, 0)
		case verdict.EndpointAtFault() && scores:
			dwsm.optimizer.AppendRelayFailure(url)
		}
		return
	}
	if scores {
		dwsm.optimizer.AppendRelayFailure(url)
	}
}

// errSubscribeNotSent marks a subscribe the router gave up on before sending anything: its params
// do not make a request, or the connection it was given has no client.
var errSubscribeNotSent = errors.New("subscribe not sent")

// subscribeNeverSent reports whether a failed subscribe never reached the node: the router refused
// it (errSubscribeNotSent), rpcclient could not build the request (rpcclient.ErrRequestNotSent),
// or every connection the url's pool may open already carries a subscription
// (ErrNoFreeUpstreamConnection).
func subscribeNeverSent(err error) bool {
	return errors.Is(err, errSubscribeNotSent) || errors.Is(err, rpcclient.ErrRequestNotSent) || reserveRefusedForRoom(err)
}

// subscribeRefusalVerdict classifies a subscribe the node answered with a JSON-RPC error, as the
// relay path classifies a node error: in the chain's scope (common.ChainScopeOf), on the JSON-RPC
// table, from the error's code and its text (common.JSONRPCErrorText, which reads a CometBFT
// -32603's data).
// refused is false for a failure that carries no such answer.
func (dwsm *DirectWSSubscriptionManager) subscribeRefusalVerdict(err error) (verdict *common.RouterError, refused bool) {
	var nodeError *rpcclient.JsonError
	if !errors.As(err, &nodeError) {
		return nil, false
	}
	text := common.JSONRPCErrorText(nodeError.Code, nodeError.Message, nodeError.Data)
	return common.ClassifyErrorIn(nil, common.ChainScopeOf(dwsm.chainID), common.TransportJsonRPC, nodeError.Code, text), true
}

// holdOffSubscribeEndpoint holds url off for subscriptions after a rate-limited subscribe,
// for at least retryAfter when the node named one.
func (dwsm *DirectWSSubscriptionManager) holdOffSubscribeEndpoint(url string, retryAfter time.Duration) {
	heldFor := dwsm.holdoffs().RecordRateLimit(url, url, retryAfter)
	utils.FormatDebug("DirectWS: subscribe rate-limited by upstream, holding endpoint off",
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(url)),
		utils.LogAttr("holdoff", heldFor.String()),
	)
}

// subscriptionHoldoffs is the registry that holds a url off for this manager's subscriptions
// alone (subscriptionHoldoff).
func (dwsm *DirectWSSubscriptionManager) subscriptionHoldoffs() *holdoff.Registry {
	dwsm.subscriptionHoldoffOnce.Do(func() {
		if dwsm.subscriptionHoldoff == nil {
			dwsm.subscriptionHoldoff = holdoff.NewRegistry()
		}
	})
	return dwsm.subscriptionHoldoff
}

// holdOffSubscriptionsOn holds url off for subscriptions after its node said it serves as many
// subscribing clients as it allows. That clears when one of them leaves, which the router cannot
// see, so it is held off as a rate limit is, with the same escalation and the same clearing by
// a subscribe the url answers; but in subscriptionHoldoffs, which nothing but this manager's
// selection reads.
func (dwsm *DirectWSSubscriptionManager) holdOffSubscriptionsOn(url string) {
	heldFor := dwsm.subscriptionHoldoffs().RecordRateLimit(url, url, 0)
	utils.FormatDebug("DirectWS: the node serves as many subscribing clients as it allows, holding it off for subscriptions",
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(url)),
		utils.LogAttr("holdoff", heldFor.String()),
	)
}

// refusesSubscription reports whether url would refuse the subscription ctx opens now: its node
// said it serves as many subscribing clients as it allows (holdOffSubscriptionsOn), or its pool is
// exclusive and has no place for it (connPool.fullLeaving): every place is taken, or, for an XRP
// Ledger account subscription (withXRPLAccountSubscription), every place but the ones it leaves
// free (connectionsLeftFree). Selection leaves such a url out (subscriptionEndpoints.refusing). A
// pool is read live, so the url is back the moment a subscription on it ends.
func (dwsm *DirectWSSubscriptionManager) refusesSubscription(ctx context.Context, url string) bool {
	if dwsm.subscriptionHoldoffs().HeldOff(url, url) {
		return true
	}
	dwsm.lock.RLock()
	pool := dwsm.upstreamPools[url]
	dwsm.lock.RUnlock()
	return pool != nil && pool.fullLeaving(dwsm.connectionsLeftFree(ctx))
}

// CreateWebSocketConnectionUniqueKey creates a unique key for a WebSocket connection
func (dwsm *DirectWSSubscriptionManager) CreateWebSocketConnectionUniqueKey(dappID, consumerIp, wsUID string) string {
	return subscriptionClientKey(dappID, consumerIp, wsUID)
}

// GetOrCreatePool gets or creates an upstream WebSocket pool for the given endpoint.
// The pool is configured with WebSocket settings from the manager's config.
func (dwsm *DirectWSSubscriptionManager) GetOrCreatePool(nodeUrl *common.NodeUrl) *UpstreamWSPool {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	pool, exists := dwsm.upstreamPools[nodeUrl.Url]
	if !exists {
		pool = NewUpstreamWSPoolWithConfig(nodeUrl, dwsm.config)
		pool.nameAs(dwsm.endpointNames.name(nodeUrl.Url), dwsm.endpointNames.logName(nodeUrl.Url))
		if dwsm.connObservers != nil {
			pool.observer = dwsm.connObservers(pool.nodeName, strings.HasPrefix(strings.ToLower(nodeUrl.Url), "wss:"))
		}
		pool.departed = dwsm.departs(nodeUrl.Url)
		// An XRP Ledger node's pushes name no subscription, so each subscription takes a
		// connection of its own (see rippledConvention), several clients' subscriptions to streams
		// sharing one (xrplStreamVersion), and an account subscription leaving the last free one to
		// streams (connectionsLeftFree).
		pool.exclusive = dwsm.rippledConvention()
		dwsm.upstreamPools[nodeUrl.Url] = pool
	}
	return pool
}

// rippledConvention reports whether this chain's nodes speak rippled's WebSocket API, as every
// XRP Ledger node (rippled, Clio) does. That API takes a subscribe's arguments as the request's
// own top-level fields and ignores a nested "params", so a JSON-RPC subscribe subscribed the node
// to nothing; it answers with a result that names no subscription, and pushes stream frames that
// carry no JSON-RPC members at all (rpcclient.SubscribeFlat). So on such a chain:
//   - a subscription is opened with its params object flattened, and gets an upstream connection
//     of its own, since nothing in a push says which subscription it is for. Subscriptions that
//     follow streams alone are the exception: a stream frame names its stream, so they share a
//     stream subscription, and each client is handed its own streams' frames (xrplStreamVersion);
//   - the client's reply is the node's result under the client's id, and a push reaches the client
//     as the node sent it;
//   - a client unsubscribes by sending the fields it subscribed with, which is how rippled names a
//     subscription, and the node is told the same way.
func (dwsm *DirectWSSubscriptionManager) rippledConvention() bool {
	return common.GetChainFamilyOrDefault(dwsm.chainID) == common.ChainFamilyXRP
}

// rippledFields returns a rippled subscribe's or unsubscribe's fields from its JSON-RPC params,
// which must be one params object: that object names the streams, accounts or books.
func rippledFields(params []byte) (map[string]interface{}, error) {
	var decoded interface{}
	if err := json.Unmarshal(params, &decoded); err != nil {
		return nil, fmt.Errorf("%w: failed to unmarshal params: %w", errSubscribeNotSent, err)
	}
	fields, ok := rpcInterfaceMessages.FlattenXRPLWebSocketParams(decoded)
	if !ok {
		return nil, fmt.Errorf("%w: an XRP Ledger subscription is named by one params object, such as [{\"streams\":[\"ledger\"]}]", errSubscribeNotSent)
	}
	return fields, nil
}

// rippledSubscriptionFields are the subscribe fields that say what a rippled subscription follows,
// each a list: streams, accounts, accounts' proposed transactions (rt_accounts is that field's old
// name, which rippled still reads), and order books.
var rippledSubscriptionFields = []string{"streams", "accounts", "accounts_proposed", "rt_accounts", "books"}

// rippledStreams are the streams an XRP Ledger node publishes to a client, as rippled's subscribe
// handler names them (rt_transactions is transactions_proposed's old name). Clio publishes some of
// them. peer_status is left out: rippled publishes it to its administrators alone, and a client of
// the router is not one.
var rippledStreams = map[string]bool{
	"book_changes": true, "consensus": true, "ledger": true, "manifests": true,
	"rt_transactions": true, "server": true, "transactions": true, "transactions_proposed": true, "validations": true,
}

// rippledSubscribeFields are the fields an XRP Ledger subscription is opened with, and kept and
// named by: the ones that say what it follows (rippledSubscriptionFields and
// rippledAccountHistoryField), and api_version, which sets the shape of what the node sends on it. Every other top-level field is dropped. rippled's
// subscribe reads none of them for a subscription of the connection, so subscribes that differ
// only in them are one subscription.
func rippledSubscribeFields(fields map[string]interface{}) map[string]interface{} {
	kept := make(map[string]interface{}, len(fields))
	for _, name := range append([]string{rippledAccountHistoryField, "api_version"}, rippledSubscriptionFields...) {
		if value, present := fields[name]; present {
			kept[name] = value
		}
	}
	return kept
}

// rippledAccountHistoryField is the subscribe field that follows one account's transactions from
// its first, an object naming the account: {"account": "r..."}. rippled marks it experimental and
// serves it only where it keeps transaction tables.
const rippledAccountHistoryField = "account_history_tx_stream"

// rippledAccountHistoryAccount returns the account a subscribe's account_history_tx_stream names, and
// whether the field is present at all.
func rippledAccountHistoryAccount(fields map[string]interface{}) (account string, present bool) {
	value, present := fields[rippledAccountHistoryField]
	if !present {
		return "", false
	}
	stream, _ := value.(map[string]interface{})
	account, _ = stream["account"].(string)
	return account, true
}

// rippledSubscriptionParams reads an XRP Ledger subscribe's or unsubscribe's JSON-RPC params into
// the subscription they name: its fields (rippledSubscribeFields), and those fields as one params
// object, marshaled as getHashedParams marshals params. A subscription is opened, keyed, restored
// and unsubscribed by these, so an unsubscribe names it with or without the fields it dropped.
func rippledSubscriptionParams(params []byte) (normalized []byte, fields map[string]interface{}, err error) {
	read, err := rippledFields(params)
	if err != nil {
		return nil, nil, err
	}
	fields = rippledSubscribeFields(read)
	normalized, err = gojson.Marshal([]interface{}{fields})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: failed to marshal params: %w", errSubscribeNotSent, err)
	}
	return normalized, fields, nil
}

// rippledSubscribeRefusal is why the router refuses an XRP Ledger subscribe itself, before a
// connection is reserved for it, or nil when the subscribe is sent. Each XRPL subscription takes a
// connection of its own. A subscribe that names nothing to follow would hold one for a
// subscription to nothing: rippled answers it with an empty result. One the node refuses for its
// shape (a field that is not a list, a stream it does not publish, an account or a book that is not
// one, an api_version that is not a version) would cost the url a connection's handshake for
// nothing.
func rippledSubscribeRefusal(fields map[string]interface{}) error {
	follows := false
	for _, name := range rippledSubscriptionFields {
		value, present := fields[name]
		if !present {
			continue
		}
		list, isList := value.([]interface{})
		if !isList {
			return fmt.Errorf("%w: an XRP Ledger subscribe's %s is a list", errSubscribeNotSent, name)
		}
		for _, entry := range list {
			if err := rippledEntryRefusal(name, entry); err != nil {
				return err
			}
		}
		follows = follows || len(list) > 0
	}
	if account, present := rippledAccountHistoryAccount(fields); present {
		if account == "" {
			return fmt.Errorf("%w: an XRP Ledger subscribe's %s names no account", errSubscribeNotSent, rippledAccountHistoryField)
		}
		follows = true
	}
	if !follows {
		return fmt.Errorf("%w: an XRP Ledger subscribe names no stream, account or book to follow", errSubscribeNotSent)
	}
	if version, present := fields["api_version"]; present {
		if number, isNumber := version.(float64); !isNumber || number < 1 || number != math.Trunc(number) {
			return fmt.Errorf("%w: an XRP Ledger subscribe's api_version is a whole number", errSubscribeNotSent)
		}
	}
	return nil
}

// rippledEntryRefusal is why the node would refuse entry in a subscribe's field name, or nil: a
// stream must be one it publishes (rippledStreams), an account a string, and a book must name both
// of its sides. The node reads an account's address and a book's currencies itself.
func rippledEntryRefusal(name string, entry interface{}) error {
	switch name {
	case "streams":
		if stream, isString := entry.(string); !isString || !rippledStreams[stream] {
			return fmt.Errorf("%w: an XRP Ledger subscribe names a stream XRP Ledger nodes do not publish", errSubscribeNotSent)
		}
	case "books":
		book, isObject := entry.(map[string]interface{})
		_, pays := book["taker_pays"].(map[string]interface{})
		_, gets := book["taker_gets"].(map[string]interface{})
		if !isObject || !pays || !gets {
			return fmt.Errorf("%w: an XRP Ledger subscribe names a book without its taker_pays and taker_gets", errSubscribeNotSent)
		}
		if domain, present := book["domain"]; present {
			if _, isString := domain.(string); !isString {
				return fmt.Errorf("%w: an XRP Ledger subscribe names a book whose domain is not a ledger entry id", errSubscribeNotSent)
			}
		}
	default:
		if account, isString := entry.(string); !isString || account == "" {
			return fmt.Errorf("%w: an XRP Ledger subscribe's %s holds an entry that is not an account", errSubscribeNotSent, name)
		}
	}
	return nil
}

// rippledIdentity is what a subscription with fields follows, as an unsubscribe names it: each list
// of rippledSubscriptionFields as a set, the account of its account_history_tx_stream, and a book by
// what rippled's unsubscribe names one by: its taker_pays, its taker_gets, its domain, and both (or
// both_sides, its old name). A book's snapshot and taker shape the subscribe's answer and its
// offers, not the book it follows, and api_version the shape of what is sent.
func rippledIdentity(fields map[string]interface{}) string {
	identity := make(map[string][]string, len(rippledSubscriptionFields))
	for _, name := range rippledSubscriptionFields {
		list, _ := fields[name].([]interface{})
		entries := make([]string, 0, len(list))
		for _, entry := range list {
			if book, isBook := entry.(map[string]interface{}); isBook && name == "books" {
				entry = map[string]interface{}{
					"taker_pays": book["taker_pays"], "taker_gets": book["taker_gets"], "domain": book["domain"],
					"both": rippledBookFlag(book, "both", "both_sides"),
				}
			}
			encoded, err := gojson.Marshal(entry)
			if err != nil {
				return ""
			}
			entries = append(entries, string(encoded))
		}
		if len(entries) > 0 {
			sort.Strings(entries)
			identity[name] = entries
		}
	}
	if account, present := rippledAccountHistoryAccount(fields); present {
		identity[rippledAccountHistoryField] = []string{account}
	}
	encoded, err := gojson.Marshal(identity)
	if err != nil {
		return ""
	}
	return string(encoded)
}

// rippledParamsIdentity is rippledIdentity of a subscription's kept params.
func rippledParamsIdentity(params []byte) string {
	fields, err := rippledFields(params)
	if err != nil {
		return ""
	}
	return rippledIdentity(fields)
}

// rippledMatch is a subscription of the client's that an unsubscribe names by what it follows,
// though not exactly as it was subscribed (rippledIdentity).
type rippledMatch struct {
	sub          *directActiveSubscription
	hashedParams string
	routerID     string
	// streamParams is, on a stream subscription, the params of the client's subscribe it names.
	streamParams []byte
}

// rippledAsksForSnapshot reports whether a subscribe asks for an order book's current state in its
// answer: a book with "snapshot": true, or "state_now", its old name. That answer is the book as it stood when this subscribe
// reached the node, so it is never handed to a client who joins later.
func rippledAsksForSnapshot(fields map[string]interface{}) bool {
	books, _ := fields["books"].([]interface{})
	for _, book := range books {
		if entry, isObject := book.(map[string]interface{}); isObject && rippledBookFlag(entry, "snapshot", "state_now") {
			return true
		}
	}
	return false
}

// rippledBookFlag reports whether a book entry sets the flag name, or alias, its old name, which
// rippled reads the same way.
func rippledBookFlag(book map[string]interface{}, name, alias string) bool {
	set, _ := book[name].(bool)
	aliasSet, _ := book[alias].(bool)
	return set || aliasSet
}

// ownSubscriptionKey is the key of a subscription no other client may join, made from its params'
// key: a NUL, which a params digest never holds, then a number no other key of this manager has.
func (dwsm *DirectWSSubscriptionManager) ownSubscriptionKey(hashedParams string) string {
	return hashedParams + "\x00own:" + strconv.FormatUint(dwsm.ownSubscriptions.Add(1), 10)
}

// subscriptionHolder is who a client's subscriptions are counted against for the per-client cap on
// XRP Ledger subscriptions (reserveSubscriptionPlace): the client's address, without the port or
// the connection's id, so a client is one holder on every connection it opens, whatever it sends.
// An IPv6 client is its /64, the block one subscriber is given (RFC 6177), so it is one holder on
// every address of it. The address is the one the ingress counted the connection against
// (chainlib.SubscriptionClientAddressFrom), which a trusted gateway's X-Forwarded-For names;
// without one, consumerIp's host.
func subscriptionHolder(ctx context.Context, consumerIp string) string {
	address := chainlib.SubscriptionClientAddressFrom(ctx)
	if address == "" {
		address = consumerIp
		if host, _, err := net.SplitHostPort(consumerIp); err == nil {
			address = host
		}
	}
	if addr, err := netip.ParseAddr(address); err == nil && addr.Is6() && !addr.Is4In6() {
		if block, err := addr.Prefix(64); err == nil {
			return block.String()
		}
	}
	return address
}

// subscriptionsPerHolder is the per-client cap on XRP Ledger subscriptions: half of what one url's
// pool may open (UpstreamPoolMaxConnections). Each XRPL subscription takes a connection of its
// own, and a client's subscriptions can all be on one url, where its affinity keeps them; at half,
// a client holds no more of a url's connections than it leaves to every other client. Account
// subscriptions also leave a url's last free connection to streams (connectionsLeftFree). At least
// one, so a pool of one still serves a subscription. On a stream subscription several clients
// share, each subscribe a client holds there is one place, as it was when it took a connection of
// its own (placesOfLocked).
func (dwsm *DirectWSSubscriptionManager) subscriptionsPerHolder() int {
	return max(1, dwsm.config.UpstreamPoolMaxConnections/2)
}

// An XRP Ledger account subscription is one that follows an account, a book or an account's history,
// with or without streams: anything but streams alone. Each takes an upstream connection of its own,
// and never a url's last free one: that one is left for a subscription to streams, which every
// client may share (xrplStreamVersion; connectionsLeftFree). A subscription to streams takes any
// place free, the last one included, and there are never more of them for one api_version than
// there are streams to follow.

type xrplAccountSubscriptionCtxKey struct{}

// withXRPLAccountSubscription marks ctx as the subscribe, or the replacement, of an XRP Ledger
// account subscription, for selection to read which urls have room for it (refusesSubscription) and
// for its attempt to leave a url's last connection free (subscribeAttempt).
func withXRPLAccountSubscription(ctx context.Context) context.Context {
	return context.WithValue(ctx, xrplAccountSubscriptionCtxKey{}, true)
}

// isXRPLAccountSubscription reports whether withXRPLAccountSubscription marked ctx.
func isXRPLAccountSubscription(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	marked, _ := ctx.Value(xrplAccountSubscriptionCtxKey{}).(bool)
	return marked
}

// withSubscriptionKind marks ctx as an XRP Ledger account subscription's (withXRPLAccountSubscription)
// when params, an XRP Ledger subscription's, follow anything but streams alone. On another chain,
// and for a subscription to streams, ctx is returned as it is.
func (dwsm *DirectWSSubscriptionManager) withSubscriptionKind(ctx context.Context, params []byte) context.Context {
	if dwsm.rippledConvention() && dwsm.streamVersionOf(params) == nil {
		return withXRPLAccountSubscription(ctx)
	}
	return ctx
}

// connectionsLeftFree is how many of a url's pool places the subscription ctx opens must leave free:
// one for an XRP Ledger account subscription, the place a subscription to streams opens on, and
// none for anything else. None either when the pool may open one connection only: that one still
// serves a subscription, as the per-client cap leaves a pool of one a subscription
// (subscriptionsPerHolder).
func (dwsm *DirectWSSubscriptionManager) connectionsLeftFree(ctx context.Context) int {
	if !isXRPLAccountSubscription(ctx) || dwsm.config.UpstreamPoolMaxConnections <= 1 {
		return 0
	}
	return 1
}

// errTooManyXRPLSubscriptions refuses a subscribe that would take a client past the per-client cap
// on XRP Ledger subscriptions (subscriptionsPerHolder).
var errTooManyXRPLSubscriptions = errors.New("subscription limit exceeded: the client holds as many XRP Ledger subscriptions as one client may")

// reserveSubscriptionPlace holds a place under the per-client cap on XRP Ledger subscriptions for a
// subscribe of holder's to hashedParams, from here until the subscribe has attached its client or
// failed; release gives it back. A place is a subscription the holder has a client attached to, on
// any of its connections, or one it is opening or joining; on a stream subscription, each distinct
// subscribe the holder's clients hold there (placesOfLocked). A subscription the holder has a client
// on already takes none, unless it is a stream subscription and streamSubscribe, this subscribe on
// it, is not one the holder holds there yet. Refused when every place of the holder's is taken,
// before anything is dialed or sent.
func (dwsm *DirectWSSubscriptionManager) reserveSubscriptionPlace(holder, hashedParams string, streamSubscribe *xrplStreamSubscribe) (release func(), err error) {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()
	if activeSub := dwsm.activeSubscriptions[hashedParams]; activeSub != nil && activeSub.holders[holder] > 0 &&
		(activeSub.streams == nil || streamSubscribe == nil || activeSub.holdsStreamSubscribeLocked(holder, streamSubscribe.params)) {
		return func() {}, nil
	}
	held := dwsm.opening[holder]
	for _, activeSub := range dwsm.activeSubscriptions {
		held += activeSub.placesOfLocked(holder)
	}
	if limit := dwsm.subscriptionsPerHolder(); held >= limit {
		return nil, fmt.Errorf("%w (%d)", errTooManyXRPLSubscriptions, limit)
	}
	if dwsm.opening == nil {
		dwsm.opening = make(map[string]int)
	}
	dwsm.opening[holder]++
	return func() {
		dwsm.lock.Lock()
		defer dwsm.lock.Unlock()
		dwsm.opening[holder]--
		if dwsm.opening[holder] <= 0 {
			delete(dwsm.opening, holder)
		}
	}, nil
}

// StartSubscription implements chainlib.WSSubscriptionManager.
// It starts a new WebSocket subscription or joins an existing one.
func (dwsm *DirectWSSubscriptionManager) StartSubscription(
	ctx context.Context,
	protocolMessage chainlib.ProtocolMessage,
	dappID string,
	consumerIp string,
	webSocketConnectionUniqueId string,
	metricsData *metrics.RelayMetrics,
) (firstReply *pairingtypes.RelayReply, repliesChan <-chan *pairingtypes.RelayReply, err error) {
	// What this client's subscription_end reports, handed on the context to whichever path below
	// attaches the client.
	ctx = withSubscriptionClient(ctx, newSubscriptionClient(ctx, dappID))

	// Extract hashed params from protocol message
	hashedParams, subscriptionParams, err := dwsm.getHashedParams(protocolMessage)
	if err != nil {
		return nil, nil, chainlib.NewSubscriptionRefusedByRouter(utils.FormatError("could not marshal params", err))
	}

	// A subscribe rpcclient cannot build is the same on every endpoint: refused here, before an
	// endpoint is selected, dialed or charged a failure for it (subscribeParamsError). An XRP Ledger
	// subscribe is not built by rpcclient.Subscribe: its params are read and refused below
	// (rippledSubscriptionParams, rippledSubscribeRefusal).
	if !dwsm.rippledConvention() {
		if err := subscribeParamsError(subscriptionParams); err != nil {
			dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
			return nil, nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("the subscribe request cannot be built: %w", err))
		}
	}

	// Extract the subscription method from the API definition
	// - EVM chains use "eth_subscribe"
	// - Tendermint uses "subscribe"
	subscribeMethod := protocolMessage.GetApi().Name

	// A write subscription (the spec's stateful category) must never be replayed to the
	// node on restore — see directActiveSubscription.isWrite.
	isWrite := chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS

	// Resolved once, here, while the spec collection this message matched is in hand: the
	// teardown paths have no client message to read the method off, and deriving it there is
	// what sent non-EVM nodes a method they do not have (MAG-4278 item 1).
	unsubscribeMethod, hasUnsubscribeMethod := resolveTeardownUnsubscribeMethod(protocolMessage.GetApiCollection(), subscribeMethod)
	if !hasUnsubscribeMethod {
		utils.FormatWarning("DirectWS: the spec declares no unsubscribe for this subscribe method, so the node cannot be told to stop publishing when the last client goes", nil,
			utils.LogAttr("chainID", dwsm.chainID),
			utils.LogAttr("subscribeMethod", subscribeMethod),
		)
	}

	// Extract the request ID from the client's message - required for JSON-RPC 2.0 compliance
	// The response ID must match the request ID exactly
	requestID := extractRequestID(protocolMessage.RelayPrivateData().Data)

	clientKey := dwsm.CreateWebSocketConnectionUniqueKey(dappID, consumerIp, webSocketConnectionUniqueId)
	holder := subscriptionHolder(ctx, consumerIp)

	utils.FormatTrace("DirectWS: request to start subscription",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("subscribeMethod", subscribeMethod),
		utils.LogAttr("apiInterface", dwsm.apiInterface),
	)

	// Check rate limiting (subscriptions per minute per client)
	if !dwsm.rateLimiter.AllowSubscribe(clientKey) {
		utils.FormatWarning("DirectWS: client rate limit exceeded", nil,
			utils.LogAttr("clientKey", clientKey),
			utils.LogAttr("limit", dwsm.config.SubscriptionsPerMinutePerClient),
		)
		dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
		return nil, nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("subscription rate limit exceeded: max %d subscriptions per minute",
			dwsm.config.SubscriptionsPerMinutePerClient))
	}

	// Check per-client subscription limit
	dwsm.lock.RLock()
	clientSubs := dwsm.connectedClients[clientKey]
	currentSubCount := len(clientSubs)
	dwsm.lock.RUnlock()

	if currentSubCount >= dwsm.config.MaxSubscriptionsPerClient {
		if dwsm.config.ShouldRejectOnClientLimit() {
			utils.FormatWarning("DirectWS: client subscription limit exceeded (rejecting)", nil,
				utils.LogAttr("clientKey", clientKey),
				utils.LogAttr("currentCount", currentSubCount),
				utils.LogAttr("limit", dwsm.config.MaxSubscriptionsPerClient),
			)
			dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
			return nil, nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("subscription limit exceeded: client has %d subscriptions (max %d)",
				currentSubCount, dwsm.config.MaxSubscriptionsPerClient))
		}
		// Warn but continue (default behavior)
		utils.FormatWarning("DirectWS: client subscription limit exceeded (warn only)", nil,
			utils.LogAttr("clientKey", clientKey),
			utils.LogAttr("currentCount", currentSubCount),
			utils.LogAttr("limit", dwsm.config.MaxSubscriptionsPerClient),
		)
	}

	// Check global subscription limit
	totalSubs := dwsm.totalSubscriptions.Load()
	if int(totalSubs) >= dwsm.config.MaxTotalSubscriptions {
		if dwsm.config.ShouldRejectOnTotalLimit() {
			utils.FormatWarning("DirectWS: global subscription limit exceeded (rejecting)", nil,
				utils.LogAttr("currentTotal", totalSubs),
				utils.LogAttr("limit", dwsm.config.MaxTotalSubscriptions),
			)
			dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
			return nil, nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("global subscription limit exceeded: %d subscriptions (max %d)",
				totalSubs, dwsm.config.MaxTotalSubscriptions))
		}
		// Warn but continue (default behavior)
		utils.FormatWarning("DirectWS: global subscription limit exceeded (warn only)", nil,
			utils.LogAttr("currentTotal", totalSubs),
			utils.LogAttr("limit", dwsm.config.MaxTotalSubscriptions),
		)
	}

	// A Tendermint subscribe names its query by position, ["tm.event='NewBlock'"], or by name,
	// {"query": ...}, and a CometBFT node takes both. The router keeps a Tendermint subscription
	// by its query, so a positional one is read as the named one it is: the node is asked by
	// name, and the two forms are one subscription. Asked by position, the node's answer named no
	// subscription the router could read, and each such subscribe was scored against the url.
	if dwsm.apiInterface == spectypes.APIInterfaceTendermintRPC {
		if named, ok := tendermintNamedQuery(subscriptionParams); ok {
			subscriptionParams = named
			hashedParams = subscriptionKey(subscribeMethod, named)
		}
	}

	// An XRP Ledger subscription is named by one params object, which names a stream, an account
	// or a book to follow. It is read here, before an endpoint is chosen, as the subscription it
	// names (rippledSubscriptionParams), and refused when the router would not send it
	// (rippledSubscribeRefusal) or the client holds as many XRPL subscriptions as one client may
	// (reserveSubscriptionPlace): each XRPL subscription takes a connection of its own, stream
	// subscriptions aside, which clients share (xrplStreamVersion), and none is
	// dialed for a subscribe that is refused.
	if dwsm.rippledConvention() {
		normalized, fields, err := rippledSubscriptionParams(subscriptionParams)
		if err == nil {
			err = rippledSubscribeRefusal(fields)
		}
		if err != nil {
			dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
			return nil, nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("failed to create upstream subscription: %w", err))
		}
		subscriptionParams = normalized
		hashedParams = subscriptionKey(subscribeMethod, normalized)
		// A subscribe that asks for an order book's snapshot gets an upstream subscription and
		// an answer of its own: the snapshot is the book as it stood when the subscribe reached
		// the node. Every other one is shared, and a client who joins is answered with the
		// result of the subscribe that opened it (sharedSubscriptionReply).
		if rippledAsksForSnapshot(fields) {
			hashedParams = dwsm.ownSubscriptionKey(hashedParams)
		}
		// A subscribe that follows streams alone goes to a stream subscription, which other
		// subscribes to streams share (xrplStreamVersion): the client is handed the frames of its own
		// streams there, and keeps its own params to unsubscribe by.
		if streams, streamsOnly := xrplStreamsOnly(fields); streamsOnly {
			versionKey, versionParams, releaseVersion, err := dwsm.chooseStreamVersion(subscribeMethod, streams, fields)
			if err != nil {
				dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
				return nil, nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("failed to create upstream subscription: %w", err))
			}
			defer releaseVersion()
			ctx = withXRPLStreamSubscribe(ctx, &xrplStreamSubscribe{params: normalized, streams: streams})
			hashedParams, subscriptionParams = versionKey, versionParams
		} else {
			// An account subscription leaves a url's last free connection to subscriptions to
			// streams: selection passes a url with no other place free, and its pool refuses it
			// that place (connectionsLeftFree).
			ctx = withXRPLAccountSubscription(ctx)
		}
		release, err := dwsm.reserveSubscriptionPlace(holder, hashedParams, xrplStreamSubscribeFrom(ctx))
		if err != nil {
			utils.FormatWarning("DirectWS: client holds as many XRP Ledger subscriptions as one client may", nil,
				utils.LogAttr("clientKey", clientKey),
				utils.LogAttr("limit", dwsm.subscriptionsPerHolder()),
			)
			dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
			return nil, nil, chainlib.NewSubscriptionRefusedByRouter(err)
		}
		defer release()
	}

	// Create reply channel for this client. Buffered for a burst; a client that lets it fill and
	// frees no room within clientSendGrace is dropped as a slow consumer (dropSlowClient).
	repliesChannel := make(chan *pairingtypes.RelayReply, subscriptionClientReplyBuffer)
	safeChannelSender := common.NewSafeChannelSender(ctx, repliesChannel)

	// Track metrics
	dwsm.metricsManager.SetWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)

	// Check for existing active subscription
	existingReply, joined := dwsm.checkForActiveSubscriptionAndConnect(ctx, hashedParams, clientKey, holder, safeChannelSender, requestID)
	if existingReply != nil {
		if joined {
			return existingReply, repliesChannel, nil
		}
		// Already had this exact subscription
		safeChannelSender.Close()
		return existingReply, nil, nil
	}

	// No live subscription for these params takes new clients, but one may still be live: on a url
	// selection's walk reaches after a usable one. The client joins it at once, as main did, and the
	// replacement is opened in the background (joinAtOnce).
	if joinedReply := dwsm.joinAtOnce(ctx, hashedParams, clientKey, holder, safeChannelSender, requestID, subscriptionParams, subscribeMethod, unsubscribeMethod, isWrite); joinedReply != nil {
		return joinedReply, repliesChannel, nil
	}

	// Handle pending subscriptions (another client is creating the same subscription, or a
	// replacement is being opened, replaceInBackground). The wait ends with this client's context,
	// as the gRPC manager's does: the creator's subscribe can take as long as a dial and the node's
	// answer, and a client that left meanwhile has nothing to join. The channel is buffered, so the
	// creator's settle does not block on a waiter that is gone.
	//
	// Only a client with no live subscription to join waits: one with a live subscription joined it
	// at once above. Once the open ends, whatever it came to, the client looks again: for a
	// subscription that takes new clients, then for any live one to join at once, and with none, it
	// tries for itself. After a replacement that failed, it goes on from where the replacement's walk
	// ended (missed, selectPastWalk) rather than try its urls again.
	var missed *missedWalk
	for {
		pendingChan, pending, foundPending := dwsm.waitOnPendingSubscription(hashedParams)
		if !foundPending {
			break
		}
		utils.FormatTrace("DirectWS: waiting for pending subscription")
		select {
		case <-pendingChan:
		case <-ctx.Done():
			dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
			return nil, nil, ctx.Err()
		}
		// Set before the settle that woke this client, and not written after it.
		if pending != nil && pending.missed != nil {
			missed = pending.missed
		}
		existingReply, joined := dwsm.checkForActiveSubscriptionAndConnect(ctx, hashedParams, clientKey, holder, safeChannelSender, requestID)
		if existingReply != nil {
			if joined {
				return existingReply, repliesChannel, nil
			}
			safeChannelSender.Close()
			return existingReply, nil, nil
		}
		if joinedReply := dwsm.joinAtOnce(ctx, hashedParams, clientKey, holder, safeChannelSender, requestID, subscriptionParams, subscribeMethod, unsubscribeMethod, isWrite); joinedReply != nil {
			return joinedReply, repliesChannel, nil
		}
		utils.FormatDebug("DirectWS: pending subscription left nothing to join, retrying")
	}

	// No active subscription found, create new one
	// Select best endpoint using sticky session, optimizer, or first available. The subscribe api's
	// name is matched against each url's methods list, as a relay's is (MAG-5678).
	var selectedEndpoint *common.NodeUrl
	var walk *subscribeWalk
	if missed != nil && !isWrite {
		// The replacement's failed attempts count as this client's own: its walk goes on past them,
		// or ends with the last one's error where the walk would have ended (selectPastWalk). Its
		// relay record holds them as its own walk's (takeOver).
		missed.takeOver(ctx)
		selectedEndpoint, walk, err = dwsm.selectPastWalk(ctx, clientKey, subscribeMethod, missed)
		if err != nil {
			return dwsm.openFailed(ctx, hashedParams, clientKey, holder, safeChannelSender, repliesChannel, requestID, err)
		}
	} else if selectedEndpoint, err = dwsm.selectEndpoint(ctx, clientKey, subscribeMethod); err != nil {
		// Selection's one error is its own sentence that no endpoint is left (selectUntriedEndpoint),
		// which names none, so the client is told it when no live subscription takes it.
		return dwsm.openFailed(ctx, hashedParams, clientKey, holder, safeChannelSender, repliesChannel, requestID,
			chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("failed to select WebSocket endpoint: %w", err)))
	}

	// A live subscription for these params already open on the url selection picked is the one
	// this client joins. Selection picks a url where a displaced subscription can be for a client
	// sticky to it (a backup while a primary is in rotation), or when the ranking changed since the
	// lookup above, and a second subscription there would be a second one on one node for one
	// feed, which CometBFT refuses on a connection already holding the query.
	if joinedReply := dwsm.joinLiveSubscriptionOn(ctx, hashedParams, selectedEndpoint.Url, clientKey, holder, safeChannelSender, requestID); joinedReply != nil {
		dwsm.settlePendingSubscription(hashedParams, true)
		return joinedReply, repliesChannel, nil
	}

	// Subscribe upstream there, or on the next endpoint while one cannot take the
	// subscription (subscribeWithFailover). Each attempt reports its outcome against its own
	// endpoint, to the relay record, the optimizer and the hold-off.
	//
	// Selection leaves out a url that would refuse the subscription (refusesSubscription), an
	// XRP Ledger url whose every connection is taken among them, so the subscription goes to a url
	// with room, a backup's included, and past the client's affinity when that names the full url.
	// The pool can still find its url full, when another subscribe took the last place after
	// selection chose it. Nothing was sent (ErrNoFreeUpstreamConnection), so the walk moves on, as it
	// does past any attempt that sent nothing, a write's included, and selection leaves the url out
	// as one this subscribe tried.
	var opened upstreamOpen
	firstURL := selectedEndpoint.Url
	liveOnURL := false
	var lastAttemptErr error
	selectedEndpoint, err = dwsm.continueSubscribeWalk(ctx, clientKey, subscribeMethod, selectedEndpoint, isWrite, walk, func(_ context.Context, endpoint *common.NodeUrl) (err error) {
		// A client walks only for params that had no live subscription when it arrived (joinAtOnce),
		// but one can open meanwhile, another client's or a replacement, and the walk, moving on past a
		// url that could not take the subscription, can reach its url. A second one there would be a
		// second subscription on one node for one feed. So the walk ends there, sending nothing, and the
		// client joins a live subscription, as a failed open does (openFailed). Nothing was sent, so the
		// attempt records nothing.
		if endpoint.Url != firstURL && dwsm.liveSubscriptionIsOn(hashedParams, endpoint.Url) {
			liveOnURL = true
			return nil
		}
		defer func() {
			if err != nil {
				lastAttemptErr = err
			}
		}()
		opened, err = dwsm.subscribeAttempt(ctx, endpoint, hashedParams, subscriptionParams, subscribeMethod, unsubscribeMethod, isWrite, sentForClient)
		return err
	})
	if err != nil {
		return dwsm.openFailed(ctx, hashedParams, clientKey, holder, safeChannelSender, repliesChannel, requestID, err)
	}
	if liveOnURL {
		return dwsm.openFailed(ctx, hashedParams, clientKey, holder, safeChannelSender, repliesChannel, requestID, lastAttemptErr)
	}
	pool, conn, upstreamSub, firstMsg, msgChan := opened.pool, opened.conn, opened.sub, opened.firstMsg, opened.msgChan

	// Store sticky session for client affinity
	// Future subscriptions from this client will use the same endpoint
	dwsm.stickyStore.Set(clientKey, &routersession.StickySession{
		Provider: selectedEndpoint.Url,
		Epoch:    0, // Epoch is not used for direct RPC (no provider rotation)
	})
	utils.FormatTrace("DirectWS: stored sticky session",
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(selectedEndpoint.Url)),
	)

	// The record of the subscription, which the client is attached to below. Its lifetime belongs
	// to the manager, not to this client (newActiveSubscription).
	activeSub := dwsm.newActiveSubscription(ctx, hashedParams, subscriptionParams, subscribeMethod, unsubscribeMethod, isWrite, opened)

	// Generate router subscription ID (for EVM deduplication)
	// For Tendermint, the query string is the identifier, but we still generate
	// router IDs for internal tracking (not exposed to clients).
	// The id must be shaped like the one this chain issues, which the node just told us.
	routerID := dwsm.generateRouterID(clientKey, activeSub.numericIDs)
	dwsm.idMapper.RegisterMapping(routerID, activeSub.upstreamID)

	// Create first reply - preserves original format for Tendermint, uses router ID for EVM.
	// requestID is the client's original JSON-RPC id (extracted at the top of this function);
	// passing it explicitly ensures the response echoes the caller's id verbatim, including
	// non-numeric ids like string UUIDs (JSON-RPC 2.0 §4.2).
	var firstReplyData []byte
	if dwsm.rippledConvention() {
		firstReplyData, err = nodeResultReply(requestID, activeSub.resultFor(xrplStreamSubscribeFrom(ctx)))
	} else {
		firstReplyData, err = createSubscriptionReply(routerID, requestID, firstMsg, dwsm.apiInterface, activeSub.numericIDs)
	}
	if err != nil {
		activeSub.cancel()
		upstreamSub.Unsubscribe()
		pool.NotifySubscriptionRemoved(conn)
		return dwsm.openFailed(ctx, hashedParams, clientKey, holder, safeChannelSender, repliesChannel, requestID,
			fmt.Errorf("failed to create subscription reply: %w", err))
	}

	firstReply = &pairingtypes.RelayReply{
		Data: firstReplyData,
	}
	activeSub.firstReply = firstReply
	activeSub.attachClientLocked(clientKey, holder, routerID, safeChannelSender)
	activeSub.addStreamSubscribeLocked(clientKey, xrplStreamSubscribeFrom(ctx))
	activeSub.noteClientLocked(clientKey, subscriptionClientFrom(ctx), false)
	// Read while this goroutine still owns activeSub exclusively, for the watcher below.
	detached := activeSub.detachedSignal(clientKey)

	dwsm.lock.Lock()
	subscriptionKey := dwsm.registerSubscriptionLocked(hashedParams, activeSub)
	if dwsm.connectedClients[clientKey] == nil {
		dwsm.connectedClients[clientKey] = make(map[string]*common.SafeChannelSender[*pairingtypes.RelayReply])
	}
	dwsm.connectedClients[clientKey][subscriptionKey] = safeChannelSender
	dwsm.lock.Unlock()

	// Increment global subscription counter
	dwsm.totalSubscriptions.Add(1)

	// Notify pending subscriptions of success
	dwsm.settlePendingSubscription(hashedParams, true)

	// Start listening for upstream messages
	go dwsm.listenForUpstreamMessages(activeSub.ctx, subscriptionKey, activeSub, upstreamSub, msgChan)

	// Handle client disconnect
	go dwsm.handleClientDisconnect(ctx, clientKey, subscriptionKey, detached)

	utils.FormatDebug("DirectWS: subscription started",
		utils.LogAttr("routerID", routerID),
		utils.LogAttr("upstreamID", activeSub.upstreamID),
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)

	return firstReply, repliesChannel, nil
}

// Unsubscribe implements chainlib.WSSubscriptionManager.
// It handles an explicit unsubscribe request from a client.
// Returns the node's response bytes (streamed as-is) when successful; nil when no response
// available, except on an XRP Ledger chain, where a successful unsubscribe always gets a JSON-RPC
// reply (see rippledConvention).
func (dwsm *DirectWSSubscriptionManager) Unsubscribe(
	ctx context.Context,
	protocolMessage chainlib.ProtocolMessage,
	dappID string,
	consumerIp string,
	webSocketConnectionUniqueId string,
	metricsData *metrics.RelayMetrics,
) ([]byte, error) {
	clientKey := dwsm.CreateWebSocketConnectionUniqueKey(dappID, consumerIp, webSocketConnectionUniqueId)

	// Check unsubscribe rate limiting
	if !dwsm.rateLimiter.AllowUnsubscribe(clientKey) {
		utils.FormatWarning("DirectWS: client unsubscribe rate limit exceeded", nil,
			utils.LogAttr("clientKey", clientKey),
			utils.LogAttr("limit", dwsm.config.UnsubscribesPerMinutePerClient),
		)
		return nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("unsubscribe rate limit exceeded: max %d unsubscribes per minute",
			dwsm.config.UnsubscribesPerMinutePerClient))
	}

	// Extract subscription ID from the unsubscribe message
	// - EVM: Router ID (hex string we generated)
	// - Tendermint: Query string (the actual query used to subscribe)
	// - XRP Ledger: no id at all. rippled names a subscription by what it subscribes to, so the
	//   client unsubscribes with the params it subscribed with (see rippledConvention).
	var subIDFromRequest string
	var paramsFromRequest, identityFromRequest []byte
	var identityMatch *rippledMatch
	var err error
	rippled := dwsm.rippledConvention()
	if rippled {
		var raw []byte
		raw, err = gojson.Marshal(protocolMessage.GetRPCMessage().GetParams())
		// Read as the subscribe's were (rippledSubscriptionParams). Params that are not one
		// object name no subscription, and are answered as any params that name none of the
		// client's are.
		if err == nil {
			var fields map[string]interface{}
			paramsFromRequest, fields, _ = rippledSubscriptionParams(raw)
			if fields != nil {
				identityFromRequest = []byte(rippledIdentity(fields))
			}
		}
	} else {
		subIDFromRequest, err = dwsm.extractSubscriptionIDFromUnsubscribe(protocolMessage)
	}
	if err != nil {
		return nil, chainlib.NewSubscriptionRefusedByRouter(fmt.Errorf("failed to extract subscription ID: %w", err))
	}

	// SECURITY: Validate that the subscription belongs to the calling client BEFORE removing it.
	dwsm.lock.Lock()

	// Find the subscription this client is connected to and verify ownership
	var activeSub *directActiveSubscription
	var hashedParams string
	var routerSubID string // The router ID for this client (needed for ID mapper cleanup)
	var clientOwnsSubscription bool
	// streamParams is, on a stream subscription, the params of the client subscription the
	// unsubscribe names (directActiveSubscription.streamSubscribeNamed).
	var streamParams []byte

	for hp, sub := range dwsm.activeSubscriptions {
		if ownedRouterID, exists := sub.clientRouterIDs[clientKey]; exists {
			// For Tendermint: client unsubscribes using the query (which is also the upstream ID)
			// For EVM: client unsubscribes using the router ID we gave them, but accept the
			// upstream hex id too — some clients echo back the raw `result` they observed,
			// and (historically) responses leaked the upstream id, so being permissive here
			// is necessary for correctness. Ownership is already enforced by the outer
			// `clientRouterIDs[clientKey]` check, so accepting the upstream id is safe.
			// For XRP Ledger: the params name what the subscription follows (rippledIdentity).
			var named bool
			switch {
			case rippled && sub.streams != nil:
				// A stream subscription is named by one of the client's own subscribes on it, not
				// by the stream subscription's params, which follow other clients' streams as well.
				held := sub.streamSubscribeNamed(clientKey, paramsFromRequest, identityFromRequest)
				if held == nil {
					continue
				}
				if !bytes.Equal(held, paramsFromRequest) {
					if identityMatch == nil {
						identityMatch = &rippledMatch{sub: sub, hashedParams: hp, routerID: ownedRouterID, streamParams: held}
					}
					continue
				}
				named, streamParams = true, held
			case rippled:
				named = bytes.Equal(sub.subscriptionParams, paramsFromRequest)
				if !named && identityFromRequest != nil && rippledParamsIdentity(sub.subscriptionParams) == string(identityFromRequest) {
					// What it follows, but not exactly as it was subscribed: kept unless an exact
					// match comes, for a client holding two subscriptions to the same things.
					if identityMatch == nil {
						identityMatch = &rippledMatch{sub: sub, hashedParams: hp, routerID: ownedRouterID}
					}
					continue
				}
			case dwsm.apiInterface == spectypes.APIInterfaceTendermintRPC:
				named = sub.upstreamID == subIDFromRequest
			default:
				named = ownedRouterID == subIDFromRequest || sub.upstreamID == subIDFromRequest
			}
			if named {
				activeSub = sub
				hashedParams = hp
				routerSubID = ownedRouterID
				clientOwnsSubscription = true
				break
			}
		}
	}

	if !clientOwnsSubscription && identityMatch != nil {
		activeSub, hashedParams, routerSubID = identityMatch.sub, identityMatch.hashedParams, identityMatch.routerID
		streamParams = identityMatch.streamParams
		clientOwnsSubscription = true
	}

	if !clientOwnsSubscription {
		dwsm.lock.Unlock()
		utils.FormatWarning("DirectWS: unsubscribe rejected - client does not own subscription", nil,
			utils.LogAttr("subIDFromRequest", subIDFromRequest),
			utils.LogAttr("clientKey", clientKey),
		)
		return nil, common.SubscriptionNotFoundError
	}

	// A client that holds other subscriptions on the same stream subscription stays on it: only the
	// one named ends, so the client is no longer handed its streams' frames for it, and the node,
	// still publishing for the others, is told nothing. It is answered as the node answers an
	// unsubscribe.
	if activeSub.streams != nil && streamParams != nil {
		if remaining := activeSub.removeStreamSubscribeLocked(clientKey, streamParams); remaining > 0 {
			dwsm.lock.Unlock()
			return nodeResultReply(extractRequestID(protocolMessage.RelayPrivateData().Data), json.RawMessage("{}"))
		}
	}

	// Get upstream connection and params before unlock for the CallContext
	conn := activeSub.upstreamConnection
	upstreamName := dwsm.upstreamNameOf(activeSub)
	upstreamURL := ""
	if activeSub.upstreamPool != nil && activeSub.upstreamPool.nodeUrl != nil {
		upstreamURL = activeSub.upstreamPool.nodeUrl.Url
	}
	upstreamID := activeSub.upstreamID
	// What the node is told, snapshotted under the lock as the teardown paths snapshot it.
	upstream := teardownOfLocked(activeSub)

	// The last client out tells the node. The subscription leaves the active map in this
	// same critical section, before the node is called: from here on it is one the router
	// has decided to drop, and a client that arrives for the same params while that call is
	// in flight creates a subscription of its own instead of joining this one. Joining was
	// a local step with no node call, so the joiner was handed an entry the node had
	// already stopped publishing — no pushes, and a channel nobody closed (MAG-4345). With
	// the entry gone, a restore that reaches its commit point while the call is in flight
	// finds nothing to commit onto and ends the upstream subscription it re-opened, the
	// MAG-2547 discard, so no restored id is left running on the node either. This client
	// stays attached until the local release below, so a push the node queued before it
	// applied the unsubscribe still reaches it.
	retired := len(activeSub.connectedClients) == 1
	if retired {
		dwsm.retireSubscriptionLocked(hashedParams, activeSub)
		dwsm.forgetSubscriptionForClientLocked(clientKey, hashedParams, false)
	}

	// The method to call upstream is the one the client actually invoked, not one
	// derived from the subscribe method. See resolveUnsubscribeMethod.
	unsubscribeMethod := resolveUnsubscribeMethod(protocolMessage, activeSub.unsubscribeMethod)
	requestID := extractRequestID(protocolMessage.RelayPrivateData().Data)

	dwsm.lock.Unlock()

	if dwsm.beforeUnsubscribeRelease != nil {
		dwsm.beforeUnsubscribeRelease()
	}

	// Call upstream node to unsubscribe only when last client - stream the actual node response
	var nodeResp []byte
	var callErr error
	if retired && conn != nil && unsubscribeMethod != "" {
		client := conn.GetClient()
		if client == nil || !conn.IsHealthy() {
			// The socket this subscription lived on is gone, and the node lost the subscription
			// with it, so there is nobody to tell. A call would only make rpcclient dial again to
			// say goodbye — into the outage, while the pool is still reconnecting — and fail the
			// client's unsubscribe. The local release below still runs (MAG-4242).
			utils.FormatDebug("DirectWS: no upstream unsubscribe for a subscription that died with its connection",
				utils.LogAttr("upstreamID", upstreamID),
				utils.LogAttr("clientKey", clientKey),
			)
		} else {
			// Use a timeout: some gateways may not return eth_unsubscribe responses.
			// Without timeout, CallContext blocks forever and the client gets no reply.
			callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			callStart := time.Now()
			var resp *rpcclient.JsonrpcMessage
			resp, callErr = dwsm.callUnsubscribe(callCtx, client, requestID, unsubscribeMethod, upstream)
			cancel()
			// The reason goes to the client's connection, which logs it, and to relay_end, so the node
			// is named in it as relay_end names the upstream, by provider, and an IP address is written
			// [address], as a subscribe's is.
			callErr = common.WithNodeAddressAs(callErr, upstreamURL, upstreamName)
			chainlib.SubscriptionUpstreamFrom(ctx).Sent(upstreamName, callStart, time.Since(callStart), callErr)
			if callErr != nil {
				// The client still leaves, and the subscription still ends locally: it was
				// taken out of the map above, and a gateway that never answers an unsubscribe
				// has usually applied it. Keeping the client on it would park it on exactly
				// the dead subscription this function exists to end. The error goes back to
				// the client with its reply. On an XRP Ledger chain the connection is closed
				// with the subscription (connPool.retire), so a node that refused or did not
				// answer cannot leave its stream on a connection another subscription gets.
				utils.FormatWarning("DirectWS: upstream unsubscribe call failed", callErr,
					utils.LogAttr("upstreamID", upstreamID),
					utils.LogAttr("clientKey", clientKey),
				)
				callErr = fmt.Errorf("upstream unsubscribe failed: %w", callErr)
			} else if resp != nil {
				// Forward the node's response directly to the end user - no transformation, except
				// that an XRP Ledger node answers in its own convention, without "jsonrpc", and the
				// client asked in JSON-RPC.
				if rippled && resp.Version == "" {
					resp.Version = rpcclient.Vsn
				}
				nodeResp, _ = json.Marshal(resp)
			}
		}
	}

	// A client leaving an XRP Ledger subscription others still share is answered as the node
	// answers an unsubscribe, with an empty result, rather than with the true the ingress
	// synthesizes for a chain whose unsubscribe answers with one.
	if nodeResp == nil && callErr == nil && rippled {
		nodeResp, callErr = nodeResultReply(requestID, json.RawMessage("{}"))
	}

	// Now do local cleanup under lock
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	dwsm.idMapper.RemoveMapping(routerSubID)
	activeSub.noteEndLocked(clientKey, subscriptionEndClientUnsubscribed)
	activeSub.releaseClientLocked(clientKey)
	dwsm.forgetSubscriptionForClientLocked(clientKey, hashedParams, false)

	if retired {
		// The node was told above, or lost the subscription with its socket, so the
		// upstream side ends without a second call; the map and the counter were settled
		// in the first critical section.
		dwsm.endUpstreamSubscriptionLocked(activeSub, false)
	} else if len(activeSub.connectedClients) == 0 && dwsm.activeSubscriptions[hashedParams] == activeSub {
		// Not the last client when this started, but the others left while the lock was
		// released: the node has not been told yet, so this teardown tells it. A subscription
		// that is no longer the live entry was torn down meanwhile by another path — the node
		// ended it, or a restore gave it up — which released every client, settled the
		// counters and told the node; tearing it down again would count it off twice.
		dwsm.teardownSubscriptionLocked(hashedParams, activeSub, true)
	}

	return nodeResp, callErr
}

// resolveUnsubscribeMethod returns the method name to call upstream to tear a
// subscription down.
//
// It is the name the client actually invoked. The spec pairs every SUBSCRIBE
// parse directive with an UNSUBSCRIBE one carrying its own api_name, and the
// caller has already matched this message against those directives by name
// (consumer_websocket_manager.go dispatches here only when the message resolved
// to an UNSUBSCRIBE tag), so the api name on the message IS the spec's
// unsubscribe method. Nothing needs deriving.
//
// MAG-3297: it used to be derived from the subscribe method by string surgery,
// which only ever worked for two shapes. Every Substrate pair fell through those
// to a literal "unsubscribe" fallback — chain_subscribeNewHeads,
// state_subscribeStorage, subscribe_newHead and chainHead_v1_follow are none of
// them "<x>_subscribe" — so the router called a method the node does not have
// and forwarded its -32601 to the client.
//
// The DefaultApiName guard is the one that matters. A method the spec does not
// declare still gets an api, synthesised with Name "Default-<method>"
// (base_chain_parser.go defaultApiContainer), and sending that upstream would be
// a method no node has. It is unreachable from the single current caller — a
// "Default-" name matches no directive's ApiName, so such a message is never
// classified UNSUBSCRIBE and never arrives here — but the guard belongs to this
// function rather than to its caller's invariant, since the doc above invites
// future callers.
//
// resolved is the subscription's own unsubscribeMethod, the one the teardown
// paths use (resolveTeardownUnsubscribeMethod). It stands in for a message that
// names nothing usable, and may itself be empty when the spec declares no
// unsubscribe for the subscription — in which case there is no method to call
// and the caller's node call is skipped, as the teardown paths skip theirs.
func resolveUnsubscribeMethod(protocolMessage chainlib.ProtocolMessage, resolved string) string {
	if protocolMessage != nil {
		if api := protocolMessage.GetApi(); api != nil && api.Name != "" &&
			!strings.HasPrefix(api.Name, chainlib.DefaultApiName) {
			return api.Name
		}
	}
	return resolved
}

// UnsubscribeAll implements chainlib.WSSubscriptionManager.
// It removes all subscriptions for a specific client connection.
func (dwsm *DirectWSSubscriptionManager) UnsubscribeAll(
	ctx context.Context,
	dappID string,
	consumerIp string,
	webSocketConnectionUniqueId string,
	metricsData *metrics.RelayMetrics,
) error {
	clientKey := dwsm.CreateWebSocketConnectionUniqueKey(dappID, consumerIp, webSocketConnectionUniqueId)

	// Note: UnsubscribeAll is NOT rate limited because:
	// 1. It's a cleanup/teardown operation called when a WebSocket connection closes
	// 2. Rate limiting could leave orphaned subscriptions consuming resources
	// 3. It's a single batch operation, not a repeated action like individual unsubscribes
	// The rate limiter's AllowUnsubscribe is designed for individual eth_unsubscribe calls.

	utils.FormatTrace("DirectWS: unsubscribe all request",
		utils.LogAttr("clientKey", clientKey),
	)

	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	clientSubs, ok := dwsm.connectedClients[clientKey]
	if !ok {
		// Nothing left to unsubscribe, but the client can still own per-client state: a
		// client that unsubscribed everything explicitly keeps its sticky endpoint and
		// rate limiters for the rest of its connection, and this is where the connection
		// ending hands them back. Returning early here left them behind (MAG-3722).
		dwsm.forgetClientLocked(clientKey)
		return nil
	}

	// An unsubscribe-all request is a request a client waits on, and its listener hands its record
	// of what was done upstream on the context (chainlib.WithSubscriptionUpstream). The call a
	// connection makes as it closes answers no request and hands none.
	endReason := dwsm.connectionEndReasonLocked()
	if chainlib.SubscriptionUpstreamFrom(ctx) != nil {
		endReason = subscriptionEndClientUnsubscribed
	}

	// Iterate over all subscriptions for this client
	for hashedParams := range clientSubs {
		activeSub, exists := dwsm.activeSubscriptions[hashedParams]
		if !exists {
			continue
		}

		activeSub.noteEndLocked(clientKey, endReason)
		clientRouterID, _ := activeSub.releaseClientLocked(clientKey)
		if clientRouterID != "" {
			dwsm.idMapper.RemoveMapping(clientRouterID)
		}

		// Last client out tells the node too. This path used to stop only the local
		// forwarding and leave the node publishing to a pooled connection (MAG-3722).
		if len(activeSub.connectedClients) == 0 {
			dwsm.teardownSubscriptionLocked(hashedParams, activeSub, true)
		}
	}

	delete(dwsm.connectedClients, clientKey)
	dwsm.forgetClientLocked(clientKey)

	return nil
}

// generateRouterID issues a router subscription id shaped like the ones this chain uses.
//
// Chains that number their subscriptions get a number, because the client hands the id
// straight back on unsubscribe. The router still issues its OWN id rather than passing the
// upstream one through: an upstream id does not survive a reconnect — handleUpstreamDisconnect
// re-subscribes and the node answers with a different one — whereas a router id is stable for
// the life of the client's subscription, which is the whole reason the indirection exists.
func (dwsm *DirectWSSubscriptionManager) generateRouterID(clientKey string, numeric bool) string {
	if numeric {
		return dwsm.idMapper.GenerateNumericRouterID()
	}
	return dwsm.idMapper.GenerateRouterID(clientKey)
}

// getHashedParams derives the key one subscription is tracked under: the method the client
// invoked, plus its params.
//
// The method has to be in the key. Substrate's subscription methods are overwhelmingly
// parameterless, so chain_subscribeNewHead, state_subscribeRuntimeVersion,
// chain_subscribeAllHeads and the rest all marshal to the same `[]` — hashing params alone
// gave every one of them the same key, and the first subscriber to register it silently
// owned the upstream stream for all the others. A client subscribed to runtime-version
// changes received new-head payloads re-stamped with its own id, with nothing to detect the
// substitution (MAG-3378). EVM never showed this because eth_subscribe carries its channel
// in the params, so its subscriptions hash apart on params alone.
//
// The composite mirrors the gRPC manager's hashSubscriptionParams, which has always keyed on
// (method path, request data). This is the WebSocket side catching up, not a new convention.
//
// Only StartSubscription calls this. Every other consumer of the key — Unsubscribe, the
// pending-subscription broadcast, the joining-client lookup, client disconnect, cleanup —
// receives it or iterates activeSubscriptions, so none of them recompute it and all follow
// automatically.
func (dwsm *DirectWSSubscriptionManager) getHashedParams(protocolMessage chainlib.ProtocolMessage) (hashedParams string, params []byte, err error) {
	params, err = gojson.Marshal(protocolMessage.GetRPCMessage().GetParams())
	if err != nil {
		return "", nil, utils.FormatError("could not marshal params", err)
	}

	return subscriptionKey(protocolMessage.GetApi().Name, params), params, nil
}

// subscriptionKey is the key of a subscription to method with params, the marshaled params.
func subscriptionKey(method string, params []byte) string {
	return rpcclient.CreateHashFromParams([]byte(fmt.Sprintf("%s:%s", method, params)))
}

// tendermintNamedQuery returns Tendermint subscribe params that name their query by position, one
// string in a list, in the named form a CometBFT node takes as well, {"query": <query>}, marshaled
// as getHashedParams marshals params. ok is false for params of any other shape.
func tendermintNamedQuery(params []byte) (named []byte, ok bool) {
	var positional []interface{}
	if err := json.Unmarshal(params, &positional); err != nil || len(positional) != 1 {
		return nil, false
	}
	query, isString := positional[0].(string)
	if !isString {
		return nil, false
	}
	named, err := gojson.Marshal(map[string]interface{}{"query": query})
	if err != nil {
		return nil, false
	}
	return named, true
}

// extractSubscriptionIDFromUnsubscribe extracts the subscription ID from an unsubscribe message
// Handles both EVM and Tendermint formats:
// - EVM (eth_unsubscribe): params is ["0x..."] (array with hex subscription ID)
// - Tendermint (unsubscribe): params is {"query": "tm.event='NewBlock'"} (object with query field)
func (dwsm *DirectWSSubscriptionManager) extractSubscriptionIDFromUnsubscribe(protocolMessage chainlib.ProtocolMessage) (string, error) {
	params := protocolMessage.GetRPCMessage().GetParams()
	if params == nil {
		return "", fmt.Errorf("no params in unsubscribe message")
	}

	paramsBytes, err := gojson.Marshal(params)
	if err != nil {
		return "", err
	}

	// For Tendermint: try to extract from object with "query" field
	// Format: {"query": "tm.event='NewBlock'"}
	if dwsm.apiInterface == spectypes.APIInterfaceTendermintRPC {
		var paramsMap map[string]any
		if err := gojson.Unmarshal(paramsBytes, &paramsMap); err == nil {
			if query, ok := paramsMap["query"].(string); ok && query != "" {
				return query, nil
			}
		}
	}

	// Everything else: a JSON-RPC array whose first element names the subscription — a
	// string on EVM and Substrate, a number on Solana. Decoding into json.RawMessage keeps
	// both shapes in one branch and hands them to the same canonicaliser the dispatcher
	// uses, rather than type-switching on `any` (MAG-3359).
	//
	// It does NOT rescue precision, despite the obvious temptation to claim so: the caller
	// hands us params that GetRPCMessage already decoded into `any`, so a large integer was
	// rounded to float64 before this function ran and paramsBytes above re-marshals the
	// rounded value. Router ids stay well inside 2^53 (see numericRouterIDBase), so nothing
	// is currently at risk — but the rounding happens upstream of here and a fix belongs
	// there, not in this decode.
	var paramsArray []json.RawMessage
	if err := gojson.Unmarshal(paramsBytes, &paramsArray); err == nil && len(paramsArray) > 0 {
		if id, ok := rpcclient.CanonicalSubscriptionID(paramsArray[0]); ok {
			return id, nil
		}
	}

	// Try as string directly
	if id, ok := params.(string); ok {
		return id, nil
	}

	return "", fmt.Errorf("could not extract subscription ID from params: %v", params)
}

// checkForActiveSubscriptionAndConnect checks if there's an active subscription and connects the client.
// If joining an existing subscription, generates a unique router ID for this client and registers it
// with the ID mapper. This ensures each client has their own subscription ID that maps to the
// shared upstream subscription, enabling proper unsubscribe behavior with deduplication.
// The requestID parameter is the client's original JSON-RPC request ID, which must be included
// in the response per JSON-RPC 2.0 spec.
func (dwsm *DirectWSSubscriptionManager) checkForActiveSubscriptionAndConnect(
	ctx context.Context,
	hashedParams string,
	clientKey string,
	holder string,
	safeChannelSender *common.SafeChannelSender[*pairingtypes.RelayReply],
	requestID json.RawMessage,
) (*pairingtypes.RelayReply, bool) {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	// A client re-sending a subscribe it already holds gets its own reply, whichever live
	// subscription for these params it is on, displaced or not: it is already attached, so there
	// is nothing to keep it off, and a second subscription would give it two ids for one feed.
	// Ahead of the rotation question below, so holding one is never what displaces it.
	if activeSub := dwsm.subscriptionHoldingClientLocked(hashedParams, clientKey); activeSub != nil {
		chainlib.SubscriptionUpstreamFrom(ctx).Joined(dwsm.upstreamNameOf(activeSub))
		// On a stream subscription the client may hold it for another of its subscribes, to other
		// streams it follows: this subscribe is served there too, from the client's one stream of
		// pushes, as its first one is, and the client unsubscribes from each by its own params. A
		// subscribe the client sent before with the same params is the one it holds.
		activeSub.addStreamSubscribeLocked(clientKey, xrplStreamSubscribeFrom(ctx))
		// For Tendermint: uses originalResult to preserve {"query":"..."} format
		replyData, err := dwsm.sharedSubscriptionReply(activeSub.clientRouterIDs[clientKey], requestID, activeSub, xrplStreamSubscribeFrom(ctx))
		if err != nil {
			utils.FormatWarning("DirectWS: failed to create reply for existing client", err)
			return activeSub.firstReply, false
		}
		return &pairingtypes.RelayReply{Data: replyData}, false
	}

	activeSub := dwsm.joinableNowLocked(hashedParams)
	if activeSub == nil {
		return nil, false
	}
	return dwsm.joinSubscriptionLocked(ctx, activeSub, clientKey, holder, safeChannelSender, requestID), true
}

// joinableNowLocked returns the live subscription a client arriving with these params joins, or
// nil when none takes new clients (joinAtOnce then serves the client). Whether it may join one is
// read off that subscription's url when the client arrives, as selection reads a url, never fixed
// earlier.
//
// A client is not attached to a subscription on a url selection's walk reaches after a usable url
// (usableURLBefore): a url out of rotation while one in rotation is left, or a backup url while a
// primary is in rotation. That url is one selection would not place a new subscription on, and
// this lookup runs before any url is picked, so without this the placement MAG-4161 added would
// almost never run for the subscriptions that matter most (MAG-5405). The subscription is
// displaced, and the clients already on it stay, since nothing moves a live subscription, until its
// url has been out of rotation for its wait (EndSubscriptionsOutOfRotation, MAG-5868).
//
// Of the live subscriptions that take new clients, the client joins the one whose url the walk
// reaches first, the joinable one on a tie (joinableNow). So a displaced subscription whose url is
// back in rotation takes clients again: opening another one instead would put a second
// subscription for one feed on that node, and each rotation change would add one more. Caller
// holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) joinableNowLocked(hashedParams string) *directActiveSubscription {
	joinable := dwsm.joinableSubscriptions[hashedParams]
	live := dwsm.liveSubscriptions[hashedParams]
	// Every live subscription for these params was opened with one subscribe method: the params
	// key is read off it.
	method := ""
	if len(live) > 0 {
		method = live[0].subscribeMethod
	}
	activeSub, found := joinableNow(&dwsm.subscriptionEndpoints, method, joinable, live, upstreamURLOf)
	if joinable != nil && (!found || activeSub != joinable) {
		dwsm.displaceSubscriptionLocked(joinable)
	}
	if !found {
		return nil
	}
	dwsm.reinstateSubscriptionLocked(activeSub)
	return activeSub
}

// subscriptionHoldingClientLocked returns the live subscription for these params clientKey is
// already on, displaced or not; nil when it is on none. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) subscriptionHoldingClientLocked(hashedParams, clientKey string) *directActiveSubscription {
	for _, activeSub := range dwsm.liveSubscriptions[hashedParams] {
		if _, holds := activeSub.clientRouterIDs[clientKey]; holds {
			return activeSub
		}
	}
	return nil
}

// joinLiveSubscriptionOn attaches the client to the live subscription for these params open on
// url, when there is one, and returns its subscribe reply; nil when there is none. A displaced
// subscription found this way becomes the joinable one when no other is: url is where selection
// would have placed a new subscription for these params just now.
func (dwsm *DirectWSSubscriptionManager) joinLiveSubscriptionOn(
	ctx context.Context,
	hashedParams string,
	url string,
	clientKey string,
	holder string,
	safeChannelSender *common.SafeChannelSender[*pairingtypes.RelayReply],
	requestID json.RawMessage,
) *pairingtypes.RelayReply {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()
	onURL, found := bestBySelectionOrder(&dwsm.subscriptionEndpoints, dwsm.liveSubscriptions[hashedParams], upstreamURLOf,
		func(subscriptionURL string) bool { return subscriptionURL == url })
	if !found {
		return nil
	}
	if dwsm.joinableSubscriptions[hashedParams] == nil {
		dwsm.reinstateSubscriptionLocked(onURL)
	}
	return dwsm.joinSubscriptionLocked(ctx, onURL, clientKey, holder, safeChannelSender, requestID)
}

// liveSubscriptionIsOn reports whether a live subscription for these params is open on url,
// displaced or not.
func (dwsm *DirectWSSubscriptionManager) liveSubscriptionIsOn(hashedParams, url string) bool {
	dwsm.lock.RLock()
	defer dwsm.lock.RUnlock()
	for _, live := range dwsm.liveSubscriptions[hashedParams] {
		if upstreamURLOf(live) == url {
			return true
		}
	}
	return false
}

// joinAtOnce attaches a client that has no subscription to join by default (joinableNowLocked:
// every live subscription for its params is on a url selection's walk reaches after a usable url)
// to the live one the walk reaches first, displaced or not, and returns its subscribe reply; nil
// when none is live.
//
// The client is served at once, as main served it, and never waits on a url in rotation while a
// live subscription can serve it. The error rulebook leaves subscriptions as they are today and
// sets two guarantees for provider selection: never block traffic while a provider might serve,
// and never leave a route empty. Opening the client's own subscription first made it wait up to a
// dial timeout, and its whole socket with it, while the url in rotation failed (MAG-5405).
//
// The url selection would place a new subscription on is given one in the background instead
// (replaceInBackground): once it is up, the clients that arrive after it join it, while the
// clients already on the displaced subscription stay, until its url has been out of rotation for
// its wait (EndSubscriptionsOutOfRotation, MAG-5868). Never for a write subscription, which would
// send the write again.
func (dwsm *DirectWSSubscriptionManager) joinAtOnce(
	ctx context.Context,
	hashedParams string,
	clientKey string,
	holder string,
	safeChannelSender *common.SafeChannelSender[*pairingtypes.RelayReply],
	requestID json.RawMessage,
	subscriptionParams []byte,
	subscribeMethod string,
	unsubscribeMethod string,
	isWrite bool,
) *pairingtypes.RelayReply {
	dwsm.lock.Lock()
	joinedReply, joined := dwsm.joinLastChanceLocked(ctx, hashedParams, clientKey, holder, safeChannelSender, requestID)
	dwsm.lock.Unlock()
	if joinedReply == nil {
		return nil
	}
	utils.FormatDebug("DirectWS: client joined a displaced subscription at once",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(upstreamURLOf(joined))),
	)
	if !isWrite && dwsm.usableURLBefore(upstreamURLOf(joined), subscribeMethod) {
		dwsm.replaceInBackground(hashedParams, subscriptionParams, subscribeMethod, unsubscribeMethod)
	}
	return joinedReply
}

// replaceInBackground opens a subscription for these params on the url selection places a new one
// on, with no client waiting on it, and registers it as the one a client arriving with these params
// joins. One open runs at a time for the params: it registers as their pending open
// (claimReplacement), so a client with no live subscription to join waits on it as it would on
// another client's.
//
// The walk is selection's own, with no client's affinity, and it opens only on a url a client
// arriving now would be placed on (replacementGoesOn): never on a url out of rotation, one held off
// or refusing subscriptions, one held off for replacements of the feed after one failed there
// (replacementFailed), or one that holds a live subscription for the params already. It ends at the
// first url that is none of those. An attempt is the router's own request (sentForRouter): it holds
// its url off as a client's does, and gives no score sample, since no client sent it. Its attempts
// are recorded on a relay record of its own, from which no relay_end is written. A client that
// waited on a walk that opened nothing goes on from where it ended (missed), and takes that record
// in as its own walk's (missedWalk.takeOver).
//
// Not in reject mode (TotalLimitEnforcement): the replacement and the displaced subscription would
// hold two places of the global limit for one feed, and a client that would only join is refused
// where main serves it. Nothing sets reject mode outside tests today.
//
// A replacement no client ever joins is closed by the sweep once its params have no client on any
// live subscription (keepsForClientsLocked).
//
// Selection reads subscribeMethod against each url's methods list, as it does for a client's own
// subscription (MAG-5678): a replacement never opens on a url whose list leaves it out.
func (dwsm *DirectWSSubscriptionManager) replaceInBackground(hashedParams string, subscriptionParams []byte, subscribeMethod, unsubscribeMethod string) {
	if dwsm.config.ShouldRejectOnTotalLimit() || !dwsm.claimReplacement(hashedParams) {
		return
	}
	feed := subscriptionFeed{method: subscribeMethod, params: hashedParams}
	go func() {
		// Close ends it (replacements). No client's relay record is on it: its own records what its
		// attempts sent, and no event is written from it; a client that takes its walk over takes
		// that in (missedWalk.takeOver). A replacement of an XRP Ledger account subscription leaves
		// a url's last free connection free, as the client's own subscribe does (connectionsLeftFree).
		ctx := dwsm.withSubscriptionKind(chainlib.WithSubscriptionUpstream(dwsm.replacementContext()), subscriptionParams)
		opened := false
		missed := &missedWalk{}
		defer func() {
			if opened || missed.lastErr == nil {
				missed = nil
			} else {
				missed.sent = chainlib.SubscriptionUpstreamFrom(ctx).Record()
			}
			dwsm.settlePendingSubscriptionMissed(hashedParams, opened, missed)
		}()

		endpoint, err := dwsm.selectEndpoint(ctx, "", subscribeMethod)
		if err != nil || !dwsm.replacementGoesOn(ctx, hashedParams, subscribeMethod, endpoint.Url) {
			return
		}
		var open upstreamOpen
		stopped := false
		endpoint, err = dwsm.subscribeWithFailover(ctx, "", subscribeMethod, endpoint, false, func(_ context.Context, endpoint *common.NodeUrl) error {
			if !dwsm.replacementGoesOn(ctx, hashedParams, subscribeMethod, endpoint.Url) {
				stopped = true
				return nil
			}
			var attemptErr error
			open, attemptErr = dwsm.subscribeAttempt(ctx, endpoint, hashedParams, subscriptionParams, subscribeMethod, unsubscribeMethod, false, sentForRouter)
			if attemptErr != nil {
				missed.failed(endpoint.Url, attemptErr)
				dwsm.replacementFailed(ctx, endpoint.Url, dwsm.refusedSubscribeFeeds(feed, attemptErr), attemptErr)
			}
			return attemptErr
		})
		if err != nil || stopped {
			utils.FormatDebug("DirectWS: no replacement opened for a displaced subscription",
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
				utils.LogAttr("reason", fmt.Sprint(err)),
			)
			return
		}

		activeSub := dwsm.newActiveSubscription(ctx, hashedParams, subscriptionParams, subscribeMethod, unsubscribeMethod, false, open)
		// The reply a joining client falls back to when its own cannot be built
		// (joinSubscriptionLocked): the node's result, as the subscribe that opened it got it.
		if data, replyErr := nodeResultReply(json.RawMessage("null"), activeSub.originalResult); replyErr == nil {
			activeSub.firstReply = &pairingtypes.RelayReply{Data: data}
		}

		dwsm.lock.Lock()
		if dwsm.closed {
			dwsm.lock.Unlock()
			activeSub.cancel()
			open.sub.Unsubscribe()
			open.pool.NotifySubscriptionRemoved(open.conn)
			return
		}
		subscriptionKey := dwsm.registerSubscriptionLocked(hashedParams, activeSub)
		dwsm.lock.Unlock()
		dwsm.totalSubscriptions.Add(1)
		opened = true

		go dwsm.listenForUpstreamMessages(activeSub.ctx, subscriptionKey, activeSub, open.sub, open.msgChan)

		utils.FormatInfo("DirectWS: opened a replacement for a displaced subscription; new clients join it",
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			utils.LogAttr("endpoint", dwsm.endpointNames.logName(endpoint.Url)),
		)
	}()
}

// replacementContext is the context a replacement walks under (replacements), or, on a manager
// NewDirectWSSubscriptionManager did not build, one that never ends.
func (dwsm *DirectWSSubscriptionManager) replacementContext() context.Context {
	if dwsm.replacements == nil {
		return context.Background()
	}
	return dwsm.replacements
}

// claimReplacement registers a replacement's open as the pending one for these params, and
// reports false, registering nothing, when an open for them is in flight already (a client's or
// another replacement's), when a live subscription for them takes new clients now, or once the
// manager is closed.
func (dwsm *DirectWSSubscriptionManager) claimReplacement(hashedParams string) bool {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()
	if dwsm.closed || dwsm.joinableNowLocked(hashedParams) != nil {
		return false
	}
	if _, pending := dwsm.pendingSubscriptions[hashedParams]; pending {
		return false
	}
	dwsm.pendingSubscriptions[hashedParams] = &pendingSubscriptionsBroadcastManager{}
	return true
}

// replacementGoesOn reports whether the replacement ctx opens for these params may be opened on url:
// one that takes a replacement (takesAReplacement) and holds no live subscription for the params
// already.
func (dwsm *DirectWSSubscriptionManager) replacementGoesOn(ctx context.Context, hashedParams, subscribeMethod, url string) bool {
	return dwsm.takesAReplacement(ctx, url, subscriptionFeed{method: subscribeMethod, params: hashedParams}) && !dwsm.liveSubscriptionIsOn(hashedParams, url)
}

// refusedSubscribeFeeds is which feeds a replacement of feed that failed with err speaks for, the ones
// its node is sent no replacement of for a while, as refusedFeeds is for a gRPC stream. The parts it
// leaves empty stand for any:
//
//   - feed alone, when the node answered the subscribe with an error about the request
//     (common.RouterError.RequestOrDataAnswer): it may serve the others.
//   - every feed of its method, when that answer is that the node does not know the method, and the
//     method is of one kind of feed (feedIsInParams).
//   - every feed otherwise: the node was not reached, failed, limited the router's rate, refused its
//     key with an HTTP status, or gave an answer the registry does not know.
//
// A key refused inside a JSON-RPC error whose code is a request's (-32600 "Invalid API key") is read as
// the registry reads it, an error about the request, so it holds the one feed off.
func (dwsm *DirectWSSubscriptionManager) refusedSubscribeFeeds(feed subscriptionFeed, err error) subscriptionFeed {
	verdict, refused := dwsm.subscribeRefusalVerdict(err)
	switch {
	case !refused || !verdict.RequestOrDataAnswer:
		return subscriptionFeed{}
	case verdict == common.RouterErrorNodeMethodNotFound && !feedIsInParams(feed.method):
		return subscriptionFeed{method: feed.method}
	default:
		return feed
	}
}

// feedIsInParams reports whether subscribeMethod opens every kind of feed, its params naming which:
// Geth's "<namespace>_subscribe", Filecoin's name for it, and the "subscribe" of the XRP Ledger and
// CometBFT. A node answers a kind it does not offer there as it answers a method it does not know
// (Geth's -32601, `no "newPendingTransactions" subscription in eth namespace`), so that answer says
// nothing about the method's other feeds.
func feedIsInParams(subscribeMethod string) bool {
	switch subscribeMethod {
	case "subscribe", "Filecoin.EthSubscribe":
		return true
	default:
		return strings.HasSuffix(subscribeMethod, "_subscribe")
	}
}

// keepsForClientsLocked reports whether the sweep keeps activeSub although no client is on it: it
// is the subscription a client arriving with its params joins, and another live subscription for
// its params still has clients. That is a replacement opened in the background
// (replaceInBackground) that no client has joined yet, kept for the next one. Once its params
// have no client left anywhere, it goes. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) keepsForClientsLocked(activeSub *directActiveSubscription) bool {
	if dwsm.joinableSubscriptions[activeSub.paramsHash] != activeSub {
		return false
	}
	for _, live := range dwsm.liveSubscriptions[activeSub.paramsHash] {
		if live != activeSub && len(live.connectedClients) > 0 {
			return true
		}
	}
	return false
}

// openFailed ends a client's attempt to open a subscription of its own that failed: one for params
// that had no live subscription when the client arrived (joinAtOnce). Its pending entry is settled
// first, and the clients waiting on it look again.
//
// Then, when a live subscription for these params is left, one that opened meanwhile, the client
// joins it rather than getting err: a node behind the chain beats no subscription at all, and a
// join sends nothing upstream (MAG-5405). It is the one whose url selection's walk reaches first.
// A client that left while its attempt was in flight is attached to nothing.
func (dwsm *DirectWSSubscriptionManager) openFailed(
	ctx context.Context,
	hashedParams string,
	clientKey string,
	holder string,
	safeChannelSender *common.SafeChannelSender[*pairingtypes.RelayReply],
	repliesChannel <-chan *pairingtypes.RelayReply,
	requestID json.RawMessage,
	err error,
) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	if ctx.Err() != nil {
		dwsm.settlePendingSubscription(hashedParams, true)
		dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
		return nil, nil, err
	}
	dwsm.settlePendingSubscription(hashedParams, false)

	dwsm.lock.Lock()
	joinedReply, fallback := dwsm.joinLastChanceLocked(ctx, hashedParams, clientKey, holder, safeChannelSender, requestID)
	dwsm.lock.Unlock()

	if joinedReply == nil {
		dwsm.metricsManager.SetFailedWsSubscriptionRequestMetric(dwsm.chainID, dwsm.apiInterface)
		return nil, nil, err
	}
	utils.FormatInfo("DirectWS: could not open a subscription of the client's own, so it joined a live one",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("endpoint", sanitizeEndpointURL(upstreamURLOf(fallback))),
		utils.LogAttr("reason", err.Error()),
	)
	return joinedReply, repliesChannel, nil
}

// joinLastChanceLocked attaches the client to the live subscription for these params whose url
// selection's walk reaches first, displaced or not, and returns its subscribe reply and the
// subscription joined; a nil reply when none is live. It serves a client at once whose params have
// no subscription that takes new clients (joinAtOnce), and a client whose own open failed
// (openFailed). Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) joinLastChanceLocked(
	ctx context.Context,
	hashedParams string,
	clientKey string,
	holder string,
	safeChannelSender *common.SafeChannelSender[*pairingtypes.RelayReply],
	requestID json.RawMessage,
) (*pairingtypes.RelayReply, *directActiveSubscription) {
	fallback, found := bestBySelectionOrder(&dwsm.subscriptionEndpoints, dwsm.liveSubscriptions[hashedParams], upstreamURLOf, nil)
	if !found {
		return nil, nil
	}
	return dwsm.joinSubscriptionLocked(ctx, fallback, clientKey, holder, safeChannelSender, requestID), fallback
}

// joinSubscriptionLocked attaches clientKey to activeSub under a router id of its own and returns
// the client's subscribe reply. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) joinSubscriptionLocked(
	ctx context.Context,
	activeSub *directActiveSubscription,
	clientKey string,
	holder string,
	safeChannelSender *common.SafeChannelSender[*pairingtypes.RelayReply],
	requestID json.RawMessage,
) *pairingtypes.RelayReply {
	chainlib.SubscriptionUpstreamFrom(ctx).Joined(dwsm.upstreamNameOf(activeSub))

	// Generate a unique router ID for this joining client (for EVM deduplication)
	// For Tendermint, we still generate IDs for internal tracking but don't expose them.
	// The joining client must be issued an id of the same shape as the one the first
	// client got, which only activeSub still knows.
	clientRouterID := dwsm.generateRouterID(clientKey, activeSub.numericIDs)

	// Register the mapping: this client's router ID -> shared upstream ID
	dwsm.idMapper.RegisterMapping(clientRouterID, activeSub.upstreamID)

	// Add client to existing subscription with their unique router ID
	activeSub.attachClientLocked(clientKey, holder, clientRouterID, safeChannelSender)
	activeSub.addStreamSubscribeLocked(clientKey, xrplStreamSubscribeFrom(ctx))
	activeSub.noteClientLocked(clientKey, subscriptionClientFrom(ctx), true)
	// A joining client leaves the same way a creating one does, usually by closing its
	// socket, so it needs the same watcher. Without one nothing ever released a joined
	// client: its reply channel stayed open and parked the ingress forwarder goroutine,
	// it kept counting as connected, and the upstream subscription outlived every real
	// subscriber (MAG-3722).
	//
	// Keyed by the subscription's own key, like the creator's, not by the params hash the
	// client arrived with: the two differ for a subscription registered while a displaced one
	// held the params key, and every path that releases a client — the watcher, the periodic
	// sweep, UnsubscribeAll — looks the subscription up by the key it finds here.
	go dwsm.handleClientDisconnect(ctx, clientKey, activeSub.hashedParams, activeSub.detachedSignal(clientKey))
	if dwsm.connectedClients[clientKey] == nil {
		dwsm.connectedClients[clientKey] = make(map[string]*common.SafeChannelSender[*pairingtypes.RelayReply])
	}
	dwsm.connectedClients[clientKey][activeSub.hashedParams] = safeChannelSender

	utils.FormatTrace("DirectWS: client joined existing subscription with unique router ID",
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("clientRouterID", clientRouterID),
		utils.LogAttr("upstreamID", activeSub.upstreamID),
		utils.LogAttr("hashedParams", utils.ToHexString(activeSub.hashedParams)),
	)

	// Create first reply with this client's unique router ID and their request ID
	// For Tendermint: uses originalResult to preserve {"query":"..."} format
	replyData, err := dwsm.sharedSubscriptionReply(clientRouterID, requestID, activeSub, xrplStreamSubscribeFrom(ctx))
	if err != nil {
		utils.FormatWarning("DirectWS: failed to create reply for joining client", err)
		return activeSub.firstReply // Fallback to original reply
	}

	return &pairingtypes.RelayReply{Data: replyData}
}

// checkAndAddPendingSubscription checks for pending subscriptions.
//
// It returns (nil, false) when the caller is the first for these params and must create the
// subscription, or (ch, true) when the caller must wait on ch and then join. The caller has
// already looked for an active subscription, but under a separate acquisition of dwsm.lock:
// in the gap between that look and this one a creator can both store its subscription and
// clear its pending entry, so a caller arriving here would see neither and become a second
// creator. That opened a second upstream subscription for the same params, overwrote the
// first map entry (orphaning its listener goroutine and its node-side subscription), and
// incremented totalSubscriptions twice for an entry that is dropped once (MAG-2546). A
// caller that finds a subscription it may join is therefore handed an already-settled success
// so it takes the join path. It asks the question the join path asks (joinableNowLocked), so a
// subscription on a url out of rotation sends the caller on to open its own.
func (dwsm *DirectWSSubscriptionManager) checkAndAddPendingSubscription(hashedParams string) (chan bool, bool) {
	listenChan, _, found := dwsm.waitOnPendingSubscription(hashedParams)
	return listenChan, found
}

// waitOnPendingSubscription is checkAndAddPendingSubscription, and also returns the entry the caller
// waits on, nil when it waits on none: once the entry is settled, its missed is the replacement's
// walk the caller goes on from (selectPastWalk).
func (dwsm *DirectWSSubscriptionManager) waitOnPendingSubscription(hashedParams string) (chan bool, *pendingSubscriptionsBroadcastManager, bool) {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	if dwsm.joinableNowLocked(hashedParams) != nil {
		settled := make(chan bool, 1)
		settled <- true
		return settled, nil, true
	}

	pending, found := dwsm.pendingSubscriptions[hashedParams]
	if !found {
		// No pending, we are the first - create pending entry
		dwsm.pendingSubscriptions[hashedParams] = &pendingSubscriptionsBroadcastManager{}
		return nil, nil, false
	}

	// There's a pending subscription, wait for it
	listenChan := make(chan bool, 1)
	pending.broadcastChannelList = append(pending.broadcastChannelList, listenChan)
	return listenChan, pending, true
}

// settlePendingSubscription reports the creator's outcome to every client waiting on it and
// retires the entry.
func (dwsm *DirectWSSubscriptionManager) settlePendingSubscription(hashedParams string, created bool) {
	dwsm.settlePendingSubscriptionMissed(hashedParams, created, nil)
}

// settlePendingSubscriptionMissed is settlePendingSubscription for a replacement, which also hands
// its waiters the failed attempts of a walk that opened nothing (missed), nil when there were none.
func (dwsm *DirectWSSubscriptionManager) settlePendingSubscriptionMissed(hashedParams string, created bool, missed *missedWalk) {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	pending, found := dwsm.pendingSubscriptions[hashedParams]
	if !found {
		return
	}
	pending.missed = missed
	pending.broadcastToChannelList(created)
	delete(dwsm.pendingSubscriptions, hashedParams)
}

// createUpstreamSubscription creates a subscription on the upstream WebSocket
// Returns the subscription, first message, message channel, and error
// The subscribeMethod parameter allows using different subscription methods for different protocols:
// - EVM chains: "eth_subscribe"
// - Tendermint: "subscribe"
// - XRP Ledger: "subscribe", with its params object's fields at the top level (rippledConvention)
//
// unsubscribeMethod is the subscription's resolved unsubscribeMethod. rpcclient ends the
// subscription on the node with it when the subscribe's reply comes after ctx ended.
func (dwsm *DirectWSSubscriptionManager) createUpstreamSubscription(
	ctx context.Context,
	conn *UpstreamWSConnection,
	params []byte,
	subscribeMethod string,
	unsubscribeMethod string,
) (*rpcclient.ClientSubscription, *rpcclient.JsonrpcMessage, chan *rpcclient.JsonrpcMessage, error) {
	client := conn.GetClient()
	if client == nil {
		return nil, nil, nil, fmt.Errorf("%w: no WebSocket client available", errSubscribeNotSent)
	}

	// Create channel for subscription messages - this is where upstream will deliver notifications
	msgChan := make(chan *rpcclient.JsonrpcMessage, 100)

	utils.FormatTrace("DirectWS: creating upstream subscription",
		utils.LogAttr("method", subscribeMethod),
		utils.LogAttr("apiInterface", dwsm.apiInterface),
	)

	// Subscribe using rpcclient with the appropriate method for the protocol
	var sub *rpcclient.ClientSubscription
	var firstMsg *rpcclient.JsonrpcMessage
	var err error
	if dwsm.rippledConvention() {
		fields, fieldsErr := rippledFields(params)
		if fieldsErr != nil {
			return nil, nil, nil, fieldsErr
		}
		sub, firstMsg, err = client.SubscribeFlat(ctx, subscribeMethod, msgChan, fields)
	} else {
		// Parse params back to interface for the Subscribe call
		var subscriptionParams interface{}
		if unmarshalErr := json.Unmarshal(params, &subscriptionParams); unmarshalErr != nil {
			return nil, nil, nil, fmt.Errorf("%w: failed to unmarshal params: %w", errSubscribeNotSent, unmarshalErr)
		}
		sub, firstMsg, err = client.SubscribeWithUnsubscribe(ctx, nil, subscribeMethod, unsubscribeMethod, msgChan, subscriptionParams)
	}
	if err != nil {
		return nil, nil, nil, fmt.Errorf("upstream subscribe failed: %w", err)
	}

	// Subscribe reports "upstream answered with a JSON-RPC error object" as (nil, resp, nil)
	// — a nil subscription with a NIL error, so the check above does not catch it. That is a
	// failed subscribe, not a successful one: returning it would hand a nil
	// *rpcclient.ClientSubscription to listenForUpstreamMessages, which stores it in an
	// upstreamErrSource interface (non-nil interface, nil pointer) and dereferences it on
	// upstreamSub.Err() — panicking and taking the process down. Surface the node's error
	// to the caller instead. See MAG-2685.
	if sub == nil {
		if firstMsg != nil && firstMsg.Error != nil {
			return nil, nil, nil, fmt.Errorf("upstream rejected subscribe: %w", firstMsg.Error)
		}
		return nil, nil, nil, fmt.Errorf("upstream subscribe returned no subscription")
	}

	return sub, firstMsg, msgChan, nil
}

// upstreamSubscribeAnswer is what a subscribe sent upstream came to (createUpstreamSubscription).
type upstreamSubscribeAnswer struct {
	sub      *rpcclient.ClientSubscription
	firstMsg *rpcclient.JsonrpcMessage
	msgChan  chan *rpcclient.JsonrpcMessage
	err      error
}

// Who has the answer to a subscribe sent upstream (subscribeWithin): no one yet, the client waiting
// for it, or no one, because the client stopped waiting first.
const (
	subscribeAwaited int32 = iota
	subscribeAnswered
	subscribeAbandoned
)

// subscribeWithin sends the subscribe on conn and waits for the node's answer until deadline, or
// until the client leaves (ctx), whichever comes first. Every failure releases the subscription's
// slot on conn.
//
// The subscribe runs on its own goroutine, not on the client's context. When the client stops
// waiting first, or the budget is spent, the attempt is abandoned:
//
//   - rpcclient ends on the node a subscription whose reply comes after its caller gave up, with the
//     unsubscribe it was sent with (MAG-6043), so the wait for the answer ends at once. An answer
//     that came in as the wait ended is ended as a subscription whose last client left is: the node
//     is told to drop it.
//   - An XRP Ledger subscribe is sent flat, and rpcclient tells the node nothing for one whose reply
//     comes late. On a connection that carries nothing else, the connection is closed
//     (discardIfIdle), which ends everything the node holds on it. On one that carries other
//     subscriptions, the connection stays, and the answer is waited for as long again as the
//     attempt's budget; past that, the request is dropped, and whatever the node still opens on the
//     connection ends when the connection closes.
//
// Which of the client and the abandoned attempt has the answer is settled once, by state.
func (dwsm *DirectWSSubscriptionManager) subscribeWithin(
	ctx context.Context,
	deadline time.Time,
	pool *UpstreamWSPool,
	conn *UpstreamWSConnection,
	params []byte,
	subscribeMethod string,
	unsubscribeMethod string,
) (*rpcclient.ClientSubscription, *rpcclient.JsonrpcMessage, chan *rpcclient.JsonrpcMessage, error) {
	// The context cancels the wait for the answer only: a subscription outlives the context it was
	// opened with (rpcclient's Subscribe).
	subscribeCtx, stopWaiting := context.WithCancel(context.WithoutCancel(ctx))
	var state atomic.Int32
	answered := make(chan upstreamSubscribeAnswer, 1)
	go func() {
		sub, firstMsg, msgChan, err := dwsm.createUpstreamSubscription(subscribeCtx, conn, params, subscribeMethod, unsubscribeMethod)
		stopWaiting()
		answer := upstreamSubscribeAnswer{sub: sub, firstMsg: firstMsg, msgChan: msgChan, err: err}
		if state.CompareAndSwap(subscribeAwaited, subscribeAnswered) {
			answered <- answer
			return
		}
		if err == nil {
			dwsm.endUnclaimedSubscription(conn, answer, params, subscribeMethod, unsubscribeMethod)
		}
	}()
	taken := func(answer upstreamSubscribeAnswer) (*rpcclient.ClientSubscription, *rpcclient.JsonrpcMessage, chan *rpcclient.JsonrpcMessage, error) {
		if answer.err != nil {
			pool.NotifySubscriptionRemoved(conn)
		}
		return answer.sub, answer.firstMsg, answer.msgChan, answer.err
	}

	budget := time.NewTimer(time.Until(deadline))
	defer budget.Stop()
	var gaveUp error
	select {
	case answer := <-answered:
		return taken(answer)
	case <-budget.C:
		gaveUp = fmt.Errorf("the node did not answer the subscribe within the attempt's budget: %w", context.DeadlineExceeded)
	case <-ctx.Done():
		gaveUp = ctx.Err()
	}
	if !state.CompareAndSwap(subscribeAwaited, subscribeAbandoned) {
		// The answer came in with the deadline or the client's leaving: it is the client's.
		return taken(<-answered)
	}

	pool.NotifySubscriptionRemoved(conn)
	if !dwsm.rippledConvention() {
		// rpcclient ends on the node a subscription whose reply comes after its caller gave up, with
		// the unsubscribe this subscribe was sent with (MAG-6043), so the wait ends now and the
		// connection, which other subscriptions may come to share, stays.
		stopWaiting()
		return nil, nil, nil, gaveUp
	}
	// An XRP Ledger subscribe is sent flat (SubscribeFlat), and rpcclient tells the node nothing for
	// one whose reply comes late.
	if pool.discardIfIdle(conn) {
		stopWaiting()
	} else {
		time.AfterFunc(pool.dialTimeout, stopWaiting)
	}
	return nil, nil, nil, gaveUp
}

// endUnclaimedSubscription ends a subscription the node opened for a subscribe its client had
// stopped waiting for, as a subscription whose last client left is ended: the node is told to drop
// it, and rpcclient's half ends.
func (dwsm *DirectWSSubscriptionManager) endUnclaimedSubscription(conn *UpstreamWSConnection, answer upstreamSubscribeAnswer, params []byte, subscribeMethod, unsubscribeMethod string) {
	dwsm.teardownUpstreamSubscription(upstreamSubscriptionTeardown{
		conn:            conn,
		upstreamID:      getSubscriptionID(dwsm.apiInterface, answer.firstMsg, params),
		method:          unsubscribeMethod,
		subscribeMethod: subscribeMethod,
		numericIDs:      answer.firstMsg != nil && subscriptionIDsAreNumeric(answer.firstMsg.Result),
	})
	answer.sub.Unsubscribe()
}

// newActiveSubscription is the record of a subscription the node just opened (opened), with no
// client attached yet. The caller attaches the client that opened it, if any, and registers it
// (registerSubscriptionLocked).
//
// The subscription is shared, so its lifetime belongs to the manager, not to the client that
// happened to create it: WithoutCancel keeps the request values (GUID) for log correlation but
// drops the creator's cancellation. Bound to the creator's context, the first subscriber closing
// its socket ended the upstream listener underneath every client that had joined, and the same
// rule already holds for the gRPC manager (MAG-3722). Teardown goes through
// teardownSubscriptionLocked.
func (dwsm *DirectWSSubscriptionManager) newActiveSubscription(
	ctx context.Context,
	hashedParams string,
	subscriptionParams []byte,
	subscribeMethod string,
	unsubscribeMethod string,
	isWrite bool,
	opened upstreamOpen,
) *directActiveSubscription {
	// Extract upstream subscription ID based on API interface
	// - EVM chains: subscription ID is in the response result (hex string)
	// - Tendermint: subscription ID is the query parameter from the request
	upstreamID := dwsm.upstreamSubscriptionID(hashedParams, opened.firstMsg, subscriptionParams)

	// Store original result for Tendermint (needed when joining clients need the response)
	var originalResult json.RawMessage
	if opened.firstMsg != nil && opened.firstMsg.Result != nil {
		originalResult = opened.firstMsg.Result
	}

	subCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	activeSub := &directActiveSubscription{
		upstreamPool:         opened.pool,
		upstreamConnection:   opened.conn, // Track which connection this subscription uses
		upstreamSubscription: opened.sub,
		upstreamID:           upstreamID,
		clientRouterIDs:      make(map[string]string),
		// hashedParams and paramsHash are set when the subscription is published, by
		// registerSubscriptionLocked, which is what chooses its key.
		subscriptionParams: subscriptionParams, // Store for restoration after reconnect
		subscribeMethod:    subscribeMethod,    // Store for restoration (eth_subscribe, subscribe, etc.)
		isWrite:            isWrite,            // Never restore a write subscription, see above
		unsubscribeMethod:  unsubscribeMethod,  // Resolved from the spec above, for the teardown paths
		// The id shape this chain issues, which the node just told us. Chain-level, so it outlives
		// any one upstream id.
		numericIDs:       opened.firstMsg != nil && subscriptionIDsAreNumeric(opened.firstMsg.Result),
		connectedClients: make(map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]),
		originalResult:   originalResult, // Store for Tendermint joining clients
		streams:          dwsm.streamVersionOf(subscriptionParams),
		ctx:              subCtx,
		cancel:           cancel,
		closeSubChan:     make(chan struct{}),
		messagesChan:     opened.msgChan, // Use the channel from upstream subscription
	}
	activeSub.provider = dwsm.upstreamNameOf(activeSub)
	activeSub.onClientEnd = func(client *subscriptionClient, reason string) {
		dwsm.writeSubscriptionEnd(activeSub, client, reason)
	}
	return activeSub
}

// upstreamOpen is a subscription a node opened for one attempt (subscribeAttempt): the pool and
// connection it is on, rpcclient's half of it, the node's answer to the subscribe, and the channel
// its notifications arrive on.
type upstreamOpen struct {
	pool     *UpstreamWSPool
	conn     *UpstreamWSConnection
	sub      *rpcclient.ClientSubscription
	firstMsg *rpcclient.JsonrpcMessage
	msgChan  chan *rpcclient.JsonrpcMessage
}

// attemptSender is who a subscribe attempt is sent for: a client, or the router itself, for a
// replacement opened in the background (replaceInBackground).
type attemptSender bool

const (
	sentForClient attemptSender = false
	// sentForRouter is an attempt no client sent. The error rulebook's own requests "give no score
	// sample, do not count toward N or reset it, and never reach the per-request outcome counters"
	// (R-Q), so its outcome is booked only where a subscription's is held off or cleared: a 429 or a
	// capacity refusal holds its url off, and an answer clears that. A client's attempt is booked in
	// full, as before.
	sentForRouter attemptSender = true
)

// subscribeAttempt sends the subscribe to endpoint, one attempt of a walk (subscribeWithFailover),
// and reports its outcome against the endpoint: to the relay record on ctx, the optimizer and the
// hold-offs, the optimizer and the refusal count only for an attempt a client sent (sender). A
// client's own open runs it, and so does a replacement opened in the background
// (replaceInBackground).
func (dwsm *DirectWSSubscriptionManager) subscribeAttempt(
	ctx context.Context,
	endpoint *common.NodeUrl,
	hashedParams string,
	subscriptionParams []byte,
	subscribeMethod string,
	unsubscribeMethod string,
	isWrite bool,
	sender attemptSender,
) (opened upstreamOpen, err error) {
	utils.FormatTrace("DirectWS: creating new upstream subscription",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(endpoint.Url)),
	)
	startTime := time.Now()
	// relay_end names the endpoint by provider, so the error it records, and the one this
	// attempt returns, which the client's connection logs, name the node so too: its host as
	// the provider's name and an IP address as [address] (common.WithNodeAddressAs). The client
	// is answered with the router's own sentence. The failure is scored on the error as the dial
	// or the node gave it.
	name := dwsm.endpointNames.name(endpoint.Url)
	defer func() { err = common.WithNodeAddressAs(err, endpoint.Url, name) }()

	// Get or create upstream pool for the endpoint
	pool := dwsm.GetOrCreatePool(endpoint)

	// One budget for the attempt, the pool's dial timeout: the dial, which the timeout bounds
	// from the dial's start, and then the node's answer to the subscribe, which gets what the dial
	// left and has no budget of its own. A node that took the connection and never answered would
	// otherwise hold this client, and every client waiting on it, for as long as its socket lasts,
	// the ingress's frame context having no deadline. Spent, the attempt fails: the walk moves on,
	// and once it ends a client's open joins a live subscription if one is left (openFailed), and a
	// replacement ends (replaceInBackground).
	deadline := time.Now().Add(pool.dialTimeout)

	// Get a connection, with this subscription's slot counted on it already (see
	// ReserveConnectionForSubscription); every failure below releases the slot. An XRP Ledger
	// account subscription leaves the pool's last free connection free (connectionsLeftFree).
	var conn *UpstreamWSConnection
	conn, err = pool.ReserveConnectionLeaving(ctx, dwsm.connectionsLeftFree(ctx))
	if err != nil {
		dwsm.noteSubscribeFailure(endpoint.Url, err, sender)
		// A subscribe the router refused itself sent nothing, so its record names no upstream.
		if !subscribeNeverSent(err) {
			chainlib.SubscriptionUpstreamFrom(ctx).Sent(name, startTime, time.Since(startTime), common.WithNodeAddressAs(err, endpoint.Url, name))
		}
		// No connection, so the subscribe was never sent: a write may go to the next endpoint.
		return upstreamOpen{}, attemptNotSent(fmt.Errorf("failed to get WebSocket connection: %w", err))
	}

	// Create upstream subscription
	// Within the attempt's budget (subscribeWithin), which releases the slot on every failure.
	var (
		upstreamSub *rpcclient.ClientSubscription
		firstMsg    *rpcclient.JsonrpcMessage
		msgChan     chan *rpcclient.JsonrpcMessage
	)
	upstreamSub, firstMsg, msgChan, err = dwsm.subscribeWithin(ctx, deadline, pool, conn, subscriptionParams, subscribeMethod, unsubscribeMethod)
	if err == nil || !subscribeNeverSent(err) {
		// The url and name go with the error, so relay_end also names the node so in the node's
		// answer it quotes (subscriptionAnswerText).
		chainlib.SubscriptionUpstreamFrom(ctx).Sent(name, startTime, time.Since(startTime), withSubscriptionEndpoint(common.WithNodeAddressAs(err, endpoint.Url, name), endpoint.Url, name))
	}
	if err != nil {
		if sender == sentForClient {
			dwsm.countRefusedSubscribe(subscribeMethod, isWrite, err)
		}
		dwsm.noteSubscribeFailure(endpoint.Url, err, sender)
		err = fmt.Errorf("failed to create upstream subscription: %w", err)
		if subscribeNeverSent(err) {
			// The router gave up before sending anything: a write may go to the next endpoint.
			return upstreamOpen{}, attemptNotSent(err)
		}
		return upstreamOpen{}, err
	}

	// Report success to optimizer. The endpoint answered, so any standing rate-limit
	// hold-off for it is stale, and so are one for subscriptions alone and one for replacements of
	// this feed, alone or with others.
	dwsm.holdoffs().RecordAnswer(endpoint.Url, endpoint.Url)
	dwsm.subscriptionHoldoffs().RecordAnswer(endpoint.Url, endpoint.Url)
	dwsm.replacementAnswered(endpoint.Url, subscriptionFeed{method: subscribeMethod, params: hashedParams})
	if dwsm.optimizer != nil && sender == sentForClient {
		latency := time.Since(startTime)
		dwsm.optimizer.AppendRelayData(endpoint.Url, latency, 1, 0) // cu=1, syncBlock=0 (unknown)
	}
	return upstreamOpen{pool: pool, conn: conn, sub: upstreamSub, firstMsg: firstMsg, msgChan: msgChan}, nil
}

// subscribeParamsError returns why rpcclient.Subscribe refuses params before it sends anything,
// or nil: params that do not parse, an object without a string "query" (the shape Tendermint
// names a subscription by), or a value that is neither an array, an object nor absent. Such a
// subscribe is the same on every endpoint. It follows Subscribe's own checks, and
// TestSubscribeParamsError_AgreesWithRPCClient pins the two together.
func subscribeParamsError(params []byte) error {
	var value interface{}
	if err := json.Unmarshal(params, &value); err != nil {
		return fmt.Errorf("params do not parse: %w", err)
	}
	switch p := value.(type) {
	case nil, []interface{}:
		return nil
	case map[string]interface{}:
		if _, named := p["query"].(string); !named {
			return errors.New(`a params object names its subscription with a string "query"`)
		}
		return nil
	default:
		return fmt.Errorf("params of type %T", value)
	}
}

// upstreamErrSource is the minimal slice of *rpcclient.ClientSubscription that
// listenForUpstreamMessages actually needs. Taking an interface here lets tests drive the
// error-handling branch with a local fake without exposing test-only constructors from the
// rpcclient package. *rpcclient.ClientSubscription satisfies it via its Err() method.
type upstreamErrSource interface {
	Err() <-chan error
}

// listenForUpstreamMessages listens for messages from upstream and routes to clients.
//
// On an upstream error we hand off to handleUpstreamDisconnect, which either restores the
// subscription (spawning a fresh listener) or cleans it up. We must NOT run cleanup from this
// goroutine in that case — handleUpstreamDisconnect mutates activeSub in place to point at the
// new upstream subscription, and a deferred cleanup here would wipe the just-restored entry
// from dwsm.activeSubscriptions, leaving notifications flowing through the new listener (which
// reads activeSub directly) while making the unsubscribe lookup fail with "subscription not
// found". reconnectInFlight is true when ownership has been handed off to that goroutine.
//
// Cleanup ownership: once reconnectInFlight is set, handleUpstreamDisconnect is responsible
// for calling giveUpSubscription on every failure path (restore budget spent, reconnect timeout,
// GetConnection failure post-reconnect, re-subscribe failure) so a failed restoration does not
// leak the subscription and its clients hear why it ended. See handleUpstreamDisconnect for the
// corresponding give-up calls.
//
// messagesChan is the channel of the upstream subscription this listener serves,
// handed in rather than read off activeSub on every loop: a reconnect replaces the
// subscription's channel under dwsm.lock and starts a fresh listener for it, so a
// listener reading the field unlocked would race that write. Each listener owns
// one channel for its whole life.
func (dwsm *DirectWSSubscriptionManager) listenForUpstreamMessages(
	ctx context.Context,
	hashedParams string,
	activeSub *directActiveSubscription,
	upstreamSub upstreamErrSource,
	messagesChan <-chan *rpcclient.JsonrpcMessage,
) {
	reconnectInFlight := false
	defer func() {
		if !reconnectInFlight {
			dwsm.cleanupSubscription(hashedParams, activeSub)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			utils.FormatTrace("DirectWS: subscription context done",
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			)
			return

		case <-activeSub.closeSubChan:
			utils.FormatTrace("DirectWS: subscription close requested",
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			)
			return

		case err := <-upstreamSub.Err():
			if err != nil {
				// A JSON-RPC error pushed on the subscription is the node ending it, on a
				// connection that is still healthy. Restoring would resubscribe at once on
				// that same connection, with no backoff, for the node to end it again: clean
				// up instead (the deferred cleanupSubscription releases the clients).
				var nodeErr *rpcclient.JsonError
				if errors.As(err, &nodeErr) {
					utils.FormatWarning("DirectWS: upstream ended the subscription with an error", dwsm.subscriptionError(activeSub, err),
						utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
					)
					dwsm.countErrorFrame(activeSub, nodeErr)
					activeSub.endsFor(subscriptionEndUpstreamEnded)
					return
				}
				utils.FormatWarning("DirectWS: upstream subscription error",
					dwsm.subscriptionError(activeSub, err),
					utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
				)
				dwsm.retireConnectionOnUpstreamError(activeSub, err)
				reconnectInFlight = true
				go dwsm.handleUpstreamDisconnect(ctx, hashedParams, activeSub, err)
			}
			return

		case msg := <-messagesChan:
			if msg == nil {
				continue
			}
			// Once per notification the node sent, before the fan-out to the clients.
			if dwsm.metricsManager != nil {
				dwsm.metricsManager.CountUpstreamSubscriptionNotification(dwsm.chainID, dwsm.apiInterface, activeSub.provider)
			}
			if activeSub.isWrite && msg.Method != "" && activeSub.pushMethod.Load() == nil {
				method := msg.Method
				activeSub.pushMethod.Store(&method)
			}
			dwsm.routeMessageToClients(activeSub, msg)
		}
	}
}

// routeMessageToClients routes an upstream message to all connected clients.
// Each client receives the message with their unique subscription ID (router ID)
// rewritten in the notification params. This enables proper deduplication where
// clients can unsubscribe individually without affecting other clients.
func (dwsm *DirectWSSubscriptionManager) routeMessageToClients(
	activeSub *directActiveSubscription,
	msg *rpcclient.JsonrpcMessage,
) {
	// On a stream subscription each client gets a frame once for each of its client subscriptions
	// that follows the frame's stream, which may be none (xrplFrameCopies). Every other subscription
	// sends each client each push once. The frame is read here, once, not for each client under the
	// lock: streams is never changed once the subscription is created.
	var streamFrame *xrplFrame
	if frame := msg.Frame(); activeSub.streams != nil && frame != nil {
		read := readXRPLFrame(frame)
		streamFrame = &read
	}

	dwsm.lock.RLock()
	// Copy client channels and their router IDs
	type clientInfo struct {
		sender   *common.SafeChannelSender[*pairingtypes.RelayReply]
		routerID string
		record   *subscriptionClient // nil for a client attached without one
		copies   int
	}
	clients := make(map[string]clientInfo)
	for clientKey, sender := range activeSub.connectedClients {
		routerID := activeSub.clientRouterIDs[clientKey]
		copies := 1
		if subs := activeSub.streamSubscribesLocked(clientKey); streamFrame != nil && len(subs) > 0 {
			copies = streamFrame.copies(activeSub.streams.streams, subs)
		}
		if copies == 0 {
			continue
		}
		clients[clientKey] = clientInfo{sender: sender, routerID: routerID, record: activeSub.clientRecords[clientKey], copies: copies}
	}
	dwsm.lock.RUnlock()

	// Rewrite subscription ID per-client and send
	for clientKey, info := range clients {
		// Rewrite the message with this client's unique router ID
		rewrittenMsg, err := rewriteSubscriptionID(msg, info.routerID, activeSub.numericIDs)
		if err != nil {
			utils.FormatWarning("DirectWS: failed to rewrite subscription ID for client", err,
				utils.LogAttr("clientKey", clientKey),
			)
			continue
		}

		sent := 0
		for copyIndex := range info.copies {
			data := rewrittenMsg
			if copyIndex > 0 {
				data = append([]byte(nil), rewrittenMsg...)
			}
			reply := &pairingtypes.RelayReply{
				Data: data,
			}
			result := info.sender.SendWithin(reply, dwsm.clientSendGrace)
			if result == common.TrySendFull {
				dwsm.dropSlowClient(activeSub.hashedParams, activeSub, clientKey)
			}
			if result != common.TrySendDelivered {
				// Full: dropped above. Closed: the client is leaving by another path, which releases
				// it. It was not slow.
				break
			}
			sent++
		}
		if sent == 0 {
			continue
		}
		if info.record != nil {
			info.record.pushes.Add(uint64(sent))
		}
		utils.FormatTrace("DirectWS: sent message to client with unique router ID",
			utils.LogAttr("clientKey", clientKey),
			utils.LogAttr("routerID", info.routerID),
		)
	}
}

// dropSlowClient releases a client whose reply channel is full: it has fallen
// subscriptionClientReplyBuffer pushes behind and freed no room within
// clientSendGrace. Its channel closes, and the connection is marked so that the
// ingress, once it has handed the client what the channel still holds, closes the client's socket
// with 1013 (try again later): the client reconnects and resubscribes, and its other
// subscriptions on that socket end with it. That replaces losing the push silently (a gap in a
// subscription stream is worse than a stream that visibly ends) and waiting for the client on
// every push (which stalled every other client of the shared subscription). The drop is counted,
// and the subscription is torn down when this was its last client. A client already gone by
// another path is left alone.
func (dwsm *DirectWSSubscriptionManager) dropSlowClient(hashedParams string, activeSub *directActiveSubscription, clientKey string) {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	if dwsm.activeSubscriptions[hashedParams] != activeSub {
		return
	}
	activeSub.noteEndLocked(clientKey, subscriptionEndClientTooSlow)
	if !dwsm.detachClientLocked(hashedParams, activeSub, clientKey, false) {
		return
	}
	// Under the same lock as the channel's close, so the ingress, which reads the mark once it
	// sees the close, cannot miss it.
	dwsm.markEndLocked(clientKey, chainlib.ErrSubscriptionClientTooSlow)
	if dwsm.metricsManager != nil {
		dwsm.metricsManager.SetSubscriptionClientDroppedMetric(dwsm.chainID, dwsm.apiInterface)
	}
	utils.FormatWarning("DirectWS: client is not keeping up with its subscription, dropping it", nil,
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("pushesBehind", subscriptionClientReplyBuffer),
	)
}

// retireConnectionOnUpstreamError tells the pool that the connection a subscription just failed
// on is dead, so the restore's ReconnectWithBackoff reconnects — with its backoff ladder — instead
// of finding the pool "healthy" and handing the dead socket straight back to the re-subscribe,
// which then had one dial inside rpcclient and no retry (MAG-4242). A subscription's own end
// leaves the socket alone: the forward queue overflowing says nothing about the connection, and
// the restore re-subscribes on it. A JSON-RPC error the node pushed on the subscription never
// gets here: the listener reads that as the node ending the subscription and cleans it up.
//
// A client that redialed on its own is the third error that leaves the connection alone.
// rpcclient replaces a socket itself when a write fails while the old read loop is still
// running, and ends the old socket's subscriptions with ErrClientReconnected — by which time
// it already holds a new, working socket. Retiring the connection there closes that client,
// which is the opposite of a recovery: the pool dials again for no reason, and every OTHER
// subscription sharing the pooled connection is ended too, including one a restore has just
// re-created on the new socket. MAG-4037 reaches this through an ordinary call whose deadline
// has already passed. The restore still runs; it finds the pool healthy and re-subscribes over
// the socket rpcclient opened (MAG-4396).
func (dwsm *DirectWSSubscriptionManager) retireConnectionOnUpstreamError(activeSub *directActiveSubscription, err error) {
	if errors.Is(err, rpcclient.ErrSubscriptionQueueOverflow) || errors.Is(err, rpcclient.ErrClientReconnected) {
		return
	}
	dwsm.lock.RLock()
	conn := activeSub.upstreamConnection
	dwsm.lock.RUnlock()
	if conn == nil {
		return
	}
	conn.MarkUnhealthy(err)
	utils.FormatInfo("DirectWS: upstream connection marked dead, the pool will reconnect with backoff",
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(conn.endpoint)),
		utils.LogAttr("error", dwsm.endpointNames.namedError(err, conn.endpoint).Error()),
	)
}

// subscriptionError is err with activeSub's node named as relay_end names it, for a log line; err
// itself for a subscription with no pool.
func (dwsm *DirectWSSubscriptionManager) subscriptionError(activeSub *directActiveSubscription, err error) error {
	if activeSub.upstreamPool == nil || activeSub.upstreamPool.nodeUrl == nil {
		return err
	}
	return dwsm.endpointNames.namedError(err, activeSub.upstreamPool.nodeUrl.Url)
}

// handleUpstreamDisconnect handles upstream connection loss and attempts to restore subscriptions.
// cause is the error that ended the upstream subscription; it decides whether the node still
// holds the subscription the restore replaces.
func (dwsm *DirectWSSubscriptionManager) handleUpstreamDisconnect(
	ctx context.Context,
	hashedParams string,
	activeSub *directActiveSubscription,
	cause error,
) {
	// Prevent concurrent restoration attempts
	if !activeSub.restoring.CompareAndSwap(false, true) {
		utils.FormatDebug("DirectWS: restoration already in progress",
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
		return
	}
	defer activeSub.restoring.Store(false)

	// A write subscription is ended here, never restored, whatever the cause — see
	// directActiveSubscription.isWrite. Checked first, before this disconnect counts against
	// the restore bound or touches the connection at all: none of that applies to a
	// subscription that is never going to be re-subscribed.
	if activeSub.isWrite {
		dwsm.endWriteSubscription(hashedParams, activeSub, cause, subscriptionEndWriteEnded)
		return
	}

	dwsm.lock.RLock()
	connectedClients := len(activeSub.clientRouterIDs)
	dwsm.lock.RUnlock()
	utils.FormatInfo("DirectWS: handling upstream disconnect",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("connectedClients", connectedClients),
	)

	// Bound the restores. A restored subscription that stayed up for restoreStableAfter was
	// progress, even on a quiet one that delivered nothing since; only restores that keep
	// failing sooner add up. Without this a node that accepts a subscribe and drops it at once
	// is re-subscribed for the life of the process.
	if last := activeSub.lastRestoredAt.Load(); last != 0 && time.Since(time.Unix(0, last)) >= restoreStableAfter {
		activeSub.restoresWithoutProgress.Store(0)
	}
	if attempt := activeSub.restoresWithoutProgress.Add(1); attempt > maxRestoresWithoutProgress {
		utils.FormatWarning("DirectWS: subscription keeps failing, giving it up", nil,
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			utils.LogAttr("restoresWithoutProgress", attempt-1),
			utils.LogAttr("connectedClients", connectedClients),
		)
		dwsm.giveUpSubscription(hashedParams, activeSub)
		return
	}

	// Try to reconnect the WebSocket connection. An exclusive pool (an XRP Ledger chain) skips
	// the pool-wide reconnect: each of its subscriptions dials a connection of its own, on the
	// pool's ladder (ReserveReplacementConnection below), so one dial shared by every restore has
	// nothing to give it; and the restores a node restart starts together could find the pool
	// still healthy, skip the dial, and leave the others waiting on it to read the pool, every
	// connection dropped by then, as a reconnect that failed.
	if !activeSub.upstreamPool.exclusive {
		if err := activeSub.upstreamPool.ReconnectWithBackoff(ctx); err != nil {
			utils.FormatError("DirectWS: reconnection failed, cleaning up subscription", dwsm.subscriptionError(activeSub, err),
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			)
			dwsm.giveUpSubscription(hashedParams, activeSub)
			return
		}
	}

	// Connection restored, now restore the subscription
	utils.FormatInfo("DirectWS: connection restored, restoring subscription",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)

	// Get the restored connection, with this subscription's slot counted on it already, so
	// releasing the old connection below cannot scale the new one down as unused. The old one
	// keeps its slot until then. On an exclusive pool (an XRP Ledger chain) the new connection
	// takes that slot's place: the old connection stays healthy after a queue overflow or a redial
	// of rpcclient's own, so with every other connection taken the pool would refuse the restore a
	// connection, and released first, its place could go to another subscribe before the restore
	// dialed, and the subscription would be given up either way.
	if dwsm.beforeRestoreReserve != nil {
		dwsm.beforeRestoreReserve()
	}
	conn, err := activeSub.upstreamPool.ReserveReplacementConnection(ctx)
	if err != nil {
		utils.FormatError("DirectWS: failed to get connection after reconnect", dwsm.subscriptionError(activeSub, err),
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
		dwsm.giveUpSubscription(hashedParams, activeSub)
		return
	}

	// Re-subscribe using the stored params and method
	newUpstreamSub, firstMsg, newMsgChan, err := dwsm.createUpstreamSubscription(ctx, conn, activeSub.subscriptionParams, activeSub.subscribeMethod, activeSub.unsubscribeMethod)
	if err != nil {
		activeSub.upstreamPool.NotifySubscriptionRemoved(conn)
		// A re-subscribe the node refuses is a refused subscribe (PRD §5.7, MAG-5598): counted. The
		// url's health stays as it was: the restore never scored a refusal.
		dwsm.countRefusedSubscribe(activeSub.subscribeMethod, activeSub.isWrite, err)
		utils.FormatError("DirectWS: failed to restore subscription", dwsm.subscriptionError(activeSub, err),
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
		dwsm.giveUpSubscription(hashedParams, activeSub)
		return
	}

	// Extract new upstream subscription ID based on API interface
	newUpstreamID := dwsm.upstreamSubscriptionID(hashedParams, firstMsg, activeSub.subscriptionParams)

	if dwsm.beforeRestoreCommit != nil {
		dwsm.beforeRestoreCommit()
	}

	// Update the ID mapping, message channel, and connection bookkeeping
	dwsm.lock.Lock()
	if dwsm.activeSubscriptions[hashedParams] != activeSub {
		// The subscription was torn down while the node was answering the re-subscribe:
		// its last client left, or it was dropped, and the teardown released everything
		// the old upstream subscription held. Nothing owns the one just created, so it
		// ends here — locally, on the node, and in the connection's count — instead of
		// living on as an upstream subscription nobody reads and a count that stops the
		// pool from ever scaling the connection down (MAG-2547).
		dwsm.lock.Unlock()
		utils.FormatInfo("DirectWS: subscription was torn down while being restored, discarding the restored upstream subscription",
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			utils.LogAttr("newUpstreamID", newUpstreamID),
		)
		newUpstreamSub.Unsubscribe()
		// The subscription the discard ends is the one just re-opened, so the id is the new
		// one and the connection the one it was opened on; everything else is the
		// subscription's own, unchanged by the restore.
		discard := teardownOfLocked(activeSub)
		discard.conn = conn
		discard.upstreamID = newUpstreamID
		dwsm.teardownUpstreamSubscription(discard)
		activeSub.upstreamPool.NotifySubscriptionRemoved(conn)
		return
	}
	oldUpstreamID := activeSub.upstreamID
	// What the node has to be told to drop the subscription being replaced, snapshotted
	// under the lock before the fields below are rewritten.
	oldUpstream := teardownOfLocked(activeSub)
	oldConnection := activeSub.upstreamConnection // Keep reference to old connection for cleanup

	activeSub.upstreamSubscription = newUpstreamSub
	activeSub.upstreamID = newUpstreamID
	activeSub.upstreamConnection = conn // Update to new connection
	activeSub.messagesChan = newMsgChan // Update to new channel from upstream

	// Collect all client router IDs to re-register
	clientRouterIDs := make([]string, 0, len(activeSub.clientRouterIDs))
	for _, routerID := range activeSub.clientRouterIDs {
		clientRouterIDs = append(clientRouterIDs, routerID)
	}
	dwsm.lock.Unlock()

	// Tell the node to drop the subscription that was replaced, when it still holds it: after a
	// queue overflow, and never over a socket the old subscription did not live on
	// (replacedStillOnNode).
	//
	// The local rpcclient subscription is deliberately NOT unsubscribed here. Unsubscribe
	// closes its Err channel, and a listener still parked on that channel reads the close as
	// a nil error, ends, and runs its deferred cleanup — tearing down the subscription this
	// restore has just installed. The listener that handed off has already returned, so
	// nothing is parked there on the restore path, but the margin is one scheduling decision
	// wide and the only thing it buys is dropping rpcclient's handler entry for a replaced
	// subscription, which the connection's own close does anyway.
	//
	// On its own goroutine, because the node call can take upstreamUnsubscribeTimeout and the
	// restored subscription's listener must start now — its channel holds what the node
	// pushes in the meantime. The pool notify goes after the node call, so the connection is
	// still live while it is used. An exclusive pool's node is not told: releasing the old
	// connection closes it (connPool.retire), which ends whatever the node holds on it, and the
	// place it holds until then is one no other subscribe can take.
	tellNode := !activeSub.upstreamPool.exclusive && replacedStillOnNode(cause, oldUpstream, conn, newUpstreamID)
	go func() {
		if tellNode {
			dwsm.teardownUpstreamSubscription(oldUpstream)
		}
		// Decrements the subscription count on the stale connection — also when the pool
		// handed back the same connection object, which it counted again for the restored
		// subscription.
		if oldConnection != nil {
			activeSub.upstreamPool.NotifySubscriptionRemoved(oldConnection)
		}
	}()

	// Update the ID mapper - remove old mappings and re-register all client router IDs
	// to the new upstream ID
	dwsm.idMapper.RemoveAllForUpstream(oldUpstreamID)
	for _, routerID := range clientRouterIDs {
		dwsm.idMapper.RegisterMapping(routerID, newUpstreamID)
	}

	activeSub.lastRestoredAt.Store(time.Now().UnixNano())

	utils.FormatInfo("DirectWS: subscription restored successfully",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("oldUpstreamID", oldUpstreamID),
		utils.LogAttr("newUpstreamID", newUpstreamID),
		utils.LogAttr("connectedClients", len(clientRouterIDs)),
	)

	// Start listening for messages on the new subscription
	go dwsm.listenForUpstreamMessages(activeSub.ctx, hashedParams, activeSub, newUpstreamSub, newMsgChan)
}

// endWriteSubscription ends a write subscription instead of restoring it (MAG-5331): the stored
// subscriptionParams are the write itself — for Substrate's submit-and-watch methods, a signed
// extrinsic — and handleUpstreamDisconnect's ordinary restore replays them to the node verbatim,
// resending something that may already have executed. Called in place of the restore, for every
// cause handleUpstreamDisconnect handles (a dropped socket, ErrClientReconnected,
// ErrSubscriptionQueueOverflow), and by EndSubscriptionsOutOfRotation for a write whose url left
// rotation and stayed out (MAG-5868): a write subscription is never re-subscribed, whatever ended
// it.
//
// Every attached client is sent one final frame naming the subscription's outcome as unknown, on
// its own router id, before the subscription is torn down the same way an explicit unsubscribe or
// the periodic sweep would — the node told to drop it when it still can be, the manager and pool
// left holding nothing for it. This never closes the client's socket: only this subscription ends,
// and only with a frame. Another subscription of the same connection ended with a reason the
// ingress closes on (EndSubscriptionsOutOfRotation ends a read on the same url with it) still closes
// the connection.
//
// endReason is what each client's subscription_end reports: write_ended for an upstream that
// dropped, left_rotation for a write whose url left rotation and stayed out
// (EndSubscriptionsOutOfRotation, MAG-5868), which ends it the same way, since it too is never sent
// again. The final frame's reason follows it (writeEndedReason). It reports whether it ended
// activeSub: false when another path had torn it down already.
func (dwsm *DirectWSSubscriptionManager) endWriteSubscription(hashedParams string, activeSub *directActiveSubscription, cause error, endReason string) bool {
	type endingClient struct {
		sender   *common.SafeChannelSender[*pairingtypes.RelayReply]
		routerID string
	}

	dwsm.lock.RLock()
	stillOwner := dwsm.activeSubscriptions[hashedParams] == activeSub
	clients := make([]endingClient, 0, len(activeSub.connectedClients))
	for clientKey, sender := range activeSub.connectedClients {
		clients = append(clients, endingClient{sender: sender, routerID: activeSub.clientRouterIDs[clientKey]})
	}
	numericIDs := activeSub.numericIDs
	dwsm.lock.RUnlock()

	if !stillOwner {
		// Torn down already by another path (an explicit unsubscribe, the periodic sweep);
		// nothing here is this subscription's to end.
		return false
	}

	utils.FormatWarning("DirectWS: write subscription ended instead of restored", dwsm.subscriptionError(activeSub, cause),
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("subscribeMethod", activeSub.subscribeMethod),
		utils.LogAttr("connectedClients", len(clients)),
		utils.LogAttr("endReason", endReason),
	)

	// Named like the pushes the node already sent on this subscription, so the client routes
	// it to the same handler; the subscribe call's name only when the drop came before any push.
	frameMethod := activeSub.subscribeMethod
	if pushMethod := activeSub.pushMethod.Load(); pushMethod != nil {
		frameMethod = *pushMethod
	}

	// Sent before any client is released below: releaseClientLocked closes the same channel
	// this writes to, and a send to it afterward would just report TrySendClosed.
	reason := writeEndedReason(endReason)
	for _, client := range clients {
		frame, err := writeSubscriptionEndedFrame(frameMethod, client.routerID, numericIDs, reason)
		if err != nil {
			utils.FormatError("DirectWS: failed to build the final frame for an ended write subscription", err,
				utils.LogAttr("routerID", client.routerID),
			)
			continue
		}
		client.sender.SendWithin(&pairingtypes.RelayReply{Data: frame}, subscriptionClientSendGrace)
	}

	// Same teardown an explicit unsubscribe or the periodic sweep uses: releases every
	// client, forgets the ids, tells the node (best-effort, and only where it still can
	// matter — teardownUpstreamSubscription no-ops on a dead connection), and takes the
	// subscription out of the map so nothing can join it again under this key.
	activeSub.endsFor(endReason)
	return dwsm.cleanupSubscription(hashedParams, activeSub)
}

// writeEndedReason is the reason the final frame of a write subscription ended for endReason gives
// (MAG-4380: the true one). A write whose url left rotation was ended by the router on purpose, with
// nothing broken: the router stopped watching it (errUnclearWriteWatchStopped). Every other end is
// an upstream that dropped after the write was sent (errUnclearWriteAnswerLost).
func writeEndedReason(endReason string) *unclearWriteError {
	if endReason == subscriptionEndLeftRotation {
		return errUnclearWriteWatchStopped
	}
	return errUnclearWriteAnswerLost
}

// writeSubscriptionEndedFrame builds the final frame endWriteSubscription sends a client whose
// write subscription was ended rather than restored. Shaped like an ordinary push notification —
// method plus params.subscription — so a dispatcher keyed on this subscription's id still has
// something to match it to, with "error" standing in for "result".
//
// method is the one the node's own pushes on this subscription carried (e.g.
// "author_extrinsicUpdate" for author_submitAndWatchExtrinsic), recorded in
// directActiveSubscription.pushMethod: the spec's SUBSCRIBE directive names only the subscribe
// call, so the router learns the push name from the node. A client routes a push by that name and
// the subscription id, and polkadot.js then reads params.error on a subscription message and fails
// the caller's callback with it. When the drop came before any push, method is the subscribe
// call's name, the only one the router has. The exact wire shape was left open by MAG-5331's
// acceptance criteria pending a docs/compatibility decision — treat this as the provisional
// answer, not a settled contract.
//
// reason is the unclear-write error whose text the frame carries (writeEndedReason): for a dropped
// upstream errUnclearWriteAnswerLost, since the connection that would have carried the write's
// final status broke after the write was already sent, not a timeout (errUnknownWriteOutcome) —
// nothing here waited for a deadline; for a write whose url left rotation
// errUnclearWriteWatchStopped, since nothing broke and the router stopped watching it.
func writeSubscriptionEndedFrame(method, routerID string, numericIDs bool, reason *unclearWriteError) ([]byte, error) {
	response := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params": map[string]any{
			"subscription": subscriptionIDValue(routerID, numericIDs),
			"error": map[string]any{
				"code":    -32000,
				"message": reason.Error(),
			},
		},
	}
	return json.Marshal(response)
}

// handleClientDisconnect releases one client from one subscription when the client's
// connection ends, or returns early once the client has already left by another path.
// It is registered for every attached client, creators and joiners alike. It is what
// honours WSSubscriptionManager's "cancelling the StartSubscription ctx releases the
// client"; in production the ingress's UnsubscribeAll usually releases the client first.
//
// detached is the client's signal from that subscription, read when the client was attached.
// Looked up here instead, when the goroutine first runs, it could find nothing: Unsubscribe
// takes the subscription out of the map in its first step (MAG-4345), so a client that
// unsubscribed before its watcher was scheduled left the watcher with a nil channel, parked
// until the socket closed — one goroutine per subscribe/unsubscribe on a long-lived socket.
func (dwsm *DirectWSSubscriptionManager) handleClientDisconnect(
	ctx context.Context,
	clientKey string,
	hashedParams string,
	detached <-chan struct{},
) {
	select {
	case <-ctx.Done():
	case <-detached:
		// An explicit unsubscribe or a teardown already released the client. Nothing is
		// left to do, and no reason to stay parked until the socket finally closes.
		return
	}

	utils.FormatTrace("DirectWS: client disconnected",
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)

	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	if activeSub, found := dwsm.activeSubscriptions[hashedParams]; found {
		activeSub.noteEndLocked(clientKey, dwsm.connectionEndReasonLocked())
		dwsm.detachClientLocked(hashedParams, activeSub, clientKey, true)
	}
}

// detachClientLocked releases one client from one subscription: its reply channel closes, its
// router id is forgotten, and the subscription is torn down, telling the node, when this was
// its last client. clientGone says the client's connection is over, so its per-client state
// goes too once it holds no other subscription. Reports false, and does nothing, when the
// client was no longer attached. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) detachClientLocked(hashedParams string, activeSub *directActiveSubscription, clientKey string, clientGone bool) bool {
	clientRouterID, wasAttached := activeSub.releaseClientLocked(clientKey)
	if !wasAttached {
		return false
	}
	if clientRouterID != "" {
		dwsm.idMapper.RemoveMapping(clientRouterID)
	}
	dwsm.forgetSubscriptionForClientLocked(clientKey, hashedParams, clientGone)
	if len(activeSub.connectedClients) == 0 {
		dwsm.teardownSubscriptionLocked(hashedParams, activeSub, true)
	}
	return true
}

// forgetSubscriptionForClientLocked drops hashedParams from the client's subscription set.
// When that was the client's last subscription and the client itself is gone, the
// per-client state (sticky endpoint, rate limiters, id counter) goes with it. An explicit
// unsubscribe keeps the rate limiters, otherwise subscribe/unsubscribe cycles would reset
// the subscribe budget. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) forgetSubscriptionForClientLocked(clientKey, hashedParams string, clientGone bool) {
	clientSubs, ok := dwsm.connectedClients[clientKey]
	if !ok {
		return
	}
	delete(clientSubs, hashedParams)
	if len(clientSubs) > 0 {
		return
	}
	delete(dwsm.connectedClients, clientKey)
	if !clientGone {
		return
	}
	dwsm.forgetClientLocked(clientKey)
}

// forgetClientLocked drops every per-client record once the client's connection is gone.
// Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) forgetClientLocked(clientKey string) {
	dwsm.stickyStore.Delete(clientKey)
	dwsm.rateLimiter.CleanupClient(clientKey)
	delete(dwsm.endErrors, clientKey)
	utils.FormatTrace("DirectWS: cleared sticky session and rate limiter for a gone client",
		utils.LogAttr("clientKey", clientKey),
	)
}

// teardownSubscriptionLocked retires a subscription that has no clients left. The node is
// told first when tellNode is set, while the connection is still pooled and live, then the
// local subscription ends and the pool may scale the connection down. The network call runs
// off the lock. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) teardownSubscriptionLocked(hashedParams string, activeSub *directActiveSubscription, tellNode bool) {
	dwsm.endUpstreamSubscriptionLocked(activeSub, tellNode)
	dwsm.retireSubscriptionLocked(hashedParams, activeSub)
}

// retireSubscriptionLocked takes activeSub out of the active map, so no client can find and
// join it from here on, and stops counting it. Only the entry that IS activeSub is removed:
// the map is keyed by params alone, so a successor may already hold the key by the time a
// caller that read activeSub earlier gets here. Unsubscribe retires its subscription before it
// calls the node and ends the upstream side afterwards, so the two halves of a teardown are
// separate. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) retireSubscriptionLocked(hashedParams string, activeSub *directActiveSubscription) {
	if dwsm.activeSubscriptions[hashedParams] == activeSub {
		delete(dwsm.activeSubscriptions, hashedParams)
	}
	// And no client may join it from here either, which is the half of "no client can find it"
	// that Unsubscribe relies on when it retires before calling the node (MAG-4345). Only the
	// entry that IS activeSub goes: a displaced subscription gave this entry up when it was
	// displaced, and a successor may hold it now.
	if dwsm.joinableSubscriptions[activeSub.paramsHash] == activeSub {
		delete(dwsm.joinableSubscriptions, activeSub.paramsHash)
	}
	dwsm.liveSubscriptions[activeSub.paramsHash] = removeSubscription(dwsm.liveSubscriptions[activeSub.paramsHash], activeSub)
	if len(dwsm.liveSubscriptions[activeSub.paramsHash]) == 0 {
		delete(dwsm.liveSubscriptions, activeSub.paramsHash)
	}
	dwsm.totalSubscriptions.Add(-1)
	activeSub.upstreamCount.closeLocked(dwsm.metricsManager, dwsm.chainID, dwsm.apiInterface)
}

// registerSubscriptionLocked publishes a new subscription and returns the key
// activeSubscriptions holds it under, which is the key everything per-subscription uses: the
// client's entry, the listener, the watchers, the cleanup. The key is the hash of the method
// and params it was created for, or one of its own when a displaced subscription still holds
// that; either way this subscription becomes the one a client arriving with these params
// joins.
//
// Every entry is written here, together, so they cannot come apart: a subscription in
// activeSubscriptions alone would serve its clients and never be found by an arriving one, one
// in joinableSubscriptions alone would collect clients nothing could ever release, and one
// missing from liveSubscriptions would be out of reach once displaced. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) registerSubscriptionLocked(hashedParams string, activeSub *directActiveSubscription) string {
	key := hashedParams
	if _, taken := dwsm.activeSubscriptions[key]; taken {
		dwsm.displacedSubscriptions++
		key = displacedSubscriptionKey(dwsm.displacedSubscriptions, hashedParams)
	}
	activeSub.hashedParams = key
	activeSub.paramsHash = hashedParams
	dwsm.activeSubscriptions[key] = activeSub
	dwsm.joinableSubscriptions[hashedParams] = activeSub
	dwsm.liveSubscriptions[hashedParams] = append(dwsm.liveSubscriptions[hashedParams], activeSub)
	activeSub.upstreamCount.openLocked(dwsm.metricsManager, dwsm.chainID, dwsm.apiInterface, activeSub.provider)
	return key
}

// displaceSubscriptionLocked stops a live subscription being the one a client arriving with its
// params joins by default: selection reaches a usable url before its url, or another live
// subscription's url first. The clients it has stay on it, until its url has been out of rotation
// for its wait (EndSubscriptionsOutOfRotation, MAG-5868), and it keeps its entry in
// activeSubscriptions, so it is still swept, still restored, still torn down by its own key when
// its last client goes. It stays in liveSubscriptions, so it takes clients again once nothing
// comes before its url, and is the last chance when the url in rotation cannot take a
// subscription. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) displaceSubscriptionLocked(activeSub *directActiveSubscription) {
	if dwsm.joinableSubscriptions[activeSub.paramsHash] != activeSub {
		return
	}
	delete(dwsm.joinableSubscriptions, activeSub.paramsHash)
	utils.FormatInfo("DirectWS: subscription takes no new clients, selection reaches another url first",
		utils.LogAttr("hashedParams", utils.ToHexString(activeSub.hashedParams)),
		utils.LogAttr("endpoint", sanitizeEndpointURL(upstreamURLOf(activeSub))),
		utils.LogAttr("connectedClients", len(activeSub.connectedClients)),
	)
}

// reinstateSubscriptionLocked makes a displaced subscription the one a client arriving with its
// params joins again. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) reinstateSubscriptionLocked(activeSub *directActiveSubscription) {
	if dwsm.joinableSubscriptions[activeSub.paramsHash] == activeSub {
		return
	}
	dwsm.joinableSubscriptions[activeSub.paramsHash] = activeSub
	utils.FormatInfo("DirectWS: subscription takes new clients again",
		utils.LogAttr("hashedParams", utils.ToHexString(activeSub.hashedParams)),
		utils.LogAttr("endpoint", sanitizeEndpointURL(upstreamURLOf(activeSub))),
		utils.LogAttr("connectedClients", len(activeSub.connectedClients)),
	)
}

// upstreamURLOf is the url activeSub's upstream subscription is open on, "" when it has no
// pool yet. The pool is fixed when the subscription is created; a restore replaces the
// connection inside it, never the url.
func upstreamURLOf(activeSub *directActiveSubscription) string {
	if activeSub == nil || activeSub.upstreamPool == nil || activeSub.upstreamPool.nodeUrl == nil {
		return ""
	}
	return activeSub.upstreamPool.nodeUrl.Url
}

// endUpstreamSubscriptionLocked ends the upstream half of a subscription: the node is told
// when tellNode is set, the local rpcclient subscription and listener end, and the pooled
// connection stops counting it. The network call runs off the lock. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) endUpstreamSubscriptionLocked(activeSub *directActiveSubscription, tellNode bool) {
	// Everything the goroutine needs is read here, under the lock. A restore that is
	// mid-flight rewrites upstreamSubscription, upstreamID and upstreamConnection under
	// this same lock once the node answers, so reading them off the lock raced that
	// write and could tear down whichever half of the restore it happened to see.
	teardown := teardownOfLocked(activeSub)
	upstreamPool := activeSub.upstreamPool
	upstreamSub := activeSub.upstreamSubscription
	go func() {
		if tellNode {
			dwsm.teardownUpstreamSubscription(teardown)
		}
		if upstreamSub != nil {
			upstreamSub.Unsubscribe()
		}
		activeSub.cancel()
		activeSub.stopUpstreamListener()
		if teardown.conn != nil {
			upstreamPool.NotifySubscriptionRemoved(teardown.conn)
		}
	}()
}

// replacedStillOnNode reports whether the node still holds the upstream subscription a restore
// replaced, and so has to be told to drop it.
//
// Only a queue overflow leaves it there: rpcclient ends that one subscription on a socket that
// stays up, and the restore re-subscribes beside it. Nothing told the node to stop, so it kept
// publishing frames rpcclient read and dropped, and every overflow left one more of those behind
// (MAG-4396). Every other restore follows a socket that is gone, and the node lost the old
// subscription with it. A dropped socket marks the connection dead. A client that redialed on its
// own (ErrClientReconnected) has closed the old socket and holds a new one on the same, healthy
// connection, so a goodbye there would travel over the NEW socket, where the old id names nothing
// — or names the restored subscription itself, as a Tendermint query always does, and the node
// would end the subscription the restore just opened. For the same reason the answer is no
// whenever the old id names the restored subscription on the same connection.
func replacedStillOnNode(cause error, replaced upstreamSubscriptionTeardown, restoredConn *UpstreamWSConnection, restoredID string) bool {
	if !errors.Is(cause, rpcclient.ErrSubscriptionQueueOverflow) {
		return false
	}
	return replaced.conn != restoredConn || replaced.upstreamID != restoredID
}

// upstreamUnsubscribeTimeout bounds the teardown call below. Some gateways never
// answer an unsubscribe; without a bound the disconnect path would block on one.
const upstreamUnsubscribeTimeout = 10 * time.Second

const (
	// maxRestoresWithoutProgress bounds how many times one subscription is restored without
	// progress before it is given up. Progress is a restored subscription that stayed up for
	// restoreStableAfter. Same bound and the same reasoning as the gRPC manager's
	// defaultMaxRestoresWithoutProgress, which this mirrors.
	maxRestoresWithoutProgress = 5

	// restoreStableAfter is how long a restored subscription must stay up to count as
	// progress. Uptime rather than a delivered push: a quiet subscription can go minutes
	// without one, so the reconnects a load balancer's connection age limit causes now and
	// then must not use up its restores; and a subscription that delivers and then fails
	// each time it is reopened has made no progress, however much it delivered.
	restoreStableAfter = 30 * time.Second
)

// teardownUpstreamSubscription tells the NODE to stop pushing.
//
// This is the half a client disconnect skipped. ClientSubscription.Unsubscribe
// only signals this process's forwarding goroutine — unlike upstream go-ethereum
// it sends nothing on the wire — so the explicit call below is the only thing
// that reaches the node. Without it the node keeps publishing a subscription
// nobody reads, and because the connection is POOLED the next subscription to
// the same query inherits those pushes: every client that closed its socket
// without an explicit unsubscribe adds one more copy of every event, to every
// future subscriber, until the process restarts.
//
// Measured on a Tendermint tenant before the fix: copies per block climbed
// 7 -> 8 -> 9 -> 10 over four sequential subscribe/disconnect cycles, with one
// client connected each time (MAG-3366). The explicit-unsubscribe path always
// did this correctly, which is why it went unnoticed — a well-behaved client
// sends unsubscribe, and a real one just closes the socket.
//
// Best-effort by design: it also runs where the connection may already be gone
// (upstream disconnect, shutdown), so a failure is traced rather than warned.
// Must be called WITHOUT dwsm.lock held — it makes a network call. It takes a snapshot
// rather than reading the fields off the subscription, because a restore in flight rewrites
// them under dwsm.lock while this runs off it (MAG-2547): the caller snapshots while it
// still holds the lock.
func (dwsm *DirectWSSubscriptionManager) teardownUpstreamSubscription(teardown upstreamSubscriptionTeardown) {
	if teardown.conn == nil {
		return
	}
	if teardown.method == "" {
		// The spec declares no unsubscribe this subscription can be dropped with, and the
		// warning naming it was logged when the subscription was created. Calling a method
		// the node does not have cannot stop it publishing; it only costs a round trip and
		// a confusing node error. See resolveTeardownUnsubscribeMethod.
		utils.FormatTrace("DirectWS: no upstream unsubscribe for a subscription the spec gives no unsubscribe method",
			utils.LogAttr("upstreamID", teardown.upstreamID),
			utils.LogAttr("subscribeMethod", teardown.subscribeMethod),
		)
		return
	}
	if !teardown.conn.IsHealthy() {
		// The socket this subscription lived on is gone, and the node lost the subscription
		// with it. A call here would only make rpcclient dial again to say goodbye.
		utils.FormatTrace("DirectWS: no upstream unsubscribe for a subscription that died with its connection",
			utils.LogAttr("upstreamID", teardown.upstreamID),
		)
		return
	}
	client := teardown.conn.GetClient()
	if client == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), upstreamUnsubscribeTimeout)
	defer cancel()
	resp, err := dwsm.callUnsubscribe(ctx, client, json.RawMessage("1"), teardown.method, teardown)
	switch {
	case err != nil:
		utils.FormatTrace("DirectWS: upstream unsubscribe on disconnect failed",
			utils.LogAttr("error", dwsm.endpointNames.namedError(err, teardown.conn.endpoint)),
			utils.LogAttr("method", teardown.method),
			utils.LogAttr("upstreamID", teardown.upstreamID),
		)
	case resp != nil && resp.Error != nil:
		// The node answered, and refused. On an XRP Ledger chain the connection is closed when
		// this subscription's slot is released (connPool.retire), which ends the subscription on
		// the node all the same; elsewhere the node's pushes for it carry its id, which nothing on
		// the connection holds any more.
		utils.FormatDebug("DirectWS: the node refused the upstream unsubscribe on disconnect",
			utils.LogAttr("error", resp.Error.Error()),
			utils.LogAttr("method", teardown.method),
			utils.LogAttr("upstreamID", teardown.upstreamID),
		)
	}
}

// upstreamSubscriptionTeardown is everything the node has to be told to drop one upstream
// subscription, snapshotted under dwsm.lock by the caller. One type for the three
// router-initiated paths (the last client leaving, a failed restore's cleanup, the discard of
// a re-opened subscription), so none of them can pick a different method or id shape than the
// others again — which is how the teardown path came to send a method only Tendermint has
// while the explicit path sent the spec's (MAG-4278 item 1).
type upstreamSubscriptionTeardown struct {
	conn            *UpstreamWSConnection
	upstreamID      string
	method          string // resolved at subscribe time; empty means the node is told nothing
	subscribeMethod string // for the log line only
	numericIDs      bool
	params          []byte // the subscribe's params, which name the subscription on an XRP Ledger chain
}

// teardownOfLocked snapshots what the node has to be told to drop activeSub's current upstream
// subscription. Caller holds dwsm.lock.
func teardownOfLocked(activeSub *directActiveSubscription) upstreamSubscriptionTeardown {
	return upstreamSubscriptionTeardown{
		conn:            activeSub.upstreamConnection,
		upstreamID:      activeSub.upstreamID,
		method:          activeSub.unsubscribeMethod,
		subscribeMethod: activeSub.subscribeMethod,
		numericIDs:      activeSub.numericIDs,
		params:          activeSub.subscriptionParams,
	}
}

// callUnsubscribe tells the node to drop one upstream subscription with method, under the call id
// id. Shared by the explicit-unsubscribe path and the teardown paths, so the two cannot name the
// subscription differently. The node is given its own id, in the shape its chain uses
// (unsubscribeParams); on an XRP Ledger chain, whose nodes name a subscription by what it
// subscribes to, it is given the fields the subscription was opened with, as top-level fields.
func (dwsm *DirectWSSubscriptionManager) callUnsubscribe(ctx context.Context, client *rpcclient.Client, id json.RawMessage, method string, upstream upstreamSubscriptionTeardown) (*rpcclient.JsonrpcMessage, error) {
	if dwsm.rippledConvention() {
		fields, err := rippledFields(upstream.params)
		if err != nil {
			return nil, err
		}
		return client.CallContextFlat(ctx, id, method, fields)
	}
	return client.CallContext(ctx, id, method, dwsm.unsubscribeParams(upstream.upstreamID, upstream.numericIDs), true, false)
}

// unsubscribeParams renders the params that name upstreamID to the node, in the shape its
// chain uses. Shared by the explicit-unsubscribe path and the teardown paths: Solana rejects
// the decimal string the router canonicalises to internally, and the teardown path sending the
// string while the explicit path sent the number is half of MAG-4278 item 1.
func (dwsm *DirectWSSubscriptionManager) unsubscribeParams(upstreamID string, numericIDs bool) interface{} {
	if dwsm.apiInterface == spectypes.APIInterfaceTendermintRPC {
		return map[string]interface{}{"query": upstreamID}
	}
	return []interface{}{subscriptionIDValue(upstreamID, numericIDs)}
}

// cleanupSubscription cleans up a subscription, but only the one its caller owns. The map
// is keyed by params alone, so once owner has been torn down a new client can register a
// fresh subscription under the same key; a late caller (a listener ending, a restore
// failing) that cleaned up by key would then destroy that newer subscription.
func (dwsm *DirectWSSubscriptionManager) cleanupSubscription(hashedParams string, owner *directActiveSubscription) bool {
	return dwsm.endSubscription(hashedParams, owner, nil)
}

// giveUpSubscription is cleanupSubscription for a subscription the router gives up: it was lost
// and the restore failed or ran out of attempts. Its clients are told why: each connection is
// marked with chainlib.ErrSubscriptionUpstreamLost, and the ingress closes the client's socket with
// 1013 (try again later) so the client resubscribes, instead of keeping a socket nothing will push
// on again. The gRPC manager ends a stream whose restore failed with Unavailable for the same
// reason (errSubscriptionLost; MAG-5022, the rest of MAG-4278 item 11).
//
// A subscription the node itself ends with an error is not given up this way: the node answered,
// a resubscribe would only be ended again, and closing the socket would end the client's other
// subscriptions on it, so the socket stays open (TestWebSocketSubscriptionTheNodeEndsKeepsTheSocket).
func (dwsm *DirectWSSubscriptionManager) giveUpSubscription(hashedParams string, owner *directActiveSubscription) {
	dwsm.endSubscription(hashedParams, owner, chainlib.ErrSubscriptionUpstreamLost)
}

// markEndLocked records why a subscription of clientKey's connection ended, for the ingress to read
// once (SubscriptionEndError). A reason already waiting is kept: either one closes the socket.
// Caller holds dwsm.lock, and marks before the client's reply channel closes, so the ingress, which
// reads the mark once it sees the close, cannot miss it.
func (dwsm *DirectWSSubscriptionManager) markEndLocked(clientKey string, reason error) {
	if _, waiting := dwsm.endErrors[clientKey]; !waiting {
		dwsm.endErrors[clientKey] = reason
	}
}

// endSubscription is cleanupSubscription with the reason its clients are told, nil for none. It
// reports whether it ended owner: false when owner was no longer the subscription under its key,
// torn down already by another path.
func (dwsm *DirectWSSubscriptionManager) endSubscription(hashedParams string, owner *directActiveSubscription, reason error) bool {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	activeSub, found := dwsm.activeSubscriptions[hashedParams]
	if !found {
		return false
	}
	if activeSub != owner {
		utils.FormatTrace("DirectWS: subscription under this key is not the one being cleaned up, leaving it",
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
		return false
	}

	if reason != nil {
		for clientKey := range activeSub.connectedClients {
			dwsm.markEndLocked(clientKey, reason)
		}
		switch {
		case errors.Is(reason, chainlib.ErrSubscriptionUpstreamLost):
			activeSub.endsFor(subscriptionEndUpstreamLost)
		case errors.Is(reason, chainlib.ErrSubscriptionUpstreamLeftRotation):
			activeSub.endsFor(subscriptionEndLeftRotation)
		}
	}
	// Cancelled now, under the lock, as cleanup always has; the teardown below would only
	// cancel it after the node call.
	activeSub.cancel()
	dwsm.dropSubscriptionLocked(hashedParams, activeSub)

	utils.FormatTrace("DirectWS: subscription cleaned up",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)
	return true
}

var _ chainlib.WSSubscriptionEndReporter = (*DirectWSSubscriptionManager)(nil)

// SubscriptionEndError implements chainlib.WSSubscriptionEndReporter:
// chainlib.ErrSubscriptionClientTooSlow when dropSlowClient dropped a subscription of this
// connection, chainlib.ErrSubscriptionUpstreamLost when the router gave one of its subscriptions
// up, chainlib.ErrSubscriptionUpstreamLeftRotation when it ended one whose url left rotation
// (EndSubscriptionsOutOfRotation), nil for every other end of a subscription. Read once: the mark
// is removed, and the ingress closes the connection, which ends the rest of its subscriptions
// anyway.
func (dwsm *DirectWSSubscriptionManager) SubscriptionEndError(dappID, consumerIp, webSocketConnectionUniqueId string) error {
	clientKey := dwsm.CreateWebSocketConnectionUniqueKey(dappID, consumerIp, webSocketConnectionUniqueId)
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()
	endErr, marked := dwsm.endErrors[clientKey]
	if !marked {
		return nil
	}
	delete(dwsm.endErrors, clientKey)
	return endErr
}

// Close closes the subscription manager and all connections
func (dwsm *DirectWSSubscriptionManager) Close() {
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()
	dwsm.closed = true
	if dwsm.stopReplacements != nil {
		dwsm.stopReplacements()
	}

	// Release every client through the same path a disconnect takes, so reply channels
	// close and watchers wake, then end each subscription. The pools closing below is
	// what ends the node side.
	for _, sub := range dwsm.activeSubscriptions {
		sub.noteEndOfAllLocked(subscriptionEndRouterShutdown)
		for clientKey := range sub.connectedClients {
			sub.releaseClientLocked(clientKey)
		}
		sub.upstreamSubscription.Unsubscribe()
		sub.cancel()
		sub.stopUpstreamListener()
		// The maps are emptied below rather than each subscription retired, so it stops being
		// counted here.
		sub.upstreamCount.closeLocked(dwsm.metricsManager, dwsm.chainID, dwsm.apiInterface)
	}
	dwsm.activeSubscriptions = make(map[string]*directActiveSubscription)
	dwsm.joinableSubscriptions = make(map[string]*directActiveSubscription)
	dwsm.liveSubscriptions = make(map[string][]*directActiveSubscription)
	dwsm.connectedClients = make(map[string]map[string]*common.SafeChannelSender[*pairingtypes.RelayReply])
	dwsm.endErrors = make(map[string]error)

	// Close all pools
	for _, pool := range dwsm.upstreamPools {
		pool.Close()
	}
	dwsm.upstreamPools = make(map[string]*UpstreamWSPool)

	utils.FormatInfo("DirectWS: subscription manager closed")
}

// Helper functions

// extractRequestID extracts the JSON-RPC request ID from raw request data.
// This is needed because GenericMessage interface doesn't expose GetID().
// Returns the raw JSON representation of the ID to preserve its type (string, number, null).
func extractRequestID(data []byte) json.RawMessage {
	if len(data) == 0 {
		return json.RawMessage("1") // Default fallback
	}

	var req struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(data, &req); err != nil || req.ID == nil {
		return json.RawMessage("1") // Default fallback
	}
	return req.ID
}

// extractSubscriptionID extracts the subscription ID from the first response.
//
// EVM and Substrate name the subscription with a string; Solana numbers it. Both are
// canonicalised to the decimal-string form the rpcclient dispatcher keys subscriptions
// under, using that package's own helper so the two cannot drift apart — they are the
// same identity, and a divergence would strand every push (MAG-3359).
func extractSubscriptionID(msg *rpcclient.JsonrpcMessage) string {
	if msg == nil || msg.Result == nil {
		return ""
	}
	id, _ := rpcclient.CanonicalSubscriptionID(msg.Result)
	return id
}

// subscriptionIDsAreNumeric reports whether a node numbers its subscriptions rather than
// naming them, read from the raw JSON the node sent rather than from the chain id.
//
// Solana is the case this was written for, but the test is on the shape and not the chain,
// so any node answering subscribe with a number takes this path — the repo's own dispatcher
// records a second such implementation in handleResponse ("StarkNet Pathfinder is returning
// an integer instead of a string in the result"). Do not read the Solana references nearby
// as an exhaustive list of who is affected.
//
// The leading-byte check is load-bearing, not defensive: json.Unmarshal decodes `null` into
// an int64 as a no-op and returns a NIL error, so the decode alone reports null as a number.
// A node answering subscribe with {"result":null} would otherwise flip a string-id chain
// onto the numeric path and hand its clients an id type they have never seen.
func subscriptionIDsAreNumeric(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}
	if first := trimmed[0]; first != '-' && (first < '0' || first > '9') {
		return false
	}
	var asNumber int64
	// gojson, not encoding/json: CanonicalSubscriptionID decodes with gojson, and these two
	// have to agree on every input or the router issues an id in a shape whose upstream
	// counterpart it cannot key on. Two implementations of one decision is what produced
	// the null divergence above.
	return gojson.Unmarshal(trimmed, &asNumber) == nil
}

// subscriptionIDValue renders a canonical (decimal-string) subscription id for the wire in
// the shape its chain uses: a JSON number where the node numbers its subscriptions, a
// string everywhere else.
//
// The shape is not cosmetic. A Solana client stores whatever the subscribe response gave it
// and hands that straight back to accountUnsubscribe, so a string there is an id it cannot
// use.
//
// An id that does not parse falls back to the string form, which is the safe direction. A
// router id on a numeric chain always comes from GenerateNumericRouterID and always parses,
// so the fallback is there to stop a future caller turning a bad id into a different
// valid-looking one, not because a current path reaches it.
func subscriptionIDValue(id string, numeric bool) any {
	if numeric {
		if asNumber, err := strconv.ParseInt(id, 10, 64); err == nil {
			return asNumber
		}
	}
	return id
}

// extractTendermintSubscriptionID extracts the subscription ID from Tendermint request params
// For Tendermint: the subscription ID is the "query" parameter from the request
// Example: {"query": "tm.event='NewBlock'"} -> subscription ID is "tm.event='NewBlock'"
func extractTendermintSubscriptionID(params []byte) string {
	if params == nil {
		return ""
	}
	var paramsMap map[string]interface{}
	if err := json.Unmarshal(params, &paramsMap); err != nil {
		return ""
	}
	if query, ok := paramsMap["query"].(string); ok {
		return query
	}
	return ""
}

// getSubscriptionID returns the appropriate subscription ID based on the protocol
// For EVM chains: extracts from response result (hex string)
// For Tendermint: extracts from request params (query field)
func getSubscriptionID(apiInterface string, responseMsg *rpcclient.JsonrpcMessage, requestParams []byte) string {
	if apiInterface == spectypes.APIInterfaceTendermintRPC {
		return extractTendermintSubscriptionID(requestParams)
	}
	return extractSubscriptionID(responseMsg)
}

// upstreamSubscriptionID is the id the router keeps one upstream subscription under: the node's
// own (getSubscriptionID), or on an XRP Ledger chain, whose nodes name a subscription nowhere, the
// subscription's key in hex. That key is the method and params, so a restore keeps it.
func (dwsm *DirectWSSubscriptionManager) upstreamSubscriptionID(hashedParams string, firstMsg *rpcclient.JsonrpcMessage, requestParams []byte) string {
	if dwsm.rippledConvention() {
		return utils.ToHexString(hashedParams)
	}
	return getSubscriptionID(dwsm.apiInterface, firstMsg, requestParams)
}

// sharedSubscriptionReply is the reply a client gets for a subscription that is already open: its
// own router id (createSubscriptionReplyFromRouterID), or on an XRP Ledger chain the node's result
// under the client's id, as the client that opened it got (see rippledConvention). That result is
// the node's state when the subscription opened: for "ledger", the ledger then, which the stream's
// next frame brings up to date. A subscribe that asks for an order book's snapshot is never shared
// (rippledAsksForSnapshot). On a stream subscription the result goes without the fields of the
// streams streamSub, the client's subscribe, did not ask for (resultFor). Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) sharedSubscriptionReply(routerID string, requestID json.RawMessage, activeSub *directActiveSubscription, streamSub *xrplStreamSubscribe) ([]byte, error) {
	if dwsm.rippledConvention() {
		return nodeResultReply(requestID, activeSub.resultFor(streamSub))
	}
	return createSubscriptionReplyFromRouterID(routerID, requestID, dwsm.apiInterface, activeSub.originalResult, activeSub.numericIDs)
}

// nodeResultReply is a JSON-RPC reply carrying the node's result under the client's id.
func nodeResultReply(requestID json.RawMessage, result json.RawMessage) ([]byte, error) {
	return json.Marshal(map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      requestID,
		"result":  result,
	})
}

// createSubscriptionReply creates the first reply for a brand-new subscription.
// The response id is taken from the client's request — NOT from originalMsg.ID — because
// originalMsg.ID is the upstream rpcclient's internal counter, which the client never sent
// and must not see (JSON-RPC 2.0 §4.2 requires the response id to match the request id
// exactly, including type: string ids stay strings).
func createSubscriptionReply(routerID string, requestID json.RawMessage, originalMsg *rpcclient.JsonrpcMessage, apiInterface string, numericIDs bool) ([]byte, error) {
	if originalMsg == nil {
		return nil, fmt.Errorf("original message is nil")
	}

	// For Tendermint: preserve the upstream message verbatim (custom extensions,
	// error envelope, anything beyond `result` that a Tendermint client may rely
	// on) and overwrite only the id field with the caller's request id. A naive
	// hand-built {jsonrpc,id,result} envelope would drop everything else that
	// the upstream returned.
	if apiInterface == spectypes.APIInterfaceTendermintRPC {
		raw, err := json.Marshal(originalMsg)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal upstream message: %w", err)
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, fmt.Errorf("failed to round-trip upstream message: %w", err)
		}
		obj["id"] = requestID
		return json.Marshal(obj)
	}

	// Everything else: the response carries the router ID (not the upstream one) and the
	// caller's id, rendered in the shape this chain names subscriptions with. Solana is
	// jsonrpc, so it lands here rather than in the Tendermint branch above.
	response := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      requestID,
		"result":  subscriptionIDValue(routerID, numericIDs),
	}

	return json.Marshal(response)
}

// createSubscriptionReplyFromRouterID creates a subscription reply with the router ID and matching request ID.
// Used when a client joins an existing subscription and needs their unique router ID in the response.
// The requestID must match the client's original eth_subscribe request per JSON-RPC 2.0 spec.
// For Tendermint, originalResult contains the query object that must be preserved.
func createSubscriptionReplyFromRouterID(routerID string, requestID json.RawMessage, apiInterface string, originalResult json.RawMessage, numericIDs bool) ([]byte, error) {
	// For Tendermint: preserve the original result format {"query":"..."}
	// Tendermint clients expect the query object back, not a router ID
	if apiInterface == spectypes.APIInterfaceTendermintRPC && originalResult != nil {
		return nodeResultReply(requestID, originalResult)
	}

	// Everything else: the client's unique router ID and their original request ID, in the
	// shape this chain names subscriptions with. JSON-RPC 2.0 requires the response ID to
	// match the request ID exactly.
	response := map[string]interface{}{
		"jsonrpc": "2.0",
		"id":      requestID,
		"result":  subscriptionIDValue(routerID, numericIDs),
	}

	return json.Marshal(response)
}

// rewriteParamsSubscriptionID returns params with its "subscription" field replaced by
// routerID.
//
// It returns (nil, nil) when params is not a subscription envelope at all, which is the
// caller's signal to try the other shapes. It returns an error when params IS one but names
// its subscription in a shape no router id can stand in for: passing that through would
// hand every client the UPSTREAM id — the same id for all of them — quietly defeating the
// per-client indirection that unsubscribe depends on. The pre-MAG-3345 code failed loudly
// there and so does this.
//
// Sibling fields are preserved: the envelope is rebuilt from what upstream actually sent
// rather than from a fixed {subscription, result} pair, so anything a chain adds alongside
// them survives the rewrite.
//
// The router id is written back in the shape the CHAIN uses, per the subscription's
// recorded numericIDs rather than the shape of the frame in hand — the two can disagree,
// and the subscription is the one that decided what the client was given. Requiring a
// string here used to exclude Solana entirely, which was correct while router ids were
// always strings and is wrong now that they follow the chain (MAG-3359).
func rewriteParamsSubscriptionID(params json.RawMessage, routerID string, numericIDs bool) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(params, &fields); err != nil {
		// Not a JSON object, so not an envelope this can rewrite — a positional params
		// array lands here, and passing it through is right. Traced rather than silent
		// because the pre-MAG-3345 code returned an error for an eth_subscription frame
		// whose params would not decode, and the caller skipped that client; anything
		// reaching here now is forwarded carrying the UPSTREAM id instead. No delivered
		// frame can reach it today (the dispatcher already decoded these params to find
		// the subscription), so this is the trace that would show that changing.
		utils.FormatTrace("DirectWS: subscription params are not an object, forwarding unrewritten",
			utils.LogAttr("err", err),
		)
		return nil, nil
	}
	raw, ok := fields["subscription"]
	if !ok {
		return nil, nil
	}
	if _, named := rpcclient.CanonicalSubscriptionID(raw); !named {
		return nil, fmt.Errorf("subscription id names no subscription: %s", raw)
	}
	newID, err := json.Marshal(subscriptionIDValue(routerID, numericIDs))
	if err != nil {
		return nil, err
	}
	fields["subscription"] = newID
	rewritten, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	return rewritten, nil
}

// rewriteSubscriptionID rewrites the subscription ID in a notification message
// For params-carried subscriptions (EVM, Substrate): rewrites params.subscription with router ID
// For Tendermint: notifications contain query in result, passed through as-is
// For a push with no JSON-RPC members (XRP Ledger): forwarded as the node sent it
func rewriteSubscriptionID(msg *rpcclient.JsonrpcMessage, routerID string, numericIDs bool) ([]byte, error) {
	if msg == nil {
		return nil, fmt.Errorf("message is nil")
	}

	// A push that carries no JSON-RPC members (an XRP Ledger stream frame, see
	// rpcclient.SubscribeFlat) names no subscription, so there is no id to rewrite: it goes to
	// the client as the node sent it. Each client gets its own copy.
	if frame := msg.Frame(); frame != nil {
		return append([]byte(nil), frame...), nil
	}

	// Subscription notifications that carry the id in params:
	// {"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x...","result":{...}}}
	//
	// Match the envelope, not the method name. Substrate uses this exact shape but names
	// the frame after the payload (chain_newHead, state_storage, author_extrinsicUpdate),
	// so an == "eth_subscription" test rewrote EVM and let Substrate through carrying the
	// UPSTREAM id — an id the client was never given and cannot match to its subscription
	// (MAG-3345). The method is echoed back rather than hard-coded for the same reason.
	rewritten, err := rewriteParamsSubscriptionID(msg.Params, routerID, numericIDs)
	if err != nil {
		return nil, err
	}
	if rewritten != nil {
		response := map[string]any{
			"jsonrpc": "2.0",
			"method":  msg.Method,
			"params":  rewritten,
		}
		return json.Marshal(response)
	}

	// Tendermint subscription notifications format:
	// {"jsonrpc":"2.0","id":null,"result":{"query":"tm.event='NewBlock'","data":{...}}}
	// The query field identifies the subscription - we pass through as-is since:
	// 1. Clients expect to see their actual query in notifications
	// 2. The router ID is only used for unsubscribe operations
	if msg.Result != nil {
		var result struct {
			Query string `json:"query"`
		}
		if err := json.Unmarshal(msg.Result, &result); err == nil && result.Query != "" {
			// This is a Tendermint notification - pass through unchanged
			return json.Marshal(msg)
		}
	}

	// For other messages, return as-is
	return json.Marshal(msg)
}

// Compile-time interface compliance check
var _ chainlib.WSSubscriptionManager = (*DirectWSSubscriptionManager)(nil)
