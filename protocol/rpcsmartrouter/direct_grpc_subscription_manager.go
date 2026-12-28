package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/protobuf/jsonpb" //nolint:staticcheck // SA1019: jhump's dynamic.Message takes this package's Unmarshaler, which carries AllowUnknownFields
	"github.com/golang/protobuf/proto"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// defaultMaxRestoresWithoutProgress bounds how many times one subscription is restored
	// without progress before it is given up. Progress is a restored stream that stayed up
	// for defaultRestoreStableAfter.
	defaultMaxRestoresWithoutProgress = 5

	// defaultRestoreStableAfter is how long a restored stream must stay up to count as
	// progress. Uptime rather than a delivered message: a quiet subscription can go minutes
	// without one, so the reconnects a load balancer's connection age limit or keepalive
	// cause now and then must not use up its restores; and a stream that delivers and then
	// fails each time it is reopened has made no progress, however much it delivered.
	defaultRestoreStableAfter = 30 * time.Second
)

// The statuses a client's stream ends with when the router gives its subscription up.
var (
	errSubscriptionLost = status.Error(codes.Unavailable, "upstream subscription lost")
	errUpstreamRefused  = status.Error(codes.Unavailable, "upstream refused the subscription")
	errRouterStopping   = status.Error(codes.Unavailable, "router is shutting down")
	// errSubscriptionLeftRotation ends a stream whose url left rotation and stayed out
	// (EndSubscriptionsOutOfRotation, MAG-5868), in the words a WebSocket client's close frame
	// carries (chainlib.ErrSubscriptionUpstreamLeftRotation).
	errSubscriptionLeftRotation = status.Error(codes.Unavailable, chainlib.ErrSubscriptionUpstreamLeftRotation.Error())
)

// grpcActiveSubscription holds state for an active upstream gRPC stream
type grpcActiveSubscription struct {
	// Upstream connection info
	upstreamPool       *UpstreamGRPCPool
	upstreamConnection *UpstreamGRPCStreamConnection
	upstreamStream     grpc.ClientStream
	methodDescriptor   *desc.MethodDescriptor
	// endpointURL is the node URL upstreamPool dials. It keys the endpoint's rate-limit
	// hold-off, as selection reads it. It changes only when a refused stream moves to the next
	// endpoint (moveRefusedStream), which writes it under the manager's lock and this one, so it is
	// read under either (grpcEndpointURLOf runs under the manager's), through url, or by the
	// goroutine that owns the stream.
	endpointURL string

	// upstreamCount is the subscription's place in smartrouter_upstream_subscriptions_active,
	// counted from registerSubscriptionLocked to releaseSubscription, under the provider of
	// endpointURL, which moveRefusedStream moves it with. Guarded by the manager's lock.
	upstreamCount upstreamSubscriptionCount

	// Router-generated unique subscription ID
	routerSubscriptionID string

	// hashedParams is the key activeSubscriptions holds this subscription under, fixed when it
	// is registered. The listener, the reconnect handler and the per-client tracking all carry
	// this key, so it must never change: a key that moved would leave each of them looking at
	// whichever subscription held the key afterwards, or at none.
	hashedParams string

	// paramsHash is the hash of the method and request params a client sends, and the key of
	// the joinableSubscriptions entry that sends such a client here. The same string as
	// hashedParams, except for a subscription registered while a displaced one still held the
	// params key (registerSubscriptionLocked).
	paramsHash string

	// Client tracking - multiple clients can share ONE upstream stream
	clientRouterIDs  map[string]string // clientKey -> routerID
	connectedClients map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]

	// Request info for restoration
	methodPath    string
	requestParams []byte
	// apiName is the streaming method's name as the spec names it, which a node url's methods list
	// is matched against (MAG-5678). Every live stream for one params key shares it.
	apiName string

	// collectionHeaders is the header directives of the api collection the subscription's method
	// is in, which pick, with the interface's (replyHeaderDirectives), the node's trailers that go
	// back to the clients when the node ends the stream with a refusal (withNodeTrailer).
	collectionHeaders []*spectypes.Header

	// Lifecycle management
	ctx          context.Context
	cancel       context.CancelFunc
	closeSubChan chan struct{}
	closeOnce    sync.Once

	// Restoration state
	restoring atomic.Bool

	// restoresWithoutProgress counts restores since the last progress: a restored stream
	// that stayed up for the manager's restoreStableAfter. Past the manager's
	// maxRestoresWithoutProgress the subscription is given up.
	restoresWithoutProgress atomic.Int32
	// lastRestoredAt is when the last restore completed, in unix nanoseconds; 0 for none.
	lastRestoredAt atomic.Int64

	// walk is the walk that placed the stream (subscribeWalk), kept until the stream delivers its
	// first message or ends: a stream the node ends before its first message, and before it has
	// stayed up for the manager's restoreStableAfter, is that attempt failing, and the walk goes on
	// from it (moveRefusedStream). Nil once the stream answered, for a stream a restore opened, and
	// for a replacement opened in the background (replaceInBackground). Read and written only by
	// the goroutine that owns the stream: its listener, then the goroutine the listener hands the
	// subscription to.
	walk *grpcStreamWalk

	// replacementOpened is when a replacement opened in the background (replaceInBackground) opened
	// its stream, kept until the stream delivers its first message or ends: a stream the node ends
	// before its first message, and before it has stayed up for the manager's restoreStableAfter, is
	// the replacement's attempt failing (noteEndedReplacement). Zero once the stream answered, for a
	// stream a restore opened, and for every stream that is not a replacement. Read and written only
	// by the goroutine that owns the stream, as walk is.
	replacementOpened time.Time

	// endErr is the status every client of this subscription is ended with when the router
	// gives the subscription up, rather than seeing its upstream end or its last client
	// leave. Set before cleanup, the first reason recorded winning (giveUp), or by the call that
	// won the cleanup when no end reason was recorded before it (endSubscriptionFor).
	endErr atomic.Pointer[error]

	// clientRecords is what each attached client's subscription_end reports, under lock; endReason
	// is why the subscription itself is ending, which each client still attached reports
	// (grpc_subscription_end.go).
	clientRecords map[string]*subscriptionClient
	endReason     atomic.Pointer[string]

	// Set once cleanupSubscription has released this subscription's resources. Keyed on
	// the subscription object rather than on its presence in activeSubscriptions, so
	// release runs exactly once no matter who reaches cleanup first.
	cleanedUp atomic.Bool

	// Message sequence counter
	messageSeq atomic.Uint64

	lock sync.RWMutex
}

// grpcStreamWalk is a new subscription's walk (subscribeWalk) kept on the subscription
// (grpcActiveSubscription.walk), with what going on with it needs (nextAfterFailure): the client
// the walk placed the stream for, and whether the request is a write; and when the stream it placed
// opened.
type grpcStreamWalk struct {
	walk      *subscribeWalk
	clientKey string
	isWrite   bool
	opened    time.Time
}

// feed is what the subscription is to. Both parts are fixed when it is registered.
func (sub *grpcActiveSubscription) feed() subscriptionFeed {
	return subscriptionFeed{params: sub.paramsHash, method: sub.apiName}
}

// url is endpointURL, read under the subscription's lock: for a caller that holds neither that
// lock nor the manager's, while a refused stream may be moving (moveRefusedStream).
func (sub *grpcActiveSubscription) url() string {
	sub.lock.RLock()
	defer sub.lock.RUnlock()
	return sub.endpointURL
}

// giveUp records why the router is giving this subscription up, unless a reason was
// recorded already. cleanupSubscription hands it to every client still connected.
func (sub *grpcActiveSubscription) giveUp(reason error) {
	sub.endErr.CompareAndSwap(nil, &reason)
}

// endError is the reason giveUp recorded, or nil when the subscription ended normally.
func (sub *grpcActiveSubscription) endError() error {
	if reason := sub.endErr.Load(); reason != nil {
		return *reason
	}
	return nil
}

// signalClose closes closeSubChan exactly once.
//
// Two owners reach it and they race: the last client leaving
// (removeClientFromSubscription) and manager shutdown (Stop). The listener only observes
// the close between receives, so a subscription whose upstream has gone quiet stays
// registered — and visible to Stop — indefinitely after its last client left. A plain
// close in both places panicked the process on shutdown whenever Stop landed in that
// window. Same reasoning as the cleanedUp latch, on the other half of the teardown.
func (sub *grpcActiveSubscription) signalClose() {
	sub.closeOnce.Do(func() {
		close(sub.closeSubChan)
	})
}

// DirectGRPCSubscriptionManager manages gRPC streaming subscriptions directly to upstream endpoints.
// This follows the same pattern as DirectWSSubscriptionManager for consistency.
type DirectGRPCSubscriptionManager struct {
	// Active subscriptions keyed by hashedParams (method + request params)
	activeSubscriptions map[string]*grpcActiveSubscription

	// joinableSubscriptions is the subscription a client arriving with these params joins,
	// keyed by the hash of the method and request params it sent; activeSubscriptions is the
	// lifecycle record every sweep, scan and teardown works through. Same split as the
	// WebSocket manager's: a subscription whose url the router took out of rotation is dropped
	// from here and keeps its activeSubscriptions entry under its own key, which no arriving
	// client can hash to (displaceSubscriptionLocked, MAG-5405). Guarded by lock.
	joinableSubscriptions map[string]*grpcActiveSubscription

	// displacedSubscriptions counts how many subscriptions this manager has displaced, so a
	// subscription registered while a displaced one holds the params key takes a key of its
	// own. Guarded by lock.
	displacedSubscriptions uint64

	// liveSubscriptions is every live subscription by the hash of the method and request params a
	// client sends for it, oldest first: the one joinableSubscriptions holds and every displaced
	// one. Same role as the WebSocket manager's: it keeps a displaced subscription within reach of
	// a join (MAG-5405). Written only where a subscription is registered and cleaned up. Guarded
	// by lock.
	liveSubscriptions map[string][]*grpcActiveSubscription

	// chainDescriptors is the chain's shared method definitions, one store per way its urls
	// resolve them, which every pool's resolver reads, the store of its own url's grpc-config
	// (MAG-5134), and onReflection is told how each of their lookups ended, by endpoint
	// (MAG-4563). Both are set by SetChainDescriptors before the first pool exists, and read
	// under lock.
	chainDescriptors *routersession.ChainDescriptorGroups
	onReflection     func(endpointURL string, err error)

	// Pending subscriptions for deduplication (prevent duplicate upstream connections)
	pendingSubscriptions map[string]*pendingSubscriptionsBroadcastManager

	// Upstream connection pools keyed by endpoint URL
	upstreamPools map[string]*UpstreamGRPCPool

	// Subscription ID mapping (reuse from WS manager)
	idMapper *SubscriptionIDMapper

	// Dependencies
	metricsManager metrics.ConsumerMetricsManagerInf
	// connObservers is what is told about the connections of each provider's pools (SetConnObservers).
	connObservers func(providerName string) common.UpstreamConnObserver
	chainID       string
	apiInterface  string

	// Upstream endpoint tiers, the optimizer, sticky sessions and endpoint selection, shared
	// with the WebSocket manager. The sticky entry is written in createNewSubscription only
	// after the upstream stream is established, so a primary that fails to connect does not
	// pin the client and prevent the cascade from reaching the backup tier.
	subscriptionEndpoints

	// Configuration
	config *GRPCStreamingConfig

	// Rate limiting
	rateLimiter *GRPCClientRateLimiter

	// Total subscription counter
	totalSubscriptions atomic.Int64

	// replyHeaderDirectives returns the reply header directives of the chain's API interface
	// (ChainParser.ReplyHeaderDirectives), read when a node's trailers go back to the clients
	// (withNodeTrailer). Nil reads none: only the fixed allow-list and the collection's own pass.
	replyHeaderDirectives func() []*spectypes.Header

	// endErrors holds, per client key, the status a given-up subscription's client stream
	// ends with, until the listener reads it (SubscriptionEndError) or the client is
	// released (UnsubscribeAll). A sync.Map, because cleanupSubscription records into it
	// while holding a subscription's lock, and dgm.lock may not be taken there.
	endErrors sync.Map

	// Restore bounds; see defaultMaxRestoresWithoutProgress and defaultRestoreStableAfter.
	maxRestoresWithoutProgress int32
	restoreStableAfter         time.Duration

	// Per-client subscription tracking
	clientSubscriptions map[string]map[string]struct{} // clientKey -> set of hashedParams

	// Manager state
	ctx    context.Context
	cancel context.CancelFunc

	// refusalObserver gets every stream error, with its url, for the listener's refusal path
	// (subscriptionRefusalObserver, MAG-6269).
	refusalObserver atomic.Pointer[subscriptionRefusalObserver]

	// Guards the maps above. The endpoint tiers have their own leaf lock.
	//
	// Lock order: dgm.lock is the OUTER lock of the (dgm.lock, sub.lock) pair. Taking
	// grpcActiveSubscription.lock while holding it is fine — Unsubscribe does, scanning
	// for a client's subscription — but nothing may take dgm.lock while holding a
	// sub.lock. That is why joinExistingSubscription, removeClientFromSubscription and
	// cleanupSubscription all finish their sub.lock section before calling
	// track/untrackClientSubscription. Both directions at once deadlocks: this is an
	// RWMutex, so one pending writer is enough to block every subsequent reader.
	lock sync.RWMutex
}

// NewDirectGRPCSubscriptionManager creates a new gRPC subscription manager.
//
// grpcEndpoints is the primary tier — selectEndpoint serves these first.
// grpcBackupEndpoints is the backup tier — only consulted when primary is exhausted.
// Either slice may be nil or empty, but at least one must be non-empty for selection to succeed.
func NewDirectGRPCSubscriptionManager(
	metricsManager metrics.ConsumerMetricsManagerInf,
	chainID string,
	apiInterface string,
	grpcEndpoints []*common.NodeUrl,
	grpcBackupEndpoints []*common.NodeUrl,
	optimizer WebSocketEndpointOptimizer,
	config *GRPCStreamingConfig,
) *DirectGRPCSubscriptionManager {
	if config == nil {
		config = DefaultGRPCStreamingConfig()
	}

	ctx, cancel := context.WithCancel(context.Background())

	manager := &DirectGRPCSubscriptionManager{
		activeSubscriptions:   make(map[string]*grpcActiveSubscription),
		joinableSubscriptions: make(map[string]*grpcActiveSubscription),
		liveSubscriptions:     make(map[string][]*grpcActiveSubscription),
		pendingSubscriptions:  make(map[string]*pendingSubscriptionsBroadcastManager),
		upstreamPools:         make(map[string]*UpstreamGRPCPool),
		idMapper:              NewSubscriptionIDMapper(),
		metricsManager:        metrics.SafeMetrics(metricsManager),
		chainID:               chainID,
		apiInterface:          apiInterface,
		subscriptionEndpoints: newSubscriptionEndpoints("DirectGRPC", "no gRPC endpoints available", chainID,
			grpcEndpoints, grpcBackupEndpoints, optimizer),
		config:              config,
		rateLimiter:         NewGRPCClientRateLimiter(config),
		clientSubscriptions: make(map[string]map[string]struct{}),
		ctx:                 ctx,
		cancel:              cancel,

		maxRestoresWithoutProgress: defaultMaxRestoresWithoutProgress,
		restoreStableAfter:         defaultRestoreStableAfter,
	}
	// The registry is fixed here rather than read per call, so a test can give one manager
	// its own.
	manager.rateLimitHoldoff = relayHoldoff()

	return manager
}

// SetChainDescriptors hands every pool the manager opens from now on the chain's shared method
// definitions to read: each pool reads the store of its url's grpc-config. onReflection is told
// how each of their lookups ended.
func (dgm *DirectGRPCSubscriptionManager) SetChainDescriptors(chain *routersession.ChainDescriptorGroups, onReflection func(endpointURL string, err error)) {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()
	dgm.chainDescriptors = chain
	dgm.onReflection = onReflection
}

// SetEndpointNames gives the manager its endpoints' provider names, by URL, which relay_end writes
// for the upstream a stream went to.
func (dgm *DirectGRPCSubscriptionManager) SetEndpointNames(names map[string]string) {
	dgm.endpointNames.set(names)
}

// SetConnObservers gives the manager what is told about the connections its pools open, by provider
// name. Call it before the manager serves.
func (dgm *DirectGRPCSubscriptionManager) SetConnObservers(observers func(providerName string) common.UpstreamConnObserver) {
	dgm.connObservers = observers
}

// SetReplyHeaderDirectives gives the manager the chain's reply header directives, the list a
// single-reply call's node metadata is filtered with (common.FilterUpstreamReplyMetadata), so the
// node's trailers on a refused stream pass the same filter. Set before Start.
func (dgm *DirectGRPCSubscriptionManager) SetReplyHeaderDirectives(directives func() []*spectypes.Header) {
	dgm.replyHeaderDirectives = directives
}

// SetEndpoints replaces both tiers with the currently-serving gRPC endpoints and reports
// whether anything changed. See subscriptionEndpoints.setEndpoints.
func (dgm *DirectGRPCSubscriptionManager) SetEndpoints(grpcEndpoints, grpcBackupEndpoints []*common.NodeUrl) (changed bool) {
	if !dgm.setEndpoints(grpcEndpoints, grpcBackupEndpoints) {
		return false
	}
	dgm.lock.RLock()
	scaleDownDepartedPools(&dgm.subscriptionEndpoints, dgm.upstreamPools)
	dgm.lock.RUnlock()
	return true
}

// Start initializes the manager and starts background tasks
func (dgm *DirectGRPCSubscriptionManager) Start(ctx context.Context) {
	utils.FormatInfo("DirectGRPCSubscriptionManager starting",
		utils.LogAttr("chainID", dgm.chainID),
		utils.LogAttr("endpoints", len(dgm.endpointsSnapshot().primary)),
	)

	// Start cleanup goroutine
	go dgm.cleanupLoop(ctx)
}

// Stop gracefully shuts down the manager
func (dgm *DirectGRPCSubscriptionManager) Stop() {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()

	// Close all active subscriptions. Their clients end with Unavailable rather than OK,
	// so they reconnect elsewhere instead of taking the shutdown for a finished stream.
	// Every subscription's context is a child of the manager's, so the shutdown is recorded
	// on each before the manager's cancel wakes any listener into its cleanup.
	for _, sub := range dgm.activeSubscriptions {
		sub.giveUp(errRouterStopping)
		sub.endsFor(subscriptionEndRouterShutdown)
		// Each client still attached has its subscription_end written here, before Stop returns.
		// The listener's cleanup, which would write it otherwise, runs after the cancel below on a
		// goroutine nothing waits for, and the router's process exits once Stop returns. The record
		// goes as it is written, so the cleanup writes nothing twice.
		sub.lock.Lock()
		endReason := sub.clientsEndReason()
		for clientKey := range sub.connectedClients {
			dgm.reportClientEndLocked(sub, clientKey, endReason)
		}
		sub.lock.Unlock()
	}
	dgm.cancel()
	for _, sub := range dgm.activeSubscriptions {
		sub.cancel()
		sub.signalClose()
	}
	dgm.activeSubscriptions = make(map[string]*grpcActiveSubscription)
	dgm.joinableSubscriptions = make(map[string]*grpcActiveSubscription)
	dgm.liveSubscriptions = make(map[string][]*grpcActiveSubscription)

	// Close all pools
	for _, pool := range dgm.upstreamPools {
		pool.Close()
	}
	dgm.upstreamPools = make(map[string]*UpstreamGRPCPool)

	utils.FormatInfo("DirectGRPCSubscriptionManager stopped",
		utils.LogAttr("chainID", dgm.chainID),
	)
}

// cleanupLoop periodically cleans up stale subscriptions
func (dgm *DirectGRPCSubscriptionManager) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(dgm.config.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-dgm.ctx.Done():
			return
		case <-ticker.C:
			dgm.cleanupStaleSubscriptions()
		}
	}
}

// cleanupStaleSubscriptions removes subscriptions with cancelled contexts.
//
// It delegates to cleanupSubscription rather than deleting the entry itself. A partial
// reap — map delete plus counter, and nothing else — leaves the client channels open,
// the connection's stream count inflated so the pool cannot scale down, and the idMapper
// entries live, with no one left to release them: the listener's own cleanup arrives to
// find the key already gone (MAG-2540).
//
// The window is not narrow. removeClientFromSubscription cancels the subscription when
// its last client leaves and leaves cleanup to the listener, which may be parked in
// RecvMsg indefinitely — ctx.Done() is only checked between receives — so on a quiet
// stream this sweep routinely gets there first.
func (dgm *DirectGRPCSubscriptionManager) cleanupStaleSubscriptions() {
	dgm.lock.RLock()
	var stale, unattended []*grpcActiveSubscription
	for _, sub := range dgm.activeSubscriptions {
		select {
		case <-sub.ctx.Done():
			stale = append(stale, sub)
			continue
		default:
			// Still active
		}
		// A stream with no client is a replacement opened in the background that no client joined
		// (replaceInBackground): the last client to leave any other stream ends it at once
		// (removeClientFromSubscription). It is kept while its params have clients on another live
		// stream, for the next client to join, and goes once they have none.
		sub.lock.RLock()
		noClient := sub.connectedClients != nil && len(sub.connectedClients) == 0
		sub.lock.RUnlock()
		if noClient && !dgm.keepsForClientsLocked(sub) {
			unattended = append(unattended, sub)
		}
	}
	dgm.lock.RUnlock()

	// A client may have joined one of them since it was read above: a join attaches under the
	// stream's lock alone (joinExistingSubscription), and the stream is still the one its params
	// join. Ended now, that client's stream would close right after its subscribe was answered. So
	// each goes only if it still has no client, cancelled under its lock, which turns away every
	// join after this, as it turns away a join to any stream going away.
	for _, sub := range unattended {
		sub.lock.Lock()
		noClient := sub.connectedClients != nil && len(sub.connectedClients) == 0
		if noClient {
			sub.cancel()
		}
		sub.lock.Unlock()
		if noClient {
			stale = append(stale, sub)
		}
	}

	// Called unlocked: cleanupSubscription takes dgm.lock itself.
	for _, sub := range stale {
		dgm.cleanupSubscription(sub.hashedParams, sub)
	}

	if len(stale) > 0 {
		utils.FormatDebug("DirectGRPC: cleaned up stale subscriptions",
			utils.LogAttr("count", len(stale)),
		)
	}
}

// errSubscriptionUnavailable reports that the subscription picked for sharing was
// released between the activeSubscriptions lookup and the join, so the caller must
// create a fresh one instead. Never returned to callers of StartSubscription.
var errSubscriptionUnavailable = errors.New("subscription was released before the join completed")

// StartSubscription starts a new gRPC streaming subscription or joins an existing one
func (dgm *DirectGRPCSubscriptionManager) StartSubscription(
	ctx context.Context,
	chainMessage chainlib.ChainMessage,
	dappID string,
	consumerIp string,
	connectionUniqueId string,
	metricsData *metrics.RelayMetrics,
) (firstReply *pairingtypes.RelayReply, repliesChan <-chan *pairingtypes.RelayReply, err error) {
	// What this client's subscription_end reports, handed on the context to whichever path below
	// attaches the client.
	ctx = withSubscriptionClient(ctx, newSubscriptionClient(ctx, dappID))

	// Create client key for tracking
	clientKey := dgm.createClientKey(dappID, consumerIp, connectionUniqueId)

	// Rate limiting check.
	//
	// Deliberately ahead of the release defer below: a rejection is the limiter
	// remembering that this client just spent a token, so its entry must survive. That
	// keeps no entry alive on the gRPC path, where the key is minted per stream and a
	// fresh limiter always admits its first call — this branch cannot fire here at all.
	if !dgm.rateLimiter.AllowSubscribe(clientKey) {
		return nil, nil, fmt.Errorf("subscription rate limit exceeded for client %s", clientKey)
	}

	// Past the rate check, every failure must leave no trace of this client behind.
	// Written as a defer rather than at each return so a failure path added later gets
	// it for free — the leak this closes was exactly a return that predated the
	// bookkeeping it needed to undo.
	defer func() {
		if err != nil {
			dgm.releaseClientStateIfIdle(clientKey)
		}
	}()

	// Get method path and request data
	grpcMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return nil, nil, fmt.Errorf("expected GrpcMessage, got %T", chainMessage.GetRPCMessage())
	}

	methodPath := grpcMessage.Path
	if methodPath == "" {
		methodPath = chainMessage.GetApi().Name
	}
	requestData := grpcMessage.Msg
	// The streaming method's name as the spec names it, which a node url's methods list is matched
	// against, as a relay's is (MAG-5678). methodPath can differ from it: it is the request's path.
	apiName := chainMessage.GetApi().GetName()

	// Create hash for deduplication
	hashedParams := dgm.hashSubscriptionParams(methodPath, requestData)

	// A write subscription (the spec's stateful category) is sent to one node, as on WebSocket
	// (subscribeWithFailover), and never opened again in the background (joinAtOnce). No catalogue
	// method streams a write's outcome over gRPC today.
	isWrite := chainlib.GetStateful(chainMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS

	// The header directives of the method's api collection, which pick, with the interface's, the
	// node's trailers a refusal of the stream brings back (withNodeTrailer, MAG-5853). A replacement
	// opened in the background for these params serves the same method, so it keeps them too.
	collectionHeaders := chainMessage.GetApiCollection().GetHeaders()

	// Check for existing subscription to join (joinableNowLocked: a subscription on a url
	// selection's walk reaches after a usable url is displaced, and of the live ones that take new
	// clients, the one whose url the walk reaches first is joined, MAG-5405). A client whose lookup
	// read the subscription just before it was displaced still joins it, the same one-instant
	// window a client joining a subscription whose last client is leaving already has.
	dgm.lock.Lock()
	existingSub := dgm.joinableNowLocked(hashedParams)
	dgm.lock.Unlock()

	// refused is a subscription the join turned away: dead, but still registered under the
	// key until its listener gets round to releasing it. The dedup below must not read it as
	// the live subscription to wait for or join, or this client would spin on it.
	var refused *grpcActiveSubscription
	if existingSub != nil && dgm.config.SubscriptionSharingEnabled {
		ack, replies, joinErr := dgm.joinExistingSubscription(ctx, existingSub, clientKey, hashedParams)
		if !errors.Is(joinErr, errSubscriptionUnavailable) {
			return ack, replies, joinErr
		}
		// The subscription died between the lookup above and the join — its last client
		// left, or its upstream ended. Fall through and open a new one rather than hand
		// this client a stream that is already being torn down.
		refused = existingSub
		utils.FormatDebug("DirectGRPC: shared subscription vanished before join, creating a new one",
			utils.LogAttr("clientKey", clientKey),
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
	}

	// No live stream for these params takes new clients, but one may still be live: on a url
	// selection's walk reaches after a usable one. The client joins it at once, as main did, and the
	// replacement is opened in the background (joinAtOnce).
	if ack, replies, joined := dgm.joinAtOnce(ctx, hashedParams, clientKey, methodPath, apiName, requestData, collectionHeaders, isWrite); joined {
		return ack, replies, nil
	}

	// Another client may be opening the same subscription right now. Wait for its outcome
	// and join, rather than opening a second upstream stream that the map would then
	// overwrite — stranding the first stream on the upstream with a client that could never
	// unsubscribe it (MAG-4242). The first client through becomes the creator and settles the
	// entry for the others on its way out, success or failure.
	//
	// Only a client with no live stream to join waits, on another client's open or on a replacement
	// opened in the background (replaceInBackground): one with a live stream joined it at once above.
	// Once the open ends, whatever it came to, the client looks again: for a stream that takes new
	// clients, then for any live one to join at once, and with none, it tries to become the creator.
	// After a replacement that failed, it goes on from where the replacement's walk ended (missed,
	// selectPastWalk) rather than try its urls again.
	opened := false
	var missed *missedWalk
	if dgm.config.SubscriptionSharingEnabled {
		for {
			pendingChan, pending, foundPending := dgm.waitOnPendingSubscription(hashedParams, refused)
			if !foundPending {
				defer func() { dgm.settlePendingSubscription(hashedParams, opened || ctx.Err() != nil) }()
				break
			}
			select {
			case <-pendingChan:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			// Set before the settle that woke this client, and not written after it.
			if pending != nil && pending.missed != nil {
				missed = pending.missed
			}
			// The question the first lookup above asks, not a bare read: a displaced subscription
			// still holds the params key in activeSubscriptions, and the url of the one the creator
			// registered may have left rotation while this client waited, so either way this client
			// would be handed a stream on a url out of rotation (MAG-5405).
			dgm.lock.Lock()
			existingSub = dgm.joinableNowLocked(hashedParams)
			dgm.lock.Unlock()
			if existingSub != nil && existingSub != refused {
				ack, replies, joinErr := dgm.joinExistingSubscription(ctx, existingSub, clientKey, hashedParams)
				if !errors.Is(joinErr, errSubscriptionUnavailable) {
					return ack, replies, joinErr
				}
				refused = existingSub
			}
			if ack, replies, joined := dgm.joinAtOnce(ctx, hashedParams, clientKey, methodPath, apiName, requestData, collectionHeaders, isWrite); joined {
				return ack, replies, nil
			}
			// The creator failed, or its subscription is already gone: try to become the creator.
		}
	}

	var endpoint *common.NodeUrl
	var walk *subscribeWalk
	if missed != nil && !isWrite {
		// The replacement's failed attempts count as this client's own: its walk goes on past them,
		// or ends with the last one's error where the walk would have ended (selectPastWalk). Its
		// relay record holds them as its own walk's (takeOver).
		missed.takeOver(ctx)
		if endpoint, walk, err = dgm.selectPastWalk(ctx, clientKey, apiName, missed); err != nil {
			return dgm.openFailed(ctx, hashedParams, clientKey, err)
		}
	} else if endpoint, err = dgm.selectEndpoint(ctx, clientKey, apiName); err != nil {
		return dgm.openFailed(ctx, hashedParams, clientKey, fmt.Errorf("failed to select endpoint: %w", err))
	}

	// A live stream for these params already open on the url selection picked is the one this
	// client joins, as on the WebSocket path: selection picks a url where a displaced stream can be
	// for a client sticky to it (a backup while a primary is in rotation), or when the ranking
	// changed since the lookup above. A join opens no stream, so the limits below, which count
	// streams, do not apply to it, as they do not to the join above.
	if onURL := dgm.liveSubscriptionOn(hashedParams, endpoint.Url); onURL != nil && onURL != refused {
		ack, replies, joinErr := dgm.joinExistingSubscription(ctx, onURL, clientKey, hashedParams)
		if !errors.Is(joinErr, errSubscriptionUnavailable) {
			opened = joinErr == nil
			return ack, replies, joinErr
		}
	}

	// The limits count streams. A refusal stops this client opening one, not joining a live one,
	// which opens none, so it takes the last chance as a failed open does.
	if err = dgm.checkClientSubscriptionLimit(clientKey); err != nil {
		return dgm.openFailed(ctx, hashedParams, clientKey, err)
	}
	if err = dgm.checkGlobalSubscriptionLimit(); err != nil {
		return dgm.openFailed(ctx, hashedParams, clientKey, err)
	}

	// Create new subscription
	firstReply, repliesChan, err = dgm.createNewSubscription(ctx, endpoint, walk, methodPath, apiName, requestData, collectionHeaders, hashedParams, clientKey, isWrite)
	if err != nil {
		return dgm.openFailed(ctx, hashedParams, clientKey, err)
	}
	opened = true
	return firstReply, repliesChan, nil
}

// joinAtOnce joins a client that has no stream to join by default (joinableNowLocked: every live
// stream for its params is on a url selection's walk reaches after a usable url) to the live one the
// walk reaches first, displaced or not; joined is false when sharing is off or none is live. The
// WebSocket manager's joinAtOnce, for the same reasons: the client is served at once, as main
// served it, and never waits on a url in rotation while a live stream can serve it. The url
// selection would place a new stream on is given one in the background (replaceInBackground),
// never for a write. apiName is the streaming method's name, which selection matches each url's
// methods list against (MAG-5678).
func (dgm *DirectGRPCSubscriptionManager) joinAtOnce(ctx context.Context, hashedParams, clientKey, methodPath, apiName string, requestData []byte, collectionHeaders []*spectypes.Header, isWrite bool) (ack *pairingtypes.RelayReply, replies <-chan *pairingtypes.RelayReply, joined bool) {
	ack, replies, joinedSub, joined := dgm.joinLastChance(ctx, hashedParams, clientKey)
	if !joined {
		return nil, nil, false
	}
	utils.FormatDebug("DirectGRPC: client joined a displaced stream at once",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("endpoint", dgm.endpointNames.logName(joinedSub.url())),
	)
	if !isWrite && dgm.usableURLBefore(joinedSub.url(), apiName) {
		dgm.replaceInBackground(hashedParams, methodPath, apiName, requestData, collectionHeaders)
	}
	return ack, replies, true
}

// replaceInBackground opens a stream for these params on the url selection places a new one on,
// with no client waiting on it, and registers it as the one a client arriving with these params
// joins: the WebSocket manager's replaceInBackground. One open runs at a time for the params, as
// their pending open (claimReplacement). The walk is selection's own, with no client's affinity,
// and opens only on a url that takes a replacement and holds no live stream for the params
// (takesAReplacement, liveStreamIsOn). A failed attempt holds its url off for replacements
// (replacementFailed, or noteEndedReplacement for a stream the node ended before its first message,
// within the restore's stable time), and a client that waited on a walk that opened nothing goes on
// from where it ended (missed), its relay record taking in the walk's (missedWalk.takeOver). An
// attempt gives no score sample, as no gRPC subscribe attempt does, and the replacement writes no
// relay_end.
//
// Not in reject mode (TotalLimitEnforcement), as on WebSocket: the replacement would hold a place
// of the global limit that a new request's stream is then refused, where main opens it. In warn
// mode the limit refuses nothing, a replacement included.
//
// A replacement no client ever joins is closed by the sweep once its params have no client on any
// live stream (keepsForClientsLocked).
//
// Selection reads apiName, the streaming method's name, against each url's methods list, as it does
// for a client's own stream (MAG-5678): a replacement never opens on a url whose list leaves it out.
func (dgm *DirectGRPCSubscriptionManager) replaceInBackground(hashedParams, methodPath, apiName string, requestData []byte, collectionHeaders []*spectypes.Header) {
	if dgm.config.ShouldRejectOnTotalLimit() || !dgm.claimReplacement(hashedParams) {
		return
	}
	feed := subscriptionFeed{method: apiName, params: hashedParams}
	goesOn := func(url string) bool {
		return dgm.takesAReplacement(context.Background(), url, feed) && !dgm.liveStreamIsOn(hashedParams, url)
	}
	go func() {
		// The manager's context: Stop ends the open. No client's relay record is on it: its own
		// records what its attempts sent, and no event is written from it; a client that takes its
		// walk over takes that in (missedWalk.takeOver).
		ctx := chainlib.WithSubscriptionUpstream(dgm.ctx)
		opened := false
		missed := &missedWalk{}
		defer func() {
			if opened || missed.lastErr == nil {
				missed = nil
			} else {
				missed.sent = chainlib.SubscriptionUpstreamFrom(ctx).Record()
			}
			dgm.settlePendingSubscriptionMissed(hashedParams, opened, missed)
		}()

		endpoint, err := dgm.selectEndpoint(ctx, "", apiName)
		if err != nil || !goesOn(endpoint.Url) {
			return
		}
		var open grpcStreamOpen
		stopped := false
		endpoint, err = dgm.subscribeWithFailover(ctx, "", apiName, endpoint, false, func(attemptCtx context.Context, endpoint *common.NodeUrl) error {
			if !goesOn(endpoint.Url) {
				stopped = true
				return nil
			}
			var attemptErr error
			open, attemptErr = dgm.openStreamOn(ctx, attemptCtx, "", endpoint, methodPath, requestData, nil)
			if attemptErr != nil {
				missed.failed(endpoint.Url, attemptErr)
				dgm.replacementFailed(ctx, endpoint.Url, failedOpenFeeds(feed, attemptErr), attemptErr)
			}
			return attemptErr
		})
		if err != nil || stopped {
			utils.FormatDebug("DirectGRPC: no replacement opened for a displaced stream",
				utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
				utils.LogAttr("reason", fmt.Sprint(err)),
			)
			return
		}

		activeSub := dgm.newActiveSubscription(endpoint, methodPath, apiName, requestData, collectionHeaders, open, dgm.idMapper.GenerateRouterID(""))
		activeSub.replacementOpened = time.Now()
		dgm.lock.Lock()
		if dgm.ctx.Err() != nil {
			dgm.lock.Unlock()
			open.cancel()
			open.pool.NotifyStreamRemoved(open.conn)
			return
		}
		subscriptionKey := dgm.registerSubscriptionLocked(hashedParams, activeSub)
		dgm.totalSubscriptions.Add(1)
		dgm.lock.Unlock()
		opened = true

		go dgm.listenForUpstreamMessages(activeSub.ctx, subscriptionKey, activeSub)

		utils.FormatInfo("DirectGRPC: opened a replacement for a displaced stream; new clients join it",
			utils.LogAttr("methodPath", methodPath),
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			utils.LogAttr("endpoint", dgm.endpointNames.logName(endpoint.Url)),
		)
	}()
}

// claimReplacement registers a replacement's open as the pending one for these params, and reports
// false, registering nothing, when an open for them is in flight already (a client's or another
// replacement's), when sharing is off or a live stream for them takes new clients now, or once the
// manager is stopped.
func (dgm *DirectGRPCSubscriptionManager) claimReplacement(hashedParams string) bool {
	if !dgm.config.SubscriptionSharingEnabled {
		return false
	}
	dgm.lock.Lock()
	defer dgm.lock.Unlock()
	if dgm.ctx.Err() != nil || dgm.joinableNowLocked(hashedParams) != nil {
		return false
	}
	if _, pending := dgm.pendingSubscriptions[hashedParams]; pending {
		return false
	}
	dgm.pendingSubscriptions[hashedParams] = &pendingSubscriptionsBroadcastManager{}
	return true
}

// keepsForClientsLocked reports whether sub, a live stream with no client on it, is kept: it is the
// stream a client arriving with its params joins, and another live stream for its params still has
// clients. That is a replacement opened in the background that no client has joined yet, kept for
// the next one. Caller holds dgm.lock; each stream's lock is taken inside it.
func (dgm *DirectGRPCSubscriptionManager) keepsForClientsLocked(sub *grpcActiveSubscription) bool {
	if dgm.joinableSubscriptions[sub.paramsHash] != sub {
		return false
	}
	for _, live := range dgm.liveSubscriptions[sub.paramsHash] {
		if live == sub {
			continue
		}
		live.lock.RLock()
		clients := len(live.connectedClients)
		live.lock.RUnlock()
		if clients > 0 {
			return true
		}
	}
	return false
}

// liveSubscriptionOn returns the live stream for these params open on url, nil when there is none
// or sharing is off. A displaced stream found this way becomes the joinable one when no other is:
// url is where selection would have placed a new stream for these params just now.
func (dgm *DirectGRPCSubscriptionManager) liveSubscriptionOn(hashedParams, url string) *grpcActiveSubscription {
	if !dgm.config.SubscriptionSharingEnabled {
		return nil
	}
	dgm.lock.Lock()
	defer dgm.lock.Unlock()
	onURL, found := bestBySelectionOrder(&dgm.subscriptionEndpoints, dgm.liveSubscriptions[hashedParams], grpcEndpointURLOf,
		func(subscriptionURL string) bool { return subscriptionURL == url })
	if !found {
		return nil
	}
	if dgm.joinableSubscriptions[hashedParams] == nil {
		dgm.reinstateSubscriptionLocked(onURL)
	}
	return onURL
}

// liveStreamIsOn reports whether a live stream for these params is open on url, displaced or not,
// with sharing on: with it off no client joins a stream.
func (dgm *DirectGRPCSubscriptionManager) liveStreamIsOn(hashedParams, url string) bool {
	if !dgm.config.SubscriptionSharingEnabled {
		return false
	}
	dgm.lock.RLock()
	defer dgm.lock.RUnlock()
	for _, live := range dgm.liveSubscriptions[hashedParams] {
		if grpcEndpointURLOf(live) == url {
			return true
		}
	}
	return false
}

// openFailed ends a client's attempt to open a stream of its own that failed. With sharing on,
// when a live stream for these params is left, displaced or not, the client joins it rather than
// getting err: the WebSocket manager's last chance (openFailed there), for the same reasons. It
// is the one whose url selection's walk reaches first. A client that has left is attached to
// nothing.
func (dgm *DirectGRPCSubscriptionManager) openFailed(ctx context.Context, hashedParams, clientKey string, err error) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	if ctx.Err() != nil {
		return nil, nil, err
	}
	ack, replies, fallback, joined := dgm.joinLastChance(ctx, hashedParams, clientKey)
	if !joined {
		return nil, nil, err
	}
	utils.FormatInfo("DirectGRPC: could not open a stream of the client's own, so it joined a live one",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("endpoint", sanitizeEndpointURL(fallback.url())),
		utils.LogAttr("reason", err.Error()),
	)
	return ack, replies, nil
}

// joinLastChance joins the client to the live stream for these params whose url selection's walk
// reaches first, displaced or not: a client served at once whose params have no stream that takes
// new clients (joinAtOnce), and a client whose own open failed (openFailed).
// joined is false when sharing is off, when none is live, or when the one found is going away.
func (dgm *DirectGRPCSubscriptionManager) joinLastChance(ctx context.Context, hashedParams, clientKey string) (ack *pairingtypes.RelayReply, replies <-chan *pairingtypes.RelayReply, fallback *grpcActiveSubscription, joined bool) {
	if !dgm.config.SubscriptionSharingEnabled {
		return nil, nil, nil, false
	}
	// A stream that is going away (its last client left, or its upstream ended, and its listener
	// has not released it yet) is still listed and turns the join away. The next live one in the
	// walk's order takes the client then: the last chance is any live stream for the params.
	var refused []*grpcActiveSubscription
	for {
		dgm.lock.RLock()
		live := slices.DeleteFunc(slices.Clone(dgm.liveSubscriptions[hashedParams]), func(sub *grpcActiveSubscription) bool {
			return slices.Contains(refused, sub)
		})
		fallback, found := bestBySelectionOrder(&dgm.subscriptionEndpoints, live, grpcEndpointURLOf, nil)
		dgm.lock.RUnlock()
		if !found {
			return nil, nil, nil, false
		}
		ack, replies, joinErr := dgm.joinExistingSubscription(ctx, fallback, clientKey, hashedParams)
		if joinErr == nil {
			return ack, replies, fallback, true
		}
		if !errors.Is(joinErr, errSubscriptionUnavailable) {
			return nil, nil, nil, false
		}
		refused = append(refused, fallback)
	}
}

// grpcEndpointURLOf is the url sub's upstream stream is open on.
func grpcEndpointURLOf(sub *grpcActiveSubscription) string { return sub.endpointURL }

// waitOnPendingSubscription mirrors the WebSocket manager's: a creator registers under
// hashedParams before it opens the upstream stream, and every client arriving with the same
// params while that is in flight gets a channel that reports the outcome. The active map is
// re-checked under the same lock, so a subscription that became active between the caller's
// lookup and this call is reported as created, and joined — unless it is the one the join
// already refused, which is dead and gets replaced. Returns (nil, nil, false) to the creator.
// It also returns the entry the caller waits on, nil when it waits on none: once the entry is
// settled, its missed is the replacement's walk the caller goes on from (selectPastWalk), as on
// the WebSocket path.
func (dgm *DirectGRPCSubscriptionManager) waitOnPendingSubscription(hashedParams string, refused *grpcActiveSubscription) (chan bool, *pendingSubscriptionsBroadcastManager, bool) {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()

	// The join path's question (joinableNowLocked), so a stream on a url out of rotation is not
	// reported as one to join (MAG-5405).
	if active := dgm.joinableNowLocked(hashedParams); active != nil && active != refused {
		settled := make(chan bool, 1)
		settled <- true
		return settled, nil, true
	}
	pending, found := dgm.pendingSubscriptions[hashedParams]
	if !found {
		dgm.pendingSubscriptions[hashedParams] = &pendingSubscriptionsBroadcastManager{}
		return nil, nil, false
	}
	listenChan := make(chan bool, 1)
	pending.broadcastChannelList = append(pending.broadcastChannelList, listenChan)
	return listenChan, pending, true
}

// settlePendingSubscription reports the creator's outcome to every client waiting on it and
// retires the entry.
func (dgm *DirectGRPCSubscriptionManager) settlePendingSubscription(hashedParams string, created bool) {
	dgm.settlePendingSubscriptionMissed(hashedParams, created, nil)
}

// settlePendingSubscriptionMissed is settlePendingSubscription for a replacement, which also hands
// its waiters the failed attempts of a walk that opened nothing (missed), nil when there were none.
func (dgm *DirectGRPCSubscriptionManager) settlePendingSubscriptionMissed(hashedParams string, created bool, missed *missedWalk) {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()

	pending, found := dgm.pendingSubscriptions[hashedParams]
	if !found {
		return
	}
	pending.missed = missed
	pending.broadcastToChannelList(created)
	delete(dgm.pendingSubscriptions, hashedParams)
}

// releaseClientStateIfIdle drops the per-client bookkeeping a failed subscribe would
// otherwise strand — but only while the client holds no subscription at all, so a client
// with a live stream keeps its endpoint affinity and its limiter.
//
// It is needed because the only other release path, UnsubscribeAll, runs from the
// listener's stream Close — which happens solely for a stream that was established. A
// subscribe that fails leaves a rate-limiter entry and, once past the connect step, a
// sticky-session entry, both keyed by a per-stream GUID that will never be seen again.
// Against a dead endpoint with a client in a retry loop, those maps grow without bound.
func (dgm *DirectGRPCSubscriptionManager) releaseClientStateIfIdle(clientKey string) {
	dgm.lock.RLock()
	_, stillSubscribed := dgm.clientSubscriptions[clientKey]
	dgm.lock.RUnlock()

	if stillSubscribed {
		return
	}

	dgm.stickyStore.Delete(clientKey)
	dgm.rateLimiter.CleanupClient(clientKey)
}

// joinExistingSubscription adds a client to an existing subscription, or reports
// errSubscriptionUnavailable when that subscription is already going away.
func (dgm *DirectGRPCSubscriptionManager) joinExistingSubscription(
	ctx context.Context,
	sub *grpcActiveSubscription,
	clientKey string,
	hashedParams string,
) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	sub.lock.Lock()

	// Liveness, under the same lock cleanupSubscription nils connectedClients beneath —
	// StartSubscription reads the subscription out of the map under dgm.lock and then
	// releases it, so the last client can leave in the gap. This is the sharing hot path:
	// same params, so a departing client and an arriving one meet on the same object.
	//
	// Without the check the joiner either assigns to a nil map, which is an unrecoverable
	// panic, or slips in ahead of a cleanup already in flight and has its brand-new
	// channel closed underneath it — a clean EOF one message into a subscription, which
	// is the silent-truncation failure this whole path exists to remove.
	//
	// Three conditions because teardown has three entry points and they set different
	// things first: cleanupSubscription latches cleanedUp before anything else,
	// removeClientFromSubscription and Stop cancel without latching, and connectedClients
	// is nil only once cleanup's own critical section has run.
	if sub.cleanedUp.Load() || sub.connectedClients == nil || sub.ctx.Err() != nil {
		sub.lock.Unlock()
		return nil, nil, errSubscriptionUnavailable
	}

	// Generate unique router ID for this client
	routerID := dgm.idMapper.GenerateRouterID(clientKey)
	dgm.idMapper.RegisterMapping(routerID, sub.routerSubscriptionID)

	// Create channel for this client
	replyChan := make(chan *pairingtypes.RelayReply, subscriptionClientReplyBuffer)
	sender := common.NewSafeChannelSender(ctx, replyChan)

	sub.clientRouterIDs[clientKey] = routerID
	sub.connectedClients[clientKey] = sender
	sub.noteClientLocked(clientKey, subscriptionClientFrom(ctx), true)
	methodPath := sub.methodPath
	endpointURL := sub.endpointURL
	sub.lock.Unlock()
	chainlib.SubscriptionUpstreamFrom(ctx).Joined(dgm.endpointNames.name(endpointURL))

	// Track subscription for this client, under the subscription's own key rather than the
	// params hash the client arrived with: the two differ for a subscription registered while
	// a displaced one held the params key, and UnsubscribeAll looks a subscription up by the
	// key it finds here. Outside sub.lock: trackClientSubscription takes dgm.lock, and
	// dgm.lock is the outer lock of the pair everywhere else — see the ordering note on the
	// manager's lock field.
	dgm.trackClientSubscription(clientKey, sub.hashedParams)

	utils.FormatDebug("DirectGRPC: client joined existing subscription",
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("routerID", routerID),
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)

	// The acknowledgement is minted per client, never shared. It carries the router
	// id this client must quote to unsubscribe, and clientRouterIDs holds a distinct
	// one per client — handing a joiner the creator's copy would tell it to
	// unsubscribe using an id that is not its own.
	return dgm.createStreamAcknowledgement(routerID, methodPath), replyChan, nil
}

// createNewSubscription creates a new upstream subscription on endpoint, which selection picked.
//
// apiName is the streaming method's name as the spec names it, which a node url's methods list is
// matched against, as a relay's is (MAG-5678). collectionHeaders is the header directives of the
// method's api collection (grpcActiveSubscription.collectionHeaders).
func (dgm *DirectGRPCSubscriptionManager) createNewSubscription(
	ctx context.Context,
	endpoint *common.NodeUrl,
	walk *subscribeWalk,
	methodPath string,
	apiName string,
	requestData []byte,
	collectionHeaders []*spectypes.Header,
	hashedParams string,
	clientKey string,
	isWrite bool,
) (reply *pairingtypes.RelayReply, replies <-chan *pairingtypes.RelayReply, err error) {
	// The caller selected endpoint, and joined a live subscription already on it if there was one
	// (MAG-5405). walk is the walk the client goes on with after a replacement's failed attempts
	// (selectPastWalk), nil for a walk of its own.
	// Open the stream there, or on the next endpoint while one cannot take it
	// (subscribeWithFailover). Each attempt reports its outcome against its own endpoint.
	var opened grpcStreamOpen
	// A write moves on only past an attempt that got no connection to its endpoint, the one failure
	// marked as sending nothing below. Restoring a dropped subscription does not read isWrite yet:
	// no catalogue method streams a write's outcome over gRPC.
	// The walk is kept on the subscription until its stream delivers a first message: a stream the
	// node ends before then is the attempt failing, and the walk goes on (moveRefusedStream).
	if walk == nil {
		walk = &subscribeWalk{}
	}
	firstURL := endpoint.Url
	liveOnURL := false
	var lastAttemptErr error
	endpoint, err = dgm.continueSubscribeWalk(ctx, clientKey, apiName, endpoint, isWrite, walk, func(attemptCtx context.Context, endpoint *common.NodeUrl) (err error) {
		// A client walks only for params that had no live stream when it arrived (joinAtOnce), but one
		// can open meanwhile, another client's or a replacement, and the walk, moving on past a url
		// that could not take the stream, can reach its url. A second one there would be a second
		// stream on one node for one feed. So the walk ends there, sending nothing, and the client joins
		// a live stream, as a failed open does (openFailed). Nothing was sent, so the attempt records
		// nothing.
		if endpoint.Url != firstURL && dgm.liveStreamIsOn(hashedParams, endpoint.Url) {
			liveOnURL = true
			return nil
		}
		defer func() {
			if err != nil {
				lastAttemptErr = err
			}
		}()
		opened, err = dgm.openStreamOn(ctx, attemptCtx, clientKey, endpoint, methodPath, requestData, nil)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	if liveOnURL {
		// The caller takes the last chance (openFailed) with the failure that moved the walk on.
		return nil, nil, lastAttemptErr
	}

	// Generate IDs
	activeSub := dgm.newActiveSubscription(endpoint, methodPath, apiName, requestData, collectionHeaders, opened, dgm.idMapper.GenerateRouterID(clientKey))
	activeSub.walk = &grpcStreamWalk{walk: walk, clientKey: clientKey, isWrite: isWrite, opened: time.Now()}
	clientRouterID := dgm.idMapper.GenerateRouterID(clientKey)
	dgm.idMapper.RegisterMapping(clientRouterID, activeSub.routerSubscriptionID)

	// Create reply channel for this client
	replyChan := make(chan *pairingtypes.RelayReply, subscriptionClientReplyBuffer)
	sender := common.NewSafeChannelSender(activeSub.ctx, replyChan)
	activeSub.clientRouterIDs[clientKey] = clientRouterID
	activeSub.connectedClients[clientKey] = sender
	activeSub.noteClientLocked(clientKey, subscriptionClientFrom(ctx), false)

	// Store subscription
	dgm.lock.Lock()
	subscriptionKey := dgm.registerSubscriptionLocked(hashedParams, activeSub)
	dgm.totalSubscriptions.Add(1)
	dgm.lock.Unlock()

	// Track for client
	dgm.trackClientSubscription(clientKey, subscriptionKey)

	// Start message listener
	go dgm.listenForUpstreamMessages(activeSub.ctx, subscriptionKey, activeSub)

	// Create acknowledgement as first reply
	firstReply := dgm.createStreamAcknowledgement(clientRouterID, methodPath)

	utils.FormatInfo("DirectGRPC: created new subscription",
		utils.LogAttr("methodPath", methodPath),
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("routerSubID", activeSub.routerSubscriptionID),
		utils.LogAttr("endpoint", dgm.endpointNames.logName(endpoint.Url)),
	)

	return firstReply, replyChan, nil
}

// grpcStreamOpen is a stream one attempt opened (openStreamOn): the pool and connection it is on,
// the method's definition, the stream, and the subscription context it lives in.
type grpcStreamOpen struct {
	pool       *UpstreamGRPCPool
	conn       *UpstreamGRPCStreamConnection
	methodDesc *desc.MethodDescriptor
	stream     grpc.ClientStream
	ctx        context.Context
	cancel     context.CancelFunc
}

// openStreamOn opens the stream on endpoint, one attempt of a walk (subscribeWithFailover), and
// records it on the relay record ctx carries. A client's own open runs it (createNewSubscription),
// and so does a replacement opened in the background (replaceInBackground), with clientKey "", and a
// stream that replaces a refused one under the same subscription (moveRefusedStream), with
// clientKey "" too. The stream lives in streamCtx, the subscription's own context for a moved
// stream, or, when that is nil, in a new context rooted in the manager, whose cancel the result
// carries.
func (dgm *DirectGRPCSubscriptionManager) openStreamOn(
	ctx context.Context,
	attemptCtx context.Context,
	clientKey string,
	endpoint *common.NodeUrl,
	methodPath string,
	requestData []byte,
	streamCtx context.Context,
) (opened grpcStreamOpen, err error) {
	// From here on the request goes to the endpoint: its pool dials it, reflection asks it for the
	// method, and the stream opens on it.
	sentAt := time.Now()
	defer func() {
		chainlib.SubscriptionUpstreamFrom(ctx).Sent(dgm.endpointNames.name(endpoint.Url), sentAt, time.Since(sentAt), err)
	}()
	// Runs ahead of the record above. relay_end names the endpoint by provider, so the reason, which
	// it records and the listener logs, carries the node's address as [address].
	defer func() { err = common.WithoutNodeAddress(err, endpoint.Url) }()

	// Get or create pool
	pool, err := dgm.getOrCreatePool(endpoint)
	if err != nil {
		return grpcStreamOpen{}, fmt.Errorf("failed to get pool: %w", err)
	}

	// One budget for reaching the endpoint, the pool's connect timeout: the dial, which the
	// timeout bounds from the dial's start, and then the method's definition, which for a service
	// not yet described costs a reflection lookup at the node and gets what the dial left. The
	// stream itself opens without waiting on the node's answer. A lookup the budget cuts goes on
	// for the resolver, as it does past any caller, and its answer is cached for the next client.
	deadline := time.Now().Add(pool.connectTimeout)

	// Get a connection, with this stream's slot counted on it already (see
	// ReserveConnectionForStream); every failure below releases the slot. While another
	// endpoint is left, a dial this needs gives up on its first failed connection attempt, so
	// a node that refuses costs the walk one attempt, not the connect timeout (attemptCtx).
	conn, err := pool.ReserveConnectionForStream(attemptCtx)
	if err != nil {
		return grpcStreamOpen{}, attemptNotSent(fmt.Errorf("failed to get connection: %w", err))
	}

	// Connection established — pin client to this endpoint for future
	// subscriptions. Mirrors DirectWSSubscriptionManager.startUpstreamSubscription
	// (Epoch is unused for direct RPC — there's no provider rotation).
	// A replacement opened in the background has no client to pin (clientKey "").
	if clientKey != "" {
		dgm.stickyStore.Set(clientKey, &routersession.StickySession{
			Provider: endpoint.Url,
			Epoch:    0,
		})
	}

	// Parse service and method
	svc, methodName := rpcInterfaceMessages.ParseSymbol(methodPath)

	// Get method descriptor
	lookupCtx, cancelLookup := context.WithDeadline(ctx, deadline)
	methodDesc, err := conn.GetMethodDescriptor(lookupCtx, svc, methodName)
	cancelLookup()
	if err != nil {
		pool.NotifyStreamRemoved(conn)
		return grpcStreamOpen{}, fmt.Errorf("failed to get method descriptor: %w", err)
	}

	// Verify it's a server-streaming method
	if !methodDesc.IsServerStreaming() {
		pool.NotifyStreamRemoved(conn)
		return grpcStreamOpen{}, fmt.Errorf("%w: %s", chainlib.ErrSubscriptionMethodNotServerStreaming, methodPath)
	}

	// The subscription context is rooted in the manager, NOT in ctx. conn.NewStream
	// binds the upstream stream's whole life to the context it was created with, and
	// with sharing enabled later clients join this same stream — so rooting it in the
	// creating client's request context meant the first client to disconnect killed
	// the stream for every joiner. Rooted here, only the subscription's own teardown
	// ends it: the last client leaving (removeClientFromSubscription) or Stop.
	// A moved stream lives in its subscription's context, as a restored one does, so the
	// subscription's teardown ends it.
	subCtx, subCancel := streamCtx, context.CancelFunc(nil)
	if subCtx == nil {
		subCtx, subCancel = context.WithCancel(dgm.ctx)
	}

	// Create the upstream stream
	stream, err := dgm.createUpstreamStream(subCtx, conn.GetConn(), methodPath, requestData, methodDesc)
	if err != nil {
		// A refusal of the router (PERMISSION_DENIED, UNAUTHENTICATED) is the listener's refusal
		// path's to count and probe (MAG-6269).
		dgm.observeRefusal(endpoint.Url, err)
		if subCancel != nil {
			subCancel()
		}
		pool.NotifyStreamRemoved(conn)
		return grpcStreamOpen{}, fmt.Errorf("failed to create stream: %w", err)
	}
	return grpcStreamOpen{pool: pool, conn: conn, methodDesc: methodDesc, stream: stream, ctx: subCtx, cancel: subCancel}, nil
}

// newActiveSubscription is the record of a stream an attempt just opened (opened) on endpoint,
// with no client attached yet. The caller attaches the client that opened it, if any, and
// registers it (registerSubscriptionLocked).
func (dgm *DirectGRPCSubscriptionManager) newActiveSubscription(endpoint *common.NodeUrl, methodPath, apiName string, requestData []byte, collectionHeaders []*spectypes.Header, opened grpcStreamOpen, routerSubID string) *grpcActiveSubscription {
	return &grpcActiveSubscription{
		upstreamPool:         opened.pool,
		upstreamConnection:   opened.conn,
		upstreamStream:       opened.stream,
		methodDescriptor:     opened.methodDesc,
		endpointURL:          endpoint.Url,
		routerSubscriptionID: routerSubID,
		// hashedParams and paramsHash are set when the subscription is published, by
		// registerSubscriptionLocked, which is what chooses its key.
		clientRouterIDs:   map[string]string{},
		connectedClients:  map[string]*common.SafeChannelSender[*pairingtypes.RelayReply]{},
		methodPath:        methodPath,
		requestParams:     requestData,
		apiName:           apiName,
		collectionHeaders: collectionHeaders,
		ctx:               opened.ctx,
		cancel:            opened.cancel,
		closeSubChan:      make(chan struct{}),
	}
}

// createUpstreamStream creates a gRPC client stream for server-streaming RPC
func (dgm *DirectGRPCSubscriptionManager) createUpstreamStream(
	ctx context.Context,
	conn *grpc.ClientConn,
	methodPath string,
	requestData []byte,
	methodDesc *desc.MethodDescriptor,
) (grpc.ClientStream, error) {
	// Create stream descriptor
	streamDesc := &grpc.StreamDesc{
		StreamName:    methodPath,
		ServerStreams: true,
		ClientStreams: false,
	}

	// dynamic.NewMessage, not the message factory: the factory consults the known-type
	// registry and hands back a linked Go type whenever one is registered for this
	// message name, which the JSON branch below then had to reject outright. Chains
	// whose types happen to be linked into the router (anything cosmos-shaped) took
	// that path. A dynamic message parses both encodings for every method.
	inputMsg := dynamic.NewMessage(methodDesc.GetInputType())

	if len(requestData) > 0 {
		// Detect format and parse request data. A request the method's input message does not read
		// is the client's to fix, and the client is told so (chainlib.grpcSubscriptionStartReply).
		// A JSON field the input message does not have is skipped, as the single-reply path's
		// conversion skips it (routersession parseInputMessage), so a body that path accepts is not
		// refused here. The parser's error is kept as text only, so errors.Is finds no transport
		// sentinel in it, and relay_end reads the refusal by its type, never by those words.
		//
		// Read before the stream is opened, so a request the router refuses never reaches the node:
		// not even the call's headers, which a stream opened and then closed without its message
		// would send.
		if requestData[0] == '{' || requestData[0] == '[' {
			if err := inputMsg.UnmarshalJSONPB(&jsonpb.Unmarshaler{AllowUnknownFields: true}, requestData); err != nil {
				return nil, fmt.Errorf("failed to parse JSON request: %w: %v", chainlib.ErrSubscriptionRequestNotValidJSON, err)
			}
		} else {
			// Binary proto input, decoded with the method's definition before it is sent. That
			// decoder is stricter than the listener's check of the wire format, so its refusal is
			// told as such, with its reason kept as text for the log and relay_end.
			if err := proto.Unmarshal(requestData, inputMsg); err != nil {
				return nil, fmt.Errorf("failed to parse proto request: %w: %v", chainlib.ErrSubscriptionRequestDoesNotDecode, err)
			}
		}
	}

	// Create the stream
	stream, err := conn.NewStream(ctx, streamDesc, "/"+methodPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create stream: %w", err)
	}

	// Send unconditionally, INCLUDING when the request is empty. A server-streaming
	// call owes the server exactly one request message before half-closing, and an
	// all-default request marshals to zero bytes — which is a valid message, not an
	// absent one. Sending only when requestData was non-empty meant the most ordinary
	// call there is (`SubscribeCheckpoints` with no options) half-closed without ever
	// sending anything, and the upstream failed the whole stream with
	// "Internal: Missing request message".
	if err := stream.SendMsg(inputMsg); err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}

	// Close send direction (server-streaming is receive-only after the initial request)
	if err := stream.CloseSend(); err != nil {
		return nil, fmt.Errorf("failed to close send: %w", err)
	}

	return stream, nil
}

// listenForUpstreamMessages listens for messages from upstream gRPC stream.
//
// On an upstream error, ownership of the subscription transfers to
// handleUpstreamDisconnect, which restores it in place or releases it, or, for a stream the
// node ended before its first message, to moveRefusedStream, which moves it to the next
// endpoint of its walk or hands it on as below. Cleanup must not also run here: it closes
// every client channel and nils connectedClients, so a successful restoration would route
// into nobody and leak the new stream (MAG-2540). Once reconnectInFlight is set, the
// goroutine it went to owns cleanup on every failure path — the same contract
// DirectWSSubscriptionManager documents.
func (dgm *DirectGRPCSubscriptionManager) listenForUpstreamMessages(
	ctx context.Context,
	hashedParams string,
	activeSub *grpcActiveSubscription,
) {
	reconnectInFlight := false
	defer func() {
		if !reconnectInFlight {
			dgm.cleanupSubscription(hashedParams, activeSub)
		}
	}()

	msgFactory := dynamic.NewMessageFactoryWithDefaults()
	answered := false
	// The listener owns the stream, so it reads endpointURL unlocked; a stream moved to another
	// endpoint or restored gets a listener of its own.
	provider := dgm.endpointNames.name(activeSub.endpointURL)

	for {
		select {
		case <-ctx.Done():
			return
		case <-activeSub.closeSubChan:
			return
		default:
			// Create fresh message for each receive
			outputMsg := msgFactory.NewMessage(activeSub.methodDescriptor.GetOutputType())

			// Receive next message
			err := activeSub.upstreamStream.RecvMsg(outputMsg)
			if err == io.EOF {
				utils.FormatInfo("DirectGRPC: stream ended normally",
					utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
				)
				dgm.noteEndedReplacement(activeSub, nil)
				activeSub.endsFor(subscriptionEndUpstreamEnded)
				return
			}
			if err != nil {
				// The subscription's own context ended (its last client left, or the router
				// is stopping) and took the stream with it: that is the subscription closing,
				// not the upstream failing, so there is nothing to restore.
				if ctx.Err() != nil {
					return
				}
				// A rate limit holds the endpoint off, whether the subscription then ends, moves
				// or is restored. Selection only reads hold-offs, so without one a client that
				// resubscribes on the Unavailable it gets goes straight back to this endpoint.
				dgm.noteStreamRateLimit(activeSub.endpointURL, err, activeSub.upstreamStream.Trailer())
				// PERMISSION_DENIED or UNAUTHENTICATED is a refusal of the router, which the
				// listener's refusal path counts and probes (rulebook Part I R-I; MAG-6269).
				dgm.observeRefusal(activeSub.endpointURL, err)
				dgm.noteEndedReplacement(activeSub, err)
				// A stream the node ended with a status before its first message is the walk's
				// attempt on this endpoint failing: the walk that placed it, which the stream's
				// first message ends, goes on to the next endpoint, as it would have past a failed
				// dial, where its reading of the status allows. Not once the stream has stayed up
				// for restoreStableAfter: the node accepted it, and a quiet feed can go minutes
				// without a message, so its end is the stream failing after it opened, which a
				// restore is for, as a restored stream's is (handleUpstreamDisconnect).
				walk := activeSub.walk
				activeSub.walk = nil
				if walk != nil && time.Since(walk.opened) < dgm.restoreStableAfter && streamEndIsAttemptFailure(err) {
					reconnectInFlight = true
					go dgm.moveRefusedStream(ctx, hashedParams, activeSub, walk, err)
					return
				}
				reconnectInFlight = dgm.endOrRestore(ctx, hashedParams, activeSub, err)
				return
			}

			// Once per message the node sent, before the fan-out to the clients.
			if dgm.metricsManager != nil {
				dgm.metricsManager.CountUpstreamSubscriptionNotification(dgm.chainID, dgm.apiInterface, provider)
			}

			// The endpoint answered this stream, so a rate-limit hold-off standing for it is
			// stale, and so is one for replacements, and the walk that placed it is over. Once
			// per stream: a restore starts a new listener. The open of a stream waits on no
			// answer from the node, so this first message, not the open, is the url answering
			// (MAG-6553): a stream that opened and sent nothing clears nothing.
			if !answered {
				answered = true
				activeSub.walk = nil
				activeSub.replacementOpened = time.Time{}
				dgm.rateLimitHoldoff.RecordAnswer(activeSub.endpointURL, activeSub.endpointURL)
				dgm.replacementAnswered(activeSub.endpointURL, activeSub.feed())
			}

			// Marshal to bytes
			msgBytes, err := proto.Marshal(outputMsg)
			if err != nil {
				utils.FormatWarning("DirectGRPC: failed to marshal message", err)
				continue
			}

			// Route to all clients
			dgm.routeMessageToClients(activeSub, msgBytes)
		}
	}
}

// noteEndedReplacement notes that the node ended activeSub's stream with err, nil for OK. For a
// replacement opened in the background (replaceInBackground) that the node had not answered, that is
// the replacement's attempt failing, as a refused dial or a refused WebSocket subscribe is: the stream
// opened without the node's answer, so the open said nothing about the url (MAG-6553). The url is held
// off for replacements of the feeds the end speaks for (refusedFeeds). It does nothing for any other
// stream, nor for a replacement the node accepted: its first message came, or, on a quiet feed, it
// stayed up for restoreStableAfter.
//
// Whatever the node ended the stream with, OK and CANCELLED included: the feed is live on another
// node, and this one served none of it. streamEndIsAttemptFailure leaves those two out because it
// answers another question, whether a client's request goes on to the next node and this one is
// charged for it. A CANCELLED here is the node's, or a proxy's before it: the listener returns first
// when the subscription's own context ended, and the router closes no connection that carries a stream.
//
// The replacement is still restored where any stream is (endOrRestore), even with no client on it. The
// first message of a stream a restore opens clears the hold-off, so a node that failed for a moment
// takes replacements again at once.
func (dgm *DirectGRPCSubscriptionManager) noteEndedReplacement(activeSub *grpcActiveSubscription, err error) {
	opened := activeSub.replacementOpened
	activeSub.replacementOpened = time.Time{}
	if opened.IsZero() || time.Since(opened) >= dgm.restoreStableAfter {
		return
	}
	dgm.holdOffReplacements(activeSub.endpointURL, refusedFeeds(activeSub.feed(), err))
}

// refusedFeeds is which feeds the end of a replacement speaks for, the ones its node is sent no
// replacement of for a while: the node ended a replacement of feed with err, nil for OK, before its
// first message. The parts it leaves empty stand for any:
//
//   - feed alone, when the node refused what the request asks for, or closed the stream without a word
//     (OK, CANCELLED): it may serve the others. Held off for them too, for as long as clients of the
//     refused feed keep arriving, the url would take none of them, and they would stay on the url out
//     of rotation beside a node that serves them (MAG-6835).
//   - every feed of its method, when the node does not offer the method (UNIMPLEMENTED).
//   - every feed otherwise: the node failed, or refused the router (its credentials, its quota). It
//     would do the same to the next feed, whose clients would be ended for it (MAG-5868).
func refusedFeeds(feed subscriptionFeed, err error) subscriptionFeed {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.OutOfRange, codes.AlreadyExists, codes.FailedPrecondition,
		codes.OK, codes.Canceled:
		return feed
	case codes.Unimplemented:
		return subscriptionFeed{method: feed.method}
	default:
		return subscriptionFeed{}
	}
}

// failedOpenFeeds is refusedFeeds for a replacement of feed that failed with err before its stream
// opened (openStreamOn). The node's status is not in it yet:
//
//   - feed alone, when the method's definition does not read its request: it may read the others'.
//   - every feed of its method, when the router got no definition of the method, the node having
//     answered that it has none, or that it serves no reflection, or got one that does not stream. The
//     url may still open a method whose definition the router holds.
//   - every feed otherwise: the node was not reached, or the lookup failed or was refused.
func failedOpenFeeds(feed subscriptionFeed, err error) subscriptionFeed {
	switch {
	case errors.Is(err, chainlib.ErrSubscriptionRequestNotValidJSON), errors.Is(err, chainlib.ErrSubscriptionRequestDoesNotDecode):
		return feed
	case errors.Is(err, chainlib.ErrSubscriptionMethodNotServerStreaming), routersession.NodeGivesNoDefinition(err):
		return subscriptionFeed{method: feed.method}
	default:
		return subscriptionFeed{}
	}
}

// SetRefusalObserver gives the manager what reads its stream errors for a refusal of the router.
func (dgm *DirectGRPCSubscriptionManager) SetRefusalObserver(observer subscriptionRefusalObserver) {
	if observer == nil {
		dgm.refusalObserver.Store(nil)
		return
	}
	dgm.refusalObserver.Store(&observer)
}

// observeRefusal hands a stream error of endpointURL to the refusal observer.
func (dgm *DirectGRPCSubscriptionManager) observeRefusal(endpointURL string, err error) {
	if observer := dgm.refusalObserver.Load(); observer != nil {
		(*observer)(endpointURL, err)
	}
}

// endOrRestore handles err, the error activeSub's stream ended with, that moves the subscription to
// no other endpoint. A refusal is the upstream's answer to this request or to the router's
// credentials, and a restore would only send the same request again: the subscription ends with it,
// and endOrRestore returns false, leaving the cleanup to its caller. Any other error hands the
// subscription to a restore (handleUpstreamDisconnect), which then owns its cleanup, and endOrRestore
// returns true.
func (dgm *DirectGRPCSubscriptionManager) endOrRestore(ctx context.Context, hashedParams string, activeSub *grpcActiveSubscription, err error) (handedOff bool) {
	if reason, refused := upstreamRefusal(err); refused {
		utils.FormatWarning("DirectGRPC: upstream refused the subscription, ending it",
			dgm.endpointNames.namedError(err, activeSub.endpointURL),
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
		// The stream has ended, so its header block, if the node sent one before the status, is
		// read without waiting.
		header, _ := activeSub.upstreamStream.Header()
		activeSub.giveUp(dgm.withNodeTrailer(reason, activeSub, header, activeSub.upstreamStream.Trailer()))
		activeSub.endsFor(subscriptionEndUpstreamEnded)
		return false
	}
	utils.FormatWarning("DirectGRPC: stream error",
		dgm.endpointNames.namedError(err, activeSub.endpointURL),
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)
	// Hand ownership of this subscription to the reconnect goroutine — including
	// responsibility for cleanup if restoration fails.
	go dgm.handleUpstreamDisconnect(ctx, hashedParams, activeSub)
	return true
}

// streamEndIsAttemptFailure reports whether err, the status a node ended a new subscription's
// stream with before its first message, is that attempt failing on this endpoint: any status the
// node sent but OK and CANCELLED. Whether another endpoint may serve the request is the walk's own
// reading of the status (nextAfterFailure, everyEndpointWouldRefuse), the error registry's, as on
// an HTTP relay's retries:
//   - a status the registry rates non-retryable (INVALID_ARGUMENT, ABORTED) ends the walk;
//   - a refusal of the router's credentials or quota (PERMISSION_DENIED, UNAUTHENTICATED,
//     RESOURCE_EXHAUSTED) and the endpoint's own failure (UNAVAILABLE, INTERNAL, DEADLINE_EXCEEDED)
//     move on;
//   - so does the node's claim about itself or its data, uncharged: NOT_FOUND and OUT_OF_RANGE
//     (data this node does not hold), UNIMPLEMENTED (a method this node does not offer),
//     FAILED_PRECONDITION and ALREADY_EXISTS, which the registry rates retryable.
//
// When the walk ends there, the client's stream ends with the node's status, or is restored, as
// before (endOrRestore).
func streamEndIsAttemptFailure(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.OK, codes.Canceled:
		return false
	default:
		return true
	}
}

// moveRefusedStream goes on with the walk that placed activeSub's stream (subscribeWalk), which the
// node at activeSub's endpoint ended with refusal before its first message
// (streamEndIsAttemptFailure). The clients attached so far got the stream's acknowledgement and
// nothing else, so the subscription moves to the next endpoint the walk tries as if it had opened
// there, within what is left of the walk's retry limit: the new stream replaces the refused one under
// the same subscription. The refusal is charged to the endpoint as an HTTP relay's would be
// (noteRefusedStream). When the walk ends there, no endpoint left takes the stream, or the walk
// reaches a url that already holds a live stream for these params (a replacement opened in the
// background, or a displaced stream: a second one there would be a second stream on one node for one
// feed, as createNewSubscription says), the subscription is handled as the refusal is without a
// walk: ended with it, or restored (endOrRestore).
//
// It owns the subscription's cleanup: the listener handed it over (listenForUpstreamMessages). Once
// the stream is replaced, the new listener owns it.
func (dgm *DirectGRPCSubscriptionManager) moveRefusedStream(
	ctx context.Context,
	hashedParams string,
	activeSub *grpcActiveSubscription,
	walk *grpcStreamWalk,
	refusal error,
) {
	refusedURL := activeSub.endpointURL
	dgm.noteRefusedStream(refusedURL, refusal)

	moved := false
	defer func() {
		if moved {
			return
		}
		// The subscription's own context ended (its last client left, or the router is stopping):
		// nothing to end it with or restore.
		if ctx.Err() != nil || !dgm.endOrRestore(ctx, hashedParams, activeSub, refusal) {
			dgm.cleanupSubscription(hashedParams, activeSub)
		}
	}()

	// A subscription whose context ended is served by no endpoint, and the next one would be
	// charged with a failure it did not cause (continueSubscribeWalk reads it the same way).
	if ctx.Err() != nil {
		return
	}
	next := dgm.nextAfterFailure(ctx, walk.clientKey, activeSub.apiName, walk.isWrite, walk.walk, dgm.retryLimit(), refusedURL, refusal)
	if next == nil {
		return
	}
	// The new stream lives in the subscription's context, as a restored one does, so the
	// subscription's teardown ends it. Nothing is recorded on a request: the one that opened the
	// subscription has its record already. The attempts make no endpoint a client's affinity: on
	// gRPC each stream is its own client, which this subscription already serves.
	var opened grpcStreamOpen
	liveOnURL := false
	endpoint, err := dgm.continueSubscribeWalk(ctx, walk.clientKey, activeSub.apiName, next, walk.isWrite, walk.walk, func(attemptCtx context.Context, endpoint *common.NodeUrl) (attemptErr error) {
		if dgm.liveStreamIsOn(activeSub.paramsHash, endpoint.Url) {
			liveOnURL = true
			return nil
		}
		opened, attemptErr = dgm.openStreamOn(ctx, attemptCtx, "", endpoint, activeSub.methodPath, activeSub.requestParams, activeSub.ctx)
		return attemptErr
	})
	if err != nil {
		utils.FormatWarning("DirectGRPC: no endpoint took the refused subscription's stream",
			dgm.endpointNames.namedError(err, refusedURL),
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		)
		return
	}
	if liveOnURL {
		utils.FormatInfo("DirectGRPC: the refused subscription's next endpoint holds a live stream for its params; not moving it",
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			utils.LogAttr("refused", dgm.endpointNames.logName(refusedURL)),
		)
		return
	}

	// Replace the refused stream, unless cleanup got there first. cleanupSubscription latches
	// cleanedUp before it reads the connection and its pool under the subscription's lock, so either
	// it releases what is installed here, or it released the refused stream's and this releases the
	// new slot. The url is written under the manager's lock too: selection's join questions read it
	// under that lock alone (grpcEndpointURLOf).
	dgm.lock.Lock()
	activeSub.lock.Lock()
	if activeSub.cleanedUp.Load() {
		activeSub.lock.Unlock()
		dgm.lock.Unlock()
		opened.pool.NotifyStreamRemoved(opened.conn)
		return
	}
	oldPool, oldConn := activeSub.upstreamPool, activeSub.upstreamConnection
	activeSub.upstreamPool = opened.pool
	activeSub.upstreamConnection = opened.conn
	activeSub.upstreamStream = opened.stream
	activeSub.methodDescriptor = opened.methodDesc
	activeSub.endpointURL = endpoint.Url
	activeSub.upstreamCount.moveLocked(dgm.metricsManager, dgm.chainID, dgm.apiInterface, dgm.endpointNames.name(endpoint.Url))
	walk.opened = time.Now()
	activeSub.walk = walk
	activeSub.lock.Unlock()
	dgm.lock.Unlock()

	// The refused stream has ended; its slot goes back to its own pool.
	if oldConn != nil {
		oldPool.NotifyStreamRemoved(oldConn)
	}
	utils.FormatInfo("DirectGRPC: refused subscription moved to the next endpoint",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
		utils.LogAttr("refused", dgm.endpointNames.logName(refusedURL)),
		utils.LogAttr("endpoint", dgm.endpointNames.logName(endpoint.Url)),
	)
	moved = true
	go dgm.listenForUpstreamMessages(activeSub.ctx, hashedParams, activeSub)
}

// noteRefusedStream charges url with refusal, the status its node ended a new subscription's
// stream with before its first message, as an HTTP relay's node error is charged: the optimizer is
// told of a failure only when the error registry puts the endpoint at fault (UNAVAILABLE, INTERNAL,
// DEADLINE_EXCEEDED). A refusal of the router's credentials is not scored, and a rate limit is
// held off instead (noteStreamRateLimit, which the listener ran).
func (dgm *DirectGRPCSubscriptionManager) noteRefusedStream(url string, refusal error) {
	if dgm.optimizer == nil {
		return
	}
	if verdict, answered := dgm.nodeAnswerVerdict(refusal); answered && verdict.IsNodeAtFault && !verdict.IsRateLimited {
		dgm.optimizer.AppendRelayFailure(url)
	}
}

// upstreamRefusal reports whether a stream error is the upstream refusing the subscription,
// which a restore would only repeat, and the status its clients' streams end with.
//
// An error about the request itself (InvalidArgument, NotFound, OutOfRange, AlreadyExists,
// FailedPrecondition, Unimplemented) passes through with the upstream's code, message and details
// (routersession.ClientStatus: the secrets withheld, as on a unary call, MAG-5129): the client sent
// that request and can fix it, or retry on what the details say (an ErrorInfo reason). An error
// about the router's own credentials or quota (PermissionDenied, Unauthenticated, ResourceExhausted)
// ends the client's stream with Unavailable instead: the client can do nothing about it, and the
// upstream's text can describe the router's key. This is main's handling, kept until streams have
// rules of their own; a single-reply call passes all three on as the node sent them, the router's
// credentials and the account its details name withheld (MAG-5129). Any other error is not a
// refusal and goes to a restore.
func upstreamRefusal(err error) (error, bool) {
	st, ok := status.FromError(err)
	if !ok {
		return nil, false
	}
	switch st.Code() {
	case codes.InvalidArgument, codes.NotFound, codes.OutOfRange, codes.AlreadyExists,
		codes.FailedPrecondition, codes.Unimplemented:
		return routersession.ClientStatus(st).Err(), true
	case codes.PermissionDenied, codes.Unauthenticated, codes.ResourceExhausted:
		return errUpstreamRefused, true
	default:
		return nil, false
	}
}

// withNodeTrailer is reason, the status upstreamRefusal ends the clients' streams with, carrying the
// node's metadata to go back as the stream's trailers, as a single-reply call's error carries the
// node's headers and trailers (MAG-5853): the header block the node sent ahead of the status, if any,
// and its trailer. Each is taken without grpc-status-details-bin, whose details are in the status
// masked (routersession.WithoutStatusDetails), and filtered as a single-reply call's node metadata is
// (common.FilterUpstreamReplyMetadata), by the interface's reply directives and the method's
// collection's; what passes of the header goes first, as the listener joins a single-reply call's.
// A refusal the clients are not told as the node wrote it (errUpstreamRefused, the router's own
// credentials or quota) carries none of the node's metadata. reason is returned as it is when nothing
// passes.
func (dgm *DirectGRPCSubscriptionManager) withNodeTrailer(reason error, activeSub *grpcActiveSubscription, header, trailer metadata.MD) error {
	if errors.Is(reason, errUpstreamRefused) || (len(header) == 0 && len(trailer) == 0) {
		return reason
	}
	var interfaceDirectives []*spectypes.Header
	if dgm.replyHeaderDirectives != nil {
		interfaceDirectives = dgm.replyHeaderDirectives()
	}
	passed := func(md metadata.MD) []pairingtypes.Metadata {
		if len(md) == 0 {
			return nil
		}
		return common.FilterUpstreamReplyMetadata(convertHTTPHeadersToMetadata(routersession.WithoutStatusDetails(md)), interfaceDirectives, activeSub.collectionHeaders)
	}
	keptHeader, keptTrailer := passed(header), passed(trailer)
	if len(keptHeader) == 0 && len(keptTrailer) == 0 {
		return reason
	}
	return streamEndWithTrailer{error: reason, trailer: metadata.Join(chainlib.GRPCReplyMetadata(keptHeader), chainlib.GRPCReplyMetadata(keptTrailer))}
}

// streamEndWithTrailer is a status a client's stream ends with and the trailer that goes with it
// (grpcproxy.StreamEndTrailer). The status reads through it: it is the status's gRPC status.
type streamEndWithTrailer struct {
	error
	trailer metadata.MD
}

func (e streamEndWithTrailer) Unwrap() error                 { return e.error }
func (e streamEndWithTrailer) GRPCStatus() *status.Status    { return status.Convert(e.error) }
func (e streamEndWithTrailer) StreamEndTrailer() metadata.MD { return e.trailer }

// noteStreamRateLimit holds endpointURL off when a stream error is the upstream refusing the
// router for rate. It is recognised as on every gRPC path (common.RateLimitFromGRPC): a known
// rate-limit text in the message, or RESOURCE_EXHAUSTED with a retry delay in the stream's
// trailer. A bare RESOURCE_EXHAUSTED still ends the subscription (upstreamRefusal) but holds
// nothing off, because grpc-go mints the same code for an oversized message. Keyed by the URL
// alone, as on the WS path: no provider name exists here.
func (dgm *DirectGRPCSubscriptionManager) noteStreamRateLimit(endpointURL string, err error, trailer metadata.MD) {
	st, ok := status.FromError(err)
	if !ok {
		return
	}
	retryAfter, limited := common.RateLimitFromGRPC(uint32(st.Code()), st.Message(), trailer)
	if !limited {
		return
	}
	heldFor := dgm.rateLimitHoldoff.RecordRateLimit(endpointURL, endpointURL, retryAfter)
	utils.FormatDebug("DirectGRPC: stream rate-limited by upstream, holding endpoint off",
		utils.LogAttr("endpoint", dgm.endpointNames.logName(endpointURL)),
		utils.LogAttr("holdoff", heldFor.String()),
	)
}

// routeMessageToClients routes upstream message to all connected clients
func (dgm *DirectGRPCSubscriptionManager) routeMessageToClients(
	activeSub *grpcActiveSubscription,
	msgData []byte,
) {
	type clientInfo struct {
		sender   *common.SafeChannelSender[*pairingtypes.RelayReply]
		routerID string
		record   *subscriptionClient // nil for a client attached without one
	}
	activeSub.lock.RLock()
	clients := make(map[string]clientInfo)
	for clientKey, sender := range activeSub.connectedClients {
		routerID := activeSub.clientRouterIDs[clientKey]
		clients[clientKey] = clientInfo{sender: sender, routerID: routerID, record: activeSub.clientRecords[clientKey]}
	}
	activeSub.lock.RUnlock()

	seqNum := activeSub.messageSeq.Add(1)

	for clientKey, info := range clients {
		reply := &pairingtypes.RelayReply{
			Data: msgData,
			Metadata: []pairingtypes.Metadata{
				{Name: MetadataGRPCSubscriptionID, Value: info.routerID},
				{Name: MetadataGRPCStreamSeq, Value: fmt.Sprintf("%d", seqNum)},
			},
		}
		// TrySendClosed is a client leaving by another path: its stream ended and the listener's
		// UnsubscribeAll is on the way. Only a full channel is a client that did not keep up.
		switch info.sender.SendWithin(reply, subscriptionClientSendGrace) {
		case common.TrySendFull:
			dgm.dropSlowClient(activeSub, clientKey)
		case common.TrySendDelivered:
			if info.record != nil {
				info.record.pushes.Add(1)
			}
		}
	}
}

// dropSlowClient ends the stream of a client whose reply channel is full: it has fallen
// subscriptionClientReplyBuffer pushes behind and freed no room within
// subscriptionClientSendGrace. The client's stream ends with errSlowConsumer rather than losing
// the push silently, and the fan-out waited for it once, for the grace, rather than on every push.
// The drop is counted, and the subscription is torn down when this was its last client.
func (dgm *DirectGRPCSubscriptionManager) dropSlowClient(activeSub *grpcActiveSubscription, clientKey string) {
	activeSub.lock.RLock()
	_, attached := activeSub.connectedClients[clientKey]
	activeSub.lock.RUnlock()
	if !attached {
		return
	}
	dgm.endErrors.Store(clientKey, errSlowConsumer)
	if dgm.metricsManager != nil {
		dgm.metricsManager.SetSubscriptionClientDroppedMetric(dgm.chainID, dgm.apiInterface)
	}
	utils.FormatWarning("DirectGRPC: client is not keeping up with its subscription, ending its stream", nil,
		utils.LogAttr("clientKey", clientKey),
		utils.LogAttr("hashedParams", utils.ToHexString(activeSub.hashedParams)),
		utils.LogAttr("pushesBehind", subscriptionClientReplyBuffer),
	)
	_ = dgm.removeClientFromSubscription(activeSub, activeSub.hashedParams, clientKey, subscriptionEndClientTooSlow)
}

// handleUpstreamDisconnect handles upstream stream disconnection
func (dgm *DirectGRPCSubscriptionManager) handleUpstreamDisconnect(
	ctx context.Context,
	hashedParams string,
	activeSub *grpcActiveSubscription,
) {
	// Prevent concurrent restoration.
	//
	// Returning here without cleanup is correct: another handleUpstreamDisconnect holds
	// the latch and owns cleanup for this subscription, so tearing down here would kill a
	// restoration still in progress. That is only true because the latch is released
	// before the restarted listener is spawned (see the end of this function) — if it
	// outlived the hand-off, a handler spawned by that listener would lose the CAS and
	// return, leaving the subscription registered with no listener, nobody reconnecting,
	// and an uncancelled ctx that keeps the stale sweep from collecting it.
	if !activeSub.restoring.CompareAndSwap(false, true) {
		return
	}
	defer activeSub.restoring.Store(false)

	// Cleanup ownership, expressed once rather than at each early return. The listener
	// that handed off skipped its own deferred cleanup, so every way out of this
	// function short of a completed restoration must release the subscription — and a
	// failure path added later gets that for free instead of having to remember it.
	// cleanupSubscription cancels, so the failure paths below do not.
	// A failure on any path below gives the subscription up, so its clients' streams end
	// with Unavailable rather than OK. A reason recorded earlier wins.
	restored := false
	defer func() {
		if !restored {
			activeSub.giveUp(errSubscriptionLost)
			activeSub.endsFor(subscriptionEndUpstreamLost)
			dgm.cleanupSubscription(hashedParams, activeSub)
		}
	}()

	// Bound the restores. A restored stream that stayed up for restoreStableAfter was
	// progress, even on a quiet subscription that delivered nothing since; only restored
	// streams that keep failing sooner add up, whether or not they delivered first.
	if last := activeSub.lastRestoredAt.Load(); last != 0 && time.Since(time.Unix(0, last)) >= dgm.restoreStableAfter {
		activeSub.restoresWithoutProgress.Store(0)
	}
	if attempt := activeSub.restoresWithoutProgress.Add(1); attempt > dgm.maxRestoresWithoutProgress {
		utils.FormatWarning("DirectGRPC: subscription keeps failing, giving it up", nil,
			utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
			utils.LogAttr("restoresWithoutProgress", attempt-1),
		)
		return
	}

	utils.FormatInfo("DirectGRPC: attempting to restore subscription",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)

	// Reconnect pool. A caller that finds another subscription's reconnect in flight
	// waits for it and gets its outcome.
	if err := activeSub.upstreamPool.ReconnectWithBackoff(ctx); err != nil {
		utils.FormatWarning("DirectGRPC: failed to reconnect", dgm.endpointNames.namedError(err, activeSub.endpointURL))
		return
	}

	// Get a connection with this stream's slot counted on it already, so releasing the
	// old connection below cannot scale the new one down as unused.
	newConn, err := activeSub.upstreamPool.ReserveConnectionForStream(ctx)
	if err != nil {
		utils.FormatWarning("DirectGRPC: failed to get new connection", dgm.endpointNames.namedError(err, activeSub.endpointURL))
		return
	}

	// Create new stream
	newStream, err := dgm.createUpstreamStream(
		ctx,
		newConn.GetConn(),
		activeSub.methodPath,
		activeSub.requestParams,
		activeSub.methodDescriptor,
	)
	if err != nil {
		activeSub.upstreamPool.NotifyStreamRemoved(newConn)
		utils.FormatWarning("DirectGRPC: failed to create new stream", dgm.endpointNames.namedError(err, activeSub.endpointURL))
		return
	}

	// Update subscription, unless cleanup got there first. cleanupSubscription latches
	// cleanedUp before it reads upstreamConnection under this lock, so either it releases
	// the connection installed here, or it already released the old one and this restore
	// releases only the slot it reserved.
	activeSub.lock.Lock()
	if activeSub.cleanedUp.Load() {
		activeSub.lock.Unlock()
		activeSub.upstreamPool.NotifyStreamRemoved(newConn)
		return
	}
	oldConn := activeSub.upstreamConnection
	activeSub.upstreamConnection = newConn
	activeSub.upstreamStream = newStream
	activeSub.lock.Unlock()

	// Release the old connection's slot. The new one is counted already.
	if oldConn != nil {
		activeSub.upstreamPool.NotifyStreamRemoved(oldConn)
	}
	activeSub.lastRestoredAt.Store(time.Now().UnixNano())

	utils.FormatInfo("DirectGRPC: subscription restored",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)

	// Restoration completed — the new listener now owns this subscription's lifecycle,
	// so the cleanup defer above must stand down.
	restored = true

	// Release the latch BEFORE the hand-off, not on the way out via defer: if the new
	// listener errors immediately, its handler has to win the CAS. The trailing defer
	// is then a no-op.
	activeSub.restoring.Store(false)

	// Restart listener
	go dgm.listenForUpstreamMessages(activeSub.ctx, hashedParams, activeSub)
}

// cleanupSubscription releases a subscription: cancels it, closes every client channel,
// deregisters it, returns the stream slot to the pool and drops the per-client tracking
// and ID mappings.
//
// Two guards, answering two different questions (MAG-2540):
//
//   - cleanedUp makes the release run exactly once per subscription. Guarding on the map
//     entry instead would fix the counter and create a leak: a caller arriving after the
//     entry is gone would skip closing the client channels too.
//   - The map entry is only removed when this is still the registered subscription.
//     hashedParams is deterministic — a client re-subscribing to the same method reuses
//     the key — so a handler parked in ReconnectWithBackoff must not come back seconds
//     later and evict its own successor.
//
// Cancellation lives here, not at the call sites, so the stale sweep can never observe a
// cancelled-but-unreleased subscription. Same placement as
// DirectWSSubscriptionManager.cleanupSubscription.
func (dgm *DirectGRPCSubscriptionManager) cleanupSubscription(hashedParams string, activeSub *grpcActiveSubscription) {
	if !activeSub.cleanedUp.CompareAndSwap(false, true) {
		return
	}
	dgm.releaseSubscription(hashedParams, activeSub)
}

// endSubscriptionFor is cleanupSubscription for a subscription the router ends for a reason of its
// own: every client still attached is ended with endErr and reports reason. It records them only
// once it has won the cleanup, and only when no other path has recorded an end reason first. Recorded
// before the cleanup, as giveUp and endsFor are elsewhere, they could reach the clients of a path
// that won it: that path's own records lose to a reason recorded first, so its clients could be
// ended with this call's status and report its own subscription_end, or report this call's while
// this call counted nothing.
//
// A reason another path recorded first stands, its status with it: the node's OK or refusal, a
// failed restore, or a stopping router, which has already written its clients' subscription_end.
// This call still releases the subscription, since it won the cleanup, but the end is that path's.
// giveUp is always paired with endsFor, so a status recorded alone, by a path still on its way to
// endsFor, is this call's to replace.
//
// It reports whether the subscription ended for this call's reason: false when another caller had
// cleaned it up, or had recorded its own end.
func (dgm *DirectGRPCSubscriptionManager) endSubscriptionFor(hashedParams string, activeSub *grpcActiveSubscription, endErr error, reason string) bool {
	if !activeSub.cleanedUp.CompareAndSwap(false, true) {
		return false
	}
	own := activeSub.endReason.CompareAndSwap(nil, &reason)
	if own {
		activeSub.endErr.Store(&endErr)
	}
	dgm.releaseSubscription(hashedParams, activeSub)
	return own
}

// releaseSubscription is the release cleanupSubscription runs once it has won the cleanedUp latch.
func (dgm *DirectGRPCSubscriptionManager) releaseSubscription(hashedParams string, activeSub *grpcActiveSubscription) {
	activeSub.cancel()

	// Close client channels, and snapshot what the release below needs — upstreamConnection
	// is written under this lock by handleUpstreamDisconnect, and with its pool by
	// moveRefusedStream. A given-up subscription's
	// status is recorded for each client before its channel closes: the listener reads it
	// once it sees the close, and would otherwise end the client's stream with OK.
	// Each client still attached writes its subscription_end with the subscription's own reason,
	// before its channel closes: a client whose stream has ended finds its event written.
	endErr := activeSub.endError()
	activeSub.lock.Lock()
	endReason := activeSub.clientsEndReason()
	clientKeys := make([]string, 0, len(activeSub.connectedClients))
	for clientKey, sender := range activeSub.connectedClients {
		if endErr != nil {
			dgm.endErrors.Store(clientKey, endErr)
		}
		dgm.reportClientEndLocked(activeSub, clientKey, endReason)
		sender.Close()
		clientKeys = append(clientKeys, clientKey)
	}
	activeSub.connectedClients = nil
	routerIDs := make([]string, 0, len(activeSub.clientRouterIDs))
	for _, routerID := range activeSub.clientRouterIDs {
		routerIDs = append(routerIDs, routerID)
	}
	upstreamPool, upstreamConnection := activeSub.upstreamPool, activeSub.upstreamConnection
	activeSub.lock.Unlock()

	// Deregistered only once the clients are released above. UnsubscribeAll finds a
	// client's subscriptions through activeSubscriptions, so while this one is registered a
	// leaving client either leaves it first and gets no status above, or leaves after the
	// statuses were recorded and drops its own. Deregistered first, a client leaving in
	// between found nothing to leave and dropped its status before this recorded one, which
	// nothing would then read or drop.
	dgm.lock.Lock()
	if current, found := dgm.activeSubscriptions[hashedParams]; found && current == activeSub {
		delete(dgm.activeSubscriptions, hashedParams)
	}
	// And no client may join it from here either. Only the entry that IS activeSub goes: a
	// displaced subscription gave this entry up when it was displaced, and a successor may
	// hold it now.
	if dgm.joinableSubscriptions[activeSub.paramsHash] == activeSub {
		delete(dgm.joinableSubscriptions, activeSub.paramsHash)
	}
	dgm.liveSubscriptions[activeSub.paramsHash] = removeSubscription(dgm.liveSubscriptions[activeSub.paramsHash], activeSub)
	if len(dgm.liveSubscriptions[activeSub.paramsHash]) == 0 {
		delete(dgm.liveSubscriptions, activeSub.paramsHash)
	}
	// Decremented per subscription object, not per map entry: createNewSubscription
	// increments once when it registers, and the cleanedUp latch above makes this the
	// matching decrement. Gating it on the identity check instead would strand the slot
	// of any subscription that left the map by another route.
	dgm.totalSubscriptions.Add(-1)
	activeSub.upstreamCount.closeLocked(dgm.metricsManager, dgm.chainID, dgm.apiInterface)
	dgm.lock.Unlock()

	// Untrack per client, or checkClientSubscriptionLimit keeps counting a dead
	// subscription and ratchets the client toward its cap. Outside activeSub.lock —
	// untrackClientSubscription takes dgm.lock.
	for _, clientKey := range clientKeys {
		dgm.untrackClientSubscription(clientKey, hashedParams)
	}

	// Return connection to pool
	if upstreamConnection != nil {
		upstreamPool.NotifyStreamRemoved(upstreamConnection)
	}

	// Clean up ID mappings
	for _, routerID := range routerIDs {
		dgm.idMapper.RemoveMapping(routerID)
	}

	utils.FormatDebug("DirectGRPC: subscription cleaned up",
		utils.LogAttr("hashedParams", utils.ToHexString(hashedParams)),
	)
}

// registerSubscriptionLocked publishes a new subscription and returns the key
// activeSubscriptions holds it under, which is the key everything per-subscription uses: the
// per-client tracking, the listener, the cleanup. The key is the hash of the method and params
// it was created for, or one of its own when a displaced subscription still holds that; either
// way this subscription becomes the one a client arriving with these params joins.
//
// Every entry is written here, together, so they cannot come apart. Mirrors the WebSocket
// manager's registerSubscriptionLocked. Caller holds dgm.lock.
func (dgm *DirectGRPCSubscriptionManager) registerSubscriptionLocked(hashedParams string, activeSub *grpcActiveSubscription) string {
	key := hashedParams
	if _, taken := dgm.activeSubscriptions[key]; taken {
		dgm.displacedSubscriptions++
		key = displacedSubscriptionKey(dgm.displacedSubscriptions, hashedParams)
	}
	activeSub.hashedParams = key
	activeSub.paramsHash = hashedParams
	dgm.activeSubscriptions[key] = activeSub
	dgm.joinableSubscriptions[hashedParams] = activeSub
	dgm.liveSubscriptions[hashedParams] = append(dgm.liveSubscriptions[hashedParams], activeSub)
	activeSub.upstreamCount.openLocked(dgm.metricsManager, dgm.chainID, dgm.apiInterface, dgm.endpointNames.name(activeSub.endpointURL))
	return key
}

// joinableNowLocked returns the live stream a client arriving with these params joins, or nil when
// none takes new clients: the WebSocket manager's joinableNowLocked. A stream on a
// url selection's walk reaches after a usable url is displaced, and of the live streams that take
// new clients the client joins the one whose url the walk reaches first, the joinable one on a tie.
// Caller holds dgm.lock.
func (dgm *DirectGRPCSubscriptionManager) joinableNowLocked(hashedParams string) *grpcActiveSubscription {
	joinable := dgm.joinableSubscriptions[hashedParams]
	live := dgm.liveSubscriptions[hashedParams]
	// The params key is read off the method path, so every live stream for it has one api.
	apiName := ""
	if len(live) > 0 {
		apiName = live[0].apiName
	}
	activeSub, found := joinableNow(&dgm.subscriptionEndpoints, apiName, joinable, live, grpcEndpointURLOf)
	if joinable != nil && (!found || activeSub != joinable) {
		dgm.displaceSubscriptionLocked(joinable)
	}
	if !found {
		return nil
	}
	dgm.reinstateSubscriptionLocked(activeSub)
	return activeSub
}

// displaceSubscriptionLocked stops a live subscription being the one a client arriving with its
// params joins by default: selection reaches a usable url before its url, or another live
// subscription's url first. The clients it has stay on it, until its url has been out of rotation
// for its wait (EndSubscriptionsOutOfRotation, MAG-5868), and it keeps its entry in
// activeSubscriptions, so it is still swept, still restored, still torn down by its own key when
// its last client goes. It stays in liveSubscriptions, so it takes clients again once nothing
// comes before its url, and is the last chance when the url in rotation cannot take a
// subscription. Caller holds dgm.lock.
func (dgm *DirectGRPCSubscriptionManager) displaceSubscriptionLocked(activeSub *grpcActiveSubscription) {
	if dgm.joinableSubscriptions[activeSub.paramsHash] != activeSub {
		return
	}
	delete(dgm.joinableSubscriptions, activeSub.paramsHash)
	utils.FormatInfo("DirectGRPC: subscription takes no new clients, selection reaches another url first",
		utils.LogAttr("hashedParams", utils.ToHexString(activeSub.hashedParams)),
		utils.LogAttr("endpoint", sanitizeEndpointURL(activeSub.endpointURL)),
	)
}

// reinstateSubscriptionLocked makes a displaced subscription the one a client arriving with its
// params joins again. Caller holds dgm.lock.
func (dgm *DirectGRPCSubscriptionManager) reinstateSubscriptionLocked(activeSub *grpcActiveSubscription) {
	if dgm.joinableSubscriptions[activeSub.paramsHash] == activeSub {
		return
	}
	dgm.joinableSubscriptions[activeSub.paramsHash] = activeSub
	utils.FormatInfo("DirectGRPC: subscription takes new clients again",
		utils.LogAttr("hashedParams", utils.ToHexString(activeSub.hashedParams)),
		utils.LogAttr("endpoint", sanitizeEndpointURL(activeSub.endpointURL)),
	)
}

// Unsubscribe handles unsubscribe request from a client.
//
// No production caller today — a gRPC client has no unsubscribe frame, so the listener
// releases through UnsubscribeAll when the stream ends — but it is kept as the
// single-subscription counterpart and is safe for the first caller that needs it: the
// dgm.lock → sub.lock nesting below is the manager's declared order, and the scan drops
// dgm.lock before removeClientFromSubscription reaches for it again.
func (dgm *DirectGRPCSubscriptionManager) Unsubscribe(
	ctx context.Context,
	routerSubID string,
	clientKey string,
) error {
	// Rate limiting check
	if !dgm.rateLimiter.AllowUnsubscribe(clientKey) {
		return fmt.Errorf("unsubscribe rate limit exceeded")
	}

	// Find the subscription
	dgm.lock.RLock()
	var targetSub *grpcActiveSubscription
	var targetHashedParams string
	for hashedParams, sub := range dgm.activeSubscriptions {
		sub.lock.RLock()
		if _, exists := sub.clientRouterIDs[clientKey]; exists {
			if sub.clientRouterIDs[clientKey] == routerSubID {
				targetSub = sub
				targetHashedParams = hashedParams
			}
		}
		sub.lock.RUnlock()
		if targetSub != nil {
			break
		}
	}
	dgm.lock.RUnlock()

	if targetSub == nil {
		return fmt.Errorf("subscription not found for router ID %s", routerSubID)
	}

	return dgm.removeClientFromSubscription(targetSub, targetHashedParams, clientKey, subscriptionEndClientUnsubscribed)
}

// UnsubscribeAll removes all subscriptions for a client
func (dgm *DirectGRPCSubscriptionManager) UnsubscribeAll(
	ctx context.Context,
	clientKey string,
) error {
	// The listener releases every stream through here, read or not, so this is where an
	// end status nobody read is dropped. Deferred, to run after the client has left every
	// subscription: cleanup records statuses only for clients still connected.
	defer dgm.endErrors.Delete(clientKey)

	dgm.lock.RLock()
	clientSubs, exists := dgm.clientSubscriptions[clientKey]
	if !exists {
		dgm.lock.RUnlock()
		return nil
	}
	// Copy the set
	hashedParamsList := make([]string, 0, len(clientSubs))
	for hp := range clientSubs {
		hashedParamsList = append(hashedParamsList, hp)
	}
	dgm.lock.RUnlock()

	for _, hashedParams := range hashedParamsList {
		dgm.lock.RLock()
		sub, exists := dgm.activeSubscriptions[hashedParams]
		dgm.lock.RUnlock()
		if exists {
			// The listener calls this when the client's stream ends, the stream being the
			// client's connection to its subscription.
			dgm.removeClientFromSubscription(sub, hashedParams, clientKey, subscriptionEndConnectionClosed)
		}
	}

	// Cleanup client tracking
	dgm.lock.Lock()
	delete(dgm.clientSubscriptions, clientKey)
	dgm.stickyStore.Delete(clientKey)
	dgm.lock.Unlock()

	dgm.rateLimiter.CleanupClient(clientKey)

	return nil
}

var _ chainlib.GRPCSubscriptionEndReporter = (*DirectGRPCSubscriptionManager)(nil)

// SubscriptionEndError implements chainlib.GRPCSubscriptionEndReporter: the status
// clientKey's stream ends with when its subscription was given up, or nil for a normal end.
// Read once: the entry is removed.
func (dgm *DirectGRPCSubscriptionManager) SubscriptionEndError(clientKey string) error {
	if endErr, found := dgm.endErrors.LoadAndDelete(clientKey); found {
		if err, ok := endErr.(error); ok {
			return err
		}
	}
	return nil
}

// removeClientFromSubscription removes a client from a subscription, and writes the client's
// subscription_end with endReason when it was still attached.
func (dgm *DirectGRPCSubscriptionManager) removeClientFromSubscription(
	sub *grpcActiveSubscription,
	hashedParams string,
	clientKey string,
	endReason string,
) error {
	sub.lock.Lock()

	// Remove client
	if sender, exists := sub.connectedClients[clientKey]; exists {
		dgm.reportClientEndLocked(sub, clientKey, endReason)
		sender.Close()
		delete(sub.connectedClients, clientKey)
	}

	routerID := sub.clientRouterIDs[clientKey]
	delete(sub.clientRouterIDs, clientKey)

	// If last client, close the subscription. Inside the lock so it is decided against
	// the same client set the removal above just produced — a joiner racing this either
	// got in before it and keeps the subscription alive, or arrives after and is turned
	// away by the liveness check in joinExistingSubscription.
	if len(sub.connectedClients) == 0 {
		sub.cancel()
		sub.signalClose()
	}
	sub.lock.Unlock()

	// Both of these take a lock of their own — untrackClientSubscription takes dgm.lock,
	// which is the outer lock of that pair everywhere else, so neither may run while
	// sub.lock is held. cleanupSubscription orders its own teardown the same way.
	dgm.idMapper.RemoveMapping(routerID)
	dgm.untrackClientSubscription(clientKey, hashedParams)

	return nil
}

// Helper methods

// ClientKey implements chainlib.GRPCSubscriptionManager. The listener needs the key
// StartSubscription derived internally so that it can release the same client on
// disconnect, without reproducing the key format on its side.
func (dgm *DirectGRPCSubscriptionManager) ClientKey(dappID, consumerIp, connectionUniqueId string) string {
	return dgm.createClientKey(dappID, consumerIp, connectionUniqueId)
}

func (dgm *DirectGRPCSubscriptionManager) createClientKey(dappID, consumerIp, connectionUniqueId string) string {
	return subscriptionClientKey(dappID, consumerIp, connectionUniqueId)
}

func (dgm *DirectGRPCSubscriptionManager) hashSubscriptionParams(methodPath string, requestData []byte) string {
	return utils.ToHexString(fmt.Sprintf("%s:%s", methodPath, string(requestData)))
}

func (dgm *DirectGRPCSubscriptionManager) createStreamAcknowledgement(routerID, methodPath string) *pairingtypes.RelayReply {
	return &pairingtypes.RelayReply{
		Data: []byte(fmt.Sprintf(`{"subscription_id":"%s","method":"%s","status":"STREAMING"}`, routerID, methodPath)),
		Metadata: []pairingtypes.Metadata{
			{Name: MetadataGRPCSubscriptionID, Value: routerID},
			{Name: "content-type", Value: common.JSONContentType},
		},
	}
}

func (dgm *DirectGRPCSubscriptionManager) getOrCreatePool(endpoint *common.NodeUrl) (*UpstreamGRPCPool, error) {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()

	pool, exists := dgm.upstreamPools[endpoint.Url]
	if exists {
		return pool, nil
	}

	pool = NewUpstreamGRPCPoolWithConfig(endpoint, dgm.config)
	pool.nameAs(dgm.endpointNames.name(endpoint.Url), dgm.endpointNames.logName(endpoint.Url))
	if dgm.connObservers != nil {
		pool.observer = dgm.connObservers(pool.nodeName)
	}
	// A pool reads the chain's definitions and adds none: its url may be one verification holds out
	// of rotation, and an admitted url's own connection shares its node's (MAG-5134).
	pool.descriptors.resolver.SetChainDescriptors(dgm.chainDescriptors.For(endpoint.GrpcConfig), false)
	if observe := dgm.onReflection; observe != nil {
		endpointURL := endpoint.Url
		pool.descriptors.resolver.SetLookupObserver(func(err error) { observe(endpointURL, err) })
	}
	pool.departed = dgm.departs(endpoint.Url)
	dgm.upstreamPools[endpoint.Url] = pool

	return pool, nil
}

func (dgm *DirectGRPCSubscriptionManager) checkClientSubscriptionLimit(clientKey string) error {
	dgm.lock.RLock()
	count := len(dgm.clientSubscriptions[clientKey])
	dgm.lock.RUnlock()

	if count >= dgm.config.MaxSubscriptionsPerClient {
		if dgm.config.ShouldRejectOnClientLimit() {
			return fmt.Errorf("client %w (%d)", chainlib.ErrSubscriptionLimitReached, dgm.config.MaxSubscriptionsPerClient)
		}
		utils.FormatWarning("DirectGRPC: client near subscription limit",
			nil,
			utils.LogAttr("clientKey", clientKey),
			utils.LogAttr("count", count),
		)
	}
	return nil
}

func (dgm *DirectGRPCSubscriptionManager) checkGlobalSubscriptionLimit() error {
	total := dgm.totalSubscriptions.Load()
	if total >= int64(dgm.config.MaxTotalSubscriptions) {
		if dgm.config.ShouldRejectOnTotalLimit() {
			return fmt.Errorf("global %w (%d)", chainlib.ErrSubscriptionLimitReached, dgm.config.MaxTotalSubscriptions)
		}
		utils.FormatWarning("DirectGRPC: approaching global subscription limit",
			nil,
			utils.LogAttr("total", total),
		)
	}
	return nil
}

func (dgm *DirectGRPCSubscriptionManager) trackClientSubscription(clientKey, hashedParams string) {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()

	if dgm.clientSubscriptions[clientKey] == nil {
		dgm.clientSubscriptions[clientKey] = make(map[string]struct{})
	}
	dgm.clientSubscriptions[clientKey][hashedParams] = struct{}{}
}

func (dgm *DirectGRPCSubscriptionManager) untrackClientSubscription(clientKey, hashedParams string) {
	dgm.lock.Lock()
	defer dgm.lock.Unlock()

	if subs, exists := dgm.clientSubscriptions[clientKey]; exists {
		delete(subs, hashedParams)
		if len(subs) == 0 {
			delete(dgm.clientSubscriptions, clientKey)
		}
	}
}

// GetActiveSubscriptionCount returns the number of active subscriptions
func (dgm *DirectGRPCSubscriptionManager) GetActiveSubscriptionCount() int64 {
	return dgm.totalSubscriptions.Load()
}

// GetClientSubscriptionCount returns the number of subscriptions for a client
func (dgm *DirectGRPCSubscriptionManager) GetClientSubscriptionCount(clientKey string) int {
	dgm.lock.RLock()
	defer dgm.lock.RUnlock()
	return len(dgm.clientSubscriptions[clientKey])
}
