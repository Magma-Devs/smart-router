package rpcsmartrouter

import (
	"context"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// subscription_end is the one line written when a client's WebSocket or gRPC stream subscription
// ends, on every way out and at every log level (grpc_subscription_end.go for gRPC). docs/SUBSCRIPTION-END-EVENT.md is its contract: readers parse it
// by schema, so a change they would have to know about bumps subscriptionEndSchema and the document
// together.
const (
	subscriptionEndEvent  = "subscription_end"
	subscriptionEndSchema = 1
)

// Why a client's subscription ended.
const (
	// The client sent an unsubscribe or unsubscribe-all request.
	subscriptionEndClientUnsubscribed = "client_unsubscribed"
	// The client's connection ended while it held the subscription.
	subscriptionEndConnectionClosed = "connection_closed"
	// The client fell behind the pushes and the router dropped it (dropSlowClient).
	subscriptionEndClientTooSlow = "client_too_slow"
	// The node ended the subscription: on WebSocket with an error on a connection that stayed up, on
	// gRPC by closing the stream with OK or with a status a restore would only repeat.
	subscriptionEndUpstreamEnded = "upstream_ended"
	// The router lost the subscription upstream and could not restore it (giveUpSubscription).
	subscriptionEndUpstreamLost = "upstream_lost"
	// A write subscription's upstream dropped; a write is ended, never restored (endWriteSubscription).
	subscriptionEndWriteEnded = "write_ended"
	// The url the subscription was open on left rotation and stayed out for the head-stall grace
	// while another url could take the subscription, so the router ended it for the client to
	// subscribe again (EndSubscriptionsOutOfRotation, MAG-5868).
	subscriptionEndLeftRotation = "left_rotation"
	// The router is stopping: the client's connection ended once the router was told to stop
	// (connectionEndReasonLocked), or the client was still attached when the manager closed (Close).
	subscriptionEndRouterShutdown = "router_shutdown"
	// The subscription was torn down with the client still on it and no reason above noted: the
	// periodic sweep finding it cancelled, or its listener stopping.
	subscriptionEndSubscriptionClosed = "subscription_closed"
)

// subscriptionClient is what subscription_end reports of one client's subscription, recorded when
// the client subscribes. pushes is atomic: the upstream listener counts while other goroutines end
// the subscription.
type subscriptionClient struct {
	guid       string // the subscribe request's GUID, the one its relay_end carries
	connection string // the client's connection, as relay_end and connection_end name it
	customer   string // as relay_end writes it
	shared     bool   // the client joined a subscription already open upstream
	start      time.Time
	pushes     atomic.Uint64
}

// newSubscriptionClient reads the subscribe request's identity off its context.
func newSubscriptionClient(ctx context.Context, dappID string) *subscriptionClient {
	client := &subscriptionClient{customer: relayEndCustomer(dappID), start: time.Now()}
	if guid, found := utils.GetUniqueIdentifier(ctx); found {
		client.guid = strconv.FormatUint(guid, 10)
	}
	if connection, found := utils.GetConnectionIdentifier(ctx); found {
		client.connection = strconv.FormatUint(connection, 10)
	}
	return client
}

type subscriptionClientCtxKey struct{}

// withSubscriptionClient hands a subscribe request's record to whichever path attaches the client:
// the one that opens the subscription upstream or the one that joins an open one.
func withSubscriptionClient(ctx context.Context, client *subscriptionClient) context.Context {
	return context.WithValue(ctx, subscriptionClientCtxKey{}, client)
}

// subscriptionClientFrom returns the record withSubscriptionClient attached, nil when there is none.
func subscriptionClientFrom(ctx context.Context) *subscriptionClient {
	client, _ := ctx.Value(subscriptionClientCtxKey{}).(*subscriptionClient)
	return client
}

// subscriptionEnd is the event's fields. Every one is the router's own: ids it made, the listener's
// chain and interface, the subscribe method's name, the provider's name from the configuration, a
// name from a fixed list, a count. customer is what the caller sent, cleaned as relay_end cleans it.
// The subscription's params and ids, the client's address and the node's url are not among them.
type subscriptionEnd struct {
	guid         string
	connection   string
	customer     string
	chain        string
	apiInterface string
	method       string
	upstream     string
	shared       bool
	endReason    string
	duration     time.Duration
	pushes       uint64
}

func (e *subscriptionEnd) MarshalZerologObject(event *zerolog.Event) {
	event.Str("event", subscriptionEndEvent).
		Int("schema", subscriptionEndSchema).
		Str("GUID", e.guid)
	if e.connection != "" {
		event.Str("connection", e.connection)
	}
	if e.customer != "" {
		event.Str("customer", e.customer)
	}
	event.Str("chain", e.chain).
		Str("api_interface", e.apiInterface).
		Str("method", e.method).
		Str("upstream", e.upstream).
		Bool("shared", e.shared).
		Str("end_reason", e.endReason).
		Int64("duration_ms", e.duration.Milliseconds()).
		Uint64("pushes", e.pushes)
}

// noteClientLocked keeps a client's record on the subscription it was just attached to. A nil
// record, from a caller that hands none, is not kept: that client's end writes no event. Caller
// holds dwsm.lock, or owns the subscription exclusively.
func (s *directActiveSubscription) noteClientLocked(clientKey string, client *subscriptionClient, shared bool) {
	if client == nil {
		return
	}
	client.shared = shared
	if s.clientRecords == nil {
		s.clientRecords = make(map[string]*subscriptionClient)
	}
	s.clientRecords[clientKey] = client
}

// noteEndLocked records why clientKey is about to leave the subscription, for releaseClientLocked to
// report. The first reason noted is kept. Caller holds dwsm.lock.
func (s *directActiveSubscription) noteEndLocked(clientKey, reason string) {
	if _, noted := s.clientEndReasons[clientKey]; noted {
		return
	}
	if s.clientEndReasons == nil {
		s.clientEndReasons = make(map[string]string)
	}
	s.clientEndReasons[clientKey] = reason
}

// endsFor records why the subscription itself is ending, unless a reason is recorded already.
func (s *directActiveSubscription) endsFor(reason string) {
	s.endReason.CompareAndSwap(nil, &reason)
}

// noteEndOfAllLocked is noteEndLocked for every client still on the subscription.
func (s *directActiveSubscription) noteEndOfAllLocked(reason string) {
	for clientKey := range s.connectedClients {
		s.noteEndLocked(clientKey, reason)
	}
}

// reportClientEndLocked writes clientKey's subscription_end, once: the record is taken as it is
// reported. Called by releaseClientLocked, the one place a client leaves through.
func (s *directActiveSubscription) reportClientEndLocked(clientKey string) {
	reason, noted := s.clientEndReasons[clientKey]
	delete(s.clientEndReasons, clientKey)
	client, kept := s.clientRecords[clientKey]
	if !kept {
		return
	}
	delete(s.clientRecords, clientKey)
	if !noted {
		reason = subscriptionEndSubscriptionClosed
	}
	if s.onClientEnd != nil {
		s.onClientEnd(client, reason)
	}
}

// connectionEndReasonLocked is why a client whose connection is over leaves its subscriptions:
// router_shutdown once the router is told to stop, connection_closed until then. The stop closes a
// connection only after the listener reads this same channel as closed, so the subscriptions of a
// connection the stop closed never read it as open. Caller holds dwsm.lock.
func (dwsm *DirectWSSubscriptionManager) connectionEndReasonLocked() string {
	select {
	case <-dwsm.routerStopping:
		return subscriptionEndRouterShutdown
	default:
		return subscriptionEndConnectionClosed
	}
}

// writeSubscriptionEnd writes the subscription_end of one client of activeSub. Caller holds
// dwsm.lock, which the subscription's upstream is read under.
func (dwsm *DirectWSSubscriptionManager) writeSubscriptionEnd(activeSub *directActiveSubscription, client *subscriptionClient, reason string) {
	utils.LogEvent(subscriptionEndEvent, &subscriptionEnd{
		guid:         client.guid,
		connection:   client.connection,
		customer:     client.customer,
		chain:        dwsm.chainID,
		apiInterface: dwsm.apiInterface,
		method:       relayEndMethod(activeSub.subscribeMethod, false),
		upstream:     dwsm.upstreamNameOf(activeSub),
		shared:       client.shared,
		endReason:    reason,
		duration:     time.Since(client.start),
		pushes:       client.pushes.Load(),
	})
}
