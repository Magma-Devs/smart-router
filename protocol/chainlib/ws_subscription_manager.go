package chainlib

import (
	"context"
	"errors"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// WSSubscriptionManager defines the interface for WebSocket subscription management.
// Implemented by:
//   - DirectWSSubscriptionManager: connects directly to the configured RPC endpoints
//   - NoOpWSSubscriptionManager: refuses, for a chain with no WebSocket endpoint
//
// The gRPC counterpart is GRPCSubscriptionManager.
type WSSubscriptionManager interface {
	// StartSubscription starts a new WebSocket subscription or joins an existing one.
	// If a subscription with the same parameters already exists, the client joins it
	// (subscription deduplication).
	//
	// Cancelling ctx releases the client from the subscription: repliesChan closes, and the
	// last client to leave ends the upstream subscription. The WebSocket ingress also calls
	// UnsubscribeAll when its connection closes; a caller that never does relies on ctx alone.
	//
	// Returns:
	//   - firstReply: The initial subscription confirmation reply
	//   - repliesChan: Channel for receiving subscription messages. Nil when this client
	//     already holds this exact subscription: it gets its existing reply again, and the
	//     channel from its first subscribe keeps delivering.
	//   - error: Any error that occurred, for the log and relay_end. The client is answered
	//     with a fixed sentence (webSocketSubscribeFailureMessage). Unless errors are masked,
	//     a refusal the manager made itself, before it chose an endpoint or sent anything
	//     upstream, marked with NewSubscriptionRefusedByRouter, is told with its text, and an
	//     upstream's 429 (common.StatusCodeError429) is named as rate limiting. An endpoint's
	//     address in the error is written as [address].
	StartSubscription(
		ctx context.Context,
		protocolMessage ProtocolMessage,
		dappID string,
		consumerIp string,
		webSocketConnectionUniqueId string,
		metricsData *metrics.RelayMetrics,
	) (firstReply *pairingtypes.RelayReply, repliesChan <-chan *pairingtypes.RelayReply, err error)

	// Unsubscribe handles an explicit unsubscribe request from a client.
	// The subscription ID is extracted from the protocolMessage.
	// Returns the node's response bytes when available (DirectWS streams the actual node
	// response); returns nil when the implementation has no response to hand back. Its
	// error is told to the client under the same rule as StartSubscription's
	// (webSocketUnsubscribeFailureMessage).
	Unsubscribe(
		ctx context.Context,
		protocolMessage ProtocolMessage,
		dappID string,
		consumerIp string,
		webSocketConnectionUniqueId string,
		metricsData *metrics.RelayMetrics,
	) (response []byte, err error)

	// UnsubscribeAll removes all subscriptions for a specific client connection.
	// Called when a WebSocket connection is closed.
	UnsubscribeAll(
		ctx context.Context,
		dappID string,
		consumerIp string,
		webSocketConnectionUniqueId string,
		metricsData *metrics.RelayMetrics,
	) error
}

// ErrSubscriptionClientTooSlow is what a WSSubscriptionEndReporter reports for a connection it
// dropped a subscription of because the client did not keep up with the pushes. Its text is the
// reason in the close frame the client gets.
var ErrSubscriptionClientTooSlow = errors.New("subscription client did not keep up")

// ErrSubscriptionUpstreamLost is what a WSSubscriptionEndReporter reports for a connection whose
// subscription the router gave up: the upstream subscription was lost and could not be restored
// (the reconnect or the re-subscribe failed, or the restores without progress ran out). Nothing
// will push on it again. Its text is the reason in the close frame the client gets, the same words
// the gRPC manager ends such a stream with (codes.Unavailable) (MAG-5022).
var ErrSubscriptionUpstreamLost = errors.New("upstream subscription lost")

// ErrSubscriptionUpstreamLeftRotation is what a WSSubscriptionEndReporter reports for a connection
// whose subscription the router ended because the url it was open on left rotation (switched off
// after repeated failures, or held out by any state reason: head-stalled, verification-inconclusive)
// and stayed out, while another url could take it (MAG-5868).
// The node may still be pushing, but what it pushes is what made the router stop sending it relays:
// a frozen head, or nothing. The client hears it as it hears a lost subscription, by its socket
// closing with 1013, and a subscribe it sends again is placed on a url in rotation. Its text is the
// reason in the close frame, the same words the gRPC manager ends such a stream with
// (codes.Unavailable).
var ErrSubscriptionUpstreamLeftRotation = errors.New("upstream left rotation, subscribe again")

// WSSubscriptionEndReporter is an optional interface on WSSubscriptionManager, the WebSocket
// counterpart of GRPCSubscriptionEndReporter. A WebSocket subscription has no end of its own to
// carry a reason: its reply channel just closes. A manager that ends a client's subscription for
// a reason the client must hear reports it here, and the ingress tells the client by closing the
// socket. Any other end leaves the socket open, as before.
type WSSubscriptionEndReporter interface {
	// SubscriptionEndError returns why the manager ended a subscription of this connection
	// (ErrSubscriptionClientTooSlow, ErrSubscriptionUpstreamLost, ErrSubscriptionUpstreamLeftRotation),
	// or nil for an ordinary end. The
	// ingress reads it after a reply channel has closed; a reason is read once.
	SubscriptionEndError(dappID string, consumerIp string, webSocketConnectionUniqueId string) error
}
