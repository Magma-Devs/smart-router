package rpcsmartrouter

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// relayEndSelectionSubscription is the selection of a subscription request, which a subscription
// manager serves rather than the relay state machine.
const relayEndSelectionSubscription = "subscription"

// The listeners find the reporter by type assertion, so a drifted signature would silently stop it
// being called.
var _ chainlib.SubscriptionRelayReporter = (*RPCSmartRouterServer)(nil)

// ReportSubscriptionRelay writes the relay_end of a subscription request: a WebSocket subscribe,
// unsubscribe or unsubscribe-all frame, or a gRPC stream's open (chainlib.SubscriptionRelayReporter).
// A subscription can carry a transaction (Substrate's submit-and-watch), so these are relays too.
func (rpcss *RPCSmartRouterServer) ReportSubscriptionRelay(ctx context.Context, protocolMessage chainlib.ProtocolMessage, start time.Time, err error) {
	emitRelayEnd(rpcss.buildSubscriptionRelayEnd(ctx, protocolMessage, start, err))
}

// buildSubscriptionRelayEnd reads the manager's record of what it did upstream: a request it sent is
// the event's one attempt, one answered from a subscription already open has none and names that
// subscription's upstream, and one the router answered itself names no upstream. A request that was
// sent, failed, and was then answered by joining a subscription open on another node (the last
// chance) has its failed attempt, not returned to the client, and names the joined one's upstream.
func (rpcss *RPCSmartRouterServer) buildSubscriptionRelayEnd(ctx context.Context, protocolMessage chainlib.ProtocolMessage, start time.Time, err error) *relayEnd {
	end := rpcss.newRelayEnd(ctx, protocolMessage, start, err)
	end.selection = relayEndSelectionSubscription
	upstream := chainlib.SubscriptionUpstreamFrom(ctx).Record()
	if upstream.Sent {
		end.attempts = relayEndAttempts{rpcss.subscriptionAttempt(upstream, start, err == nil && !upstream.Joined, protocolMessage)}
	}
	if err == nil {
		end.outcome = relayOutcomeOK
		end.hasReply = true
		end.servedBy = upstream.Upstream
		return end
	}
	end.errorText = relayEndText(err.Error())
	switch {
	case chainlib.IsFunctionTagOfType(protocolMessage, spectypes.FUNCTION_TAG_UNSUBSCRIBE_ALL):
		// The router tears a client's subscriptions down itself.
		end.outcome, end.errorCode = relayOutcomeRouterError, common.RouterErrorSubscriptionCleanupFailed.Name
	case upstream.Sent && upstream.Err == nil:
		// The upstream answered, so what failed was the router's own setup of the subscription.
		end.outcome, end.errorCode = relayOutcomeRouterError, common.RouterErrorSubscriptionInitFailed.Name
	case upstream.Sent:
		end.outcome, end.errorCode = relayOutcomeNoAnswer, relayEndErrorCode(err, nil, end.attempts)
	default:
		end.outcome, end.errorCode = relayOutcomeRejectedBeforeDispatch, relayEndErrorCode(err, nil, nil)
	}
	return end
}

// subscriptionAttempt is the one attempt of a subscription request the manager sent upstream. A node
// that answers with a JSON-RPC error refused the request, and its verdict is the one the error
// counter recorded for it (subscriptionNodeErrorVerdict, MAG-5598); any other failure is the
// transport's.
func (rpcss *RPCSmartRouterServer) subscriptionAttempt(upstream chainlib.SubscriptionUpstreamRecord, start time.Time, returned bool, protocolMessage chainlib.ProtocolMessage) relayEndAttempt {
	attempt := relayEndAttempt{
		upstream:         upstream.SentTo,
		outcome:          attemptOutcomeOK,
		latency:          upstream.Latency,
		returnedToClient: returned,
		sent:             true,
		sentAfter:        max(upstream.SentAt.Sub(start), 0),
	}
	if upstream.Err == nil {
		return attempt
	}
	scope, transport := common.FamilyScope(common.ChainFamilyUnknown), common.TransportJsonRPC
	if rpcss.listenEndpoint != nil {
		scope = common.ChainScopeOf(rpcss.listenEndpoint.ChainID)
		if rpcss.listenEndpoint.ApiInterface == spectypes.APIInterfaceGrpc {
			transport = common.TransportGRPC
		}
	}
	var nodeError *rpcclient.JsonError
	if errors.As(upstream.Err, &nodeError) {
		// The verdict is the one the error counter recorded for the refusal (MAG-5598), which reads
		// the error as the manager read it to book the refusal (subscribeRefusalVerdict). A CometBFT
		// -32603 names its reason in data, so the text carries it.
		text := common.JSONRPCErrorText(nodeError.Code, nodeError.Message, nodeError.Data)
		attempt.outcome = attemptOutcomeNodeError
		attempt.nodeCode = nodeError.Code
		chainID, apiInterface, method, isWrite := "", spectypes.APIInterfaceJsonRPC, "", false
		if rpcss.listenEndpoint != nil {
			chainID, apiInterface = rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface
		}
		if protocolMessage != nil {
			if api := protocolMessage.GetApi(); api != nil {
				method = api.Name
			}
			isWrite = chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS
		}
		attempt.routerError = subscriptionNodeErrorVerdict(chainID, apiInterface, method, isWrite, nodeError)
		attempt.message = relayEndText(subscriptionAnswerText(upstream.Err, text))
	} else {
		attempt.transport = true
		attempt.routerError = common.ClassifyErrorIn(common.DetectConnectionError(upstream.Err), scope, transport, 0, upstream.Err.Error())
		attempt.outcome = subscriptionTransportOutcome(attempt.routerError)
		attempt.message = relayEndText(upstream.Err.Error())
	}
	attempt.errorCode = relayEndCode(attempt.routerError)
	return attempt
}

// subscriptionEndpointError is an attempt's error recorded with the url of the endpoint the attempt
// went to and the name relay_end gives that endpoint. The error's own text names the node so
// already (common.WithNodeAddressAs), but relay_end quotes a node's JSON-RPC answer from the
// answer's fields, so it names the node there by this url and name (subscriptionAnswerText).
type subscriptionEndpointError struct {
	err           error
	nodeURL, name string
}

func (e *subscriptionEndpointError) Error() string { return e.err.Error() }

func (e *subscriptionEndpointError) Unwrap() error { return e.err }

// withSubscriptionEndpoint records err with the url of the endpoint it came from and the name
// relay_end gives that endpoint; nil stays nil.
func withSubscriptionEndpoint(err error, nodeURL, name string) error {
	if err == nil {
		return nil
	}
	return &subscriptionEndpointError{err: err, nodeURL: nodeURL, name: name}
}

// subscriptionAnswerText is text, from the node's answer an attempt quotes, with the node named as
// the attempt's error names it: the host of the endpoint err was recorded for as that endpoint's
// name, and any IP address as [address] (common.RedactNodeAddressAs).
func subscriptionAnswerText(err error, text string) string {
	nodeURL, name := "", "[address]"
	var endpoint *subscriptionEndpointError
	if errors.As(err, &endpoint) {
		nodeURL, name = endpoint.nodeURL, endpoint.name
	}
	return common.RedactNodeAddressAs(text, nodeURL, name)
}

func subscriptionTransportOutcome(routerError *common.RouterError) string {
	switch {
	case routerError.IsRateLimited():
		return attemptOutcomeRateLimited
	case routerError == common.RouterErrorContextCanceled:
		return attemptOutcomeCancelled
	case routerError == common.RouterErrorContextDeadline, routerError == common.RouterErrorConnectionTimeout, routerError == common.RouterErrorNoResponseTimeout:
		return attemptOutcomeTimeout
	}
	return attemptOutcomeTransportError
}

// subscriptionEndpointNames maps a subscription manager's node URLs to their providers' names. A
// manager picks an upstream by URL, which may carry a credential; relay_end names it as every other
// relay does, by provider.
type subscriptionEndpointNames struct {
	names atomic.Pointer[map[string]string]
}

func (n *subscriptionEndpointNames) set(names map[string]string) {
	n.names.Store(&names)
}

// name is url's provider name. The router gives every manager the names of every url it hands it
// (providerNamesByURL), so a url without one is a manager built without them: it is named by its
// fingerprint, the url label of its per-url series (metrics.URLFingerprint), which holds nothing of
// the url itself.
func (n *subscriptionEndpointNames) name(url string) string {
	if names := n.names.Load(); names != nil {
		if name, found := (*names)[url]; found {
			return name
		}
	}
	return metrics.URLFingerprint(url)
}

// namedError is err with url's node named as relay_end names it: its host as name(url), an IP
// address as [address] (common.WithNodeAddressAs).
func (n *subscriptionEndpointNames) namedError(err error, url string) error {
	return common.WithNodeAddressAs(err, url, n.name(url))
}

// logName names url in a log line: its provider's name and its fingerprint (metrics.NodeLogName),
// or the fingerprint alone for a url the manager holds no name for.
func (n *subscriptionEndpointNames) logName(url string) string {
	if names := n.names.Load(); names != nil {
		return metrics.NodeLogName((*names)[url], url)
	}
	return metrics.NodeLogName("", url)
}

// providerNamesByURL maps every node URL of the providers to its provider's name.
func providerNamesByURL(lists ...[]*routersession.RPCStaticProviderEndpoint) map[string]string {
	names := map[string]string{}
	for _, providers := range lists {
		for _, provider := range providers {
			for i := range provider.NodeUrls {
				names[provider.NodeUrls[i].Url] = provider.Name
			}
		}
	}
	return names
}
