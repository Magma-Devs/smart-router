package grpcproxy

import (
	"strings"

	"github.com/magma-Devs/smart-router/protocol/common"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// A reply the router writes itself on gRPC, rather than a node's status it passes on, names the
// router error in two places (MAG-5131; Part I R-C):
//
//   - the Router-Error trailer (common.ROUTER_ERROR_HEADER_NAME), beside the request id in
//     Router-Guid. Every gRPC client reads trailers, gRPC-Web and Node.js clients included, which
//     cannot read a status's details;
//   - a google.rpc.ErrorInfo detail on the status: reason the router error's name, domain
//     RouterErrorDomain, and metadata the request id (guid) and, whenever the reply's trailers
//     carry a write's outcome and hash, those too (write_outcome, tx_hash; RouterReplyError).
//
// The name is one of the router errors JSON-RPC publishes in error.data.router_error
// (chainlib.RouterReplyCodes). A node's reply carries neither, so a client tells the router's reply
// from a node's with the same status by them.
//
// The replies that carry them are the ones built with RouterReplyError: the listener's answer to a
// unary call it could not serve, its refusal of a call it does not serve, a server stream that
// cannot start, and this package's own three (a handler that stopped, a call without a method name,
// a client that sends a second message). Three kinds of status the router writes carry none of
// them:
//
//   - an open server stream the router ends itself, with the subscription manager's UNAVAILABLE
//     ("upstream refused the subscription", "upstream subscription lost", "router is shutting
//     down", or the client did not keep up with its pushes), which serveServerStream returns as it
//     came (StreamResponse.Err), with no Router-Guid in its trailers either. Rules for streams and
//     subscriptions wait for their own chapter of the rulebook, so on a stream a client cannot yet
//     tell the router's UNAVAILABLE from a node's;
//   - in masked builds (ReturnMaskedErrors), the listener's fallback reply to a failed relay. It
//     does carry the request id in Router-Guid, the id its masked message names;
//   - the listener's own grpc.health.v1 Check for a service name other than the server's own (""):
//     NOT_FOUND, "unknown service" (listenerHealth.Check), with no Router-Guid either.

// RouterErrorDomain is the domain of the ErrorInfo detail on a reply the router writes itself.
const RouterErrorDomain = "smartrouter"

// The ErrorInfo metadata keys of a reply the router writes itself (RouterReplyStatus).
const (
	RouterReplyGUIDKey         = "guid"
	RouterReplyWriteOutcomeKey = "write_outcome"
	RouterReplyTxHashKey       = "tx_hash"
)

// The router errors of the replies this package writes itself. They are names chainlib publishes
// (chainlib.RouterReplyRequestRefused, chainlib.RouterReplyRouterFault), which this package cannot
// import; the listener's tests read them from the replies and compare them to chainlib's.
const (
	routerErrorRequestRefused = "REQUEST_REFUSED"
	routerErrorRouterFault    = "ROUTER_FAULT"
)

// RouterReplyStatus is the status of a reply the router writes itself: code and message, with one
// google.rpc.ErrorInfo detail whose reason is routerError, the router error's name, whose domain is
// RouterErrorDomain, and whose metadata is info without its empty values (RouterReplyGUIDKey,
// RouterReplyWriteOutcomeKey, RouterReplyTxHashKey).
func RouterReplyStatus(code codes.Code, message, routerError string, info map[string]string) *status.Status {
	st := status.New(code, message)
	fields := make(map[string]string, len(info))
	for key, value := range info {
		if value != "" {
			fields[key] = value
		}
	}
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Reason: routerError, Domain: RouterErrorDomain, Metadata: fields})
	if err != nil {
		// WithDetails refuses only an OK status, which no router error is.
		return st
	}
	return detailed
}

// RouterReplyError is a reply the router writes itself, with status code, message and the router
// error routerError, for the request guid: it puts Router-Guid and Router-Error on md, the metadata
// the reply's trailers carry (SetRouterReplyKeys), and returns the status (RouterReplyStatus) whose
// ErrorInfo detail names guid and, whenever md carries them, the write's outcome
// (Router-Write-Outcome) and hash (Router-Tx-Hash). Every reply that names a router error is built
// here (the list above), so none of them leaves out what its trailers say about a write.
func RouterReplyError(md metadata.MD, code codes.Code, message, routerError, guid string) error {
	SetRouterReplyKeys(md, routerError, guid)
	return RouterReplyStatus(code, message, routerError, map[string]string{
		RouterReplyGUIDKey:         guid,
		RouterReplyWriteOutcomeKey: MetadataValue(md, common.WRITE_OUTCOME_HEADER_NAME),
		RouterReplyTxHashKey:       MetadataValue(md, common.TX_HASH_HEADER_NAME),
	}).Err()
}

// MetadataValue is md's first value under name, in any letter case, or "". A relay's reply headers
// keep the letter case the router wrote them in, and the proxy lowercases them.
func MetadataValue(md metadata.MD, name string) string {
	for key, values := range md {
		if strings.EqualFold(key, name) && len(values) > 0 {
			return values[0]
		}
	}
	return ""
}

// SetRouterReplyKeys puts on md, the metadata a reply the router writes itself carries in its
// trailers, the request id in Router-Guid and the router error's name in Router-Error. Each replaces
// whatever md held under its name, in any letter case, so the client reads one value.
func SetRouterReplyKeys(md metadata.MD, routerError, guid string) {
	for key := range md {
		if strings.EqualFold(key, common.GUID_HEADER_NAME) || strings.EqualFold(key, common.ROUTER_ERROR_HEADER_NAME) {
			delete(md, key)
		}
	}
	if guid != "" {
		md.Set(common.GUID_HEADER_NAME, guid)
	}
	md.Set(common.ROUTER_ERROR_HEADER_NAME, routerError)
}
