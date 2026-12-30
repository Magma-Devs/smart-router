package routersession

import "errors"

// ErrReplyIDMismatch is the cause of an attempt the JSON-RPC sender ends on a 2xx reply it cannot pair
// with the request ids it sent (MAG-5279): an id it did not send, a request answered twice or not at
// all, or more replies than requests. Part I §1 makes that C5, the provider's fault. A read's such
// reply stays the node's reply (common.RelayResult.UnpairedReply). A write's copy ends on this error,
// and every reader of the attempt files it under its sender's verdict, NODE_MALFORMED_REPLY, as
// endpoint health does.
var ErrReplyIDMismatch = errors.New("the node's JSON-RPC reply does not answer the request ids the router sent")
