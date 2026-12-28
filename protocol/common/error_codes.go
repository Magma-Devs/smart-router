package common

import spectypes "github.com/magma-Devs/smart-router/types/spec"

// ---------------------------------------------------------------------------
// Layer A: Protocol Errors (Internal) — range 1000-1999
// Errors raised from within the router itself — not from nodes or chains.
// ---------------------------------------------------------------------------

var (
	// Connection errors (1001-1009)
	// MayHaveReachedNode: net.Error.Timeout() covers both a dial and a response timeout, and the
	// two are indistinguishable here. For a write, "unclear" is the recoverable direction.
	RouterErrorConnectionTimeout = registerError(&RouterError{
		Code: 1001, Name: "PROTOCOL_CONNECTION_TIMEOUT", Category: CategoryInternal,
		Description: "Network operation timed out connecting to provider", Retryable: true,
		MayHaveReachedNode: true,
	})
	RouterErrorConnectionRefused = registerError(&RouterError{
		Code: 1002, Name: "PROTOCOL_CONNECTION_REFUSED", Category: CategoryInternal,
		Description: "Provider connection refused", Retryable: true,
	})
	RouterErrorDNSFailure = registerError(&RouterError{
		Code: 1003, Name: "PROTOCOL_DNS_FAILURE", Category: CategoryInternal,
		Description: "DNS resolution failed", Retryable: true,
	})
	// Retryable: the mismatch is this endpoint's configuration, and a retry lands on another
	// endpoint; the misconfigured one is benched through EndpointAtFault. Non-retryable would stop
	// the whole relay on one endpoint's misconfiguration.
	RouterErrorTLSMismatch = registerError(&RouterError{
		Code: 1004, Name: "PROTOCOL_TLS_MISMATCH", Category: CategoryInternal,
		Description: "HTTP/HTTPS protocol mismatch", Retryable: true,
	})
	// MayHaveReachedNode: a reset arrives on an established connection.
	RouterErrorConnectionReset = registerError(&RouterError{
		Code: 1005, Name: "PROTOCOL_CONNECTION_RESET", Category: CategoryInternal,
		Description: "Connection reset by peer", Retryable: true,
		MayHaveReachedNode: true,
	})
	// MayHaveReachedNode: an EOF likewise implies an established connection.
	RouterErrorConnectionClosed = registerError(&RouterError{
		Code: 1006, Name: "PROTOCOL_CONNECTION_CLOSED", Category: CategoryInternal,
		Description: "Connection closed (EOF)", Retryable: true,
		MayHaveReachedNode: true,
	})
	RouterErrorNetworkUnreachable = registerError(&RouterError{
		Code: 1009, Name: "PROTOCOL_NETWORK_UNREACHABLE", Category: CategoryInternal,
		Description: "Network or host unreachable (no route)", Retryable: true,
	})
	RouterErrorContextDeadline = registerError(&RouterError{
		Code: 1007, Name: "PROTOCOL_CONTEXT_DEADLINE", Category: CategoryInternal,
		Description: "Caller's context.Context deadline expired before the relay completed (can fire at any layer — consumer request timeout, processing timeout, subrequest timeout)", Retryable: true,
		// MayHaveReachedNode: the upstream accepted the request and never answered.
		MayHaveReachedNode: true,
	})
	// MayHaveReachedNode: a cancellation says when we stopped waiting, never how far the request
	// got. The relay may already have been on the wire — cancelling the context does not recall it —
	// so for a write the transaction may be held by the node. A race LOSER is excluded separately by
	// the successes>0 check in the write verdict, which is why this flag costs nothing there.
	RouterErrorContextCanceled = registerError(&RouterError{
		Code: 1008, Name: "PROTOCOL_CONTEXT_CANCELED", Category: CategoryInternal,
		Description: "Request context was canceled (client disconnect or relay race resolved)", Retryable: false,
		MayHaveReachedNode: true,
	})

	// Provider availability (1010-1019)
	RouterErrorNoProviders = registerError(&RouterError{
		Code: 1010, Name: "PROTOCOL_NO_PROVIDERS", Category: CategoryInternal,
		Description: "No providers/pairings available", Retryable: false,
	})
	RouterErrorAllEndpointsDisabled = registerError(&RouterError{
		Code: 1011, Name: "PROTOCOL_ALL_ENDPOINTS_DISABLED", Category: CategoryInternal,
		Description: "All provider endpoints disabled", Retryable: false,
	})
	// The UNAVAILABLE the router's own gRPC client produces for a call it could not deliver
	// (DetectConnectionError on a GRPCCallUndeliveredError), when no more specific row names the
	// text. No node saw the call, so MayHaveReachedNode stays false. A node that sends
	// UNAVAILABLE itself is NODE_SERVICE_UNAVAILABLE.
	RouterErrorProviderUnavailable = registerError(&RouterError{
		Code: 1012, Name: "PROTOCOL_PROVIDER_UNAVAILABLE", Category: CategoryInternal,
		Description: "Provider service unavailable (gRPC UNAVAILABLE)", Retryable: true,
	})
	RouterErrorProviderAborted = registerError(&RouterError{
		Code: 1013, Name: "PROTOCOL_PROVIDER_ABORTED", Category: CategoryInternal,
		Description: "Provider aborted (gRPC ABORTED)", Retryable: true,
	})
	RouterErrorProviderDataLoss = registerError(&RouterError{
		Code: 1014, Name: "PROTOCOL_PROVIDER_DATA_LOSS", Category: CategoryInternal,
		Description: "Provider data loss (gRPC DATA_LOSS)", Retryable: true,
	})
	RouterErrorInsufficientProviders = registerError(&RouterError{
		Code: 1015, Name: "PROTOCOL_INSUFFICIENT_PROVIDERS", Category: CategoryInternal,
		Description: "Insufficient providers available for addon or cross-validation", Retryable: false,
	})

	// Rate limiting / CU (1020-1029)
	RouterErrorRateLimited = registerError(&RouterError{
		Code: 1020, Name: "PROTOCOL_RATE_LIMITED", Category: CategoryInternal,
		SubCategory: SubCategoryRateLimit,
		Description: "Router-side rate limit exceeded", Retryable: false,
	})
	RouterErrorMaxCUExceeded = registerError(&RouterError{
		Code: 1021, Name: "PROTOCOL_MAX_CU_EXCEEDED", Category: CategoryInternal,
		Description: "Maximum compute units exceeded for session", Retryable: false,
	})
	RouterErrorBatchSizeExceeded = registerError(&RouterError{
		Code: 1022, Name: "PROTOCOL_BATCH_SIZE_EXCEEDED", Category: CategoryInternal,
		Description: "Batch request size exceeded limit", Retryable: false,
	})
	RouterErrorCUMismatch = registerError(&RouterError{
		Code: 1023, Name: "PROTOCOL_CU_MISMATCH", Category: CategoryInternal,
		Description: "CU accounting inconsistency or security violation", Retryable: false,
	})

	// Session errors (1030-1039)
	RouterErrorSessionNotFound = registerError(&RouterError{
		Code: 1030, Name: "PROTOCOL_SESSION_NOT_FOUND", Category: CategoryInternal,
		Description: "Session does not exist", Retryable: false,
	})
	RouterErrorEpochMismatch = registerError(&RouterError{
		Code: 1031, Name: "PROTOCOL_EPOCH_MISMATCH", Category: CategoryInternal,
		Description: "Epoch mismatch or too old", Retryable: false,
	})
	RouterErrorConsumerBlocked = registerError(&RouterError{
		Code: 1032, Name: "PROTOCOL_CONSUMER_BLOCKED", Category: CategoryInternal,
		Description: "Consumer is blocklisted", Retryable: false,
	})
	RouterErrorConsumerNotRegistered = registerError(&RouterError{
		Code: 1033, Name: "PROTOCOL_CONSUMER_NOT_REGISTERED", Category: CategoryInternal,
		Description: "Consumer not registered", Retryable: false,
	})
	RouterErrorRelayNumberMismatch = registerError(&RouterError{
		Code: 1034, Name: "PROTOCOL_RELAY_NUMBER_MISMATCH", Category: CategoryInternal,
		Description: "Relay number mismatch", Retryable: false,
	})
	RouterErrorSessionOutOfSync = registerError(&RouterError{
		Code: 1035, Name: "PROTOCOL_SESSION_OUT_OF_SYNC", Category: CategoryInternal,
		Description: "Session out of sync", Retryable: false,
	})
	RouterErrorInvalidRelayRequest = registerError(&RouterError{
		Code: 1036, Name: "PROTOCOL_INVALID_RELAY_REQUEST", Category: CategoryInternal,
		Description: "Relay request validation failed (wrong provider/specID/chainID/seen block/content hash)", Retryable: false,
	})
	RouterErrorRequestBlockMismatch = registerError(&RouterError{
		Code: 1037, Name: "PROTOCOL_REQUEST_BLOCK_MISMATCH", Category: CategoryInternal,
		Description: "Block height mismatch between consumer request and provider state", Retryable: true,
	})
	RouterErrorSessionAccountingFailed = registerError(&RouterError{
		Code: 1038, Name: "PROTOCOL_SESSION_ACCOUNTING_FAILED", Category: CategoryInternal,
		Description: "Session accounting (OnSessionDone/OnSessionFailure) failed", Retryable: false,
	})
	RouterErrorSubscriptionCleanupFailed = registerError(&RouterError{
		Code: 1039, Name: "PROTOCOL_SUBSCRIPTION_CLEANUP_FAILED", Category: CategoryInternal,
		Description: "Subscription consumer removal (RemoveConsumer) failed", Retryable: false,
	})

	// Verification / consensus (1040-1049)
	RouterErrorFinalizationError = registerError(&RouterError{
		Code: 1040, Name: "PROTOCOL_FINALIZATION_ERROR", Category: CategoryInternal,
		Description: "Provider finalization data incorrect", Retryable: true,
	})
	RouterErrorConsistencyError = registerError(&RouterError{
		Code: 1041, Name: "PROTOCOL_CONSISTENCY_ERROR", Category: CategoryInternal,
		Description: "Response consistency validation failed", Retryable: true,
	})
	RouterErrorHashConsensusError = registerError(&RouterError{
		Code: 1042, Name: "PROTOCOL_HASH_CONSENSUS_ERROR", Category: CategoryInternal,
		Description: "Conflicting response hashes detected", Retryable: true,
	})
	RouterErrorNoResponseTimeout = registerError(&RouterError{
		Code: 1043, Name: "PROTOCOL_NO_RESPONSE_TIMEOUT", Category: CategoryInternal,
		Description: "Relay race timeout — no provider returned any response (success or error) within the protocol-level cutoff. Distinct from PROTOCOL_CONTEXT_DEADLINE (1007) which is the caller's own context expiring.", Retryable: true,
	})
	RouterErrorRelayProcessingFailed = registerError(&RouterError{
		Code: 1044, Name: "PROTOCOL_RELAY_PROCESSING_FAILED", Category: CategoryInternal,
		Description: "Relay response processing failed on consumer side", Retryable: true,
	})

	// Subscriptions (1050-1059)
	RouterErrorSubscriptionNotFound = registerError(&RouterError{
		Code: 1050, Name: "PROTOCOL_SUBSCRIPTION_NOT_FOUND", Category: CategoryInternal,
		Description: "Subscription not found", Retryable: false,
	})
	RouterErrorSubscriptionInitFailed = registerError(&RouterError{
		Code: 1051, Name: "PROTOCOL_SUBSCRIPTION_INIT_FAILED", Category: CategoryInternal,
		Description: "Failed to initialize subscription", Retryable: false,
	})
	RouterErrorWebSocketIdleTimeout = registerError(&RouterError{
		Code: 1052, Name: "PROTOCOL_WEBSOCKET_IDLE_TIMEOUT", Category: CategoryInternal,
		Description: "WebSocket idle timeout", Retryable: false,
	})
	RouterErrorSubscriptionAlreadyExists = registerError(&RouterError{
		Code: 1053, Name: "PROTOCOL_SUBSCRIPTION_ALREADY_EXISTS", Category: CategoryInternal,
		Description: "Subscription already exists for this consumer/key", Retryable: false,
	})
)

// ---------------------------------------------------------------------------
// Layer B: Node Errors (External) — range 2000-2999
// Errors returned by the blockchain node itself (not execution/state errors).
// ---------------------------------------------------------------------------

var (
	// Generic node errors (2000-2099)
	//
	// MAG-2771: a refusal ends the request only if it is a fact about the chain. A NODE_* refusal
	// is a claim the node makes about itself — the methods it serves, the routes its front end
	// knows, the credentials it was given — so it is provider-local until a peer
	// confirms it, and the request goes to another provider before the caller is failed. Being
	// wrong in that direction costs one extra call on a request that was already failing; being
	// wrong in the other is a customer-visible failure on a method another provider serves.
	// CHAIN_* (3xxx) codes are the same answer from every honest node and stay non-retryable.
	//
	// 2001, 2008, 2009, 2010 and 2016 are SubCategoryNodeCapability, as NODE_METHOD_NOT_SUPPORTED
	// and NODE_ACCESS_DENIED already were: the endpoint answered truthfully about what it serves,
	// so it is neither blamed (EndpointAtFault) nor scored (the availability gate's capability
	// carve-out). Retryable alone, without the subcategory, would make each of them count against
	// the endpoint that said no. NODE_LIMIT_EXCEEDED (2011) is left out; see its entry.

	// NODE_METHOD_NOT_FOUND: the node says the method is not on its surface (-32601). On the wire
	// that cannot be told apart from a method its plan switches off: on MAG-2735's fleet one
	// provider answered -32601 for net_listening while the other served it, and the router handed
	// the refusal to the caller without asking. The Name field is a Prometheus label; keep it.
	RouterErrorNodeMethodNotFound = registerError(&RouterError{
		Code: 2001, Name: "NODE_METHOD_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Node reports the method is not on its surface; another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// NODE_METHOD_NOT_SUPPORTED: the node says the method exists but is disabled on it (provider
	// tier, policy, admin config), or that a part of it is, such as the pending block tag
	// (MAG-5021). Retryable on another provider, as NODE_METHOD_NOT_FOUND now is
	// too: the two differ in what the node said, not in what the router does with it. The Name
	// field is a Prometheus label so keep it stable.
	RouterErrorNodeMethodNotSupported = registerError(&RouterError{
		Code: 2002, Name: "NODE_METHOD_NOT_SUPPORTED", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Method exists but is DISABLED on this specific node (provider tier / policy / admin config). Retryable on a different provider.", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorNodeInternalError = registerError(&RouterError{
		Code: 2003, Name: "NODE_INTERNAL_ERROR", Category: CategoryExternal,
		Description: "Internal node error", Retryable: true,
	})
	RouterErrorNodeServerError = registerError(&RouterError{
		Code: 2004, Name: "NODE_SERVER_ERROR", Category: CategoryExternal,
		Description: "Generic server error", Retryable: true,
	})
	RouterErrorNodeRateLimited = registerError(&RouterError{
		Code: 2005, Name: "NODE_RATE_LIMITED", Category: CategoryExternal,
		SubCategory: SubCategoryRateLimit,
		Description: "Rate limited by node", Retryable: true,
	})
	RouterErrorNodeServiceUnavailable = registerError(&RouterError{
		Code: 2006, Name: "NODE_SERVICE_UNAVAILABLE", Category: CategoryExternal,
		Description: "Node temporarily unavailable", Retryable: true,
	})
	RouterErrorNodeSyncing = registerError(&RouterError{
		Code: 2007, Name: "NODE_SYNCING", Category: CategoryExternal,
		Description: "Node is syncing/catching up", Retryable: true,
	})
	// NODE_UNIMPLEMENTED: gRPC Unimplemented or HTTP 501. One gateway implements a method or route
	// that another does not.
	RouterErrorNodeUnimplemented = registerError(&RouterError{
		Code: 2008, Name: "NODE_UNIMPLEMENTED", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Method not implemented on this node (gRPC Unimplemented, HTTP 501); another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// NODE_ENDPOINT_NOT_FOUND: this node's front end does not route the path. Route sets differ
	// per provider. A REST HTTP 404 is NODE_DATA_NOT_HELD instead.
	RouterErrorNodeEndpointNotFound = registerError(&RouterError{
		Code: 2009, Name: "NODE_ENDPOINT_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Endpoint not found on this node; another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// NODE_METHOD_NOT_ALLOWED: HTTP 405 from this node's front end. Another provider's gateway
	// may allow the same request.
	RouterErrorNodeMethodNotAllowed = registerError(&RouterError{
		Code: 2010, Name: "NODE_METHOD_NOT_ALLOWED", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "HTTP method not allowed by this node (HTTP 405); another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// NODE_LIMIT_EXCEEDED stays non-retryable, outside MAG-2771's rule for now. A -32005 is usually
	// a cap on the request that every provider shares ("query returned more than 10000 results"),
	// and it carries SubCategoryRateLimit, so a retry would hold off every provider it reached, and
	// a client repeating the request would take the whole pool out of rotation. Retrying it needs
	// its own hold-off design.
	RouterErrorNodeLimitExceeded = registerError(&RouterError{
		Code: 2011, Name: "NODE_LIMIT_EXCEEDED", Category: CategoryExternal,
		SubCategory: SubCategoryRateLimit,
		Description: "Request exceeds node limit (e.g., eth_getLogs range)", Retryable: false,
	})
	RouterErrorNodeResourceNotFound = registerError(&RouterError{
		Code: 2012, Name: "NODE_RESOURCE_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Resource not found at node level", Retryable: true,
		RequestOrDataAnswer: true,
	})
	RouterErrorNodeResourceUnavailable = registerError(&RouterError{
		Code: 2013, Name: "NODE_RESOURCE_UNAVAILABLE", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Resource exists but unavailable", Retryable: true,
	})
	// MayHaveReachedNode on both: a 502/504 is the PROXY reporting that its own upstream did not
	// answer it in time, which is exactly the deadline case one hop further out. The proxy forwarded
	// the request before it gave up, so for a write the node behind it may hold the transaction. The
	// reasoning the deadline, reset and EOF entries above already carry applies here unchanged.
	RouterErrorNodeGatewayTimeout = registerError(&RouterError{
		Code: 2014, Name: "NODE_GATEWAY_TIMEOUT", Category: CategoryExternal,
		Description: "Gateway timeout (HTTP 504 from provider)", Retryable: true,
		MayHaveReachedNode: true,
	})
	RouterErrorNodeBadGateway = registerError(&RouterError{
		Code: 2015, Name: "NODE_BAD_GATEWAY", Category: CategoryExternal,
		Description: "Bad gateway (HTTP 502 from provider, or a REST read's 2xx that is not JSON on a chain that declares plain_text)", Retryable: true,
		MayHaveReachedNode: true,
	})
	// NODE_UNAUTHORIZED: the node rejected the credentials the router sent it (HTTP 401 on
	// JSON-RPC and gRPC; a REST 401 is NODE_ACCESS_DENIED). Credentials are configured per node
	// url, so this is a claim about the key this provider was given, and another provider's key
	// may be fine. It used to be non-retryable on the assumption that one credential fronts every
	// provider. When that is so, the retry costs one more 401 on a request that was already
	// failing. The operator still has to fix the auth-config for the endpoint.
	RouterErrorNodeUnauthorized = registerError(&RouterError{
		Code: 2016, Name: "NODE_UNAUTHORIZED", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Upstream rejected router credentials (HTTP 401); another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
	})
	// NODE_ACCESS_DENIED: the endpoint refused the router itself — its credentials (401), its
	// plan or quota (402), a WAF or IP rule (403), a proxy wanting credentials (407), a protocol
	// it will not speak (426), or a region it will not serve (451). Used on REST, where the status
	// is the endpoint's own answer, except that a REST read's 407, 426 or 451 follows the bare
	// status table instead and is NODE_UNRECOGNIZED_ERROR (MAG-5254, common.RESTReadVerdict): a
	// read's 401, 402 or 403 alone is decided by its status. Unlike NODE_UNAUTHORIZED it is
	// retryable: each provider has its own credentials and its own rules, so another provider can
	// serve the same request.
	// JSON-RPC and gRPC keep NODE_UNAUTHORIZED for 401.
	//
	// SubCategoryNodeCapability, so the endpoint is NOT at fault. This is the same shape as
	// NODE_METHOD_NOT_SUPPORTED: the endpoint answered truthfully about what it will serve, and
	// what it will serve is a property of its configuration, not evidence that it is broken.
	// Blaming it instead walks the consecutive-refusal counter (MaxConsecutiveConnectionAttempts,
	// default 50, reset only by a 2xx) and disables the URL for EVERY path — so a vendor gating
	// one path behind a plan took out the whole endpoint, and a wrong or expired shared credential
	// took out every endpoint that uses it, because a 401 fails every path and nothing ever resets
	// the counter.
	RouterErrorNodeAccessDenied = registerError(&RouterError{
		Code: 2018, Name: "NODE_ACCESS_DENIED", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Endpoint refused the router (credentials, plan, WAF, region); another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
	})
	// NODE_DATA_NOT_HELD: the endpoint answered correctly and the answer is "I do
	// not have this" — a pruned height, an object that never existed, a request
	// outside the range this node retains.
	//
	// This used to be the ONLY code on this fault axis, and was documented as
	// distinct from NODE_RESOURCE_NOT_FOUND (2012) on the grounds that a JSON-RPC
	// -32001 is an error the node RAISED rather than a description of itself.
	// FAILOVER-TASKS section 2 reversed that: from the endpoint's side both are
	// "the answer you want is not here", and the distinction does not survive the
	// case that motivated it — a customer polling for a transaction that is not
	// mined yet gets not-found from EVERY endpoint, so scoring it walks the whole
	// fleet toward being taken out for a question none of them could answer. 2012,
	// 2013 and 3201-3206 now carry this subcategory too.
	//
	// Retryable stays true so a pruned node still falls through to an archive one.
	// SubCategoryDataScope is what keeps it out of the availability signal, which
	// Retryable alone cannot express (see ErrorSubCategory.IsDataScope).
	RouterErrorNodeDataNotHeld = registerError(&RouterError{
		Code: 2017, Name: "NODE_DATA_NOT_HELD", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Endpoint does not hold the requested data (pruned or never existed)", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})

	// NODE_ABORTED is a node answering with gRPC ABORTED (10) (MAG-3995). It classified as
	// UNKNOWN_ERROR before.
	//
	// The only node known to send it is Sui, and only when a transaction is submitted
	// (sui-rpc-api maps the transaction driver's Aborted category to it, plus one direct case,
	// "already finalized but with different user signatures"). Cosmos SDK, CometBFT, ibc-go,
	// wasmd and Concordium never send it. Sui's own definition, in sui-core's
	// transaction_driver/error.rs, is "transient failure during transaction processing that
	// prevents the transaction from finalization. Retriable with new transaction submission",
	// and the message a client receives starts "Transaction processing aborted (retriable with
	// another submission)". The named cases are a consensus rejection, a status dropped from the
	// validator's cache, and an input object or package that does not exist yet; categorize()
	// falls back to Aborted for every validator error Sui does not list otherwise.
	//
	// So ABORTED is what the validators answered when the fullnode's transaction driver
	// submitted the write. It is not evidence against the fullnode the router sent it to, and
	// whether to submit again is the client's call: ExecuteTransaction is stateful, so the
	// router never re-sends a write, and policy.Decide stops a stateful relay before it reads
	// HasNonRetryableNodeError. What Retryable=false does here is keep the answer off the
	// endpoint: CategoryExternal + !Retryable is excused by EndpointAtFault, and IsNonRetryable
	// keeps it out of the availability score. Left as UNKNOWN_ERROR, it was scored against every
	// endpoint the write was broadcast to.
	//
	// MayHaveReachedNode is true because the node answered: the already-finalized case means a
	// transaction answered with ABORTED can be on chain. It does not decide a write's verdict
	// here. A gRPC status error comes back as a node error carrying the node's own message, and
	// unclearWriteOutcomeFor reads this flag only from protocol errors, so the caller gets Sui's
	// ABORTED answer, with its "retriable with another submission" text, rather than a "transaction
	// status unclear" error (unclearWriteError).
	//
	// CometBFT's broadcast_tx_commit gets this verdict too, for its -32603 "timed out waiting for tx
	// to be included in a block" (MAG-5325): the transaction passed CheckTx and was not committed
	// within the node's timeout. That says nothing against the node, and the transaction may still
	// land.
	//
	// A node error, not PROTOCOL_PROVIDER_ABORTED (1013). That code is CategoryInternal, which
	// would report the endpoint as unreachable and rank the node's own message below internal
	// errors. It also claims the request never reached the node.
	RouterErrorNodeAborted = registerError(&RouterError{
		Code: 2019, Name: "NODE_ABORTED", Category: CategoryExternal,
		Description: "Node aborted the operation (gRPC ABORTED); on Sui, the validators' answer to a submitted transaction, retriable by the client with a new submission", Retryable: false,
		MayHaveReachedNode: true,
	})

	// NODE_UNRECOGNIZED_ERROR (MAG-5121): the node answered with an error the router has no row
	// for. On GraphQL, which reads its replies by its own rows only: an error with no code or an
	// unknown code inside a 200, or a 4xx status no row names (400, 413, 415, 422, ...). On Tron
	// (MAG-5449): a java-tron servlet error whose exception class no Tron row names (GetBlockServlet's
	// "id must be legal block hash.", which a row does name, is CHAIN_TRON_BLOCK_HASH_NOT_HELD). On a
	// REST read (MAG-5254, RESTReadVerdict): a bare 409, a 407, 426 or 451, a 4xx no status row names,
	// and any reply no row reads. On JSON-RPC and Tendermint RPC (MAG-5248, JSONRPCReplyVerdict): a 1xx
	// or a 3xx whatever its body, an error no row reads under a 2xx, and a 409 or other 4xx no row or
	// status row names. The router cannot tell whether the caller or this provider is wrong, so it asks
	// another provider and does not blame this one: when unsure, retry without blame. The
	// not-at-fault part rides on SubCategoryNodeCapability; UNKNOWN_ERROR cannot carry it, because the
	// availability gate still counts that against the endpoint. The reply is not scored at all,
	// neither way (UnscoredUnknown).
	RouterErrorNodeUnrecognizedError = registerError(&RouterError{
		Code: 2020, Name: "NODE_UNRECOGNIZED_ERROR", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Node answered an error the router has no row for (GraphQL, a REST read, JSON-RPC and Tendermint RPC, a Tron servlet error); another provider may serve it", Retryable: true,
	})
	// NODE_URL_REFUSED (MAG-5121): the endpoint's url does not serve the interface. GraphQL sends
	// every request to one url, so an HTTP 404 or 405 there, or a redirect, says the url is wrong
	// (a bad path in the config, or something else in front of it), not that one record or method
	// is missing. Every request to it fails the same way until the config is fixed, so it is the
	// endpoint's fault: retried and blamed. On REST a 404 names a missing record instead
	// (NODE_DATA_NOT_HELD), and only a redirect the router does not follow is this verdict (MAG-5254:
	// a read's off the configured url's own site, a write's other than its own site's 307 or 308): a url
	// that answers with one does not serve the interface as configured. A REST write's copy that ends
	// so may have run, so its client gets the unclear-write reply, and its strike counts at once
	// (MAG-6236).
	RouterErrorNodeURLRefused = registerError(&RouterError{
		Code: 2021, Name: "NODE_URL_REFUSED", Category: CategoryExternal,
		Description: "Endpoint url does not serve this interface (HTTP 404/405 or a redirect on GraphQL's one url, a REST redirect the router does not follow)", Retryable: true,
	})
	// NODE_UNLISTED_SERVER_ERROR (MAG-5490, MAG-5248): a REST or JSON-RPC 5xx that no status row
	// names (on REST 505-511, 528, 529, 531-599; on JSON-RPC 505-599). Every 5xx but 501 is a provider fault (rulebook Part I 1; Part V 3.1 P8):
	// retried and blamed. It was UNKNOWN_ERROR, retried but recorded as nobody's fault. Like a 502
	// or 504 it may have reached the node, as UNKNOWN_ERROR did: a write answered with one stays
	// unclear, and a JSON body under one is not served as the node's reply (ServerErrorIsNodeReply).
	RouterErrorNodeUnlistedServerError = registerError(&RouterError{
		Code: 2022, Name: "NODE_UNLISTED_SERVER_ERROR", Category: CategoryExternal,
		Description: "HTTP 5xx from provider that no status row names", Retryable: true,
		MayHaveReachedNode: true,
	})
	// The server told the router to slow down at the HTTP/2 layer, on a stream it had received: a
	// stream reset with ENHANCE_YOUR_CALM, or a GOAWAY with it that closed the connection while the
	// stream, at or below the GOAWAY's last stream id, was in flight. Go's HTTP/2 stack words both,
	// and so does grpc-go, for a gRPC call whose node sent no status (MAG-5865). A rate refusal, held
	// off and not scored, as NODE_RATE_LIMITED is. Unlike that verdict it may have reached the node,
	// so a write cut off this way may have run and reports its outcome as unclear (MAG-5487). A
	// GOAWAY for a stream above its last id, which the server never received, is NODE_RATE_LIMITED
	// on JSON-RPC and REST; grpc-go closes such a stream with its own draining status, which names
	// no code, and sends the call again by itself.
	RouterErrorNodeHTTP2RateLimited = registerError(&RouterError{
		Code: 2025, Name: "NODE_HTTP2_RATE_LIMITED", Category: CategoryExternal,
		SubCategory: SubCategoryRateLimit,
		Description: "Server told the router to slow down on its HTTP/2 connection (ENHANCE_YOUR_CALM)", Retryable: true,
		MayHaveReachedNode: true,
	})

	// NODE_SUBSCRIPTION_LIMIT: a node turning down one more subscription for the
	// connection that asked, because that connection already holds as many as the node allows one
	// client (CometBFT's max_subscriptions_per_client), or already holds this very one ("already
	// subscribed"). Neither is the endpoint failing: the node answered truthfully about what it
	// allows one connection, which the router's own pooling of many clients' subscriptions on one
	// upstream connection reaches. It is no rate limit either, so the url is not held off.
	RouterErrorNodeSubscriptionLimit = registerError(&RouterError{
		Code: 2023, Name: "NODE_SUBSCRIPTION_LIMIT", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Node holds as many subscriptions for this connection as it allows, or already holds this one (CometBFT max_subscriptions_per_client, already subscribed)", Retryable: true,
		WriteAnswerForwarded: true,
	})
	// NODE_SUBSCRIPTION_CAPACITY: a node turning down a subscription because it already
	// serves as many subscribing clients as it allows (CometBFT's max_subscription_clients), from
	// whichever connection it comes. The node is not failing, so it is not blamed; and it says
	// nothing of the node's other requests, so it is no rate limit either, which would hold the url
	// off for its relays and its chain tracker's poll. The WebSocket manager holds the url off for
	// subscriptions alone.
	RouterErrorNodeSubscriptionCapacity = registerError(&RouterError{
		Code: 2024, Name: "NODE_SUBSCRIPTION_CAPACITY", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Node serves as many subscribing clients as it allows (CometBFT max_subscription_clients)", Retryable: true,
		WriteAnswerForwarded: true,
	})
	// NODE_REFUSED_REQUEST (MAG-5248 items 4 and 6): a JSON-RPC or Tendermint RPC node refused a
	// request the router sent well-formed, with -32600 "Invalid Request", or with a bare HTTP 413
	// (its own size limit). The router checked the request's shape before sending it, so this is not
	// the caller's mistake: the node cannot serve it here (rulebook class C3), another provider may,
	// and this one is not blamed. A write copy refused so keeps the forwarding USER_INVALID_REQUEST
	// and USER_REQUEST_TOO_LARGE gave it: the node did not take the transaction.
	RouterErrorNodeRefusedRequest = registerError(&RouterError{
		Code: 2026, Name: "NODE_REFUSED_REQUEST", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Node refused a request the router sent well-formed (JSON-RPC -32600, or a bare HTTP 413 on JSON-RPC); another provider may serve it", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// NODE_PARSE_ERROR (MAG-5248 item 4): a JSON-RPC or Tendermint RPC node answered -32700 "Parse
	// error" to a request the router had already parsed as JSON. It is not the caller's mistake, and
	// not the node failing either: parsers differ, and a node or a gateway whose parser is stricter
	// than the router's can refuse a body the router accepted. Like NODE_REFUSED_REQUEST, the node
	// cannot serve this request here (rulebook class C3): another provider may, and this one is not
	// blamed or scored. A write copy answered so did not run: under a non-2xx its answer goes back as
	// it came, as USER_PARSE_ERROR's did before MAG-5248; under a 2xx it keeps main's handling.
	RouterErrorNodeParseError = registerError(&RouterError{
		Code: 2027, Name: "NODE_PARSE_ERROR", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Node answered JSON-RPC -32700 to a request the router sent as valid JSON", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// NODE_MALFORMED_REPLY (MAG-5248 items 6 and 8): a JSON-RPC or Tendermint RPC node answered a
	// request that has an id with a 2xx that holds no JSON-RPC reply (an empty body, {}, an object with
	// neither result nor error), or a batch with a reply whose element count or ids do not match the
	// batch the router sent. No answer came: a provider fault (C5), retried and blamed. Like any other
	// reply that is not the node's answer, a write copy answered so may have run.
	RouterErrorNodeMalformedReply = registerError(&RouterError{
		Code: 2028, Name: "NODE_MALFORMED_REPLY", Category: CategoryExternal,
		Description: "Node's 2xx holds no JSON-RPC reply (empty, {}, no result and no error), or a batch reply's element count or ids do not match the request", Retryable: true,
		MayHaveReachedNode: true,
	})

	// Bitcoin/UTXO node errors (2100-2149)
	// Source: Bitcoin Core src/rpc/protocol.h
	RouterErrorNodeBitcoinWarmup = registerError(&RouterError{
		Code: 2101, Name: "NODE_BITCOIN_WARMUP", Category: CategoryExternal,
		Description: "Node still warming up (RPC_IN_WARMUP, Bitcoin -28)", Retryable: true,
		Class: spectypes.ErrorClassC5,
	})
	RouterErrorNodeBitcoinInitialDownload = registerError(&RouterError{
		Code: 2102, Name: "NODE_BITCOIN_INITIAL_DOWNLOAD", Category: CategoryExternal,
		Description: "Node in initial block download (RPC_CLIENT_IN_INITIAL_DOWNLOAD, Bitcoin -10)", Retryable: true,
		Class: spectypes.ErrorClassC5,
	})
	RouterErrorNodeBitcoinNotConnected = registerError(&RouterError{
		Code: 2103, Name: "NODE_BITCOIN_NOT_CONNECTED", Category: CategoryExternal,
		Description: "Node not connected / shutting down (RPC_CLIENT_NOT_CONNECTED, Bitcoin -9)", Retryable: true,
		Class: spectypes.ErrorClassC5,
	})

	// Solana node errors (2150-2169)
	RouterErrorNodeSolanaUnhealthy = registerError(&RouterError{
		Code: 2150, Name: "NODE_SOLANA_UNHEALTHY", Category: CategoryExternal,
		Description: "Solana node behind/unhealthy (-32005)", Retryable: true,
		Class: spectypes.ErrorClassC5,
	})
)

// ---------------------------------------------------------------------------
// Layer C: Blockchain Errors (External) — range 3000-3999
// Errors from the blockchain execution/state layer.
// ---------------------------------------------------------------------------

var (
	// Transaction errors (3000-3099)
	RouterErrorChainNonceTooLow = registerError(&RouterError{
		Code: 3001, Name: "CHAIN_NONCE_TOO_LOW", Category: CategoryExternal,
		Description: "Nonce/sequence too low", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainNonceTooHigh = registerError(&RouterError{
		Code: 3002, Name: "CHAIN_NONCE_TOO_HIGH", Category: CategoryExternal,
		Description: "Nonce too high", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainInsufficientFunds = registerError(&RouterError{
		Code: 3003, Name: "CHAIN_INSUFFICIENT_FUNDS", Category: CategoryExternal,
		Description: "Insufficient funds for transfer/gas", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainGasTooLow = registerError(&RouterError{
		Code: 3004, Name: "CHAIN_GAS_TOO_LOW", Category: CategoryExternal,
		Description: "Intrinsic gas too low", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainGasLimitExceeded = registerError(&RouterError{
		Code: 3005, Name: "CHAIN_GAS_LIMIT_EXCEEDED", Category: CategoryExternal,
		Description: "Exceeds block gas limit", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainTxUnderpriced = registerError(&RouterError{
		Code: 3006, Name: "CHAIN_TX_UNDERPRICED", Category: CategoryExternal,
		Description: "Transaction gas price too low", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// MayHaveReachedNode on the already-known verdicts (this one, Starknet's duplicate and Bitcoin's
	// already in chain): the transaction is in the node's mempool or on chain, and it may be this very
	// write, landed through another copy (MAG-5232). A write answered so under a status may have run.
	RouterErrorChainTxAlreadyKnown = registerError(&RouterError{
		Code: 3007, Name: "CHAIN_TX_ALREADY_KNOWN", Category: CategoryExternal,
		Description: "Transaction already in mempool", Retryable: false,
		MayHaveReachedNode:  true,
		RequestOrDataAnswer: true,
	})
	RouterErrorChainTxReplacementUnderpriced = registerError(&RouterError{
		Code: 3008, Name: "CHAIN_TX_REPLACEMENT_UNDERPRICED", Category: CategoryExternal,
		Description: "Replacement tx gas too low", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainMempoolFull = registerError(&RouterError{
		Code: 3009, Name: "CHAIN_MEMPOOL_FULL", Category: CategoryExternal,
		Description: "Mempool/tx pool is full", Retryable: false,
		WriteAnswerForwarded: true,
	})
	RouterErrorChainTxTooLarge = registerError(&RouterError{
		Code: 3010, Name: "CHAIN_TX_TOO_LARGE", Category: CategoryExternal,
		Description: "Transaction exceeds size limit", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainMaxFeeBelowBase = registerError(&RouterError{
		Code: 3011, Name: "CHAIN_MAX_FEE_BELOW_BASE", Category: CategoryExternal,
		Description: "Max fee per gas below base fee", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainInvalidSequence = registerError(&RouterError{
		Code: 3012, Name: "CHAIN_INVALID_SEQUENCE", Category: CategoryExternal,
		Description: "Invalid sequence (Cosmos nonce equivalent)", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainInsufficientFee = registerError(&RouterError{
		Code: 3013, Name: "CHAIN_INSUFFICIENT_FEE", Category: CategoryExternal,
		Description: "Insufficient fee", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainTxRejected = registerError(&RouterError{
		Code: 3014, Name: "CHAIN_TX_REJECTED", Category: CategoryExternal,
		Description: "Transaction rejected by network rules", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainDoubleSpend = registerError(&RouterError{
		Code: 3015, Name: "CHAIN_DOUBLE_SPEND", Category: CategoryExternal,
		Description: "Double spend / UTXO already spent", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainInvalidSignature = registerError(&RouterError{
		Code: 3016, Name: "CHAIN_INVALID_SIGNATURE", Category: CategoryExternal,
		Description: "Invalid transaction signature", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})

	// Execution errors (3100-3199)
	RouterErrorChainExecutionReverted = registerError(&RouterError{
		Code: 3101, Name: "CHAIN_EXECUTION_REVERTED", Category: CategoryExternal,
		Description: "Smart contract execution reverted", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainOutOfGas = registerError(&RouterError{
		Code: 3102, Name: "CHAIN_OUT_OF_GAS", Category: CategoryExternal,
		Description: "Out of gas during execution", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStackOverflow = registerError(&RouterError{
		Code: 3103, Name: "CHAIN_STACK_OVERFLOW", Category: CategoryExternal,
		Description: "Stack limit reached", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainInvalidOpcode = registerError(&RouterError{
		Code: 3104, Name: "CHAIN_INVALID_OPCODE", Category: CategoryExternal,
		Description: "Invalid opcode encountered", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainWriteProtection = registerError(&RouterError{
		Code: 3105, Name: "CHAIN_WRITE_PROTECTION", Category: CategoryExternal,
		Description: "Write in STATICCALL context", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainContractSizeExceeded = registerError(&RouterError{
		Code: 3106, Name: "CHAIN_CONTRACT_SIZE_EXCEEDED", Category: CategoryExternal,
		Description: "Contract bytecode exceeds 24KB EIP-170 limit (Geth: 'max code size exceeded')", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainAccountNotFound = registerError(&RouterError{
		Code: 3107, Name: "CHAIN_ACCOUNT_NOT_FOUND", Category: CategoryExternal,
		Description: "Account/contract does not exist", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainZkEVMOutOfCounters = registerError(&RouterError{
		Code: 3108, Name: "CHAIN_ZKEVM_OUT_OF_COUNTERS", Category: CategoryExternal,
		Description: "Polygon zkEVM prover exceeded circuit counter budget", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})

	// State/data errors (3200-3299)
	RouterErrorChainBlockNotFound = registerError(&RouterError{
		Code: 3201, Name: "CHAIN_BLOCK_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Block not found", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainTxNotFound = registerError(&RouterError{
		Code: 3202, Name: "CHAIN_TX_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Transaction not found", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainReceiptNotFound = registerError(&RouterError{
		Code: 3203, Name: "CHAIN_RECEIPT_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Transaction receipt not found", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStatePruned = registerError(&RouterError{
		Code: 3204, Name: "CHAIN_STATE_PRUNED", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "State pruned/missing trie node", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainDataNotAvailable = registerError(&RouterError{
		Code: 3205, Name: "CHAIN_DATA_NOT_AVAILABLE", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Historical data not available", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainBlockTooOld = registerError(&RouterError{
		Code: 3206, Name: "CHAIN_BLOCK_TOO_OLD", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Block results only for recent blocks", Retryable: true,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainLogResponseTooLarge = registerError(&RouterError{
		Code: 3207, Name: "CHAIN_LOG_RESPONSE_TOO_LARGE", Category: CategoryExternal,
		Description: "Log query returned too many results", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// CHAIN_RESPONSE_TOO_LARGE: the answer is larger than the node serves in one reply, and every
	// node of the chain refuses it alike, so asking another one cannot help: CometBFT keeps a genesis
	// over its fixed 16 MiB chunk size in chunks, and answers genesis with "genesis response is
	// large, please use the genesis_chunked API instead". Not retried and not the node's fault: the
	// request ends with the node's answer, which names the method that serves it.
	RouterErrorChainResponseTooLarge = registerError(&RouterError{
		Code: 3208, Name: "CHAIN_RESPONSE_TOO_LARGE", Category: CategoryExternal,
		Description: "The answer is larger than the node serves in one reply, and every node of the chain refuses it alike (CometBFT genesis over its fixed 16 MiB chunk: use genesis_chunked)", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})

	// Solana-specific (3300-3319) — Tier 2
	// Source: Solana RPC custom error codes (agave rpc-client-api/src/custom_error.rs)
	// CHAIN_SOLANA_MISSING_LONG_TERM: -32009, "Slot N was skipped, or missing in long-term storage".
	// A not-found row (rulebook Part I R-F, MAG-5279), not the caller's mistake: the slot has no block,
	// or this node's long-term storage does not hold it. The router asks one more provider, then the
	// client gets the node's reply (common.IsNotFoundRow); the endpoint is not blamed. Read by its code,
	// or by its words under any code but -32001 to -32007, whose own rows come first, and -32700,
	// -32600 and -32602: those describe the request, and may quote it (MAG-6412).
	RouterErrorChainSolanaMissingLongTerm = registerError(&RouterError{
		Code: 3302, Name: "CHAIN_SOLANA_MISSING_LONG_TERM", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Slot skipped, or missing in long-term storage (-32009)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaLedgerJump = registerError(&RouterError{
		Code: 3303, Name: "CHAIN_SOLANA_LEDGER_JUMP", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Missing due to ledger jump/snapshot (-32007)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaBlockhashNotFound = registerError(&RouterError{
		Code: 3304, Name: "CHAIN_SOLANA_BLOCKHASH_NOT_FOUND", Category: CategoryExternal,
		Description: "Blockhash not found/expired", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaSimulationFailed = registerError(&RouterError{
		Code: 3305, Name: "CHAIN_SOLANA_SIMULATION_FAILED", Category: CategoryExternal,
		Description: "Transaction simulation failed (-32002)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaSignatureVerifyFailed = registerError(&RouterError{
		Code: 3306, Name: "CHAIN_SOLANA_SIGNATURE_VERIFY_FAILED", Category: CategoryExternal,
		Description: "Signature verification failure (-32003)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// CHAIN_SOLANA_EXCLUDED_FROM_INDEX: a node whose operator left the key out of its account secondary
	// indexes (agave's --account-index-exclude-key, or an --account-index-include-key list without it),
	// so it can't look accounts up by that key. That is one node's setting, and a node that indexes the
	// key answers: another provider is asked and the endpoint is not blamed (MAG-6298). The axis is data
	// scope and not node capability, as it is for CHAIN_BITCOIN_INVALID_PARAMETER: the node serves the
	// method, for other keys, and a capability refusal ends a request for a method the spec does not
	// list (relaypolicy).
	RouterErrorChainSolanaExcludedFromIndex = registerError(&RouterError{
		Code: 3307, Name: "CHAIN_SOLANA_EXCLUDED_FROM_INDEX", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Excluded from account secondary indexes (-32010)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonMethodOff,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaSignatureLengthMismatch = registerError(&RouterError{
		Code: 3308, Name: "CHAIN_SOLANA_SIGNATURE_LENGTH_MISMATCH", Category: CategoryExternal,
		Description: "Incorrectly formatted signature (-32013)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaBlockStatusUnavailable = registerError(&RouterError{
		Code: 3309, Name: "CHAIN_SOLANA_BLOCK_STATUS_UNAVAILABLE", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Block status unavailable (-32014)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonBehind,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaTxVersionUnsupported = registerError(&RouterError{
		Code: 3310, Name: "CHAIN_SOLANA_TX_VERSION_UNSUPPORTED", Category: CategoryExternal,
		Description: "Transaction version not supported (-32015)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainSolanaMinContextSlotNotReached = registerError(&RouterError{
		Code: 3311, Name: "CHAIN_SOLANA_MIN_CONTEXT_SLOT_NOT_REACHED", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Minimum context slot not reached (-32016)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonBehind,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})

	// Starknet-specific (3320-3349) — Tier 2
	// Source: Starknet JSON-RPC spec error codes
	RouterErrorChainStarknetFailedToReceiveTx = registerError(&RouterError{
		Code: 3320, Name: "CHAIN_STARKNET_FAILED_TO_RECEIVE_TX", Category: CategoryExternal,
		Description: "Sequencer rejected transaction (code 1)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
	})
	RouterErrorChainStarknetClassNotFound = registerError(&RouterError{
		Code: 3321, Name: "CHAIN_STARKNET_CLASS_NOT_FOUND", Category: CategoryExternal,
		Description: "Class hash not found (code 28)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetCompilationFailed = registerError(&RouterError{
		Code: 3322, Name: "CHAIN_STARKNET_COMPILATION_FAILED", Category: CategoryExternal,
		Description: "Sierra to CASM compilation failed (code 56)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetClassAlreadyDeclared = registerError(&RouterError{
		Code: 3323, Name: "CHAIN_STARKNET_CLASS_ALREADY_DECLARED", Category: CategoryExternal,
		Description: "Class already declared (code 51)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetContractError = registerError(&RouterError{
		Code: 3324, Name: "CHAIN_STARKNET_CONTRACT_ERROR", Category: CategoryExternal,
		Description: "Contract error during execution (code 40)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetTxExecError = registerError(&RouterError{
		Code: 3325, Name: "CHAIN_STARKNET_TX_EXEC_ERROR", Category: CategoryExternal,
		Description: "Transaction execution error (code 41)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetInvalidNonce = registerError(&RouterError{
		Code: 3326, Name: "CHAIN_STARKNET_INVALID_NONCE", Category: CategoryExternal,
		Description: "Invalid transaction nonce (code 52)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetInsufficientFee = registerError(&RouterError{
		Code: 3327, Name: "CHAIN_STARKNET_INSUFFICIENT_FEE", Category: CategoryExternal,
		Description: "Insufficient max fee (code 53)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetInsufficientBalance = registerError(&RouterError{
		Code: 3328, Name: "CHAIN_STARKNET_INSUFFICIENT_BALANCE", Category: CategoryExternal,
		Description: "Insufficient account balance (code 54)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetValidationFailure = registerError(&RouterError{
		Code: 3329, Name: "CHAIN_STARKNET_VALIDATION_FAILURE", Category: CategoryExternal,
		Description: "Account validation failed (code 55)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetContractNotFound = registerError(&RouterError{
		Code: 3330, Name: "CHAIN_STARKNET_CONTRACT_NOT_FOUND", Category: CategoryExternal,
		Description: "Contract address not found (code 20)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// CHAIN_STARKNET_BLOCK_NOT_FOUND and CHAIN_STARKNET_TX_HASH_NOT_FOUND: codes 24 and 29, which a node
	// that has not seen the block or transaction yet sends too. They are behind rows, not not-found
	// rows (MAG-5279, R&D ruling 12-09): another provider is asked, up to the error limit.
	RouterErrorChainStarknetBlockNotFound = registerError(&RouterError{
		Code: 3331, Name: "CHAIN_STARKNET_BLOCK_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Block not found (code 24)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonBehind,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetTxHashNotFound = registerError(&RouterError{
		Code: 3332, Name: "CHAIN_STARKNET_TX_HASH_NOT_FOUND", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Transaction hash not found (code 29)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonBehind,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetDuplicateTx = registerError(&RouterError{
		Code: 3333, Name: "CHAIN_STARKNET_DUPLICATE_TX", Category: CategoryExternal,
		Description: "Duplicate transaction in mempool (code 59)", Retryable: false,
		MayHaveReachedNode:  true,
		Class:               spectypes.ErrorClassC2,
		RequestOrDataAnswer: true,
	})
	RouterErrorChainStarknetTxVersionUnsupported = registerError(&RouterError{
		Code: 3334, Name: "CHAIN_STARKNET_TX_VERSION_UNSUPPORTED", Category: CategoryExternal,
		Description: "Unsupported transaction version (code 61)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainStarknetUnexpectedError = registerError(&RouterError{
		Code: 3335, Name: "CHAIN_STARKNET_UNEXPECTED_ERROR", Category: CategoryExternal,
		Description: "Unexpected server error (code 63)", Retryable: true,
		Class: spectypes.ErrorClassC5,
	})

	// Bitcoin/UTXO-specific (3340-3359) — Tier 2
	// Source: Bitcoin Core src/rpc/protocol.h
	RouterErrorChainBitcoinVerifyError = registerError(&RouterError{
		Code: 3341, Name: "CHAIN_BITCOIN_VERIFY_ERROR", Category: CategoryExternal,
		Description: "Transaction/block verification failed (RPC_VERIFY_ERROR, Bitcoin -25)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainBitcoinVerifyRejected = registerError(&RouterError{
		Code: 3342, Name: "CHAIN_BITCOIN_VERIFY_REJECTED", Category: CategoryExternal,
		Description: "Transaction rejected by network rules (RPC_VERIFY_REJECTED, Bitcoin -26)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainBitcoinAlreadyInChain = registerError(&RouterError{
		Code: 3343, Name: "CHAIN_BITCOIN_ALREADY_IN_CHAIN", Category: CategoryExternal,
		Description: "Transaction already confirmed (RPC_VERIFY_ALREADY_IN_CHAIN, Bitcoin -27)", Retryable: false,
		MayHaveReachedNode:  true,
		Class:               spectypes.ErrorClassC2,
		RequestOrDataAnswer: true,
	})
	RouterErrorChainBitcoinWalletInsufficientFunds = registerError(&RouterError{
		Code: 3344, Name: "CHAIN_BITCOIN_WALLET_INSUFFICIENT_FUNDS", Category: CategoryExternal,
		Description: "Wallet UTXO coin selection failed (RPC_WALLET_INSUFFICIENT_FUNDS, Bitcoin -6). Distinct from EVM CHAIN_INSUFFICIENT_FUNDS (3003) which is a tx submission failure.", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
	})
	// CHAIN_BITCOIN_INVALID_PARAMETER: an RPC_INVALID_PARAMETER (-8) that no narrower Bitcoin row
	// reads (MAG-4448). bitcoind raises -8 for a parameter the caller got wrong and for this node's
	// own state, such as an index it was not started with, and the code alone cannot tell them
	// apart. So another provider is asked and the endpoint is not blamed, the data-scope axis. A row
	// that makes a -8 message the caller's needs a production example (rulebook Q229).
	RouterErrorChainBitcoinInvalidParameter = registerError(&RouterError{
		Code: 3345, Name: "CHAIN_BITCOIN_INVALID_PARAMETER", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Invalid parameter, or a parameter this node cannot serve (RPC_INVALID_PARAMETER, Bitcoin -8); another provider may answer", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonMethodOff,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY: an RPC_INVALID_ADDRESS_OR_KEY (-5) that no narrower
	// Bitcoin row reads (MAG-4448). bitcoind raises -5 for a key or descriptor the caller got wrong
	// and for an object this node does not hold, so it is read as -8 is: another provider is asked
	// and the endpoint is not blamed. Its Description must not hold a phrase a caller's-mistake text
	// row matches ("invalid address"): ShouldRetryError re-reads a wrapped error's text, which
	// carries the Description, and would end the relay.
	//
	// It is C3 pruned, not a not-found row (MAG-5279), so it keeps failing over up to the error
	// limit, as on main: what this node does not hold, another may. At runtime the reason decides
	// only that: IsNotFoundRow reads not_found and nothing else, so pruned and behind route the same;
	// the reason is the label the spec rows and their validation compare. Both shapes this catch-all
	// sees are data this node does not have to hand: gettxoutproof's "Transaction not yet in block"
	// from a node without -txindex (bitcoind v28.1 src/rpc/txoutproof.cpp:26-29), which a node with
	// the index answers, and getblock's "block height not in best chain", a block this node's best
	// chain does not hold, whether it lags or sits on another branch. pruned names that for both, as
	// the -txindex rows above read NODE_DATA_NOT_HELD; behind would claim a lag the error does not
	// state, and is wrong for the -txindex shape. Whether it should be a not-found row is an open
	// product question.
	RouterErrorChainBitcoinInvalidAddressOrKey = registerError(&RouterError{
		Code: 3346, Name: "CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "A key, address or object this node rejects or does not hold (RPC_INVALID_ADDRESS_OR_KEY, Bitcoin -5); another provider may answer", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// CHAIN_BITCOIN_DESERIALIZATION_ERROR: RPC_DESERIALIZATION_ERROR (-22), raw data the request
	// carries that bitcoind cannot decode: a transaction ("TX decode failed"), a PSBT, a block or a
	// header (MAG-5674). Every node decodes the same bytes the same way, so it is the request's
	// answer, as -25 to -27 are, and not the endpoint's fault. It is not retried, inside a 2xx or a
	// 5xx, for a read or a write: inside a 5xx a body the chain's own rows read keeps its verdict for
	// the retry (rpcsmartrouter's retryVerdict, MAG-5248), so a read inside a 500 ends at the first
	// reply too.
	RouterErrorChainBitcoinDeserializationError = registerError(&RouterError{
		Code: 3347, Name: "CHAIN_BITCOIN_DESERIALIZATION_ERROR", Category: CategoryExternal,
		Description: "Raw data in the request could not be decoded (RPC_DESERIALIZATION_ERROR, Bitcoin -22)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	// CHAIN_BITCOIN_TYPE_ERROR: RPC_TYPE_ERROR (-3), a parameter whose JSON type the method does not
	// take (MAG-5674). bitcoind versions disagree on some of them, so another provider is asked and
	// the endpoint is not blamed: the data-scope axis. The second parameter of sendrawtransaction and
	// testmempoolaccept, for example, was the boolean allowhighfees up to v0.18 and is the amount
	// maxfeerate since v0.19: a newer node refuses the boolean with -3 "Amount is not a number or
	// string", and an older one reads it.
	RouterErrorChainBitcoinTypeError = registerError(&RouterError{
		Code: 3348, Name: "CHAIN_BITCOIN_TYPE_ERROR", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "A parameter of a type this node does not take (RPC_TYPE_ERROR, Bitcoin -3); another provider may answer", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonVersion,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})

	// NEAR-specific (3360-3379) — Tier 2
	// Source: NEAR RPC docs (error names in JSON-RPC error.cause.name)
	// CHAIN_NEAR_UNKNOWN_BLOCK and CHAIN_NEAR_UNKNOWN_CHUNK: not produced yet, or garbage-collected on
	// this node, which an archive node may still hold. They are pruned rows, not not-found rows
	// (MAG-5279, R&D ruling 12-09): another provider is asked, up to the error limit.
	RouterErrorChainNEARUnknownBlock = registerError(&RouterError{
		Code: 3360, Name: "CHAIN_NEAR_UNKNOWN_BLOCK", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Block not found or garbage-collected (UNKNOWN_BLOCK)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainNEARUnknownChunk = registerError(&RouterError{
		Code: 3361, Name: "CHAIN_NEAR_UNKNOWN_CHUNK", Category: CategoryExternal,
		SubCategory: SubCategoryDataScope,
		Description: "Chunk not found (UNKNOWN_CHUNK)", Retryable: true,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainNEARInvalidShardID = registerError(&RouterError{
		Code: 3362, Name: "CHAIN_NEAR_INVALID_SHARD_ID", Category: CategoryExternal,
		Description: "Shard ID does not exist (INVALID_SHARD_ID)", Retryable: false,
		Class:                spectypes.ErrorClassC2,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorChainNEARNotSyncedYet = registerError(&RouterError{
		Code: 3363, Name: "CHAIN_NEAR_NOT_SYNCED_YET", Category: CategoryExternal,
		Description: "Node still syncing (NOT_SYNCED_YET)", Retryable: true,
		Class: spectypes.ErrorClassC5,
	})

	// Tron-specific (3380-3399) — Tier 2
	// Source: java-tron's GetBlockServlet, which writes Wallet.getBlock's IllegalArgumentException
	// message alone (fillResponse).
	//
	// CHAIN_TRON_BLOCK_HASH_NOT_HELD (MAG-5449, MAG-5250): "id must be legal block hash.", an id that
	// is no block hash, or a well-formed hash whose block number (its first 8 bytes, BlockId) is above
	// this node's head: a node behind the others, asked for a new block. The router cannot tell which,
	// so another provider is asked and this one is not blamed. Its flags are the ones
	// NODE_UNRECOGNIZED_ERROR gave this row before it had its own verdict (node capability, retried,
	// not scored as a fault), so retry, scoring and hold-off are as they were; only the name and code
	// say what the row recognises. A row recognises the reply, so it is Part I's C3, "a row saying
	// this node is behind the block or slot the caller asked for", and never R-G's unknown, which is
	// an error no row recognises. It declares no class: Tron's table is not in the specs yet
	// (familiesNotYetInSpecs), so it is no Step 1 family's own verdict (SpecRowFamilies).
	//
	// Its condition, a block this node does not hold, reads as the registry's DataScope contract
	// ("the answer you want is not here", docs/ERROR-REGISTRY-DESIGN.md). NEAR's 3360
	// CHAIN_NEAR_UNKNOWN_BLOCK is DataScope. The node-capability flags are kept on purpose: they are
	// the old NODE_UNRECOGNIZED_ERROR row's, so the reply is retried and scored as before. DataScope
	// would change scoring: OnSessionDataNotHeld releases the session without sampling availability
	// or latency. That move is a follow-up with its own ticket, not part of a metrics change (MAG-5250).
	// It goes with Part I's C3 "Score sample: none", which the node-capability C3s do not follow yet.
	RouterErrorChainTronBlockHashNotHeld = registerError(&RouterError{
		Code: 3380, Name: "CHAIN_TRON_BLOCK_HASH_NOT_HELD", Category: CategoryExternal,
		SubCategory: SubCategoryNodeCapability,
		Description: "Tron: no block this node holds has the id (\"id must be legal block hash.\"): an id that is no block hash, or a new block on a node behind the others; another provider may serve it", Retryable: true,
		RequestOrDataAnswer: true,
	})
)

// ---------------------------------------------------------------------------
// Layer D: User Errors (External) — range 4000-4999
// Errors caused by malformed or invalid client requests.
// ---------------------------------------------------------------------------

// Layer D errors are classified for metrics/observability but do NOT receive
// special CU treatment — providers still charge normal CU for processing
// invalid client requests (since responses are not cached and the provider
// does real work on every call).
var (
	RouterErrorUserParseError = registerError(&RouterError{
		Code: 4001, Name: "USER_PARSE_ERROR", Category: CategoryExternal,
		Description: "Invalid JSON in request", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorUserInvalidRequest = registerError(&RouterError{
		Code: 4002, Name: "USER_INVALID_REQUEST", Category: CategoryExternal,
		Description: "Request is not a valid JSON-RPC/REST/gRPC object", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorUserInvalidParams = registerError(&RouterError{
		Code: 4003, Name: "USER_INVALID_PARAMS", Category: CategoryExternal,
		Description: "Invalid method parameters", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorUserInvalidBlockFormat = registerError(&RouterError{
		Code: 4004, Name: "USER_INVALID_BLOCK_FORMAT", Category: CategoryExternal,
		Description: "Invalid block number format (e.g., non-hex)", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorUserInvalidAddress = registerError(&RouterError{
		Code: 4005, Name: "USER_INVALID_ADDRESS", Category: CategoryExternal,
		Description: "Invalid address format", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorUserRequestTooLarge = registerError(&RouterError{
		Code: 4006, Name: "USER_REQUEST_TOO_LARGE", Category: CategoryExternal,
		Description: "Request body exceeds size limit", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
	RouterErrorUserInvalidHex = registerError(&RouterError{
		Code: 4007, Name: "USER_INVALID_HEX", Category: CategoryExternal,
		Description: "Invalid hex encoding", Retryable: false,
		WriteAnswerForwarded: true,
		RequestOrDataAnswer:  true,
	})
)
