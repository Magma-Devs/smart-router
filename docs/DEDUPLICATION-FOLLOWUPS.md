# Decisions from MAG-4924

These decisions close the behavior questions carried from MAG-4279. They retain
existing runtime contracts; the implementation change shares the JSON-RPC and
Tendermint message walk and removes its four `nolint:dupl` suppressions.

## Subscription pools (#614)

Keep the transport policies separate:

- A gRPC reconnect creates a replacement channel even when another channel is
  healthy. A healthy sibling does not establish that the failed stream's channel
  was replaced. WebSocket reconnect can reuse its healthy socket.
- A gRPC waiter observes the attempt it waited for and retries if that attempt's
  caller cancelled. Another caller's cancellation does not establish an upstream
  failure. Existing `TestUpstreamGRPCPool_ReconnectWithBackoff_*` tests pin this.
- Only WebSocket prunes unhealthy connections on pick. Its listener marks a dead
  socket unhealthy. gRPC channels handle connectivity transitions internally;
  an individual stream failure does not make the whole channel disposable.

The gRPC shared backoff ladder and WebSocket per-reconnect ladder remain distinct.
A WebSocket reconnect gives up when its ladder runs out. A gRPC reconnect waits
once and dials once; past the ladder's last rung it waits that rung before each
dial, so running out of rungs does not stop it dialing. MAG-4873/#646 removed the
redial with no wait. Departed pools and pending-wait cancellation were fixed in #746.
The per-client WebSocket disconnect watcher remains as recorded in Jira comment
32310: cancelling `StartSubscription` releases the client.

## Error classification (#613)

Keep the HTTP endpoint-health adapter distinct from retry classification:

- HTTP 408 and unregistered 4xx do not disable the endpoint based on status alone.
  They do not establish that the node is broken; this health decision does not
  make their registry verdict terminal or prevent retry.
- The adapter's historical 501 result is unreachable at its callers, which handle
  unsupported methods before consulting it. Retain the compatibility result;
  501 is still a capability verdict in the registry, not a reason to change retry.
- `TestClassifyHTTPStatus_GivesTheStatusRulesAnswerForEveryStatus` and
  `TestClassifyHTTPStatus_OverridesWhereTheRegistryDisagrees` pin the distinction.

For gRPC codes 3, 5, 10, 11 and 12, retain the structured code verdict before
rate-limit message matching. Invalid arguments and an aborted submission must
not become retryable because free-form text mentions a rate limit. Data-scope
and capability answers retain their own routing behavior. Transport hold-off
may still honor rate-limit text; that does not change the request's retry class.
`TestGRPCRateLimitTexts_TheCodeRowsAboveStillDecide` covers all five codes and
all entries in the shared rate-limit vocabulary.

The non-retryable-body-in-5xx question was resolved by MAG-4448/#723:
`retryVerdict` ends a relay on established caller mistakes, while provider-specific
limits and ambiguous text retain failover. The body can independently determine
endpoint health. `direct_http_status_body_test.go` covers this through the direct
relay sender, including gateway statuses and Bitcoin JSON-RPC 1.0.

Do not add a blanket short-circuit on an attached `RouterError` (formerly
`LavaError`) to the raw node classifier. An attached verdict can be the retry
verdict rather than the body's endpoint-health verdict. The sender and health
path must retain those separate meanings. Consumers that explicitly read the
typed retry verdict already use `common.AsRouterError`; `healthVerdict` deliberately
reopens the underlying HTTP status body before trusting that wrapper. The original
error and cancellation sentinels remain reachable through wrapping.

## Tendermint URI and batch directives (#611)

Keep the URI chain proxy's HTTP 200 wrapper and omission of node headers. This
proxy is used for verification/health; it is not the direct client relay path,
and those callers read its JSON-RPC body rather than its status or node headers.
Changing it would widen a refactor into a new proxy contract. GraphQL's 405
`Allow` header was already shipped in MAG-4524/#719.

Retain the interface-specific singleton batch directive:

- JSON-RPC batches have no standalone method directive.
- Tendermint keeps the matching directive for a one-element batch. In particular,
  its listener needs `UNSUBSCRIBE_ALL` to answer locally with an array. Removing
  the directive sends that request upstream instead and breaks
  `TestTendermintRpcChainListener_UnsubscribeAllReplies`.
- Combined multi-method APIs do not match a single-method directive.

The directive is assigned when building each interface's batch envelope; it does
not require separate message walks. Both parsers now use `walkRPCMessages` for
API lookup, headers, block parsing, category/cost aggregation and add-on conflict
checks. JSON-RPC retains its internal-path lookup, Ethereum archive-depth rule
and genesis lower-bound normalization. Each interface retains its response-error
checker. `TestRPCBatchRetainsInterfaceDirectivePolicy` covers standalone,
singleton and multi-element inputs on both interfaces.

The broad `.golangci.yml` exclusion was replaced in #763 by four targeted
`//nolint:dupl` annotations. This change removes the four annotations and the
obsolete explanatory comment because the duplicate walks are gone.

## Unary gRPC keepalive (#524)

Keep streaming keepalive out of unary channels. Unary calls have request deadlines,
the connector bounds dials and trims returned idle clients, and a later call can
redial. Streaming channels need proactive liveness for a long-lived flow that a
middlebox can forget. Copying their ping policy into unary connections can trigger
server enforcement and GOAWAY without improving a bounded unary request. Shared
TLS, authentication and receive-size options still apply to every dialer.
