# relay_end event

The router writes one `relay_end` line when a relay ends. It is a declared event: readers select it
by `"event":"relay_end"` and parse it by `schema`, never by message text. This document is the
contract for `schema` 2.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is: `utils.LogEvent` writes through a copy of each
  logger with its level filter off. A router at `warn` writes it too.
- **Exactly once per relay.** Every request a listener hands to the router ends in one `relay_end`,
  on every exit path, including requests refused before anything was sent upstream, cache hits,
  and subscription requests (see [Subscription requests](#subscription-requests)).
- **Redacted.** `error` and `attempts[].message` go through the router's own redactor
  (`utils.RedactSecrets`) and are capped at 512 bytes plus the `...truncated...` marker, which
  replaces the middle of a longer text. A gRPC call that never reached its node, and a gRPC
  subscription that could not start, write the node's address as `[address]`
  (`common.RedactNodeAddress`); `upstream` names the node by provider. Any other error of a relay
  or of a WebSocket subscribe or unsubscribe writes the node's host as `upstream` names the node,
  and an IP address as `[address]` (`common.RedactNodeAddressAs`): `lookup node-a: no such host`.
  The router's reply to a relay no node answered names neither the node nor the kind of transport
  failure: one sentence of the router's own, `No provider answered this request.` on REST, JSON-RPC
  and Tendermint RPC (MAG-5200, MAG-5255, MAG-5247).
- **Log lines.** Every log line that names a node url writes it, in its `endpoint` field or in a
  field named for it (`endpoints`, `endpointURL`, `newEndpoint`), as its provider name and the url's
  fingerprint (`metrics.NodeLogName`): `node-a/7b58e34d`, or the
  fingerprint alone where the line has no provider name: a chain tracker's lines (one tracker polls
  a url for every provider that lists it), a direct connection's lines, an endpoint's health
  lines, the node-url checks of `common`, and a url with no provider name. The relay lines that
  name the provider alone (`direct RPC relay failed in goroutine` and the others keyed by the
  session) write its name: `node-a`. The fingerprint is the `url` label of the url's per-url series
  (`metrics.URLFingerprint`). The `config_effective` event lists each provider's urls by the same
  fingerprint (`providers[].urls[].fingerprint`), which maps a line's `endpoint` to its provider
  and url. An error such a line logs names the node as `relay_end` does: its host is written as
  the provider name, or as the fingerprint where the line has none, and an IP address as
  `[address]` (`metrics.NodeError`).
- **Spans.** A sender's client span names the node as its log lines do: `net.peer.name` holds the
  node's log name, and the error it records names the node as `relay_end` does. A span records
  the url's scheme (`http.scheme`) and port (`net.peer.port`), and no other part of it: no
  `http.url`.

```json
{"level":"info","event":"relay_end","schema":2,"GUID":"7003","stateful":true,"method":"eth_sendRawTransaction","api_interface":"jsonrpc","selection":"stateful","outcome":"ok","stop_reason":"Success","served_by":"node-b","status":200,"has_reply":true,"error_code":"","error":"","latency_ms":305,"is_batch":false,"request_bytes":304,"reply_bytes":102,"tx_hash":"0x2620d49b3fa2ff073b49bce2b5f0382521afd075691e695251929cd67be4f460","attempts":[{"upstream":"node-a","outcome":"node_error","error_code":"CHAIN_NONCE_TOO_LOW","message":"nonce too low: next nonce 7, tx nonce 6","node_code":-32000,"latency_ms":2,"returned_to_client":false},{"upstream":"node-b","outcome":"ok","error_code":"","message":"","latency_ms":304,"returned_to_client":true}],"time":1792323767487910421,"message":"relay_end"}
```

`protocol/rpcsmartrouter/testdata/relay_end/` holds one event per exit path, checked by
`TestRelayEnd_*`.

## Where it is written

| Request | Code path | Writes `relay_end` |
| --- | --- | --- |
| HTTP: JSON-RPC, REST, Tendermint (POST and URI), GraphQL; gRPC unary | `SendRelay` → `ParseRelay` fails | `SendRelay`, then returns |
| the same, parsed | `SendRelay` → `SendParsedRelay` | `SendParsedRelay`, from one `defer` that every return passes through |
| WebSocket frame (JSON-RPC and Tendermint), parsed, not a subscription | `ClientWebsocketManager` → `SendParsedRelay` | `SendParsedRelay` |
| WebSocket frame that does not parse | `ClientWebsocketManager` → `ParseRelay` fails | `ReportRejectedRelay` (`chainlib.RelayRejectionReporter`) |
| WebSocket subscribe, unsubscribe or unsubscribe-all frame | `ClientWebsocketManager` → the WebSocket subscription manager | `ReportSubscriptionRelay` (`chainlib.SubscriptionRelayReporter`), once the manager returns |
| gRPC call to a server-streaming method the spec tags as a subscription | the stream callback → the gRPC subscription manager | `ReportSubscriptionRelay`, once the stream opens or fails to |

A gRPC call on a chain with server-streaming methods is parsed first by the stream callback, which
hands anything that is not a subscription to the unary path above.

Not written for: the messages a subscription pushes to its client; the teardown of a client's
subscriptions when its socket closes or its stream ends; WebSocket frames refused by the
connection's rate limit (refused before they are parsed, and counted on the connection's
[`connection_end`](CONNECTION-END-EVENT.md)); requests a listener refuses before calling
the router (an HTTP 405, for one); the router's own health and probe relays.

## Fields

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `event` | string | always | `"relay_end"` |
| `schema` | number | always | `2` |
| `GUID` | string | always | The request's GUID in decimal: the value every narrative line of the request carries under `GUID`, and the guid its client gets in an error reply (`error.data.guid` in the router's own replies on REST, MAG-5255, and on JSON-RPC and Tendermint RPC, MAG-5247; `Error_GUID` on the other interfaces), and the `Router-Guid` header. Each WebSocket frame is a relay with a GUID of its own. `""` if the context carries none. |
| `connection` | string | WebSocket relays | The GUID of the WebSocket connection the relay came on, which the connection's own lines and its [`connection_end`](CONNECTION-END-EVENT.md) carry. Groups a connection's relays. |
| `customer` | string | when the request names a customer | The request's customer id: the `customer-id` header of an HTTP request, of a WebSocket connection's upgrade request (every frame on the connection carries it, a frame that does not parse too), or of a gRPC call's metadata. Absent when the header is absent or empty, which the listeners pass on as `DefaultDappID`, and when it is `DefaultDappID`. Written as the caller sent it, without the metrics' `customer` label's budget: made valid UTF-8 (each run of invalid bytes becomes U+FFFD) and cut to at most 128 bytes at a character boundary. |
| `request_id` | string | when the caller sent `X-Request-Id` | The header's first value, the id the request's narrative lines carry under `request_id`. Read on HTTP requests (`X-Request-Id`) and gRPC calls (`x-request-id` metadata); a WebSocket frame and a WebSocket subscription request carry none, because the WebSocket listener does not read the header. Cleaned like `customer`. |
| `task_id` | string | when the caller sent `X-Task-Id` | The header's first value, read and cleaned like `request_id`. |
| `tx_id` | string | when the caller sent `X-Tx-Id` | The header's first value, read and cleaned like `request_id`. The caller's own id for the request, not a chain's: the transaction's id on its chain is `tx_hash`. |
| `stateful` | boolean | always | `true` when the parsed api's category is stateful (`chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS`), whichever selection path served it (chosen, pinned or sticky); `false` otherwise, and for a request that did not parse. |
| `method` | string | always | The parsed api name with any leading `/` removed: `cosmos/tx/v1beta1/txs`, `eth_sendRawTransaction`, `cosmos.bank.v1beta1.Query/Balance`. A batch joins its methods with `&`. A method the spec does not list carries the parser's default name, `Default-` and what the client sent. It is kept where the request names the method itself: `jsonrpc`, `graphql` (a root field), `grpc` (a service method), and a `tendermintrpc` JSON-RPC body over POST or WebSocket. It is written `Default-REDACTED` where the name is the client's URL path and query, which may carry a credential: every `rest` request and a `tendermintrpc` URI request. A REST api named the root path is written `/`, which the collector leaves alone. Capped at 256 bytes plus the `...truncated...` marker. `""` only for a request that did not parse. |
| `chain` | string | always | The listener's chain, as the spec names it: `ETH1`, `COSMOSHUB`. A router serves one chain per listener, so this places a request that never reached an upstream too. |
| `api_interface` | string | always | The listener's interface: `jsonrpc`, `rest`, `tendermintrpc`, `grpc`, `graphql`. |
| `selection` | string | always | `stateless`, `stateful` or `cross_validation`; `subscription` for a subscription request, which a subscription manager serves. `""` when the relay ended before a relay processor existed: a request that did not parse, invalid cross-validation headers, or a subscription method sent over HTTP on JSON-RPC or Tendermint RPC, or a batch that holds one, which the router refuses before any provider is selected (MAG-5279). |
| `outcome` | string | always | What the client got; see [outcome](#outcome). |
| `stop_reason` | string | always | Why there was no further attempt: `Success`, `Stateful`, `CrossValidation`, `Pinned` (the request named its upstream with `router-stickiness`, or with `router-select-provider` and no `router-select-provider-allow-retry: true`, so it is not retried or hedged on another one), `PinnedProviderUnavailable` (the upstream the request named could not take it: unknown, blocked or busy, or, for a request that is not retried on another one, too far behind the chain tip; nothing was sent), `NonRetryableNodeError`, `PermanentProtocolError`, `UnlistedMethodRefused`, `NotFound` (a second provider gave the not-found the not-found rule answers with: a not-found row, a verdict that declares C3 `not_found`, such as Solana's -32009, MAG-5279; bitcoind's -5 transaction or block not-found, MAG-4448; a null Sui transaction lookup, MAG-4909 R23; or a JSON-RPC null for a block named by its number, MAG-5933. The node's reply is the answer, and the relay ends without waiting for an attempt still out), `MaxRetriesReached`, `BatchDisabled`, `ErrorToleranceExceeded`, `DecidingAttemptUnanswered` (every failure of a read was a fault held until another provider answers: the node's own error document, or on REST a 2xx that is not the node's answer or a redirect not followed, and the one attempt the read then made past its limits, its deciding attempt, had not answered within one attempt window: the client gets the read's own error, and that attempt runs on to its own budget), `AllProvidersExhausted`, `FirstMessageFailed`, `BatchSendFailed`, `ProcessingTimeout` (the budget ran out), `CallerGone` (a WebSocket or gRPC client hung up), `CrossValidationGroupsQuiet`. `""` when the relay ended before its state machine named a reason: `selection` is `""`, the cross-validation capacity check refused the request, or a `router_error` stopped it; always `""` for a subscription request. |
| `served_by` | string | always | The upstream whose reply reached the client; `"Cached"` for a cache hit and for another request's answer the request waited for ([merge](#merge)), as the provider-address reply header says. For a subscription request, the upstream its subscription lives on. `""` when the client got an error, and for a subscription request the router answered itself. |
| `status` | number | always | The HTTP status on the router's result; over `grpc`, a node's error and a transaction send whose outcome is unclear write a gRPC status instead (the end of this row). When every attempt failed with a protocol error, it is the status the client gets: the upstream's own status when an upstream answered (a `429` included), `504` when no upstream answered in time (a connect timeout, the request's deadline, or a hung upstream that never answered), and `502` when every attempt failed in transport otherwise (MAG-4218, MAG-4481). An upstream's answer under any status but a 2xx whose body is in a content coding the router cannot decode is not forwarded: it counts as no answer, so a request no other upstream answered gets `502` too, and its outcome is counted as that `502`. A `429` is the exception: it goes back as the node's `429` with its `Retry-After` and no body (MAG-6466). `0` when the router returned no result or one without a status; the listener then answers with its own status. On REST, JSON-RPC and Tendermint RPC a failed request's `status` is always the status the client got over HTTP, the listener's own replies included: `400` for a request it refused (a body that is not JSON or holds no request, a batch over the size limit, a disabled method, a named provider it does not have, and on JSON-RPC and Tendermint RPC a request no collection of the spec takes: a Tendermint request that names no method, or a method the spec does not list sent on no path of a spec whose collections all sit on internal paths), `405` for a method the listener or the path is not served with, `503` when no provider can serve the request and for cross-validation its providers cannot staff, where the router's result carries `500` or nothing (MAG-5255, MAG-5247). Cross-validation only the caller's own headers make impossible is `400` on every HTTP interface, GraphQL included, the status of the listener's `REQUEST_REFUSED`, where the router's result carries `500` (MAG-6223). A subscription method sent over HTTP on JSON-RPC or Tendermint RPC, or a batch that holds one, is `400`, the status of the router's `REQUEST_REFUSED` (MAG-5279). A request sent in a WebSocket frame records the status a POST of the same request gets: the frame carries the same error. A router built with masked errors answers a no-answer failure with `500` on GraphQL while this field keeps `502` or `504`; REST, JSON-RPC and Tendermint RPC answer it with `502` or `504` in masked builds too. A `write_unknown` is the status the client gets: `200` on JSON-RPC, Tendermint RPC and GraphQL, whose clients would send a write again on a 5xx (MAG-5122, MAG-5232), `500` on REST. A JSON-RPC or Tendermint RPC write that was not sent is `200` too, the status of the router's reply that says so (`Router-Write-Outcome: not_sent`), and a REST one the status of its router error (`502` `NO_PROVIDER_ANSWER`, or `504` when the budget ran out before a copy was dispatched, `503` `NO_PROVIDERS`, `500` `PROVIDER_UNAVAILABLE`; MAG-5256): its `outcome` is `no_answer` when copies were dispatched and each failed before a byte of it left the router (a refused connection, for one), and `rejected_before_dispatch` when none was dispatched, as when no provider can serve it or the provider `router-select-provider` named cannot be asked. A write pinned to a name the router does not have is `400` on JSON-RPC and Tendermint RPC: the listener refuses it with `REQUEST_REFUSED` (MAG-5247). A REST write the listener refuses, a pin to a name the router does not have or a `router-providers-block` that names every provider that could serve it, is the listener's `400`, with `Router-Write-Outcome: not_sent` on its reply (MAG-5255, MAG-5256); one whose route has no provider at all is `503`, `NO_PROVIDERS`. `0` for a subscription request. **Over `grpc`:** `200` for a reply, a transaction a node refused inside an OK reply included; on any other `node_error`, the node's gRPC status, `1` to `16` (`3` for `INVALID_ARGUMENT`, `5` for `NOT_FOUND`), which the attempt carries as `grpc_status`; on a `write_unknown`, `2` (`UNKNOWN`) for a transaction send that has a [write verdict](#grpc-write-verdicts) and `500` for any other write. Every other failure keeps the HTTP number on the router's result while the client gets a gRPC status: `0` when the router returned no result, as on a `rejected_before_dispatch` because the provider the request named cannot take it; `500` for cross-validation that fails, refused before dispatch (headers that ask for more providers than the router has, which the client gets as `INVALID_ARGUMENT`, or providers that cannot staff it) or ended without an agreed reply; and the number above for a relay no upstream answered, such as `502` or `504`. A reader that groups by HTTP class takes three-digit values only, and files a cross-validation refusal of the caller's own headers under `5xx`. |
| `has_reply` | boolean | always | `true` exactly when `outcome` is `ok` or `node_error`: the client got an upstream's or the cache's reply, or, to a subscription request, the router's own answer. `false` on a `no_answer` whose client was sent an upstream's error status and body as is (a `503`, a `429`): the relay failed, and `status` is that upstream's status (MAG-4481). |
| `error_code` | string | always | The verdict name of why the relay did not end `ok`: a registered router verdict (`protocol/common/error_codes.go`) or a chain's own, defined in its lava-specs spec with a class and reason, which has no number (PRD per-chain error classification §2.3); see [error_code](#error_code). `""` on `ok`. |
| `error` | string | always | `node_error`: the node's error message. A transaction a node refused inside a normal reply is written as `cosmos tx refused: code <code>, codespace <codespace>: <log>` or `tron tx refused: <code>: <message>`. A failed `abci_query` is written as `abci query failed: code <code>, codespace <codespace>: <log>`, and a CosmWasm smart query whose contract run failed, on gRPC or REST, as `contract query failed: <the node's text>`. `write_unknown`: why the outcome is unknown ("transaction status unclear: …"), the router's own account; the client reads Part I's sentence instead ("Status unknown - this transaction may have been broadcast. Look up <hash> before signing anything new."), on REST as on JSON-RPC and Tendermint RPC. Any other failure: the error the relay ended with. `""` on `ok`. |
| `latency_ms` | number | always | Milliseconds from the router taking the request to the event. A request that parses is timed from `SendParsedRelay` (the parse is not counted); one that does not, from `SendRelay`; a WebSocket frame that does not parse, from its parse. |
| `is_batch` | boolean | always | A JSON-RPC batch. A batch refused while it is parsed (too large, or not accepted by the chain) is `true` too. |
| `request_bytes` | number | when the request has a body | The length in bytes of the request data the router relays: a JSON-RPC, Tendermint or GraphQL body (a batch's whole body), a REST request's body, a gRPC call's message. Absent for a request without one (a REST `GET`, a Tendermint URI request) and for a request that did not parse. |
| `reply_bytes` | number | when `has_reply` is `true`, except on a subscription request | The length in bytes of the upstream's or the cache's reply, the body the router returns to its listener for the client. `0` for an empty reply. Absent when the client got an error (`write_unknown` included), and on a subscription request, whose answer the subscription manager writes. |
| `requested_block` | number | when the request names a block | The block number the request names, as the spec's block parsing reads it at parse time: `100` for `eth_getBlockByNumber("0x64")`, `0` for the genesis block. For a range, its later end (`toBlock`). Absent when the request names a tag (`latest`, `earliest`, `pending`, `safe`, `finalized`) or a range that ends at one, when its api names no block, and for a request that did not parse. |
| `seen_block` | number | when the router knew a fresh chain tip | The chain tip the router knew when it parsed the request, from its own chain state (`RelayPrivateData.SeenBlock`): the height the router resolves the request's `latest` against and reads its cache with. Not a value the client sends. Absent when the router had no fresh tip, and for a request that did not parse. |
| `served_block` | number | when a provider's reply to a request for the chain's latest block reached the client | The chain head that reply reported: the block of an `eth_blockNumber` or `eth_getBlockByNumber("latest")` reply and of their equivalents on other chains (the spec's `GET_BLOCKNUM` method, and its `GET_BLOCK_BY_NUM` method asked for `latest`). Absent on a cache hit, on a reply about a historical block, on a JSON-RPC batch, over REST and GraphQL, on the Solana family (a reply's slot follows the commitment its client asked for), and when the client got an error. `seen_block` is the head the router knew before it sent the request; [`smartrouter_served_lag_blocks`](METRICS.md#consistency) counts how far behind the router's head the reply was as the request ended. Beside the line's time, `served_block` compares the reply with a head read outside this router. |
| `write_outcome` | string | on a REST write whose reply carries `Router-Write-Outcome` | What the client was told of the write (MAG-5256): `unknown`, `rejected` or `not_sent`, the value of the `Router-Write-Outcome` header on its reply. Absent on a write whose reply carries none: a copy the chain took, and the node's own reply that goes back as it came while the chain's REST write rows have not shipped (a bare caller status or the node's refusal under a 2xx when no copy may have run, an answer under a 2xx that the transaction is already in a mempool), the node's verdict a chain row claims under its status when no copy may have run (Aptos's 507 `mempool_is_full`), and a reply that says the slot is already used under a 5xx when no copy may have run. A copy's empty or plain-text 2xx is a copy the chain took, with no `write_outcome`, unless the chain declares `plain_text` and the list does not name the write: then it may have run, as an HTML 2xx may on any chain, and a write no copy served is `unknown` (MAG-6260). Each attempt's own `write_outcome` is a different field: what one copy says, where its chain's list reads it. |
| `tx_hash` | string | on a transaction submit whose reply names the transaction, on every `eth_sendRawTransaction` whose request carries a signed transaction, on every Sui GraphQL or gRPC write whose request carries the transaction's bytes, and on every REST submit whose reply names its transaction or whose chain has a formula for its request | The transaction's id on its chain, written as the chain writes it: `0x` and 64 lowercase hex digits on EVM chains and Substrate chains, base58 on Solana and Sui and base58check on Tezos, 64 hex digits in the node's case on Cosmos (uppercase when computed), 64 lowercase hex digits on Concordium, Stellar, Cardano, Tron, Bitcoin and Bitcoin Cash. Read from the reply the client got. For `eth_sendRawTransaction`, and for Sui's GraphQL and gRPC writes, it is computed from the transaction in the request when the reply returns none, so a refused write, a `write_unknown` or a `no_answer` still names a hash to look up. A REST submit's is the one its reply names, the node's own word on the transaction it took, and where no reply names one (a write nobody answered, a refusal), the one its chain's formula computes from the request (MAG-5257). A JSON request's field is read by its key as the node reads it. The hash a write's stated verdict hands the client (`Router-Tx-Hash`, once REST writes state one) is the same: the hash the node's reply the client gets names, else the formula's. Not read on a batch, or from a reply over 64 KiB. Where each chain's comes from: [Transaction fields by chain](#transaction-fields-by-chain). |
| `tx_status` | string | when the submit's reply reports the transaction's execution | `success` or `failure`: the chain's execution result, as the send reply reports it, and only that. Sui's submits report it; EVM, Solana and Cosmos submits answer before the transaction executes, so their events never carry it (a Cosmos node's acceptance is `tx_code`). An event without `tx_status` says nothing about whether the transaction executed. |
| `tx_error` | string | when `tx_status` is `failure` and the reply names the error | The chain's execution error, redacted and capped like `error`. |
| `tx_code` | number | on a write over `tendermintrpc`, `rest` or `grpc` whose reply names a transaction code | A Cosmos node answers a refused transaction with a normal reply; this is the code inside it: `0` when the node took the transaction, the refusal's code otherwise. The refusal is a node error, so its attempt's `outcome` is `node_error`: on `broadcast_tx_sync`, on `broadcast_tx_commit` by its `check_tx`, and on `BroadcastTx` at height 0 since MAG-5323, where `error_code` names the code; on `POST /cosmos/tx/v1beta1/txs` as before. Read from `result.code` (`broadcast_tx_sync`, `broadcast_tx_async`), `result.check_tx` then `result.tx_result` or `result.deliver_tx` (`broadcast_tx_commit`), or `tx_response.code` (`POST /cosmos/tx/v1beta1/txs`, and `cosmos.tx.v1beta1.Service/BroadcastTx` over `grpc`, whose reply leaves a `0` off the wire); the first non-zero code wins. `broadcast_tx_async` answers before checking, so its `0` means only that the node received the transaction. The same holds for a `POST /cosmos/tx/v1beta1/txs` or a `BroadcastTx` when the request's `mode` is `BROADCAST_MODE_ASYNC`. |
| `tx_codespace` | string | with `tx_code`, when the reply names one | The module the code belongs to, such as `sdk`: a code means something only within its codespace. |
| `tx_log` | string | when `tx_code` is not `0` | The node's reason for the refusal, redacted and capped like `error`. |
| `skipped` | array | when the consistency check passed an upstream over | One entry each time the consistency check passed an upstream over before sending because it was too far behind the chain tip: `upstream`, `lag` (blocks behind the tip), `threshold` (the lag allowed) and `batch` (the batch it was passed over in). A skipped upstream got no request then; it is in `attempts` only if it was sent later, as a stale fallback. |
| `attempts` | array | when `stateful` is `true`, when `outcome` is not `ok`, when the relay took more than one attempt or its only attempt failed (a retry, a hedge, a recovery on another upstream), or when an upstream was skipped | One entry per upstream attempt; see [attempts](#attempts). `[]` when nothing was sent. A read its first attempt answered leaves it out. |
| `cross_validation` | object | when `selection` is `cross_validation` | The rule the request was held to and how its round went; see [cross_validation](#cross_validation). |
| `cache` | object | with `--additional-cache-metrics`, when the router has a cache and the relay reached the cache step | What the cache step did for the request and what the router decided about storing its reply; see [cache](#cache). |
| `merge` | object | when the request waited for another request's answer to its cache key, on a router run with `--inflight-merge` | The wait and how it ended; see [merge](#merge). |

LogQL's `json` parser renders numbers and booleans as strings (`has_reply="false"`, `status="500"`)
and skips arrays; `| json attempts="attempts"` extracts the raw array. The fleet's log collector puts
the static stream label `stateful="1"` on every router line that matches `"stateful":("1"|true)`, so
`{stateful="1"}` selects writes. A field whose name is already a stream label is renamed with an
`_extracted` suffix: on those streams `| json` extracts the field as `stateful_extracted="true"`, and
`| json | stateful="true"` matches nothing. The line filter `|= "\"stateful\":true"` selects writes
on any stream.

`error` and `attempts[].message` are prose for a person. The same failure can read differently on
routers at different `--log-level`s, because an error built by a log formatter whose level is off
skips the formatting. Match failures on `outcome` and `error_code`, never on that text.

## Transaction fields by chain

`tx_hash`, `tx_status` and `tx_error` are read for the methods below, and only on a request that is
not a batch. A reply over 64 KiB is not read. A value whose shape is not the chain's (a hash of the
wrong length, a digest that is not base58) is not written.

| Chain family | `api_interface` | `method` | `tx_hash` from | `tx_status` and `tx_error` from |
| --- | --- | --- | --- | --- |
| EVM | `jsonrpc` | `eth_sendRawTransaction` | The reply's `result` when it is `0x` and 32 bytes of hex; otherwise computed from the signed transaction in `params[0]`, the hash the chain gives it. A transaction that does not decode, or whose signature does not verify, gives none. | Not read: the send reply does not report execution. |
| Solana | `jsonrpc` | `sendTransaction` | The reply's `result`, the transaction's signature (64 bytes in base58). Stellar's `sendTransaction`, which answers with an object, is not read. | Not read: the send reply does not report execution. |
| Sui | `jsonrpc` | `sui_executeTransactionBlock` | `result.digest`. | `result.effects.status.status` (`success`, `failure`) and `result.effects.status.error`, present when the request asked for `showEffects`. |
| Sui | `graphql` | `executeTransaction`, as the operation's only root field | `effects.transaction.digest`, else `effects.digest` (the same digest), in `data`'s one entry: the root field's name, or the client's alias for it. When the reply has neither (the mutation did not select them), or the client got a node error, the router's unknown reply or no reply, computed from the transaction's BCS in the request (`transactionDataBcs`, an argument, a variable or a variable's default, in base64): Base58(Blake2b-256("TransactionData::" and the bytes)), Sui's digest, the one the unknown reply's `tx_hash` hands the client (MAG-4909). Bytes that are not base64 give none. | `effects.status` (`SUCCESS` is `success`, `FAILURE` is `failure`) and `effects.executionError.message`. Only what the mutation selected is in the reply, and what it did not select is not written. |
| Sui | `grpc` | `sui.rpc.v2.TransactionExecutionService/ExecuteTransaction` | The reply's `transaction.digest`, else `transaction.effects.transaction_digest`. When the reply has neither (its read mask left them out), or the client got a node error or no reply, computed from the transaction's BCS in the request (`transaction.bcs.value`): Base58(Blake2b-256("TransactionData::" and the bytes)), Sui's digest. A request with no BCS gives none. | `transaction.effects.status.success` (`true` is `success`, `false` is `failure`) and `status.error.description`. Only what the read mask selected is in the reply; Sui's default is the effects. |
| Cosmos SDK | `tendermintrpc` | `broadcast_tx_sync`, `broadcast_tx_async`, `broadcast_tx_commit` | `result.hash`. | Not read; `tx_code` says whether the node took the transaction. |
| Cosmos SDK | `rest` | `cosmos/tx/v1beta1/txs` (`POST`) | `tx_response.txhash`, on any chain. With none in the reply, on a chain whose node was checked to hash as CometBFT does (the router's `cosmosRESTChains`), computed from the request (MAG-5257): SHA-256 of the transaction's bytes, in uppercase hex. On Celestia (`CELESTIA`, `CELESTIATA`, `CELESTIATM`), whose node hashes a blob transaction's inner transaction, the same for a plain transaction, and for a blob transaction in its plain form (only a `BlobTx`'s fields, each in its own wire type, its inner transaction once, at least one blob, each blob only a `Blob`'s fields, each once and in its own wire type, with a 28-byte namespace ID, and the type ID `BLOB` once) SHA-256 of its inner transaction (MAG-6229). The bytes are read as the SDK's REST gateway reads them, `txBytes` wherever the body writes it, else `tx_bytes` (base64). None is computed for bytes that are no protobuf, or for any other bytes a node would unwrap before hashing (a protobuf whose field 3 is `BLOB` or `INDX`). | Not read; see `tx_code`. |
| Substrate API Sidecar: the Asset Hubs (`POLKADOTASSETHUB`, `POLKADOTASSETHUBT`, `KUSAMAASSETHUBT`, `POLKADOTASSETHUBP`, `KUSAMAASSETHUB`), Polkadot, Westend (`POLKADOT`, `POLKADOTT`), Polymesh (`POLYMESH`, `POLYMESHT`) | `rest` | `transaction`, and `rc/transaction` on the Asset Hubs (`POST`) | The reply's `hash`, as Substrate API Sidecar answers a submit (`0x` and 32 bytes of hex). With none in the reply, computed from the request's `tx`, the extrinsic in `0x`-hex (MAG-5257, MAG-6229): `0x` and BLAKE2b-256 of its bytes, only when the extrinsic's SCALE length prefix is in its shortest form and gives exactly the bytes after it, as Sidecar submits it encoded again. Two rewrites inside that length are not seen, and the computed hash is then not the node's: bytes past the extrinsic's call, which Sidecar drops, and a compact integer written longer than it needs (a nonce, a tip or a `Compact` call argument), which Sidecar submits written short. Only an encoder that signs one encoding and sends another writes either, and no SDK does; Sidecar's reply, when there is one, names the node's own hash. On `rc/transaction` the hash is a relay chain extrinsic's, on the relay chain the Asset Hub follows (Polkadot's for `POLKADOTASSETHUB`, Westend's for the Westend Asset Hub IDs, Kusama's for `KUSAMAASSETHUB`, Paseo's for `POLKADOTASSETHUBP`), though `chain` names the Asset Hub: look it up there. | Not read. |
| Stellar (`XLM`, `XLMT`) | `rest` | `transactions`, `transactions_async` (`POST`) | The reply's `hash`: the transaction resource's, the async submit's (whatever its `tx_status`), or `extras.hash` of Horizon's timeout problem (a failed transaction's problem names none). With none in the reply, computed from the request's form field `tx`, the envelope's XDR in base64 (MAG-5257): SHA-256 of the network's ID (SHA-256 of its passphrase, mainnet's or the SDF testnet's), the envelope's type and the transaction's XDR, in lowercase hex, as Horizon writes it. A fee-bump envelope gives its fee-bump transaction's hash. The legacy v0 envelope gives the hash stellar-core gives it, its transaction's as the v1 transaction it stands for (MAG-6229). | Not read. |
| Cardano (`CARDANO`, `CARDANOT`) | `rest` | `tx/submit` (`POST`) | The reply, the transaction ID as a JSON string (Blockfrost). With none, computed from the request's body, the transaction's CBOR (MAG-5257): BLAKE2b-256 of the transaction body's bytes as the transaction carries them, in lowercase hex. A body that is not one well-formed CBOR item gives none. | Not read. |
| Tezos (`TEZOS`, `TEZOST`) | `rest` | `injection/operation` (`POST`) | The reply, the operation hash as a JSON string, when its base58check prefix and checksum are an operation hash's. With none, computed from the request's body, the signed operation in hex as a JSON string (MAG-5257): BLAKE2b-256 of its bytes in base58check, with the operation hash's prefix (`o…`). | Not read. |
| Tron (`TRX`, `TRXN`, `TRXT`) | `rest` | `wallet/broadcasthex` (`POST`) | The reply's `txid`, the ID of the transaction java-tron built. With none, computed from the request (MAG-5257): SHA-256 of field 1 (`raw_data`) of the `transaction` protobuf in hex, in lowercase hex; none for a protobuf that writes `raw_data` more than once, which java-tron merges. | Not read. |
| Tron (`TRX`, `TRXN`, `TRXT`) | `rest` | `wallet/broadcasttransaction` (`POST`) | The reply's `txid`, the ID of the transaction java-tron built. With none, computed from the request (MAG-6229): SHA-256 of `raw_data_hex`, in lowercase hex, only when the first signature proves it, since java-tron builds the transaction from `raw_data` in JSON: recovered over that hash, the signature gives the key of the `owner_address` of `raw_data`'s one contract (in hex, or in base58check where `visible` is true), and `txID`, where written, is that hash. A transaction java-tron runs is then the one the hash names, unless its account first listed on its own permission the key that signature recovers to over another hash. | Not read. |
| Bitcoin (`BTC`, `BTCT`, `BTCT4`), Bitcoin Cash (`BCH`, `BCHT`) | `rest` | `tx/send` (`POST`) | The reply's `id`, as Blockdaemon Ubiquity answers a submit (64 hex digits). With none, computed from the request's `tx`, the signed transaction in hex (MAG-6229): SHA-256 of SHA-256 of the transaction written without its witness, its bytes reversed, in lowercase hex, the txid. Only for a transaction bitcoind would read as written: every count and length in its shortest form, the transaction ending where the bytes do, at least one input, and on Bitcoin a segwit flag of exactly one and a witness not all empty; Bitcoin Cash reads no witness. None when the body also writes `tx` in another case. | Not read. |
| Cosmos SDK | `grpc` | `cosmos.tx.v1beta1.Service/BroadcastTx` | `tx_response.txhash`. | Not read; see `tx_code`. |
| Concordium | `grpc` | `concordium.v2.Queries/SendBlockItem` | The reply's `TransactionHash` value, 32 bytes. | Not read: the send reply does not report execution. |
| Any other chain or method | | | Not read. | Not read. |

Over `tendermintrpc` and `rest` the Cosmos fields are read, as `tx_code` is, only on a write the spec
marks stateful: a `GET` of `cosmos/tx/v1beta1/txs` is the transaction query by events, a read under
the same path. A `grpc` reply is the node's protobuf message, read by the field numbers of the
chain's own proto files, so it is read without a descriptor, from a provider whose reflection service
does not answer too.

## outcome

| `outcome` | The client got | Produced by |
| --- | --- | --- |
| `ok` | An upstream's or the cache's reply that is not a node error | `SendParsedRelay` returns a reply and no error: the first success (stateless, stateful), the quorum winner (cross-validation), or a cache hit |
| `node_error` | A node's error reply, passed through | `SendParsedRelay` returns a node error with no error: `processNonCrossValidationResult` when nothing succeeded, or a cached node error. A node's rate-limit reply is one too. |
| `write_unknown` | REST: the router's `OUTCOME_UNKNOWN` reply in Part I's envelope, HTTP 500, with Part I's sentence, `Router-Write-Outcome: unknown` and the hash where the chain has a formula (MAG-5256); the reason below is relay_end's own. JSON-RPC and Tendermint RPC: the router's `OUTCOME_UNKNOWN` reply, HTTP 200 (to a batch, a batch reply: each request with an id answered under its id, a write with this reply and a read with the router's compact no-answer error, as the paragraph below the table says; a batch of notifications gets no body), with `Router-Write-Outcome: unknown` and the hash where the chain has a formula (MAG-5232). GraphQL: its own HTTP 200 reply (MAG-5122) | `SendParsedRelay` returns an `unclearWriteError` (`unclearWriteOutcomeFor`, and on JSON-RPC, Tendermint RPC and REST `writeVerdictFor`): a stateful relay where no upstream accepted, and one was still silent when the budget ran out or its connection died after the request went out. On JSON-RPC and Tendermint RPC also any copy answered with a status other than 401, 402 and 403 (a 429 included, which a gateway can send after it passed the write on), or with a 2xx that is not JSON-RPC ("a node answered with an error that does not prove the transaction was refused"). On REST, the same by status (MAG-5256): every 5xx whatever its body, a 429, a bare 404, 405, 409 or 410, a 1xx or 3xx, any other 4xx but a caller status, and a 2xx HTML page. The node's own verdict that a chain row claims under its status and the registry flags (`WriteAnswerForwarded`), such as Aptos's 507 `mempool_is_full`, goes back as it came only when no copy may have run, as a flagged JSON-RPC verdict does. The node's refusal under a 2xx (a Cosmos broadcast's `tx_response.code`, such as code 32 "account sequence mismatch"; java-tron's servlet error) goes back as it came only when no copy may have run; beside one, the write is unknown, as a bare caller status is (Avi, 2026-12-08). An answer under a 2xx that the transaction is already in a mempool (Cosmos's code 19, CHAIN_TX_ALREADY_KNOWN) is left to the rule above, as a JSON-RPC reply under a 2xx is. A copy beside it that met a redirect the router does not follow is read as a 503 is: it does not make the write unknown by itself (MAG-6236). A write's answer that came after a redirect is the write's own only when every redirect on the way was a 307 or a 308 (the same method and body went on); after a 301, 302 or 303 the next hop got a GET without the body, and that copy may have run, as one whose next hop failed to connect does. A bare REST caller status (400, 406, 411, 412, 413, 414 to 417, 422, 428, 431) goes back as it came only when no copy may have run; beside one, the write is unknown, as a node's verdict under a status is on JSON-RPC. Once the chain's REST write rows ship, only a row that refuses the write makes a copy refused, and no row overrides a 401, 402 or 403, a 429, a status that may have reached the node, or the slot-already-used flag. A REST copy that failed with no reply was not sent only on the transport's proof read from the error's type (a dial or DNS failure), never from its text. A copy whose reply is the node's own JSON-RPC answer is left to the rule above: any JSON-RPC reply under a 2xx, beside a copy that may have run too, and one that says the slot is already used under any other status but 401, 402, 403, 429 and the statuses the registry reads as may have reached the node, when no copy may have run. Under those statuses, as under a 429, a slot-used reply is a copy that may have run too. Under any other status but those four (any non-2xx, a 5xx above all), except one the registry reads as may have reached the node (502, 504, 522, 524 and every 5xx no status row names), which is read by its status whatever its body, as a 429 is, a JSON-RPC reply goes back as it came only when the registry flags its verdict (`WriteAnswerForwarded`), does not hold it from a write's answer under a status (`writeAnswersHeldUnderAStatus`), and no copy may have run: the caller's mistake, a method the node does not serve (-32601 under a 404 or a 405, -32004), or the chain's own verdict ("insufficient funds", a nonce too low, Solana's failed preflight, bitcoind's errors under its 500, a transaction or block the node does not hold). Beside a copy that may have run the write is unknown. Every other reply under such a status is a copy that may have run: a gateway's own JSON-RPC error under a 5xx ("Internal error"), a throttle in the body, a body the registry cannot read, EIP-1474's generic -32001 and -32002, CometBFT's "timed out waiting for tx to be included in a block", a reply a held row reads (CometBFT's -32603 "Internal error" for bytes that do not decode as a transaction, the Cosmos SDK's "tx parse error" in its `data`, which a node answers a GET with under its 500; MAG-6471), the transaction already known ("tx already exists in cache", "already known"), and any verdict the registry has not flagged, a verdict added later included. The session's score reads a throttle, the generic codes, a commit timeout, an already-known verdict and a held row's verdict as the node's answer. The reason says which, first match wins: no node answered before a deadline ("timeout reached before any node responded"), some did but not every one ("… before every node responded"), a connection broke after it was established (a reset, an EOF or a 502: "a node's answer was lost after the transaction was sent"), a node answered with an error its chain's write rows read as "may have run" (Sui's GraphQL `executeTransaction`, MAG-4909), or a REST node answered with a redirect the router does not follow (MAG-6236): "a node's answer does not show whether the transaction ran", or anything else, such as a cancellation or an unclassified error ("a request to a node ended without an answer"). An attempt that timed out counts as not answered, whatever the deadline: the budget, the attempt's own, a dial or a response, or a gateway's 504 |
| `no_answer` | An error, after at least one upstream was asked. A JSON-RPC or Tendermint RPC write each of whose copies failed before a byte of it left the router: the router's `NO_PROVIDER_ANSWER` reply, HTTP 200, `Router-Write-Outcome: not_sent` (MAG-5232); a REST one the same reply in Part I's envelope, HTTP 502 (MAG-5256); to a batch that holds a write, a batch reply with each request with an id under its id, a write with that reply and a read with a compact `NO_PROVIDER_ANSWER`: a sentence about the request and `router_error` alone in `data`. A JSON-RPC batch that no provider answered gets the router's no-answer error once for each request with an id | `SendParsedRelay` returns an error with a dispatched attempt: every attempt failed in transport, timed out, was rate limited or answered an HTTP error status, or cross-validation found no quorum. When an upstream answered, the client gets its status and body as is, and `status` says which (MAG-4481) |
| `rejected_before_dispatch` | An error; no upstream was asked. A JSON-RPC or Tendermint RPC write: the router's reply that it was not sent, HTTP 200, `Router-Write-Outcome: not_sent` (MAG-5232) (a REST write: the same reply in Part I's envelope, under its router error's status, MAG-5256), with `NO_PROVIDERS`, `PROVIDER_UNAVAILABLE`, `REQUEST_REFUSED` for a batch that holds a write and takes an add-on a write in it does not need (each request told to send the write in its own request), or `NO_PROVIDER_ANSWER` for any other reason; to a batch that holds a write, a batch reply in which each write gets that reply and each read a compact one: the same code with a sentence about the request and `router_error` alone in `data`. A pin to a name the router does not have is the exception: the listener refuses it, for a batch that holds a write too, with one reply. A gRPC write: `Router-Write-Outcome: not_sent` among the trailers (MAG-5134). The reply names no upstream, no retry and no `router-fast-tx-participants`. A gRPC request whose every attempt is `not_sent` gets `UNAVAILABLE`, "The request was not sent: no provider gave the router the definitions needed to build it", or `INVALID_ARGUMENT` when its JSON is not JSON the method's message reads | `SendRelay` or the WebSocket manager: the request does not parse (unsupported shape, refused batch). `SendParsedRelay` with nothing dispatched: a batch that holds a write and takes an add-on a write in it does not need, invalid cross-validation headers, the cross-validation capacity check, an empty provider pool, an unavailable pinned provider (the select-provider directive), every endpoint failing consistency pre-validation, or the deadline expiring before dispatch. Also a relay whose every attempt is `not_sent`: the router held no definition of the gRPC method to build the request with (MAG-5134), the upstream's lookup of a type the request names failed, or the request's JSON is not JSON the method's message reads. The gRPC subscription manager, for a subscription request it gave up on before it reached the upstream (see [Subscription requests](#subscription-requests)) |
| `router_error` | An error, or nothing usable | The router's own machinery failed (`routerFault`): its task loop could not start, the task channel closed without a final instruction, or a relay had no request data. Also `SendParsedRelay` returning neither a reply nor an error, which includes a panic inside it |

**A batch that holds a write.** The router's own reply to a JSON-RPC or Tendermint RPC batch that holds a write (`write_unknown`, `no_answer`, `rejected_before_dispatch`) answers every request that has an id under its id, in the batch's order, however many requests it holds. Each write gets the write's full reply: its code and sentence, and `router_error`, `write_outcome` and `guid` in `error.data`. Each read gets a compact error object: its code, a short sentence about the request, and `router_error` alone in `data`, which tells the router's code from a node's error that uses the same number. On HTTP the guid is in the reply's `Router-Guid` header. A WebSocket frame has no headers, so there each read's `data` carries the `guid` too. `Router-Write-Outcome` speaks for the whole batch on HTTP. A batch with no request that has an id gets no body. Which requests of a batch are writes, and their ids, are read when the batch is parsed (MAG-5939).

## attempts

One entry per session the relay dispatched, in dispatch order, each paired with the result its
upstream recorded. Sessions of one batch go out together, so a stateful fan-out lists them in
arbitrary order. A result recorded without a dispatch (a cache hit) comes last. An upstream asked
twice appears twice; its results are paired with its dispatches in the order protocol errors, node
errors, successes, not by time.

| Field | Type | Value |
| --- | --- | --- |
| `upstream` | string | The provider name from the router's configuration; `"Cached"` for a cache hit. |
| `outcome` | string | See below. |
| `error_code` | string | The verdict name of the attempt's error, the value the narrative lines call `error_name`: a registered router verdict or a chain's own, defined in its spec; `UNKNOWN_ERROR` when it was not classified. `""` for `ok`, for an attempt with no result, and for a `not_sent` attempt the router could not build for want of a method or type definition. An attempt that failed with an error its sender classified has the sender's verdict, the one its retry, failover and the client's reply read, not one read from the error's text: an upstream's JSON-RPC or Tendermint RPC 5xx whose body is the node's JSON-RPC error has the body's verdict where that decides (a 500 carrying `-32602` is `USER_INVALID_PARAMS`, a 503 carrying `-32603` is `NODE_INTERNAL_ERROR`), and the status's where the body would end the relay that the status alone would not (MAG-6556). One whose body no row reads has the status's too. Where the status decides, a 5xx no JSON-RPC status row names, Cloudflare's 520 to 530 included, is `NODE_UNLISTED_SERVER_ERROR`. |
| `message` | string | The attempt's error: the node's message for a node error, the transport error otherwise. Redacted and capped. `""` for `ok` and for an attempt with no result. |
| `node_code` | number | The code of the node's JSON-RPC error reply (`error.code`), the code the error registry classified the attempt by: `-32000`, `3`. Present when the attempt's reply is a JSON-RPC error with a non-zero code: over `jsonrpc` and `tendermintrpc`, and a node's refusal of a subscription request. Absent otherwise: a REST, GraphQL or gRPC node error (a gRPC node's status is `grpc_status`), a transport failure, an attempt with no result. |
| `grpc_status` | number | The status of a node error over `grpc`, `1` to `16`: `3` for `INVALID_ARGUMENT`, `8` for `RESOURCE_EXHAUSTED`. The node's text is in `message`, inside the router's JSON for the error, `{"error_message":"<the node's text>","error_code":<the status>,"error_details":"<base64>"}`. `error_details` is there when the node sent status details: a `google.rpc.Status` holding only the node's details, serialized and base64-encoded, with withheld secrets masked; the listener puts them back on the status the client gets (MAG-5129). `message` is capped, so a long one is cut. A status the router's gRPC client makes itself is recorded the same way, with the client's text as `error_message`: `8` with "received message larger than max" when the node's reply is over the receive limit. Absent otherwise. |
| `write_outcome` | string | On a write whose chain list reads each copy, Sui's gRPC `ExecuteTransaction` (MAG-5186) and Sui's GraphQL `executeTransaction` (MAG-4909): what the copy says of the transaction. `accepted` (the copy succeeded: the transaction ran), `rejected` (refused before it was submitted: by the node, or by a vendor in front of it) or `may_have_run` (a reply that cannot rule out that it ran, a throttle among them: Sui goes on sending a transaction its validators were too busy for). Read by Sui's rows: over gRPC from the node's status and message, over GraphQL from the reply's body and HTTP status, an upstream's error status with a body included (a gateway's 503 is `may_have_run`; its attempt's `outcome` stays `transport_error`). On any write, `not_sent` on an attempt the router never sent (attempt `outcome` `not_sent`): the transaction ran nowhere through it (MAG-5134). Absent on every other request, and on an attempt with no reply (`timeout`, `cancelled`, a `transport_error` with no body). |
| `node_status` | number | On an attempt of a REST write that failed with a reply from its upstream (a node error, or an error status the attempt failed on): the reply's HTTP status (MAG-5256). Absent otherwise. |
| `node_reason` | string | Beside `node_status`: the start of the reply's body, at most 200 bytes, the write's signed bytes and configured secrets withheld before the cut. It is the node's own reason, from which a chain's REST write rows are written; `message` is the router's reading of it, which can be one text for every such reply. Empty when the body was. |
| `response_hash` | string | On a cross-validated request (`selection` `cross_validation`), on an `ok` attempt: the hash of its answer, SHA-256 in 64 lowercase hex digits, by the rule the round compares answers with. Attempts with one `response_hash` gave the same answer, so on a failed round they show which providers agreed and which differed. On an agreed round a different `response_hash` is not always an outvoted provider: an answer that holds the served reply's values and adds or leaves out fields agrees with it (see `contained` under [cross_validation](#cross_validation)), and the `cross-validation record` line's `endpoints` give each provider's outcome. The answer is hashed with its JSON objects' keys sorted and its whitespace dropped, so two providers that write one answer in a different key order share a hash; a reply that is not one JSON value is hashed as it came. It is the `digest` the `cross-validation record` line gives the same provider, and the cross-validation outlier line's `consensusHashHex` and `outlierHashHex` are its first 16 digits (MAG-5347). Absent on every other request, on an attempt that is not `ok` (a node error is no answer the round compares), and on an answer with an empty body. |
| `retryable` | boolean | The router's verdict on the attempt's error, the registry's `Retryable` flag that the narrative lines print as `retryable`: `true` when another upstream may succeed where this one failed. Present when `error_code` is set. |
| `batch` | number | The batch the attempt went out in, counted from 0. A write's broadcast sends every upstream in one batch; each retry or hedge is the next batch, so a relay with more than one batch was retried. A batch that was taken and then not sent, such as one the consistency check emptied, leaves its number unused. Absent on an attempt that was not sent: a cache hit, or a `not_sent` attempt. |
| `sent_ms` | number | Milliseconds from the relay's start, the origin of the event's `latency_ms`, to when the attempt was taken for sending. The attempt ended at `sent_ms` plus its `latency_ms`. Negative on an attempt a subscription request took over from a replacement that sent it before the request began (MAG-6835; see [Subscription requests](#subscription-requests)). Absent on an attempt that was not sent: a cache hit, or a `not_sent` attempt. |
| `stale_fallback` | boolean | `true` on an attempt sent although the consistency check had passed its upstream over, because no other upstream was left: its answer may be stale. Absent otherwise. |
| `latency_ms` | number | How long the attempt took. Absent when unknown: a cache hit, or an attempt with no result. |
| `returned_to_client` | boolean | `true` for the one attempt whose reply the client got. `false` on every attempt when the client got an error. |

| Attempt `outcome` | Meaning |
| --- | --- |
| `ok` | The upstream answered with a reply that is not a node error. |
| `node_error` | The upstream answered with a node error: a reverted call, a rejected transaction, a refused method. |
| `rate_limited` | The upstream refused for load: an HTTP 429, or a node error the registry marks as a rate limit. |
| `timeout` | No answer in time: a deadline or connect timeout, or no result yet when the relay's budget ran out with the attempt's whole window inside the budget. |
| `cancelled` | The router stopped waiting: a hedge or broadcast sibling answered first, the caller hung up, or the relay's budget ran out before the attempt's window did. |
| `transport_error` | Any other failure to get an answer: refused, reset, closed, DNS, TLS. |
| `not_sent` | The router gave up on the request before it reached the upstream: no provider of the chain has given a definition of the gRPC method the request needs (MAG-5134), the upstream's lookup of a type the request names failed, or the request's JSON is not JSON the method's message reads. On a gRPC subscription request, also JSON or a binary body the method's input message does not read, and a method the upstream does not describe as server-streaming: the router reads the request before it opens the stream, so the method's call never opens on the upstream. The request never reached the upstream, and nothing counts against it. Looking a definition up may have asked the upstream's reflection, which `latency_ms` includes. No `batch` or `sent_ms`. `error_code` is `""` when the router lacked a definition, of the method or of a type the upstream's lookup failed: the attempt counts against no upstream, and `message` says why. It is `USER_INVALID_PARAMS` for JSON or a binary body the method's message does not read, the caller's mistake, and `USER_INVALID_REQUEST` for a subscription to a method that is not server-streaming. The code is read from the error's type, never from its text, which can repeat the caller's JSON or say "unexpected EOF". |

An attempt with no result when the relay ends is `timeout` if the budget ran out with the attempt's
whole window inside the budget, and `cancelled` otherwise. Its window runs from when the router asked
for the attempt, and the first attempt's from the start of the budget, so an attempt the budget cut
before its window ran out is `cancelled`, and a first attempt silent through the whole budget is
`timeout` even when its window is the whole budget. A read's attempt that goes out only once the
budget has ended is `cancelled`, however early the router asked for it: it was never out within the
budget. An attempt that came back cancelled by the budget's end is read the same way, and endpoint
health and the per-endpoint metric read a budget cut as relay_end does (MAG-6428). Its upstream may
still act on the request: a stateful write keeps
delivering for up to 5 s after the relay ends, so a transaction reported this way may still land.
The budget's end cuts such a delivery only those 5 s later, so its window is read against the budget
and the 5 s. A cross-validation straggler and a read's deciding attempt run on to their own deadline,
which the budget's end does not cut: one still out when the budget ran out is `timeout`.

## cross_validation

A cross-validated request asks several providers and serves an answer only when enough of them
agree. The object carries the rule as resolved for the request (the caller's headers within the
method's policy) and the round as it stood when the relay ended. The providers themselves, with
each one's outcome and the hash of each answer (`response_hash`), are in `attempts`.

| Field | Type | Value |
| --- | --- | --- |
| `agreement_threshold` | number | How many answers have to agree. |
| `max_participants` | number | How many providers the request may ask. |
| `min_groups` | number | How many provider groups the agreeing answers have to span; `1` when the rule asks for no spread. |
| `per_group_quorum` | boolean | `true` when each of `min_groups` groups has to reach `agreement_threshold` on its own. |
| `groups` | array | The provider groups the caller named with `router-cross-validation-groups`, each name trimmed and listed once: the only groups the request could ask. Present only on a request that carried the header; a request that named no group has no `groups` field. |
| `compare_field` | string | The path of the one reply field the request compared, from `router-cross-validation-compare-field`. The `response_hash` of its attempts is then the hash of that field, and an answer without the field has none. Present only when one field was compared. |
| `asked` | number | The providers the request was sent to. A provider whose attempt is `not_sent` is not one of them. `0` when the request was refused before anything was sent. |
| `answers` | number | The providers that answered with a reply that is not a node error, by the time the relay ended. A round that reaches its threshold ends without waiting for the rest, so on an `ok` this can be less than `asked`. |
| `node_errors` | number | The providers that answered with a node error, which do not count toward agreement. |
| `most_agreeing` | number | The size of the largest set of answers with one `response_hash`. On a failed round, how close it came to `agreement_threshold`. On a round agreed by containment (`contained`) it can be below `agreement_threshold`. |
| `contained` | boolean | `true` when the client got a reply that no `response_hash` brought to `agreement_threshold`: enough providers sent everything in it and some of them added fields, so their answers hash differently and still agreed (see [Replies that differ in shape](../protocol/rpcsmartrouter/README.md#replies-that-differ-in-shape)). Present only then; the `cross-validation record` line says the same with its `contained`. |
| `reason` | string | Why the round failed, the value of the `router-cross-validation-failure-reason` reply header: `insufficient-responses`, `no-agreement`, `diversity-unmet`, `group-quorum-unmet`, `compare-field-missing`, or, for a request refused before anything was sent, `insufficient-capacity` or `insufficient-groups`. `""` when the round did not fail: the client got an agreed answer, or it left (`stop_reason` `CallerGone`) before any attempt came back, which `has_reply` tells apart. A client that leaves after an attempt came back gets the reason the round's results give by then, as the reply header does: `insufficient-responses` while fewer than `agreement_threshold` answered. |

Absent when the relay ended before its selection was known: `selection` is `""`, as for invalid
cross-validation headers.

The `cross-validation record` line, written once per cross-validated request for compliance, carries
the same rule beside each provider's digest, which is that provider's attempt's `response_hash`;
`GUID` here is its `requestId`.

## cache

What the router's cache did for the request, read off the result the relay ended with. A router
writes it when it runs with `--additional-cache-metrics`, the flag that turns on the cache counters
it is read beside ([METRICS.md](METRICS.md#the-additional-cache-series)); without the flag no event
has it. A retry or a hedge is another batch and runs the cache step again: `lookup`, `bypass`,
`key`, `key_kind`, `spelling_key`, `in_flight` and `age_ms` are those of the batch that produced that result,
and the lookups of the batches before it are on the counters only
([METRICS.md](METRICS.md#cache)). When the relay ends with a result no batch produced, as when it
runs out of time with no answer back or a cross-validated round reaches no agreement, they are
those of the request's latest batch, and the object has no `write`. `write` and `write_skip` are
what the router decided about storing the reply that result carries. The values are the label
values of the cache counters, so an event and a counter read the same. The object adds up to 191
bytes to the line (`TestRelayEndCache_TheLongestObject`).

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `lookup` | string | always | What the lookup on the router's own cache, the primary tier, found: `hit`, `not_found`, `stale`, `hash_mismatch`, `miss`, `passed_over`, `unusable`, `error` or `timeout`, the `result` label of `smartrouter_cache_lookup_results_total`. A batch that waited on another router process and saw its claim go (`merge.layer` `store`) made a second lookup, and this is that one. `bypassed` when a rule kept the batch from asking any tier; `bypass` names the rule. `none` when the batch recorded neither a lookup nor a rule and the router still decided about the reply, as when the primary tier became active between the two. |
| `bypass` | string | when `lookup` is `bypassed` | The rule: `cross_validation`, `stateful`, `node_bound`, `never_cache`, `force_refresh`, `node_steering`, `cached_error_retry`, `no_block` or `key_error`, the `reason` label of `smartrouter_cache_lookup_bypassed_total`. |
| `key` | string | when the batch looked up | A fingerprint of the request's cache key: the first 8 bytes of the request hash, as 16 hex digits. Events with one `chain`, `api_interface` and `key` carry the same request, on every router of a deployment, so counting events by `key` says how often a request repeats. The hash reads the question and not how the client laid it out: a JSON-RPC `id` is set aside, and a JSON-RPC or Tendermint RPC request is read without the whitespace between its tokens and with each object's members in name order. Every token is read as written, so the same call with another letter case or number spelling has another hash, here and in the cache; `spelling_key` joins three such spellings. It does not take in the chain tip: a `latest` read keeps one `key` while the tip moves, and its cache entry is filed under the tip of the moment (`key_kind` `latest`). |
| `key_kind` | string | with `key` | What the cache entry is filed under beside the request hash. `identity`: nothing, the request names its object by hash (a transaction, a receipt, a block by hash, a block's trace by hash) or asks for a page of Starknet events from a fixed block. `final_block`: the numbered block the request names, which is final by the router's own tip. `recent_block`: a numbered block that is not final by that tip, or any numbered block while the router knows no tip. `latest`: the tip the router knew when it parsed the request. `tag`: a block tag other than `latest` (`earliest`, `pending`, `safe`, `finalized`), which the router writes no entry under. |
| `spelling_key` | string | when the batch looked up and the request holds a spelling `spelling_key` reads | The fingerprint, in the form of `key`, of the cache key the request has when it is written the plain way: the hex digits of each `0x` string in the params of an `eth_`, `debug_` or `trace_` call in lower case, no `"params":[]`, and on REST the query's pairs in the order of their names with each percent-escape in upper case. It is the `key` of that plain request, so an event's `spelling_key`, or its `key` when it has none, is one value for one call in each of those spellings. The cache key itself is `key`: the entry the request reads and writes is its own, and `spelling_key` names the entry it would share. The spellings and what each takes in: [METRICS.md](METRICS.md#another-spelling-of-the-same-call). |
| `in_flight` | boolean | when it is `true` | No cache tier served the batch, the primary lookup and then the secondary tier where one is active, while another such client request for the same cache entry had not ended on this router. Present only then. On a router run with `--inflight-merge` such a request waits for the other one's answer; [merge](#merge) says how that went. |
| `age_ms` | number | when `lookup` is `hit` and the entry says when it was written | How old the entry was when the lookup found it, in milliseconds: the time since the router that wrote it took the answer from a provider. Two routers' clocks can differ, so an age across routers is off by that difference, and an entry written ahead of this router's clock reads `0`. An entry an older router or cache server wrote does not say, nor does one copied from the secondary tier. It is the age of the answer, not of the block it is about: how far behind the chain the provider was is not in it. |
| `write` | string | when the router decided about the reply | `finalized` or `non_finalized`: the reply was handed to the cache backend for the store of that name, which decides how long the entry lives. `skipped`: it was not; `write_skip` says why. Absent when no reply reached the decision: a cache hit, a relay with no reply, a cross-validated round with no winner. |
| `write_skip` | string | when `write` is `skipped` | Why, the `reason` label of `smartrouter_cache_write_skipped_total`: `unverified_url`, `degraded_extension`, `compare_field`, `stateful`, `node_bound`, `never_cache`, `force_refresh`, `node_pin`, `node_exclusion`, `node_error`, `failed_batch_element`, `not_found_answer`, `never_cached_answer`, `no_reply`, `no_block`, `status`, `size`, `empty_result`, `no_answer_for_block`, `graphql_not_clean`, `key_error`, `unsettled_page`, `no_tip`, `older_than_tip` or `block_tag`. [METRICS.md](METRICS.md#cache) says what each one means. |

Absent on a router run without `--additional-cache-metrics`. With the flag, absent when the router
has no cache, when the relay ended before a batch reached the cache step (a request that did not
parse, a request refused before a provider was chosen, a subscription request), and when only the
secondary tier is active and no rule kept the request from asking it.

The fingerprint joins what a counter cannot. LogQL's `json` parser names a nested field
`cache_<name>`; the stream selector below stands for the deployment's own:

```logql
# The requests that repeat most on one chain in an hour, by how often the cache served them,
# among the requests whose fingerprint starts with 00: one request in 256.
topk(20, sum by (cache_key, method, cache_lookup) (
  count_over_time({app="smart-router"} |= `"event":"relay_end"` |= `"chain":"ETH1"`
    | json | cache_key=~"00[0-9a-f]{14}" [1h])))

# Every event of one request: when it was written, into which store, and what each later lookup found.
{app="smart-router"} |= `"event":"relay_end"` |= `"chain":"ETH1"` | json | cache_key="63831fcf8489ce6e"

# The lookups of an hour whose request another spelling of the same call would share an entry with,
# by method and by what they found.
sum by (method, cache_lookup) (
  count_over_time({app="smart-router"} |= `"event":"relay_end"` |= `"chain":"ETH1"` |= `"spelling_key":"`
    | json [1h]))

# Every event of one call in each of its spellings: the plain one carries the fingerprint as key,
# the others as spelling_key.
{app="smart-router"} |= `"event":"relay_end"` |= `"chain":"ETH1"` |~ `"(key|spelling_key)":"63831fcf8489ce6e"`
```

The oldest answers about the newest block the cache served, by method:

```logql
max by (method) (
  max_over_time({app="smart-router"} |= `"event":"relay_end"` |= `"chain":"ETH1"` |= `"key_kind":"latest"` |= `"age_ms":`
    | json | unwrap cache_age_ms [1h]))
```

A query that groups by `cache_key` makes one group for each request it reads, and a log store
limits the groups of one query. The fingerprint is cut from a SHA-256 hash, so its leading digits
are spread evenly, and a filter on them keeps the same requests on every router and in every
window: `00[0-9a-f]{14}` keeps one in 256, `000[0-9a-f]{13}` one in 4,096. Multiply a count of
requests by that number. The pattern has the whole length of the fingerprint, so it matches from the
first digit in a log store that reads `00.*` as `00` anywhere in the value.

The chain is a line filter because a deployment's streams can carry a `chain` label of their own,
and the parser then writes the event's field as `chain_extracted`.

To count how often a call repeats whatever its spelling, group by `cache_spelling_key` where an
event has one and by `cache_key` where it has none. A group that holds more than one `cache_key` is
one call kept under as many keys, and the misses among its events are lookups an entry under
another of those keys could have served.

A lookup that found nothing after an event with `write` set for the same `key` is an entry that
expired or was evicted: the lookup itself cannot tell the two apart, and
`smartrouter_resp_cache_entry_lifetime_seconds` gives the lifetime to compare the gap with. A lookup
that found nothing with no such event before it is a request the cache never held, and the earlier
event's `write_skip`, if there is one, says why.

## merge

The wait a request made for another request's answer to the same cache key, on a router run with
`--inflight-merge` ([the router's README](../protocol/rpcsmartrouter/README.md#in-flight-merge---inflight-merge)).
A request waits at most once, on its first batch, where the cache tiers have served nothing. The
object is written whether or not the router runs with `--additional-cache-metrics`, and adds up to
98 bytes to the line.

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `layer` | string | always | Where the request waited on was: `pod`, this router process, or `store`, another router process that holds the key's claim in the RESP store (`--inflight-merge store`). The `layer` label of `smartrouter_inflight_merge_total`. |
| `ending` | string | always | How the wait ended, the `ending` label of `smartrouter_inflight_merge_total`. `served`: the request was answered with the other request's reply and made no provider call; `served_by` is `"Cached"` and the event has no `attempts`. After every other ending the request went to a provider, as its `attempts` show: `not_shared` (the other request ended with a reply the cache does not keep, or with none), `failed_check` (a lookup would not have served this request the stored entry: the reply was taken at a block older than its caller has seen), `waited_out` (the other request had been out for `--inflight-merge-wait`, or for half this request's attempt window; on `store`, also when the other process's claim, which lives for that long, ran out), `cancelled` (the request's own caller ended it while it waited), `store_error` (on `store` only: a call to the store failed, ran over its budget or was skipped). On `store`, `served` is a hit of the primary tier: `cache.lookup` is `hit`, the lookup the request made once the other process's claim was gone; `not_shared` also covers a write of the entry that failed, and a claim already gone, with no entry, at the request's first read of it; and `failed_check` is that lookup not serving the entry it found, as `cache.lookup` says. |
| `wait_ms` | number | always | How long the request waited, in whole milliseconds. Part of `latency_ms`; counted as time on a provider, not as the router's own. |
| `leader` | string | when the request waited on has a `GUID` | The `GUID` of the request waited on. Its `relay_end` carries the provider call both were answered by; on `store` that line is another router process's. |

Absent when the request did not wait: on a router run without the flag, for the request that leads,
for a request the cache step skips or a cache tier serves, and for one that arrives while its key is
held or the other request's call is older than the wait.

## error_code

For `node_error`, the code of the node error the client got. For `write_unknown`, the first of:
`PROTOCOL_CONTEXT_DEADLINE` when the budget ran out; the code of the first transport error that may
have reached the node after the request went out; the code of the first attempt whose
`write_outcome` is `may_have_run`, a node error or an upstream's error status with a body (a node's reply settles its upstream, as in
`unclearWriteOutcomeFor`, unless its chain's write rows read it so: Sui's GraphQL `executeTransaction`,
MAG-4909); `NODE_URL_REFUSED` for the first REST copy that ended on a redirect the router does not
follow (MAG-6236); the connection-level code of the relay's error.

For `no_answer`, `rejected_before_dispatch` and `router_error`, the first rule that applies:

| Rule | `error_code` |
| --- | --- |
| Cross-validation only the caller's own headers make impossible (`chainlib.ErrCrossValidationHeadersAskTooMuch`): they ask for more than the providers the router holds for the request, in rotation or not, could staff, and the providers in rotation could serve it without them (some provider can take it, and it passes under the operator's policy alone or with no cross-validation), so the router refuses it with 400 `REQUEST_REFUSED`, `INVALID_ARGUMENT` on gRPC (MAG-6223) | `USER_INVALID_REQUEST`, the caller's error; `cross_validation.reason` keeps `insufficient-capacity` or `insufficient-groups`, and on HTTP `status` is `400` |
| Cross-validation its providers could not staff (`insufficient-capacity`, `insufficient-groups`), whatever the caller's headers asked: a request that fails only because providers are out of rotation now, and a request no provider can take, included | `PROTOCOL_INSUFFICIENT_PROVIDERS` |
| Cross-validation found no quorum (`no-agreement`, `diversity-unmet`, `group-quorum-unmet`, `compare-field-missing`) | `PROTOCOL_HASH_CONSENSUS_ERROR` |
| A `routerFault` | `PROTOCOL_RELAY_PROCESSING_FAILED` |
| Empty provider pool (`routersession.PairingListEmptyError`) | `PROTOCOL_NO_PROVIDERS`. When the request's own `router-providers-block` named every provider that could serve it (`routersession.ProvidersBlockedByCallerError`): on REST `USER_INVALID_REQUEST`, as the client's 400 `REQUEST_REFUSED` says (MAG-5255); on JSON-RPC and Tendermint RPC `PROTOCOL_PROVIDER_UNAVAILABLE`, the code the pinned case below names; the client's reply carries `router_error: PROVIDER_UNAVAILABLE`, a read's at `500` and a write's in the router's `200` not-sent write reply (Part I R-C, R-Q; MAG-5247). Its `outcome` is `rejected_before_dispatch`: the caller's own block counts against neither a provider nor the router |
| Every endpoint disabled (`routersession.AllProviderEndpointsDisabledError`) | `PROTOCOL_ALL_ENDPOINTS_DISABLED` |
| Pinned provider unavailable or already failed | `PROTOCOL_PROVIDER_UNAVAILABLE` |
| Batch over the configured size (`chainlib.ErrBatchRequestSizeExceeded`) | `PROTOCOL_BATCH_SIZE_EXCEEDED` |
| An unsubscribe of a subscription the client does not hold (`common.SubscriptionNotFoundError`) | `PROTOCOL_SUBSCRIPTION_NOT_FOUND` |
| A subscription method sent over HTTP on JSON-RPC or Tendermint RPC, or a batch that holds one (`chainlib.ErrSubscriptionOverHTTP`), which the router refuses with 400 `REQUEST_REFUSED` (MAG-5279) | `USER_INVALID_REQUEST`, the caller's error; `status` is `400` |
| A gRPC request whose body the method cannot read, which the router refuses with `INVALID_ARGUMENT`, and sent to no upstream: JSON that is not JSON the method's message reads (`routersession.ErrGRPCRequestNotValidJSON`), or a binary body that is not a protobuf message (`chainlib.GrpcRequestNotProtobufError`). Beside an attempt that went out, the rules below decide | `USER_INVALID_PARAMS`, the caller's mistake |
| Every attempt is `not_sent` (MAG-5134) | the router's verdict on them: `NODE_UNIMPLEMENTED` for want of a gRPC method or type definition from any provider asked, `USER_INVALID_PARAMS` for JSON or a binary body the method's message does not read, `USER_INVALID_REQUEST` for a gRPC subscription to a method the upstream does not describe as server-streaming. The attempts carry no code against their upstreams |
| A connection-level error (deadline, cancel, refused, reset, DNS, TLS, EOF) | its code, e.g. `PROTOCOL_CONTEXT_DEADLINE`. Read from the relay's error only when an attempt went to an upstream and the error is not one of the gRPC body refusals above. A relay none of whose attempts did was refused by the router, and opened no connection: its error's text, or a parser's error inside it, can say "unexpected EOF" (a body cut short) or anything the caller wrote, so only the budget running out (`PROTOCOL_CONTEXT_DEADLINE`) or the caller going away (`PROTOCOL_CONTEXT_CANCELED`) is read from it, and only by its sentinel, never by its words. A body refusal's words are the parser's beside an attempt that went out too, and the same holds: only the two sentinels are read from it, and that attempt's own code names its connection's fault, in the rule below |
| Otherwise, the last attempt that has a code (a cross-validation `insufficient-responses` lands here) | that attempt's `error_code` |
| Nothing applies (a request that does not parse) | `""`; `error` says why |

## Subscription requests

A WebSocket subscribe, unsubscribe or unsubscribe-all frame, and the open of a gRPC server stream,
is a relay too: it is a request a client waits on, and Substrate's submit-and-watch methods submit
a transaction through one. Its event has `selection` `subscription`, `stateful` from the spec like
any relay, and its fields from what the subscription manager did. The subscription a WebSocket
subscribe or a gRPC server stream opens or joins has an event of its own when it ends,
[`subscription_end`](SUBSCRIPTION-END-EVENT.md), which carries this event's `GUID`:

| The manager | `outcome` | `served_by` | `attempts` |
| --- | --- | --- | --- |
| sent the request upstream and it answered: a new subscription, the last client's unsubscribe | `ok` | that upstream | one, the request it sent |
| answered from a subscription already open upstream: a second client's identical subscribe, one on a url out of rotation included, whose replacement the router opens in the background with no event of its own (MAG-5405) | `ok` | the open subscription's upstream | none |
| sent the request, which failed upstream, and then answered from a subscription for the same params that opened on another node meanwhile | `ok` | the open subscription's upstream | one, with the failure, not returned to the client |
| answered itself: an unsubscribe while other clients share the subscription, an unsubscribe-all | `ok` | `""` | none |
| sent the request and it failed upstream, including a node's JSON-RPC refusal, which the router does not pass through | `no_answer` | `""` | one, with the failure |
| gave a gRPC request up before it reached the upstream, as the request's own fault: JSON or a binary body the method's input message does not read, or a method the upstream does not describe as server-streaming. The method's call never opens on the upstream; looking the method's definition up may have asked the upstream's reflection. Only on the walk's one try: a subscribe that failed over from another endpoint first is `no_answer` with the same code and attempt, as a unary request with an attempt that went out is: the record keeps the last try alone, so it cannot tell whether the earlier one reached its node (a refused dial did not; a stream that opened and then failed did) | `rejected_before_dispatch`, `USER_INVALID_PARAMS` for the body, `USER_INVALID_REQUEST` for the method | `""` | one, `not_sent`, with the same code |
| sent nothing: its rate limit or subscription caps, no WebSocket upstream configured, an unknown subscription id, a WebSocket subscribe whose params cannot be built into a request (a params object with no `query`, a value that is neither an array nor an object); on an XRP Ledger chain also params it would not send (that name nothing to follow, or what no node reads), a client's cap on XRP Ledger subscriptions, a url whose every connection carries a subscription, and, for a subscription that follows an account, a book or an account's history, a url whose one free connection is its last, which is left to subscriptions to streams (MAG-6557) | `rejected_before_dispatch` | `""` | none |
| got an answer upstream and then failed to set the subscription up | `router_error`, `PROTOCOL_SUBSCRIPTION_INIT_FAILED` | `""` | one |
| failed to tear a client's subscriptions down for an unsubscribe-all | `router_error`, `PROTOCOL_SUBSCRIPTION_CLEANUP_FAILED` | `""` | none |

A new subscription that fails over to the next endpoint (MAG-4730) still has one attempt in its
event: the last one, on the endpoint that took the subscription, or on the last endpoint tried when
the subscribe failed: every endpoint it could try failed, or it reached the relay retry limit
(`--set-relay-retry-limit`). Its `sent_ms` includes the time the earlier attempts took. Those earlier
attempts are in the router's warning log ("subscribe failed on an endpoint, trying the next"), not
in the event. Each of those lines carries the request's `GUID`, the event's own. A failure every
endpoint would repeat ends the subscribe at the endpoint that gave it: a node's refusal the error
registry rates non-retryable, other than a rate limit, or a gRPC request that is its own fault (JSON
or a binary body the method's input message does not read, or a method that is not
server-streaming).

A client that waited on a replacement the router opened in the background (MAG-5405), where the
replacement opened nothing, goes on from where the replacement's walk ended, and its event counts
that walk's attempts as its own, as a failover's earlier attempts are: its attempt is the walk's last
one until an attempt of its own replaces it. A client the walk took to the relay retry limit is
`no_answer`, with the walk's last attempt, not `rejected_before_dispatch` with none, and its reply
says a provider was asked too: over `grpc`, `NO_PROVIDER_ANSWER`, not `NO_PROVIDERS` (MAG-6553). That
attempt's `sent_ms` is negative when the replacement sent it before the client's request began.
Several clients that waited on one replacement can name the same attempt, so counting attempts over
these events can count it more than once. The replacement writes no event of its own, and the log
lines of its earlier attempts carry no client's `GUID`.

A gRPC stream the node ends before its first message moves to the next endpoint after the event is
written (MAG-5849). The event its subscribe wrote stays as it is: `ok`, naming the node that ended
the stream. The move writes no event, as a restore writes none; it is in the router's info log
("refused subscription moved to the next endpoint", with both endpoints).

The upstream is named by provider, as on every relay; the manager picks it by node URL, which may
carry a credential. A node URL the manager holds no provider name for is named by its fingerprint,
the `url` label of its per-url metrics (the first 8 hex digits of the URL's sha256). The messages a subscription pushes afterwards, and a subscription restored after
its upstream connection drops, write no event.

## Reading one request's event

In debug mode (`--debug-address`), `GET /debug/relay-end?guid=<GUID>` returns the event of one
request, so a test asserts on the router's record of the request it sent instead of searching the
log (MAG-4899). `guid` is the event's `GUID`: the reply's `Router-Guid` header, or the error id of an
error reply without one. A WebSocket message answered successfully and a gRPC stream opened
successfully reply with no GUID, so their events are kept but can be found only through
`/debug/logs`; their error replies carry it: a WebSocket error as `Error_GUID`, and a gRPC stream that
could not start in its `router-guid` trailer, since its status carries a fixed sentence.

| Status | When |
| --- | --- |
| `200` | The event, as one JSON object: the object its log line carries, the same fields, with `time` set when it was kept. `X-Relay-End-Records` says how many events were written with that GUID: `1` for every relay, a retried one included. Above `1` the router broke the one-event-per-relay rule, and the body is the last of them. |
| `400` | No `guid`. |
| `404` | A GUID the router does not hold: never written, or dropped as older than the rest. |
| `405` | Any method but `GET`. |
| `503` | The router keeps no events. `--debug-address` installs the store with the route, so a router never answers this; it is not a `404` so that "not kept" cannot read as "never written". |

The router keeps the events of its newest GUIDs and drops the oldest GUID first. It holds at most
16 MiB of event text: an event's size follows its attempts, from about 400 bytes for a read one
provider answered to over a kilobyte for a relay that failed over, so that is about 40 000 of the
smallest events and fewer of larger ones. It never holds more than 50 000, as many as the
`/debug/logs` buffer holds lines. An event is kept as it is written, so a request's event is
kept before its HTTP or gRPC reply leaves the router. An event without a GUID is not kept.

## Collector

The fleet's log collector rewrites any value that starts with `/` after a quote, space, `=` or `(`
as `/REDACTED`, so `method` never starts with `/`; slashes inside it survive. `error` and
`attempts[].message` may carry upstream URLs, whose paths both the router and the collector redact.

## Versioning

Adding a field leaves `schema` as it is. Removing a field, changing a field's type or meaning, or adding
a value to `outcome` or to an attempt's `outcome` bumps it.

The release's [telemetry catalog](METRICS.md#telemetry-catalog) lists the fields this version writes,
read from the event's marshallers; `TestRelayEndCatalog_MatchesTheContract` holds them to the tables
above.

| `schema` | Change |
| --- | --- |
| 1 | First version (MAG-4400). |
| 2 | `status` on a failed relay is the status the client gets: the upstream's own status when an upstream answered, `502` when every attempt failed in transport. Schema 1 wrote `0` when every attempt failed in transport (MAG-4218). |

### gRPC write verdicts

For a unary transaction send, `Router-Write-Outcome` reports `accepted`, `unknown`,
`rejected`, or `not_sent` across the single provider fan-out. An accepted copy wins;
otherwise any copy that may have run makes the verdict unknown. Only transport
proof that no stream opened permits `not_sent`. The router never resends a write.
An ambiguous write returns gRPC `UNKNOWN` with `OUTCOME_UNKNOWN` and lookup advice,
including `Router-Tx-Hash` when available. The audit event records `write_unknown`
and status `2`, while each attempt retains the node's original status and message.

Sui uses its bundled write rows and an 80-second attempt budget. Its hash comes
from the selected reply or the request's BCS transaction bytes; structured requests
without BCS can have no computed hash. Cosmos `BroadcastTx` reads `tx_response`
without reflection and falls back to SHA-256 of the request's `tx_bytes` for its hash.
An in-block response, code 0, or code 19 is accepted; SDK code 5 is rejected;
other nonzero codes remain unknown. Code 19 (already in the mempool) still waits
for the other copies, as a refusal does: the copy that takes the transaction
(code 0) is the reply when one comes, and otherwise the client gets a code-19
copy, with status OK and `accepted`. The reply's headers name the copy it carries.

On a chain of the Cosmos SDK family, the Cosmos SDK's gRPC list reads a
`BroadcastTx` copy refused with `UNKNOWN` and the SDK's own decode refusal,
`codespace sdk code 2: tx parse error…` (MAG-6471). celestia-app answers bytes that
do not decode that way, where other chains answer a coded `tx_response`. The
answering node refused the bytes before the SDK's CheckTx ran, so the copy did not
run there, and the copy is rejected: when every copy says it, the client gets the
node's status, `rejected` and the hash. Nodes on the chain's binary decode alike,
but the decoder resolves each message's type in the node's own registry, so a node
on another binary, during an upgrade for example, may decode the same bytes. A copy
that took them makes the write accepted, and one that may have run makes it unknown
(`finishGRPCWrite`: an accepted copy first, then one that may have run, then a
refusal). The copy is filed under `CHAIN_TX_REJECTED`, the verdict a coded decode
refusal gets, not `UNKNOWN_ERROR`, so it is not scored against the endpoint. Every
other status keeps the table below, another code in the same form included, such as
`sdk` 26, which the SDK answers before its node has a block. The list reads one
status only, so the attempts carry no `write_outcome`.

Without a matching chain status row, `PERMISSION_DENIED` and `UNAUTHENTICATED`
are rejected, and so is `RESOURCE_EXHAUSTED` for a request over the node's own
receive limit. Any other `RESOURCE_EXHAUSTED` is a rate limit and may have run,
as a 429 does on every interface: a gateway can throttle after it passed the
write on, and can answer `RESOURCE_EXHAUSTED` itself. Sui's rows read a vendor
edge's HTTP 429 the same way. `INVALID_ARGUMENT` retains the upstream response
without an outcome header.

Concordium `SendBlockItem` also falls back to SHA-256 of `raw_block_item` (field 5),
the canonical block-item bytes emitted by Concordium SDKs. Both binary requests
and protobuf JSON byte fields are supported. Legacy structured Concordium fields
are not hashed as protobuf: that would produce an id the chain does not recognize.
They require canonical chain serialization before a request-derived hash can be
reported. The router leaves the hash empty when no such bytes or reply hash exist.

Upstream gRPC nodes can optionally set `grpc-config.max-receive-message-size` in
bytes; zero retains the default 512 MiB limit.

### EVM JSON-RPC write verdicts

An EVM raw-transaction send on JSON-RPC (`eth_sendRawTransaction` and its variants),
alone and not in a batch, on a chain that serves EVM JSON-RPC, is accepted when a copy
shows the node holds the transaction (MAG-5242). That is a copy that served it, or a
copy that answered under a 2xx that it already holds the transaction, read as
`CHAIN_TX_ALREADY_KNOWN` (geth's and Erigon's "already known", Nethermind's
"AlreadyKnown", Besu's "Known transaction"). Accepted beats every other copy: a
"nonce too low" that came back first, a 5xx, a 429, a timeout, a copy that never
answered. The fan-out ends on the first copy that served the write, as for any write,
and an already-known copy does not end it. The first copy that served the write is the
reply when one does; otherwise the client gets the first
already-known copy as the node sent it, with no `router-identified-node-error`. Either
way the reply carries `Router-Write-Outcome: accepted` and `Router-Tx-Hash`. The hash
is keccak-256 of the signed bytes, or the hash a served copy returned when the router
does not compute one (a ZKsync EIP-712 transaction). In `relay_end`, the
already-known copy is the attempt with `returned_to_client`, and `outcome` is
`node_error`, as it is for the node's own reply.

An already-known reply under any other status is still read by that status, so the
write is unknown. A write every copy answered "nonce too low" goes back as the node's
reply, with no outcome.

For the three bundled transaction methods, the upstream unary call reads the gRPC
message envelope and the server's actual `grpc-status` separately over HTTP/2.
A local receive/decompression limit is a lost reply and cannot become a node
refusal, even when the node's OK trailer has already arrived. A node-sent status
retains its provenance even when its text is identical to a local limit error.
Both compressed and decompressed sizes are bounded by the configured receive
limit. TLS, client certificates, auth headers, deadlines, and binary metadata
follow the endpoint configuration.

Each transaction copy uses a dedicated connection and one stream, with no
transport reconnect/replay. This adds connection setup to a write's latency;
reads and reflection retain the grpc-go pool. A reset or lost reply ends that
copy as potentially submitted rather than replaying it on a replacement stream.
