# relay_end event

The router writes one `relay_end` line when a relay ends. It is a declared event: readers select it
by `"event":"relay_end"` and parse it by `schema`, never by message text. This document is the
contract for `schema` 3.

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
  The reply to a relay no node answered (`no answer from upstream: …`) names only the kind of
  failure, never the node (MAG-5200).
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
{"level":"info","event":"relay_end","schema":3,"GUID":"7003","stateful":true,"method":"eth_sendRawTransaction","api_interface":"jsonrpc","selection":"stateful","outcome":"ok","stop_reason":"Success","served_by":"node-b","status":200,"has_reply":true,"error_code":"","error":"","latency_ms":305,"is_batch":false,"request_bytes":304,"reply_bytes":102,"tx_hash":"0x2620d49b3fa2ff073b49bce2b5f0382521afd075691e695251929cd67be4f460","attempts":[{"upstream":"node-a","outcome":"node_error","error_code":"CHAIN_NONCE_TOO_LOW","message":"nonce too low: next nonce 7, tx nonce 6","node_code":-32000,"latency_ms":2,"returned_to_client":false},{"upstream":"node-b","outcome":"ok","error_code":"","message":"","latency_ms":304,"returned_to_client":true}],"time":1792323767487910421,"message":"relay_end"}
```

`protocol/rpcsmartrouter/testdata/relay_end/` holds one event per exit path, checked by
`TestRelayEnd_*`.

## Where it is written

| Request | Code path | Writes `relay_end` |
| --- | --- | --- |
| HTTP: JSON-RPC, REST, Tendermint (POST and URI), GraphQL; gRPC unary | `SendRelay` → `ParseRelay` fails | `SendRelay`, then returns |
| the same, parsed | `SendRelay` → `SendParsedRelay` | `SendParsedRelay`, from one `defer` that every return passes through |
| WebSocket frame (JSON-RPC and Tendermint), parsed, not a subscription | `ConsumerWebsocketManager` → `SendParsedRelay` | `SendParsedRelay` |
| WebSocket frame that does not parse | `ConsumerWebsocketManager` → `ParseRelay` fails | `ReportRejectedRelay` (`chainlib.RelayRejectionReporter`) |
| WebSocket subscribe, unsubscribe or unsubscribe-all frame | `ConsumerWebsocketManager` → the WebSocket subscription manager | `ReportSubscriptionRelay` (`chainlib.SubscriptionRelayReporter`), once the manager returns |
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
| `schema` | number | always | `3` |
| `GUID` | string | always | The request's GUID in decimal: the value every narrative line of the request carries under `GUID`, and the `Error_GUID` its client gets in an error reply (on REST, `error.data.guid` in the router's own replies, MAG-5255), and the `Router-Guid` header. Each WebSocket frame is a relay with a GUID of its own. `""` if the context carries none. |
| `connection` | string | WebSocket relays | The GUID of the WebSocket connection the relay came on, which the connection's own lines and its [`connection_end`](CONNECTION-END-EVENT.md) carry. Groups a connection's relays. |
| `customer` | string | when the request names a customer | The request's customer id: the `customer-id` header of an HTTP request, of a WebSocket connection's upgrade request (every frame on the connection carries it, a frame that does not parse too), or of a gRPC call's metadata. Absent when the header is absent or empty, which the listeners pass on as `DefaultDappID`, and when it is `DefaultDappID`. Written as the caller sent it, without the metrics' `customer` label's budget: made valid UTF-8 (each run of invalid bytes becomes U+FFFD) and cut to at most 128 bytes at a character boundary. |
| `request_id` | string | when the caller sent `X-Request-Id` | The header's first value, the id the request's narrative lines carry under `request_id`. Read on HTTP requests (`X-Request-Id`) and gRPC calls (`x-request-id` metadata); a WebSocket frame and a WebSocket subscription request carry none, because the WebSocket listener does not read the header. Cleaned like `customer`. |
| `task_id` | string | when the caller sent `X-Task-Id` | The header's first value, read and cleaned like `request_id`. |
| `tx_id` | string | when the caller sent `X-Tx-Id` | The header's first value, read and cleaned like `request_id`. The caller's own id for the request, not a chain's: the transaction's id on its chain is `tx_hash`. |
| `stateful` | boolean | always | `true` when the parsed api's category is stateful (`chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS`), whichever selection path served it (chosen, pinned or sticky); `false` otherwise, and for a request that did not parse. |
| `method` | string | always | The parsed api name with any leading `/` removed: `cosmos/tx/v1beta1/txs`, `eth_sendRawTransaction`, `cosmos.bank.v1beta1.Query/Balance`. A batch joins its methods with `&`. A method the spec does not list carries the parser's default name, `Default-` and what the client sent. It is kept where the request names the method itself: `jsonrpc`, `graphql` (a root field), `grpc` (a service method), and a `tendermintrpc` JSON-RPC body over POST or WebSocket. It is written `Default-REDACTED` where the name is the client's URL path and query, which may carry a credential: every `rest` request and a `tendermintrpc` URI request. A REST api named the root path is written `/`, which the collector leaves alone. Capped at 256 bytes plus the `...truncated...` marker. `""` only for a request that did not parse. |
| `chain` | string | always | The listener's chain, as the spec names it: `ETH1`, `COSMOSHUB`. A router serves one chain per listener, so this places a request that never reached an upstream too. |
| `api_interface` | string | always | The listener's interface: `jsonrpc`, `rest`, `tendermintrpc`, `grpc`, `graphql`. |
| `selection` | string | always | `stateless`, `stateful` or `cross_validation`; `subscription` for a subscription request, which a subscription manager serves. `""` when the relay ended before a relay processor existed: a request that did not parse, or invalid cross-validation headers. |
| `outcome` | string | always | What the client got; see [outcome](#outcome). |
| `stop_reason` | string | always | Why there was no further attempt: `Success`, `Stateful`, `CrossValidation`, `Pinned` (the request named its upstream with `router-stickiness`, or with `router-select-provider` and no `router-select-provider-allow-retry: true`, so it is not retried or hedged on another one), `PinnedProviderUnavailable` (the upstream the request named could not take it: unknown, blocked or busy, or, for a request that is not retried on another one, too far behind the chain tip; nothing was sent), `NonRetryableNodeError`, `PermanentProtocolError`, `UnlistedMethodRefused`, `NotFound` (a second provider gave the not-found the not-found rule answers with: bitcoind's -5 transaction or block not-found, MAG-4448, a null Sui transaction lookup, MAG-4909 R23, or a JSON-RPC null for a block named by its number, MAG-5933. The node's reply is the answer, and the relay ends without waiting for an attempt still out), `MaxRetriesReached`, `BatchDisabled`, `ErrorToleranceExceeded`, `DecidingAttemptUnanswered` (every failure of a read was a fault held until another provider answers: the node's own error document, or on REST a 2xx that is not the node's answer or a redirect not followed, and the one attempt the read then made past its limits, its deciding attempt, had not answered within one attempt window: the client gets the read's own error, and that attempt runs on to its own budget), `AllProvidersExhausted`, `FirstMessageFailed`, `BatchSendFailed`, `ProcessingTimeout` (the budget ran out), `CallerGone` (a WebSocket or gRPC client hung up), `CrossValidationGroupsQuiet`. `""` when the relay ended before its state machine named a reason: `selection` is `""`, the cross-validation capacity check refused the request, or a `router_error` stopped it; always `""` for a subscription request. |
| `served_by` | string | always | The upstream whose reply reached the client; `"Cached"` for a cache hit, as the provider-address reply header says. For a subscription request, the upstream its subscription lives on. `""` when the client got an error, and for a subscription request the router answered itself. |
| `status` | number | always | The HTTP status on the router's result. When every attempt failed with a protocol error, it is the status the client gets: the upstream's own status when an upstream answered (a `429` included), `504` when no upstream answered in time (a connect timeout, the request's deadline, or a hung upstream that never answered), and `502` when every attempt failed in transport otherwise (MAG-4218, MAG-4481). `0` when the router returned no result or one without a status; the listener then answers with its own status. On REST a failed request's `status` is always the status the client got, the listener's own replies included: `400` and `405` for a request it refused, `503` for cross-validation it cannot staff, where the router's result carries `500` (MAG-5255). A router built with masked errors answers a no-answer failure with `500` on JSON-RPC, Tendermint RPC and GraphQL while this field keeps `502` or `504`; REST answers it with `502` or `504` in masked builds too. A `write_unknown` is the status the client gets: `200` on JSON-RPC, Tendermint RPC and GraphQL, whose clients would send a write again on a 5xx (MAG-5122, MAG-5232), `500` on REST. A JSON-RPC or Tendermint RPC write that was not sent is `200` too, the status of the router's reply that says so (`Router-Write-Outcome: not_sent`), and a REST one the status of its router error (`502` `NO_PROVIDER_ANSWER`, or `504` when the budget ran out before a copy was dispatched, `503` `NO_PROVIDERS`, `500` `PROVIDER_UNAVAILABLE`; MAG-5256): its `outcome` is `no_answer` when copies were dispatched and each failed before a byte of it left the router (a refused connection, for one), and `rejected_before_dispatch` when none was dispatched, as when no provider can serve it or the provider `router-select-provider` named cannot be asked. A write pinned to a name the router does not have is `0` on JSON-RPC and Tendermint RPC: the listener refuses it with a status of its own. A REST write the listener refuses, a pin to a name the router does not have or a `router-providers-block` that names every provider that could serve it, is the listener's `400`, with `Router-Write-Outcome: not_sent` on its reply (MAG-5255, MAG-5256); one whose route has no provider at all is `503`, `NO_PROVIDERS`. `0` for a subscription request. |
| `has_reply` | boolean | always | `true` exactly when `outcome` is `ok` or `node_error`: the client got an upstream's or the cache's reply, or, to a subscription request, the router's own answer. `false` on a `no_answer` whose client was sent an upstream's error status and body as is (a `503`, a `429`): the relay failed, and `status` is that upstream's status (MAG-4481). |
| `error_code` | string | always | The verdict name of why the relay did not end `ok`: a registered router verdict (`protocol/common/error_codes.go`) or a chain's own, defined in its lava-specs spec with a class and reason, which has no number (PRD per-chain error classification §2.3); see [error_code](#error_code). `""` on `ok`. |
| `error` | string | always | `node_error`: the node's error message. A transaction a node refused inside a normal reply is written as `cosmos tx refused: code <code>, codespace <codespace>: <log>` or `tron tx refused: <code>: <message>`. A failed `abci_query` is written as `abci query failed: code <code>, codespace <codespace>: <log>`, and a CosmWasm smart query whose contract run failed, on gRPC or REST, as `contract query failed: <the node's text>`. `write_unknown`: why the outcome is unknown ("transaction status unclear: …"), the router's own account; the client reads Part I's sentence instead ("Status unknown - this transaction may have been broadcast. Look up <hash> before signing anything new."), on REST as on JSON-RPC and Tendermint RPC. Any other failure: the error the relay ended with. `""` on `ok`. |
| `latency_ms` | number | always | Milliseconds from the router taking the request to the event. A request that parses is timed from `SendParsedRelay` (the parse is not counted); one that does not, from `SendRelay`; a WebSocket frame that does not parse, from its parse. |
| `is_batch` | boolean | always | A JSON-RPC batch. A batch refused while it is parsed (too large, or not accepted by the chain) is `true` too. |
| `request_bytes` | number | when the request has a body | The length in bytes of the request data the router relays: a JSON-RPC, Tendermint or GraphQL body (a batch's whole body), a REST request's body, a gRPC call's message. Absent for a request without one (a REST `GET`, a Tendermint URI request) and for a request that did not parse. |
| `reply_bytes` | number | when `has_reply` is `true`, except on a subscription request | The length in bytes of the upstream's or the cache's reply, the body the router returns to its listener for the client. `0` for an empty reply. Absent when the client got an error (`write_unknown` included), and on a subscription request, whose answer the subscription manager writes. |
| `requested_block` | number | when the request names a block | The block number the request names, as the spec's block parsing reads it at parse time: `100` for `eth_getBlockByNumber("0x64")`, `0` for the genesis block. For a range, its later end (`toBlock`). Absent when the request names a tag (`latest`, `earliest`, `pending`, `safe`, `finalized`) or a range that ends at one, when its api names no block, and for a request that did not parse. |
| `seen_block` | number | when the router knew a fresh chain tip | The chain tip the router knew when it parsed the request, from its own chain state (`RelayPrivateData.SeenBlock`): the height the router resolves the request's `latest` against and reads its cache with. Not a value the client sends. Absent when the router had no fresh tip, and for a request that did not parse. |
| `write_outcome` | string | on a REST write whose reply carries `Router-Write-Outcome` | What the client was told of the write (MAG-5256): `unknown`, `rejected` or `not_sent`, the value of the `Router-Write-Outcome` header on its reply. Absent on a write whose reply carries none: a copy the chain took, and the node's own reply that goes back as it came while the chain's REST write rows have not shipped (a bare caller status or the node's refusal under a 2xx when no copy may have run, an answer under a 2xx that the transaction is already in a mempool), the node's verdict a chain row claims under its status when no copy may have run (Aptos's 507 `mempool_is_full`), and a reply that says the slot is already used under a 5xx when no copy may have run. Each attempt's own `write_outcome` is a different field: what one copy says, where its chain's list reads it. |
| `tx_hash` | string | on a transaction submit whose reply names the transaction, on every `eth_sendRawTransaction` whose request carries a signed transaction, on every Sui GraphQL or gRPC write whose request carries the transaction's bytes, and on every REST submit whose reply names its transaction or whose chain has a formula for its request | The transaction's id on its chain, written as the chain writes it: `0x` and 64 lowercase hex digits on EVM chains and Substrate chains, base58 on Solana and Sui and base58check on Tezos, 64 hex digits in the node's case on Cosmos (uppercase when computed), 64 lowercase hex digits on Concordium, Stellar, Cardano and Tron. Read from the reply the client got. For `eth_sendRawTransaction`, and for Sui's GraphQL and gRPC writes, it is computed from the transaction in the request when the reply returns none, so a refused write, a `write_unknown` or a `no_answer` still names a hash to look up. A REST submit's is the one its reply names, the node's own word on the transaction it took, and where no reply names one (a write nobody answered, a refusal), the one its chain's formula computes from the request (MAG-5257). A JSON request's field is read by its key as the node reads it. The hash a write's stated verdict hands the client (`Router-Tx-Hash`, once REST writes state one) is the same: the hash the node's reply the client gets names, else the formula's. Not read on a batch, or from a reply over 64 KiB. Where each chain's comes from: [Transaction fields by chain](#transaction-fields-by-chain). |
| `tx_status` | string | when the submit's reply reports the transaction's execution | `success` or `failure`: the chain's execution result, as the send reply reports it, and only that. Sui's submits report it; EVM, Solana and Cosmos submits answer before the transaction executes, so their events never carry it (a Cosmos node's acceptance is `tx_code`). An event without `tx_status` says nothing about whether the transaction executed. |
| `tx_error` | string | when `tx_status` is `failure` and the reply names the error | The chain's execution error, redacted and capped like `error`. |
| `tx_code` | number | on a write over `tendermintrpc`, `rest` or `grpc` whose reply names a transaction code | A Cosmos node answers a refused transaction with a normal reply; this is the code inside it: `0` when the node took the transaction, the refusal's code otherwise. The refusal is a node error, so its attempt's `outcome` is `node_error`: on `broadcast_tx_sync`, on `broadcast_tx_commit` by its `check_tx`, and on `BroadcastTx` at height 0 since MAG-5323, where `error_code` names the code; on `POST /cosmos/tx/v1beta1/txs` as before. Read from `result.code` (`broadcast_tx_sync`, `broadcast_tx_async`), `result.check_tx` then `result.tx_result` or `result.deliver_tx` (`broadcast_tx_commit`), or `tx_response.code` (`POST /cosmos/tx/v1beta1/txs`, and `cosmos.tx.v1beta1.Service/BroadcastTx` over `grpc`, whose reply leaves a `0` off the wire); the first non-zero code wins. `broadcast_tx_async` answers before checking, so its `0` means only that the node received the transaction. The same holds for a `POST /cosmos/tx/v1beta1/txs` or a `BroadcastTx` when the request's `mode` is `BROADCAST_MODE_ASYNC`. |
| `tx_codespace` | string | with `tx_code`, when the reply names one | The module the code belongs to, such as `sdk`: a code means something only within its codespace. |
| `tx_log` | string | when `tx_code` is not `0` | The node's reason for the refusal, redacted and capped like `error`. |
| `skipped` | array | when the consistency check passed an upstream over | One entry each time the consistency check passed an upstream over before sending because it was too far behind the chain tip: `upstream`, `lag` (blocks behind the tip), `threshold` (the lag allowed) and `batch` (the batch it was passed over in). A skipped upstream got no request then; it is in `attempts` only if it was sent later, as a stale fallback. |
| `attempts` | array | when `stateful` is `true`, when `outcome` is not `ok`, when the relay took more than one attempt or its only attempt failed (a retry, a hedge, a recovery on another upstream), or when an upstream was skipped | One entry per upstream attempt; see [attempts](#attempts). `[]` when nothing was sent. A read its first attempt answered leaves it out. |
| `cross_validation` | object | when `selection` is `cross_validation` | The rule the request was held to and how its round went; see [cross_validation](#cross_validation). |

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
| Cosmos SDK | `rest` | `cosmos/tx/v1beta1/txs` (`POST`) | `tx_response.txhash`, on any chain. With none in the reply, on a chain whose node was checked to hash as CometBFT does (the router's `cosmosRESTChains`; Celestia's three chains are excluded), computed from the request (MAG-5257): SHA-256 of the transaction's bytes, in uppercase hex. The bytes are read as the SDK's REST gateway reads them, `txBytes` wherever the body writes it, else `tx_bytes` (base64). None is computed for bytes a node would unwrap before hashing (a protobuf whose field 3 is `BLOB` or `INDX`) or bytes that are no protobuf. | Not read; see `tx_code`. |
| Polkadot Asset Hub, Westend Asset Hub (`POLKADOTASSETHUB`, `POLKADOTASSETHUBT`, `KUSAMAASSETHUBT`), Polymesh (`POLYMESH`) | `rest` | `transaction` (`POST`) | The reply's `hash`, as Substrate API Sidecar answers a submit (`0x` and 32 bytes of hex). With none in the reply, computed from the request's `tx`, the extrinsic in `0x`-hex (MAG-5257): `0x` and BLAKE2b-256 of its bytes, only when the extrinsic's SCALE length prefix is in its shortest form and gives exactly the bytes after it, as Sidecar submits it encoded again. Two rewrites inside that length are not seen, and the computed hash is then not the node's: bytes past the extrinsic's call, which Sidecar drops, and a compact integer written longer than it needs (a nonce, a tip or a `Compact` call argument), which Sidecar submits written short. Only an encoder that signs one encoding and sends another writes either, and no SDK does; Sidecar's reply, when there is one, names the node's own hash. | Not read. |
| The same Sidecar submit with no formula: Paseo Asset Hub, Kusama Asset Hub, Polkadot, Westend, Polymesh testnet (`POLKADOTASSETHUBP`, `KUSAMAASSETHUB`, `POLKADOT`, `POLKADOTT`, `POLYMESHT`), and `rc/transaction` on the Asset Hubs | `rest` | `transaction`, `rc/transaction` (`POST`) | The reply's `hash` only. On `rc/transaction` it is a relay chain extrinsic's hash, on the relay chain the Asset Hub follows (Polkadot's for `POLKADOTASSETHUB`, Westend's for the Westend Asset Hub IDs, Kusama's for `KUSAMAASSETHUB`), though `chain` names the Asset Hub: look it up there. | Not read. |
| Stellar (`XLM`, `XLMT`) | `rest` | `transactions`, `transactions_async` (`POST`) | The reply's `hash`: the transaction resource's, the async submit's (whatever its `tx_status`), or `extras.hash` of Horizon's timeout problem (a failed transaction's problem names none). With none in the reply, computed from the request's form field `tx`, the envelope's XDR in base64 (MAG-5257): SHA-256 of the network's ID (SHA-256 of its passphrase, mainnet's or the SDF testnet's), the envelope's type and the transaction's XDR, in lowercase hex, as Horizon writes it. A fee-bump envelope gives its fee-bump transaction's hash; the legacy v0 envelope gives none. | Not read. |
| Cardano (`CARDANO`, `CARDANOT`) | `rest` | `tx/submit` (`POST`) | The reply, the transaction ID as a JSON string (Blockfrost). With none, computed from the request's body, the transaction's CBOR (MAG-5257): BLAKE2b-256 of the transaction body's bytes as the transaction carries them, in lowercase hex. A body that is not one well-formed CBOR item gives none. | Not read. |
| Tezos (`TEZOS`, `TEZOST`) | `rest` | `injection/operation` (`POST`) | The reply, the operation hash as a JSON string, when its base58check prefix and checksum are an operation hash's. With none, computed from the request's body, the signed operation in hex as a JSON string (MAG-5257): BLAKE2b-256 of its bytes in base58check, with the operation hash's prefix (`o…`). | Not read. |
| Tron (`TRX`, `TRXN`, `TRXT`) | `rest` | `wallet/broadcasthex` (`POST`) | The reply's `txid`, the ID of the transaction java-tron built. With none, computed from the request (MAG-5257): SHA-256 of field 1 (`raw_data`) of the `transaction` protobuf in hex, in lowercase hex; none for a protobuf that writes `raw_data` more than once, which java-tron merges. | Not read. |
| Tron (`TRX`, `TRXN`, `TRXT`) | `rest` | `wallet/broadcasttransaction` (`POST`) | The reply's `txid` only: java-tron builds the transaction from the request's `raw_data` JSON, so its `txID` and `raw_data_hex` are not read. | Not read. |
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
| `write_unknown` | REST: the router's `OUTCOME_UNKNOWN` reply in Part I's envelope, HTTP 500, with Part I's sentence, `Router-Write-Outcome: unknown` and the hash where the chain has a formula (MAG-5256); the reason below is relay_end's own. JSON-RPC and Tendermint RPC: the router's `OUTCOME_UNKNOWN` reply, HTTP 200 (to a batch, a batch reply: each request with an id answered under its id, a write with this reply and a read with the router's compact no-answer error, as the paragraph below the table says; a batch of notifications gets no body), with `Router-Write-Outcome: unknown` and the hash where the chain has a formula (MAG-5232). GraphQL: its own HTTP 200 reply (MAG-5122) | `SendParsedRelay` returns an `unclearWriteError` (`unclearWriteOutcomeFor`, and on JSON-RPC, Tendermint RPC and REST `writeVerdictFor`): a stateful relay where no upstream accepted, and one was still silent when the budget ran out or its connection died after the request went out. On JSON-RPC and Tendermint RPC also any copy answered with a status other than 401, 402 and 403 (a 429 included, which a gateway can send after it passed the write on), or with a 2xx that is not JSON-RPC ("a node answered with an error that does not prove the transaction was refused"). On REST, the same by status (MAG-5256): every 5xx whatever its body, a 429, a bare 404, 405, 409 or 410, a 1xx or 3xx, any other 4xx but a caller status, and a 2xx HTML page. The node's own verdict that a chain row claims under its status and the registry flags (`WriteAnswerForwarded`), such as Aptos's 507 `mempool_is_full`, goes back as it came only when no copy may have run, as a flagged JSON-RPC verdict does. The node's refusal under a 2xx (a Cosmos broadcast's `tx_response.code`, such as code 32 "account sequence mismatch"; java-tron's servlet error) goes back as it came only when no copy may have run; beside one, the write is unknown, as a bare caller status is (Avi, 2026-12-08). An answer under a 2xx that the transaction is already in a mempool (Cosmos's code 19, CHAIN_TX_ALREADY_KNOWN) is left to the rule above, as a JSON-RPC reply under a 2xx is. A write's answer that came after a redirect is the write's own only when every redirect on the way was a 307 or a 308 (the same method and body went on); after a 301, 302 or 303 the next hop got a GET without the body, and that copy may have run, as one whose next hop failed to connect does. A bare REST caller status (400, 406, 411, 412, 413, 414 to 417, 422, 428, 431) goes back as it came only when no copy may have run; beside one, the write is unknown, as a node's verdict under a status is on JSON-RPC. Once the chain's REST write rows ship, only a row that refuses the write makes a copy refused, and no row overrides a 401, 402 or 403, a 429, a status that may have reached the node, or the slot-already-used flag. A REST copy that failed with no reply was not sent only on the transport's proof read from the error's type (a dial or DNS failure), never from its text. A copy whose reply is the node's own JSON-RPC answer is left to the rule above: any JSON-RPC reply under a 2xx, beside a copy that may have run too, and one that says the slot is already used under any other status but 401, 402, 403, 429 and the statuses the registry reads as may have reached the node, when no copy may have run. Under those statuses, as under a 429, a slot-used reply is a copy that may have run too. Under any other status but those four (any non-2xx, a 5xx above all), except one the registry reads as may have reached the node (502, 504, 522, 524 and every 5xx no status row names), which is read by its status whatever its body, as a 429 is, a JSON-RPC reply goes back as it came only when the registry flags its verdict (`WriteAnswerForwarded`) and no copy may have run: the caller's mistake, a method the node does not serve (-32601 under a 404 or a 405, -32004), or the chain's own verdict ("insufficient funds", a nonce too low, Solana's failed preflight, bitcoind's errors under its 500, a transaction or block the node does not hold). Beside a copy that may have run the write is unknown. Every other reply under such a status is a copy that may have run: a gateway's own JSON-RPC error under a 5xx ("Internal error"), a throttle in the body, a body the registry cannot read, EIP-1474's generic -32001 and -32002, CometBFT's "timed out waiting for tx to be included in a block", the transaction already known ("tx already exists in cache", "already known"), and any verdict the registry has not flagged, a verdict added later included. The session's score reads a throttle, the generic codes, a commit timeout and an already-known verdict as the node's answer. The reason says which, first match wins: no node answered before a deadline ("timeout reached before any node responded"), some did but not every one ("… before every node responded"), a connection broke after it was established (a reset, an EOF or a 502: "a node's answer was lost after the transaction was sent"), a node answered with an error its chain's write rows read as "may have run" (Sui's GraphQL `executeTransaction`, MAG-4909: "a node's answer does not show whether the transaction ran"), or anything else, such as a cancellation or an unclassified error ("a request to a node ended without an answer"). On a batch that holds a write and a read, split (MAG-5279), whose parts did not end `write_unknown` but whose write got the router's `OUTCOME_UNKNOWN` object, the reason is "the node's reply to the batch's writes holds no element that settles this write". An attempt that timed out counts as not answered, whatever the deadline: the budget, the attempt's own, a dial or a response, or a gateway's 504 |
| `no_answer` | An error, after at least one upstream was asked. A JSON-RPC or Tendermint RPC write each of whose copies failed before a byte of it left the router: the router's `NO_PROVIDER_ANSWER` reply, HTTP 200, `Router-Write-Outcome: not_sent` (MAG-5232); a REST one the same reply in Part I's envelope, HTTP 502 (MAG-5256); to a batch that holds a write, a batch reply with each request with an id under its id, a write with that reply and a read with a compact `NO_PROVIDER_ANSWER`: a sentence about the request and `router_error` alone in `data`. A JSON-RPC batch that no provider answered gets the router's no-answer error once for each request with an id | `SendParsedRelay` returns an error with a dispatched attempt: every attempt failed in transport, timed out, was rate limited or answered an HTTP error status, or cross-validation found no quorum. When an upstream answered, the client gets its status and body as is, and `status` says which (MAG-4481) |
| `rejected_before_dispatch` | An error; no upstream was asked. A JSON-RPC or Tendermint RPC write: the router's reply that it was not sent, HTTP 200, `Router-Write-Outcome: not_sent` (MAG-5232) (a REST write: the same reply in Part I's envelope, under its router error's status, MAG-5256), with `NO_PROVIDERS`, `PROVIDER_UNAVAILABLE`, or `NO_PROVIDER_ANSWER` for any other reason; to a batch that holds a write, a batch reply in which each write gets that reply and each read a compact one: the same code with a sentence about the request and `router_error` alone in `data`. A batch that holds a write and a request that needs an add-on no write in it needs is refused as Part I R-C refuses a batch (ticket 5953, Avi's ruling of 12-09): HTTP 400 (`status` `400`), one `REQUEST_REFUSED` error object, not an array, under id `null`, with `write_outcome: not_sent` and `guid` in `data`, and `Router-Write-Outcome` with one value per request of the batch in its order, notifications included: `not_sent` for a write and `-` for a read, comma-separated (`-, not_sent`), at most 100 and then `see-log`. A pin to a name the router does not have is the exception: the listener refuses it, for a batch that holds a write too, with one reply. A gRPC write: `Router-Write-Outcome: not_sent` among the trailers (MAG-5134). The reply names no upstream, no retry and no `router-fast-tx-participants`. A gRPC request whose every attempt is `not_sent` gets `UNAVAILABLE`, "The request was not sent: no provider gave the router the definitions needed to build it", or `INVALID_ARGUMENT` when its JSON is not JSON the method's message reads | `SendRelay` or the WebSocket manager: the request does not parse (unsupported shape, refused batch). `SendParsedRelay` with nothing dispatched: a batch that holds a write and a request that needs an add-on no write in it needs, invalid cross-validation headers, the cross-validation capacity check, an empty provider pool, an unavailable pinned provider (the select-provider directive), every endpoint failing consistency pre-validation, or the deadline expiring before dispatch. Also a relay whose every attempt is `not_sent`: the router held no definition of the gRPC method to build the request with (MAG-5134), the upstream's lookup of a type the request names failed, or the request's JSON is not JSON the method's message reads (MAG-5676) |
| `router_error` | An error, or nothing usable | The router's own machinery failed (`routerFault`): its task loop could not start, the task channel closed without a final instruction, or a relay had no request data. Also `SendParsedRelay` returning neither a reply nor an error, which includes a panic inside it |

**A batch that holds a write.** The router's own reply to a JSON-RPC or Tendermint RPC batch that holds a write (`write_unknown`, `no_answer`, `rejected_before_dispatch`), except the add-on refusal above, answers every request that has an id under its id, in the batch's order, however many requests it holds. Each write gets the write's full reply: its code and sentence, and `router_error`, `write_outcome` and `guid` in `error.data`. Each read gets a compact error object: its code, a short sentence about the request, and `router_error` alone in `data`, which tells the router's code from a node's error that uses the same number. On HTTP the guid is in the reply's `Router-Guid` header. A WebSocket frame has no headers, so there each read's `data` carries the `guid` too. `Router-Write-Outcome` carries one value per request of the batch, in its order, notifications included: the batch's verdict for each write and `-` for each read (`unknown, unknown` for two writes), at most 100 and then `see-log`. A batch with no request that has an id gets no body. Which requests of a batch are writes, and their ids, are read when the batch is parsed (MAG-5939).

**A batch that holds a write and a read is split** before any copy leaves (MAG-5279): its reads go as one read request, to one provider, and its writes as one write request, to every provider, once each, each in the batch's order (a part of one request goes as a one-element batch, Part I R-O, and its node's element is read as that request's answer; for a write, only an element under the router's id for it, or Part I §1's null-id -32600 / -32700, below). Each part is a relay of its own, and the request writes one `relay_end` event for both (Part I R-O: "The request is one request: one relay_end"): the client's whole-batch method and size, both parts' attempts, each marked with its `part`, and the outcome, `stop_reason` and error of the worse part, worst first `write_unknown`, `router_error`, `no_answer`, `rejected_before_dispatch`, `node_error`, `ok` (the write part's on a tie). Its selection and transaction fields are the write part's, and `served_by` names the write part's upstream, or the read part's when the write's got no reply. An event that ends other than `ok` or `node_error` (`write_unknown`, or `no_answer` for a read no provider answered beside a write's hash) reads as a lone one does, whatever the other part's reply: `has_reply` is `false`, `reply_bytes` is absent and `served_by` is empty, as the `has_reply`, `reply_bytes` and `served_by` rows say. The client gets one batch reply, HTTP 200, with each request that has an id answered under its id in the batch's order. A request gets the object its part's reply holds under its id, and no other request's. The reply is paired on the router's own ids, before the caller's go back on, so a request the caller sent under id `null` gets the object the node sent under that request's id, never the node's own `null`-id object (its answer to a request it could not read); a reply no attempt returned as is, such as a cached one, is paired by the caller's ids. An object under an id no request of the part has answers none (C5), except in a part of one read: that read gets the node's object as it came, its id untouched (Part IV §3.7, "If any provider replied, the client gets that reply"), as a read that is not split does, unless that id is another request's of the batch, when the read gets `NO_PROVIDER_ANSWER` (the read's own id is no other request's). An object under no id answers a part of one read: a result untouched, an error under the read's id, added as its first member. In a read part of several, only an error object under no id or id `null`, the node's refusal of the whole part, answers each of its reads, under each one's own id (added as its first member when the object has none); a result under no id answers none. Under a 2xx, one well-formed error object answering the read part is read by its code whatever its id, null, none or another (Part I R-O: "A batch answered with a single well-formed JSON-RPC error object is one reply classified by its code under §1 step 2 (for a batch the router parsed, -32600 is C3); it is not the short-array case"): a batch has no one id the router assigned for it to differ from. One under an id no read has is still placed under no read of a part of several. A result under `null` or with no id member is C5 against its provider (Part I §1). These are what the reads get when that node's reply is the one served (Part IV §3.7). One JSON-RPC error object under an error status answers the request whose id it carries and each other read of its part, such as a vendor's 429. A write is answered by the object under its own id, whatever the reply's status (a nonce too low under HTTP 400 is the node's element for it), untouched, with the verdict its part stated. That object is the forwarded copy's: the write part forwards one copy's reply, picked by the relay's own rules (the first success, else the rank of a failed answer's kind, then arrival), not by every copy's verdict for each write, as main's write-only batch does. So copies whose per-id arrays disagree (one copy's "insufficient funds" element for a write, another's "nonce too low" or "already known") still race, as on main: the client gets the forwarded copy's element. That is a known gap against Part I R-O ("never simply by the first element to arrive"), left to a follow-up on the write path. A part of one write takes the one object its node answered with under `null` or no id (one object, not an array) only when its part stated the write accepted, "already known" or a result: that copy took it, and Part I R-O takes a write element "from the copy R-L picks for that transaction (the copy that took it …)", so the object goes under the write's id (spliced over `null`, or added as its first member; where it goes is R&D's detail, which R-O does not settle). Under a 2xx that object can only be a well-formed error under `null`, such as "already known" (Part I §1: "a reply with id: null and a well-formed error is read by its code"). A result under `null`, or any object with no id member, names no id the router assigned and is C5 (§1: "a JSON-RPC reply whose id differs, compared as text, from the id the router assigned"), as it is for a lone write, since "A copy's non-array reply follows the single-write rules" (R-O); unlike a read part's, a write part's one error object is not read by its code under any id: the sender fails that copy as unpaired, its attempt is `NODE_SERVER_ERROR`, and the write may have run, `OUTCOME_UNKNOWN` (relay_end `write_unknown`), whatever the object says. Node software that sends no reply id, the XRP Ledger's (rippled and Clio), is not held to one, as §1 does not hold a Tendermint URI request ("carry no id, so the check does not apply"); there such an object is read as before. Any other verdict gets the router's object below, as in a part of several writes: a -32600, a -32602, "insufficient funds" or a JSON-RPC error under a 403 `NODE_REPLY_UNFRAMED`, a nonce too low `OUTCOME_UNKNOWN`. A node's array is read per element (Part I R-O: "A copy's array is read per element: a well-formed element matched by id keeps its own verdict; an element missing from it, or present with an id the router did not send, is may have run for that copy"), an array of one element to a part of one write included. Its element answers the write when it carries the router's id for it. An element under `null`, with no id or under another id is no answer: the sender fails that copy as unpaired, so it "still counts once as C5 for scoring and N" (R-O), its attempt is `NODE_SERVER_ERROR`, and the write may have run, `OUTCOME_UNKNOWN` (relay_end `write_unknown`), whatever the element says (a result, "already known", "insufficient funds"). The one exception is Part I §1's: "a batch element answered id: null with -32600 or -32700 matches the element the router forwarded as the caller wrote it, not a valid Request object, and is C2". That element is the write's own refusal and is forwarded untouched, `id: null` included (R-O: "when a copy did return such an element, that node element is forwarded"), with no `Router-Write-Outcome` value, as any node element forwarded on a chain whose write rows have not shipped, and relay_end files the node's error (`USER_INVALID_REQUEST`, `USER_PARSE_ERROR`). A -32600 with no id member is not §1's case. Only a 2xx array is so read in the sender; an array under an error status is not taken apart and already answers no write. A read part's array keeps its reading. A write is answered by no other object. A read its part's reply holds nothing for gets the compact error above: `PROVIDER_UNAVAILABLE` for a pin the router cannot use, `NO_PROVIDERS` when its part reached no provider and none could serve it, else `NO_PROVIDER_ANSWER`. A write its part's reply holds nothing for gets the router's object for its outcome, with `write_outcome`, `tx_hash` (computed from the write alone) and `guid` in `data`. Its outcome is the one its part stated, unknown when that was accepted (no object says the node took it). When the part forwarded its node's answer with none, the outcome of a write the forwarded reply holds no element for is read across every copy of the part, never from the forwarded copy alone (Part I R-O: "Each write element gets its R-L outcome across every copy: accepted if any copy took it, then unknown, rejected and not_sent in R-L's order"): unknown when any copy may have run, else rejected when any copy refused it, else not sent, whichever copy came back first or was forwarded. That reading applies only to such a write; a write the forwarded copy's array names keeps that copy's element (above). In it, a copy that was not forwarded and holds its own result element for the write, or an "already known" that no element attributes to the write, reads unknown, not accepted: R-L's "accepted if any copy took it" is not built for a copy that was not forwarded (the same follow-up). Each copy is read for the write: rejected for a 401, 402 or 403, whatever the body; its own element (under the write's id) by the single-write rules below, a result unknown (no object of the router's says a node took it); unknown when the reply is an array that holds no element for it, whatever its other objects say and in whatever order ("an element missing from it, or present with an id the router did not send, is may have run for that copy"); unknown for a copy that never came back, timed out, or failed after the request may have left, and not sent for one the transport proves never left (a connect-phase failure); and, for a reply that is one object (not an array) that names no request (under `null`, no id or an id the part did not send), the verdict the lone write's reader gives it ("A copy's non-array reply follows the single-write rules"); under a 2xx only a well-formed error under `null` gets there, and any other such object has already failed its copy in the sender as unpaired (C5), unknown. That is rejected only for a refusal the registry flags as the node's answer that does not say the slot is used, such as "insufficient funds", -32600 or -32602. It is unknown for a slot-used answer at any status ("nonce too low", `tefPAST_SEQ`, "account sequence mismatch", inputs already spent: Part I's change log of 4 Nov, "may have run, never a refusal"), for every class that may have run (a timeout, an internal error, a 5xx, a throttle, an upstream connect error, "already known"), and for a result or no such object. When any write gets the router's `OUTCOME_UNKNOWN` object, the event's outcome is `write_unknown` (Part I R-D), whatever the parts ended with, and the event reads as a `write_unknown` does: `error` is "transaction status unclear: …", `error_code` is never empty (see [error_code](#error_code)), and `stop_reason` is the write part's, never the read part's beside a write's code. When a write gets the router's `NODE_REPLY_UNFRAMED` object read from one JSON-RPC error object the write part's node answered (not an array), and no write gets `OUTCOME_UNKNOWN`, the event reads as a lone write the node refused with that object does: `outcome` is `node_error` (the write part's: the node's one object is not the batch's array), `error_code` is that object's verdict by the registry under the reply's status (`CHAIN_INSUFFICIENT_FUNDS` for "insufficient funds"), and `error` is the node's message, masked as every node message is, never the write part's "malformed JSON-RPC batch response". When the copies answered differently, that object is the forwarded copy's, which the write part's relay processor picks by the kind of each failed answer, not by arrival (`processNonCrossValidationResult` with `bestNodeError` and `failureKind`, Part I R-K: C2 the caller's mistake > C3 cannot serve it here > C5 provider fault or unknown > C4 throttled > C6 refuses us; a node error ahead of an upstream's error status of the same kind; among node errors of one kind, the first in the order they were recorded). So beside a 403 (C6), the "insufficient funds" object (a non-array reply to a batch, C5) is forwarded in either order, and `error_code` is `CHAIN_INSUFFICIENT_FUNDS`; only between copies of one kind can arrival decide. The client's elements do not depend on it. It gets `NODE_REPLY_UNFRAMED` (-32097), with the reply's HTTP status in `node_status`, when rejected with no element for it, such as a bare 403, one JSON-RPC error object under a 401, 402 or 403 that names another request or none, or a node's single -32600, -32602 or "insufficient funds" object under `null` (or with no id under an error status; under a 2xx, one with no id is C5, above), not in an array, in a part of one write as in a part of several (Part I R-O: "A write element rejected for which no copy returned an array element that rejects it … gets the router's NODE_REPLY_UNFRAMED element"); the not-sent reply when it was not sent; else the write's full `OUTCOME_UNKNOWN` reply. A part of notifications alone puts no object in the reply: its node's empty 2xx (or `[]` to a one-element batch) is its answer, not a node error, and none of its attempts is `returned_to_client`. Its headers are the write part's, then any of the read part's the write's do not carry, with `Router-User-Request-Type` naming the client's whole batch, and `Router-Write-Outcome` and `Router-Tx-Hash` as per-request lists: one value per request of the batch, in its order, notifications included, the write's own value for each write (the outcome its router object states; `-` for one forwarded without a verdict; in `Router-Tx-Hash` the hash its part stated, or the hash its router object carries) and `-` for each read (`-, accepted`), at most 100 and then `see-log`. A batch that holds a write and a request that needs an add-on no write in it needs is still refused whole, as above, and a pin to a name the router does not have is still the listener's refusal.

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
| `error_code` | string | The verdict name of the attempt's error, the value the narrative lines call `error_name`: a registered router verdict or a chain's own, defined in its spec; `UNKNOWN_ERROR` when it was not classified. `""` for `ok`, for an attempt with no result, and for a `not_sent` attempt the router could not build for want of a method or type definition. |
| `message` | string | The attempt's error: the node's message for a node error, the transport error otherwise. Redacted and capped. `""` for `ok` and for an attempt with no result. |
| `node_code` | number | The code of the node's JSON-RPC error reply (`error.code`), the code the error registry classified the attempt by: `-32000`, `3`. Present when the attempt's reply is a JSON-RPC error with a non-zero code: over `jsonrpc` and `tendermintrpc`, and a node's refusal of a subscription request. Absent otherwise: a REST, GraphQL or gRPC node error (a gRPC node's status is `grpc_status`), a transport failure, an attempt with no result. |
| `grpc_status` | number | The status of a node error over `grpc`, `1` to `16`: `3` for `INVALID_ARGUMENT`, `8` for `RESOURCE_EXHAUSTED`. The node's text is in `message`, inside the router's JSON for the error, `{"error_message":"<the node's text>","error_code":<the status>,"error_details":"<base64>"}`. `error_details` is there when the node sent status details: a `google.rpc.Status` holding only the node's details, serialized and base64-encoded, with withheld secrets masked; the listener puts them back on the status the client gets (MAG-5129). `message` is capped, so a long one is cut. A status the router's gRPC client makes itself is recorded the same way, with the client's text as `error_message`: `8` with "received message larger than max" when the node's reply is over the receive limit. Absent otherwise. |
| `write_outcome` | string | On a write whose chain list reads each copy, Sui's gRPC `ExecuteTransaction` (MAG-5186) and Sui's GraphQL `executeTransaction` (MAG-4909): what the copy says of the transaction. `accepted` (the copy succeeded: the transaction ran), `rejected` (refused before it was submitted: by the node, or by a vendor in front of it) or `may_have_run` (a reply that cannot rule out that it ran, a throttle among them: Sui goes on sending a transaction its validators were too busy for). Read by Sui's rows: over gRPC from the node's status and message, over GraphQL from the reply's body and HTTP status, an upstream's error status with a body included (a gateway's 503 is `may_have_run`; its attempt's `outcome` stays `transport_error`). On any write, `not_sent` on an attempt the router never sent (attempt `outcome` `not_sent`): the transaction ran nowhere through it (MAG-5134). Absent on every other request, and on an attempt with no reply (`timeout`, `cancelled`, a `transport_error` with no body). |
| `node_status` | number | On an attempt of a REST write that failed with a reply from its upstream (a node error, or an error status the attempt failed on): the reply's HTTP status (MAG-5256). Absent otherwise. |
| `node_reason` | string | Beside `node_status`: the start of the reply's body, at most 200 bytes, the write's signed bytes and configured secrets withheld before the cut. It is the node's own reason, from which a chain's REST write rows are written; `message` is the router's reading of it, which can be one text for every such reply. Empty when the body was. |
| `retryable` | boolean | The router's verdict on the attempt's error, the registry's `Retryable` flag that the narrative lines print as `retryable`: `true` when another upstream may succeed where this one failed. Present when `error_code` is set. |
| `batch` | number | The batch the attempt went out in, counted from 0. A write's broadcast sends every upstream in one batch; each retry or hedge is the next batch, so a relay with more than one batch was retried. On a split batch (`part` set) each part is a relay of its own and counts its own batches from 0, so read `batch` beside `part`: a read attempt and a write attempt both in batch `0` are the two parts' first sends, not a retry. A batch that was taken and then not sent, such as one the consistency check emptied, leaves its number unused. Absent on an attempt that was not sent: a cache hit, or a `not_sent` attempt. |
| `sent_ms` | number | Milliseconds from the relay's start, the origin of the event's `latency_ms`, to when the attempt was taken for sending. The attempt ended at `sent_ms` plus its `latency_ms`. Absent on an attempt that was not sent: a cache hit, or a `not_sent` attempt. |
| `stale_fallback` | boolean | `true` on an attempt sent although the consistency check had passed its upstream over, because no other upstream was left: its answer may be stale. Absent otherwise. |
| `part` | string | On a batch that holds a write and a read, which the router splits (MAG-5279): `read` or `write`, the part the attempt was sent for. Absent on every other request. |
| `latency_ms` | number | How long the attempt took. Absent when unknown: a cache hit, or an attempt with no result. |
| `returned_to_client` | boolean | On every request but a split batch: `true` for the one attempt whose reply the client got, and `false` on every attempt when the client got an error. On a split batch (`part` set), the client's reply is put back together from both parts (Part I R-O), so it is read per part, and at most one attempt of each part is `true`: the one whose reply supplied that part's objects. No attempt of a part is `true` when its objects are all the router's own, or when the part holds notifications alone and so puts no object in the reply. The event's `outcome` is still the worse part's, so a split batch can read `no_answer` with its write part's attempt `true`: the client got the write's answer, and the router's object for a read. |

| Attempt `outcome` | Meaning |
| --- | --- |
| `ok` | The upstream answered with a reply that is not a node error. |
| `node_error` | The upstream answered with a node error: a reverted call, a rejected transaction, a refused method. |
| `rate_limited` | The upstream refused for load: an HTTP 429, or a node error the registry marks as a rate limit. |
| `timeout` | No answer in time: a deadline or connect timeout, or no result yet when the relay's budget ran out. |
| `cancelled` | The router stopped waiting: a hedge or broadcast sibling answered first, or the caller hung up. |
| `transport_error` | Any other failure to get an answer: refused, reset, closed, DNS, TLS. |
| `not_sent` | The router gave up on the request before it reached the upstream: no provider of the chain has given a definition of the gRPC method the request needs (MAG-5134), the upstream's lookup of a type the request names failed (MAG-5676), or the request's JSON is not JSON the method's message reads (MAG-5676). The request never reached the upstream, and nothing counts against it. Looking a definition up may have asked the upstream's reflection, which `latency_ms` includes. No `batch` or `sent_ms`. `error_code` is `""` when the router lacked a definition, of the method or of a type the upstream's lookup failed: the attempt counts against no upstream, and `message` says why. It is `USER_INVALID_PARAMS` for JSON the method's message does not read, the caller's mistake. |

An attempt with no result when the relay ends is `timeout` if the budget ran out and `cancelled`
otherwise. Its upstream may still act on the request: a stateful write keeps delivering for up to
5 s after the relay ends, so a transaction reported this way may still land.

## cross_validation

A cross-validated request asks several providers and serves an answer only when enough of them
agree. The object carries the rule as resolved for the request (the caller's headers within the
method's policy) and the round as it stood when the relay ended. The providers themselves, with
each one's outcome, are in `attempts`.

| Field | Type | Value |
| --- | --- | --- |
| `agreement_threshold` | number | How many answers have to agree. |
| `max_participants` | number | How many providers the request may ask. |
| `min_groups` | number | How many provider groups the agreeing answers have to span; `1` when the rule asks for no spread. |
| `per_group_quorum` | boolean | `true` when each of `min_groups` groups has to reach `agreement_threshold` on its own. |
| `asked` | number | The providers the request was sent to. A provider whose attempt is `not_sent` is not one of them. `0` when the request was refused before anything was sent. |
| `answers` | number | The providers that answered with a reply that is not a node error, by the time the relay ended. A round that reaches its threshold ends without waiting for the rest, so on an `ok` this can be less than `asked`. |
| `node_errors` | number | The providers that answered with a node error, which do not count toward agreement. |
| `most_agreeing` | number | The size of the largest set of answers that agree with each other. On a failed round, how close it came to `agreement_threshold`. |
| `reason` | string | Why the round failed, the value of the `router-cross-validation-failure-reason` reply header: `insufficient-responses`, `no-agreement`, `diversity-unmet`, `group-quorum-unmet`, or, for a request refused before anything was sent, `insufficient-capacity` or `insufficient-groups`. `""` when the round did not fail: the client got an agreed answer, or it left (`stop_reason` `CallerGone`) before any attempt came back, which `has_reply` tells apart. A client that leaves after an attempt came back gets the reason the round's results give by then, as the reply header does: `insufficient-responses` while fewer than `agreement_threshold` answered. |

Absent when the relay ended before its selection was known: `selection` is `""`, as for invalid
cross-validation headers.

The `cross-validation record` line, written once per cross-validated request for compliance, carries
the same rule beside each provider's digest; `GUID` here is its `requestId`.

## error_code

For `node_error`, the code of the node error the client got. For `write_unknown`, the first of:
`PROTOCOL_CONTEXT_DEADLINE` when the budget ran out; the code of the first transport error that may
have reached the node after the request went out; the code of the first attempt whose
`write_outcome` is `may_have_run`, a node error or an upstream's error status with a body (a node's reply settles its upstream, as in
`unclearWriteOutcomeFor`, unless its chain's write rows read it so: Sui's GraphQL `executeTransaction`,
MAG-4909); the connection-level code of the relay's error. On a batch that holds a write and a read, split (MAG-5279), these rules read the write part's attempts and error, and when none applies, `error_code` is the write part's own `error_code` when it names a verdict (the node's error that names no write), else the code of the write part's first attempt that names one, an attempt whose copy may have run ahead of one that refused the write (a 401, 402 or 403) or was never sent, so a 403 beside a 503 names the 503's code whichever provider was picked first, else `NODE_SERVER_ERROR`: the node answered and its reply holds no element for the write (Part I §1's batch-shape row, C5), as for one result under `null` or with no id. `UNKNOWN_ERROR` names no verdict (the registry read none in the reply), so it is never the code there, nor `""`.

For `no_answer`, `rejected_before_dispatch` and `router_error`, the first rule that applies:

| Rule | `error_code` |
| --- | --- |
| Cross-validation could not be staffed (`insufficient-capacity`, `insufficient-groups`) | `PROTOCOL_INSUFFICIENT_PROVIDERS` |
| Cross-validation found no quorum (`no-agreement`, `diversity-unmet`, `group-quorum-unmet`) | `PROTOCOL_HASH_CONSENSUS_ERROR` |
| A `routerFault` | `PROTOCOL_RELAY_PROCESSING_FAILED` |
| Empty provider pool (`routersession.PairingListEmptyError`) | `PROTOCOL_NO_PROVIDERS`; on REST, when the request's own `router-providers-block` named every provider that could serve it (`routersession.ProvidersBlockedByCallerError`), `USER_INVALID_REQUEST`, as the client's 400 `REQUEST_REFUSED` says (MAG-5255) |
| Every endpoint disabled (`routersession.AllProviderEndpointsDisabledError`) | `PROTOCOL_ALL_ENDPOINTS_DISABLED` |
| Pinned provider unavailable or already failed | `PROTOCOL_PROVIDER_UNAVAILABLE` |
| Batch over the configured size (`chainlib.ErrBatchRequestSizeExceeded`) | `PROTOCOL_BATCH_SIZE_EXCEEDED` |
| An unsubscribe of a subscription the client does not hold (`common.SubscriptionNotFoundError`) | `PROTOCOL_SUBSCRIPTION_NOT_FOUND` |
| Every attempt is `not_sent` (MAG-5134) | the router's verdict on them: `NODE_UNIMPLEMENTED` for want of a gRPC method or type definition from any provider asked, `USER_INVALID_PARAMS` for JSON the method's message does not read. The attempts carry no code against their upstreams |
| A connection-level error (deadline, cancel, refused, reset, DNS, TLS, EOF) | its code, e.g. `PROTOCOL_CONTEXT_DEADLINE` |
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
| answered from a subscription already open upstream: a second client's identical subscribe | `ok` | the open subscription's upstream | none |
| answered itself: an unsubscribe while other clients share the subscription, an unsubscribe-all | `ok` | `""` | none |
| sent the request and it failed upstream, including a node's JSON-RPC refusal, which the router does not pass through | `no_answer` | `""` | one, with the failure |
| sent nothing: its rate limit or subscription caps, no WebSocket upstream configured, an unknown subscription id, a WebSocket subscribe whose params cannot be built into a request (a params object with no `query`, a value that is neither an array nor an object); on an XRP Ledger chain also params it would not send (that name nothing to follow, or what no node reads), a client's cap on XRP Ledger subscriptions, and a url whose every connection carries a subscription | `rejected_before_dispatch` | `""` | none |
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
| 3 | A batch that holds a write and a read is split into a read part and a write part (MAG-5279) and still writes one event, with both parts' attempts, each marked with `part`. Two fields are read per part there: `returned_to_client` can be `true` on one attempt of each part, two in all, and `batch` counts each part's sends from `0`. Schema 2 sent such a batch whole, as one relay. |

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
