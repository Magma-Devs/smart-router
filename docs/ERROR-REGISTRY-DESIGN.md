# Error Categorization & Standardized Logging Plan

## 1. Design: Error Layer Taxonomy

Four layers, each with a dedicated router error code range.

> **Retryable** means: retrying the same relay (with the same parameters) to a different endpoint/provider has a chance of succeeding. `Yes` = retry on a different provider. `No` = do not retry.

A typed upstream HTTP 429 permits another provider attempt within the configured
retry limit. A JSON-RPC body inside that refused HTTP response can reuse a code
such as `-32005`; it does not make the transport rate limit permanent. A JSON-RPC
error in an HTTP 200 response keeps its registry retry verdict.

Canonical EVM block tracing has one method-specific exception: an HTTP 200,
JSON-RPC `-32000` response beginning `tracing failed: nonce too high:` from
`debug_traceBlockByNumber` or `debug_traceBlockByHash` is treated as a retryable
node internal error. These methods fetch an existing block and replay its
transactions against the node's state ([Geth tracing documentation](https://geth.ethereum.org/docs/developers/evm-tracing)).
The inference is that another endpoint may reconstruct that block successfully;
the router does not validate the provider's underlying state. The live and cache
paths use the same rule (`common.BlockTraceReplayVerdict`) and preserve the
original response bytes, and the results manager files the attempt under the same
`NODE_INTERNAL_ERROR` verdict, a provider fault rather than the caller's mistake
the nonce words alone would make it. Existing retry limits still apply.
Transaction submission, trace calls, caller-supplied block bytes, other nonce
messages, JSON-RPC batches and non-200 responses keep their existing verdicts.

### Reserved Codes

| Code | Name | Description | Retryable |
|------|------|-------------|-----------|
| 0 | `UNKNOWN_ERROR` | Unclassified error — no matcher matched | Yes |

### Layer A: Protocol Errors (`PROTOCOL_*` — range 1000-1999) — Category: Internal
Errors raised from within the router itself — not from nodes or chains.

| Code | Name | Description | Retryable |
|------|------|-------------|-----------|
| 1001 | `PROTOCOL_CONNECTION_TIMEOUT` | Network operation timed out connecting to provider | Yes |
| 1002 | `PROTOCOL_CONNECTION_REFUSED` | Provider connection refused | Yes |
| 1003 | `PROTOCOL_DNS_FAILURE` | DNS resolution failed | Yes |
| 1004 | `PROTOCOL_TLS_MISMATCH` | HTTP/HTTPS protocol mismatch | Yes |
| 1005 | `PROTOCOL_CONNECTION_RESET` | Connection reset by peer | Yes |
| 1006 | `PROTOCOL_CONNECTION_CLOSED` | Connection closed (EOF) | Yes |
| 1007 | `PROTOCOL_CONTEXT_DEADLINE` | Caller's context.Context deadline expired before the relay completed | Yes |
| 1008 | `PROTOCOL_CONTEXT_CANCELED` | Request context was canceled (client disconnect or relay race resolved) | No |
| 1009 | `PROTOCOL_NETWORK_UNREACHABLE` | Network or host unreachable (no route) | Yes |
| 1010 | `PROTOCOL_NO_PROVIDERS` | No providers/pairings available | No |
| 1011 | `PROTOCOL_ALL_ENDPOINTS_DISABLED` | All provider endpoints disabled | No |
| 1012 | `PROTOCOL_PROVIDER_UNAVAILABLE` | Provider service unavailable (gRPC UNAVAILABLE). The UNAVAILABLE the router's own gRPC client produces for a call it failed before any stream to the node was open (`GRPCCallUndeliveredError`), when no connection row names the text: a failed TLS handshake, a resolver that produced no address. A refused dial or an unresolved name keeps its own code (1002, 1003). A node's own gRPC UNAVAILABLE is a node error (2006) | Yes |
| 1013 | `PROTOCOL_PROVIDER_ABORTED` | Provider aborted (gRPC ABORTED). Not produced by the smart router: a node's gRPC status is a node error (2019) | Yes |
| 1014 | `PROTOCOL_PROVIDER_DATA_LOSS` | Provider data loss (gRPC DATA_LOSS). Not produced by the smart router. No node it routes to sends gRPC DATA_LOSS; if one did, it would classify `UNKNOWN_ERROR` | Yes |
| 1020 | `PROTOCOL_RATE_LIMITED` | Router-side rate limit exceeded (SubCategoryRateLimit) | No |
| 1021 | `PROTOCOL_MAX_CU_EXCEEDED` | Maximum compute units exceeded for session | No |
| 1022 | `PROTOCOL_BATCH_SIZE_EXCEEDED` | Batch request size exceeded limit | No |
| 1030 | `PROTOCOL_SESSION_NOT_FOUND` | Session does not exist | No |
| 1031 | `PROTOCOL_EPOCH_MISMATCH` | Epoch mismatch or too old | No |
| 1032 | `PROTOCOL_CONSUMER_BLOCKED` | Consumer is blocklisted | No |
| 1033 | `PROTOCOL_CONSUMER_NOT_REGISTERED` | Consumer not registered | No |
| 1034 | `PROTOCOL_RELAY_NUMBER_MISMATCH` | Relay number mismatch | No |
| 1035 | `PROTOCOL_SESSION_OUT_OF_SYNC` | Session out of sync | No |
| 1040 | `PROTOCOL_FINALIZATION_ERROR` | Provider finalization data incorrect | Yes |
| 1041 | `PROTOCOL_CONSISTENCY_ERROR` | Response consistency validation failed | Yes |
| 1042 | `PROTOCOL_HASH_CONSENSUS_ERROR` | Conflicting response hashes detected | Yes |
| 1043 | `PROTOCOL_NO_RESPONSE_TIMEOUT` | Relay race timeout — no provider returned a response within the protocol deadline | Yes |
| 1050 | `PROTOCOL_SUBSCRIPTION_NOT_FOUND` | Subscription not found | No |
| 1051 | `PROTOCOL_SUBSCRIPTION_INIT_FAILED` | Failed to initialize subscription | No |
| 1052 | `PROTOCOL_WEBSOCKET_IDLE_TIMEOUT` | WebSocket idle timeout | No |
| 1053 | `PROTOCOL_SUBSCRIPTION_ALREADY_EXISTS` | Subscription already exists for this consumer/key | No |

### Layer B: Node Errors (`NODE_*` — range 2000-2999) — Category: External
Errors returned by the blockchain node itself (not execution/state errors).

| Code | Name | Description | Retryable | Standard Code |
|------|------|-------------|-----------|---------------|
| **Generic Node Errors (2000-2099)** |||||
| 2001 | `NODE_METHOD_NOT_FOUND` | Node reports the method is not on its surface; another provider may serve it (SubCategoryNodeCapability, MAG-2771) | Yes | JSON-RPC -32601 |
| 2002 | `NODE_METHOD_NOT_SUPPORTED` | Method exists but is DISABLED on this specific node (provider tier / policy / admin config), or a part of it is, such as the pending block tag (MAG-5021). Retryable on a different provider (SubCategoryNodeCapability) | Yes | JSON-RPC -32004 / MessageContains("method not supported" / "pending state is not supported"); a CometBFT node's answer about what its config leaves out: indexing switched off, the psql indexer, ABCI results it does not keep (rule 3 below), on gRPC and REST too where a Cosmos SDK node passes it on; java-tron's `BLOCK_UNSOLIDIFIED` refusal of a broadcast (§10, MAG-6912) |
| 2003 | `NODE_INTERNAL_ERROR` | Internal node error. CometBFT's -32603 is read with its `data` first, and the reasons rule 3 below names get their own codes (MAG-5325) | Yes | JSON-RPC -32603 |
| 2004 | `NODE_SERVER_ERROR` | Generic server error | Yes | JSON-RPC -32000 |
| 2005 | `NODE_RATE_LIMITED` | Rate limited by node (SubCategoryRateLimit). On JSON-RPC the two wording rows still read "rate limit" and "too many requests" anywhere in a node's message, on every chain, until the release that ships MAG-5248 items 2 and 3; the provider rows decide once they go (MAG-5487). A node's "enhance_your_calm" is no rate limit: the HTTP/2 signal is read from the transport's error (2025). A JSON-RPC batch reply is one when every element is one by its own code and message (`common.JSONRPCBatchRateLimit`) | Yes | HTTP 429 / JSON-RPC code 429 / MessageContains("rate limit", "too many requests") on JSON-RPC, until MAG-5248 / a provider's code and sentence together: Ankr's -32090 "too many requests", QuickNode's -32007 "request limit reached" / proxyd's "over rate limit" on EVM / a chain's own row: XRPL `tooBusy`, Tron: the rate limiter's whole servlet-error message (§9.4) / gRPC: a status whose text names a rate limit / Go's HTTP/2 GOAWAY with ENHANCE_YOUR_CALM for a stream the server never received ("Transport received GOAWAY from server"), on JSON-RPC and REST |
| 2006 | `NODE_SERVICE_UNAVAILABLE` | Node temporarily unavailable | Yes | HTTP 503 |
| 2007 | `NODE_SYNCING` | Node is syncing/catching up | Yes | MessageContains("node is syncing" / "catching up to the chain") |
| 2008 | `NODE_UNIMPLEMENTED` | Method not implemented on this node; another provider may serve it (SubCategoryNodeCapability, MAG-2771) | Yes | gRPC 12, HTTP 501 |
| 2009 | `NODE_ENDPOINT_NOT_FOUND` | Endpoint not found on this node; another provider may serve it (SubCategoryNodeCapability, MAG-2771) | Yes | JSON-RPC and gRPC `HTTPStatusContains(404)`. A REST HTTP 404 is 2017 — see §9. A REST body that names a missing route has no row of its own: its status decides it |
| 2010 | `NODE_METHOD_NOT_ALLOWED` | HTTP method not allowed by this node; another provider may serve it (SubCategoryNodeCapability, MAG-2771) | Yes | HTTP 405 |
| 2011 | `NODE_LIMIT_EXCEEDED` | Request exceeds node limit (e.g., eth_getLogs range) (SubCategoryRateLimit) | No | JSON-RPC -32005 |
| 2012 | `NODE_RESOURCE_NOT_FOUND` | Resource not found at node level (SubCategoryDataScope) | Yes | JSON-RPC -32001; XRP `actNotFound`, `entryNotFound`, `objectNotFound` and the other account/object/credential not-found names (MAG-4817) |
| 2013 | `NODE_RESOURCE_UNAVAILABLE` | Resource exists but unavailable (SubCategoryDataScope) | Yes | JSON-RPC -32002 |
| 2014 | `NODE_GATEWAY_TIMEOUT` | Gateway timeout (HTTP 504 from provider) | Yes | HTTP 504 |
| 2015 | `NODE_BAD_GATEWAY` | Bad gateway (HTTP 502 from provider, or a REST read's 2xx that is not JSON on a chain that declares plain_text) | Yes | HTTP 502; a REST read's non-JSON 2xx on a chain that declares `plain_text` (MAG-5254) |
| 2016 | `NODE_UNAUTHORIZED` | Upstream rejected router credentials (HTTP 401); another provider may serve it (SubCategoryNodeCapability, MAG-2771). On JSON-RPC and Tendermint RPC, a 401 whatever the body says (§13) | Yes | JSON-RPC and gRPC `HTTPStatusContains(401)`. A REST HTTP 401 is 2018 — see §9 |
| 2018 | `NODE_ACCESS_DENIED` | Endpoint refused the router itself — credentials, plan or quota, WAF or IP rule, proxy auth, protocol, region. On a REST read, a 401, 402 or 403 whatever the body says (§9.6) | Yes | REST HTTP 401, 402, 403, 407, 426, 451 (a read's 407, 426 and 451 are 2020, §9.6); JSON-RPC and Tendermint RPC HTTP 402, 403 whatever the body (§13) |
| 2017 | `NODE_DATA_NOT_HELD` | Endpoint does not hold the requested data — pruned or never existed (SubCategoryDataScope) | Yes | gRPC 5, gRPC 11 |
| 2019 | `NODE_ABORTED` | Node aborted the operation. On Sui, the validators' answer to a submitted transaction: consensus rejection, expired status, an input object that does not exist yet, already finalized under other signatures, or another transient processing failure. Sui's own message calls it retriable with another submission, which is the client's call; not evidence against the endpoint, so not scored. CometBFT's `broadcast_tx_commit` answers the same kind with -32603 "timed out waiting for tx to be included in a block": the transaction passed CheckTx and may still land (MAG-5325) | No | gRPC 10; CometBFT -32603 commit timeout |
| 2020 | `NODE_UNRECOGNIZED_ERROR` | An error the router has no row for. On GraphQL (MAG-5121): an error with no code or an unknown code inside a 200, or a 4xx status GraphQL's status table does not name (400, 409, 410, 413, 415, 422, ...). On Tron (MAG-5449): a java-tron servlet error whose exception class no Tron row names (§9.4; GetBlockServlet's `id must be legal block hash.`, which a row names, is 3380 `CHAIN_TRON_BLOCK_HASH_NOT_HELD`). On a REST read (MAG-5254, §9.6): a bare 409, a 407, 426 or 451, a 4xx no status row names, and any reply no row reads. On JSON-RPC and Tendermint RPC (MAG-5248, §13): an error no row reads under a 2xx, and a bare 409 or a 4xx no status row names. The router cannot tell whose mistake it is, so it asks another provider and does not blame this one; when every provider says the same, a provider's reply is served as is | Yes | GraphQL; REST read; Tron servlet error; JSON-RPC |
| 2021 | `NODE_URL_REFUSED` | GraphQL (MAG-5121): HTTP 404, 405 or a redirect on GraphQL's one url. REST (MAG-5254, §9.6): a redirect the router does not follow: a read's off its configured site, and a write's other than its own site's 307 or 308; the attempt gets no answer, and a read's client gets the router's own 502. A write's copy may have run (MAG-6236), and its client gets the unclear-write reply. Says the configured url is wrong, so every request to it fails the same way: retried and blamed on the endpoint (on a REST read, once another provider answered the same request) | Yes | HTTP 404, 405, 3xx (GraphQL); 1xx, 3xx not followed (REST) |
| 2022 | `NODE_UNLISTED_SERVER_ERROR` | REST (MAG-5490) and JSON-RPC (MAG-5248, §13; the Cloudflare 520-530 rows are not read there): a 5xx no status row names. A provider fault: retried and blamed. May have reached the node, like a 502 or 504. A body a chain's own row reads is the node's answer instead, with that row's verdict (§9.2) | Yes | HTTP 505–511, 528, 529, 531–599 (REST); 505–599 (JSON-RPC) |
| 2026 | `NODE_REFUSED_REQUEST` | JSON-RPC and Tendermint RPC (MAG-5248, §13): a node's -32600 to a request the router sent well-formed, and a bare HTTP 413 (the node's own size limit). Cannot serve here (C3): retried on another provider and not blamed (SubCategoryNodeCapability). A write copy keeps the forwarding of 4002 and 4006 | Yes | JSON-RPC -32600; JSON-RPC HTTP 413 |
| 2027 | `NODE_PARSE_ERROR` | JSON-RPC and Tendermint RPC (MAG-5248, §13): a node's -32700 to a request the router had parsed as valid JSON. Parsers differ: a stricter parser can refuse a body the router accepted, so the node cannot serve it here (C3): retried, not blamed, not scored | Yes | JSON-RPC -32700 |
| 2028 | `NODE_MALFORMED_REPLY` | JSON-RPC and Tendermint RPC (MAG-5248, §13): a 2xx that holds no JSON-RPC reply to a request owed one (empty, `{}`, neither result nor error), or a batch reply whose element count or ids are not the batch's. No answer came (C5): retried and blamed. A read batch's such reply is still the node's: blamed once another provider answers the same batch when it carries the node's error object (held, #914), at once when it carries none, and served to the client as a node error when no provider answers (956-8). A write batch answered by one error element for the whole batch (geth's "batch too large") is not this: it is the node's error reply, as on main (956-13). May have reached the node | Yes | the JSON-RPC sender's reply check |
| 2025 | `NODE_HTTP2_RATE_LIMITED` | JSON-RPC and REST (MAG-5487), and gRPC (MAG-5865): the server asked the router to slow down at the HTTP/2 layer on a stream it had received, a stream reset with ENHANCE_YOUR_CALM or a GOAWAY with it that closed the connection while the stream was in flight (SubCategoryRateLimit). Held off and not scored, as 2005 is. May have reached the node, so a write cut off this way is unclear. A GOAWAY for a stream the server never received is 2005. Read from the transport's error only, never from a node's reply. On gRPC, read from grpc-go's status for a call whose node sent no status (`GRPCReplyLostError`); a stream above the GOAWAY's last id gets grpc-go's own draining status, which names no code, and grpc-go sends the call again by itself | Yes | Go's HTTP/2 transport: `stream error: ...; ENHANCE_YOUR_CALM`, `server sent GOAWAY and closed the connection; ... ErrCode=ENHANCE_YOUR_CALM`; grpc-go: `stream terminated by RST_STREAM with error code: ENHANCE_YOUR_CALM`, `... received prior goaway: code: ENHANCE_YOUR_CALM` |
| 2023 | `NODE_SUBSCRIPTION_LIMIT` | WebSocket subscribe: the connection already holds as many subscriptions as the node allows one client, or already holds this one. The router puts many clients' subscriptions on one upstream connection, so CometBFT's default of 5 per client is routine. The node's truthful limit: neither scored nor held off | Yes | CometBFT -32603 `max_subscriptions_per_client N reached`, `already subscribed` (the whole data); `broadcast_tx_commit` refuses with the first before it sends the transaction, also under a GET URI request's 500 |
| 2024 | `NODE_SUBSCRIPTION_CAPACITY` | WebSocket subscribe: the node serves as many subscribing clients as it allows, and refuses the next on any connection. Not the endpoint failing, so not scored; and it says nothing of the node's other requests, so no rate limit, which would hold the url off for its relays and its chain tracker's poll. The WebSocket manager holds the url off for subscriptions alone | Yes | CometBFT -32603 `max_subscription_clients N reached` (the whole data); `broadcast_tx_commit` refuses with it before it sends the transaction, also under a GET URI request's 500, and such a relay is neither scored nor held off |

> **SubCategoryDataScope is no longer 2017 alone.** FAILOVER-TASKS section 2 extended it to every
> "the answer you want is not here" code: 2012, 2013, 3201-3206, and the chain-specific not-found
> equivalents 3303, 3309, 3311, 3331, 3332, 3360, 3361. `protocol/common/error_fault_axis_test.go`
> is the machine-checked contract — it pins the subcategory and retryability of every 2xxx/3xxx code
> and fails if one is added without a deliberate fault-axis decision.
| **Bitcoin/UTXO Node Errors (2100-2149)** |||||
| 2101 | `NODE_BITCOIN_WARMUP` | Node still warming up (Bitcoin -28 / RPC_IN_WARMUP) | Yes | — |
| 2102 | `NODE_BITCOIN_INITIAL_DOWNLOAD` | Node in initial block download (Bitcoin -10 / RPC_CLIENT_IN_INITIAL_DOWNLOAD) | Yes | — |
| 2103 | `NODE_BITCOIN_NOT_CONNECTED` | Node has no peers (Bitcoin -9 / RPC_CLIENT_NOT_CONNECTED) | Yes | — |
| **Solana Node Errors (2150-2169)** |||||
| 2150 | `NODE_SOLANA_UNHEALTHY` | Solana node behind/unhealthy (-32005) | Yes | — |

### Layer C: Blockchain Errors (`CHAIN_*` — range 3000-3999) — Category: External
Errors from the blockchain execution/state layer — transaction failures, state queries, etc.

Uses a **tiered classification system** (see Section 3 for details):
- **Tier 1 (Generic):** Semantic codes covering all chains (e.g., `CHAIN_NONCE_TOO_LOW`), except the rows in one node software's words, which read only the chains that run it (§3, scoped generic rows)
- **Tier 2 (Chain-specific):** Distinct codes ONLY where retryability differs from the generic pattern

| Code | Name | Description | Retryable | Chains |
|------|------|-------------|-----------|--------|
| **Transaction Errors (3000-3099)** |||||
| 3001 | `CHAIN_NONCE_TOO_LOW` | Nonce/sequence too low | No | EVM, Cosmos, Starknet, XRP, NEAR |
| 3002 | `CHAIN_NONCE_TOO_HIGH` | Nonce too high | No | EVM |
| 3003 | `CHAIN_INSUFFICIENT_FUNDS` | Insufficient funds for transfer/gas | No | Universal |
| 3004 | `CHAIN_GAS_TOO_LOW` | Intrinsic gas too low | No | EVM |
| 3005 | `CHAIN_GAS_LIMIT_EXCEEDED` | Exceeds block gas limit | No | EVM |
| 3006 | `CHAIN_TX_UNDERPRICED` | Transaction gas price too low | No | EVM |
| 3007 | `CHAIN_TX_ALREADY_KNOWN` | Transaction already in mempool | No | EVM, Starknet, XRP, Cosmos, Tron |
| 3008 | `CHAIN_TX_REPLACEMENT_UNDERPRICED` | Replacement tx gas too low | No | EVM |
| 3009 | `CHAIN_MEMPOOL_FULL` | Mempool/tx pool is full | No | EVM, Cosmos |
| 3010 | `CHAIN_TX_TOO_LARGE` | Transaction exceeds size limit | No | EVM, Solana, Cosmos, Tron |
| 3011 | `CHAIN_MAX_FEE_BELOW_BASE` | Max fee per gas below base fee | No | EVM (EIP-1559) |
| 3012 | `CHAIN_INVALID_SEQUENCE` | Invalid sequence (Cosmos nonce equivalent) | No | Cosmos |
| 3013 | `CHAIN_INSUFFICIENT_FEE` | Insufficient fee | No | Cosmos |
| 3014 | `CHAIN_TX_REJECTED` | Transaction rejected by network rules | No | Universal |
| 3015 | `CHAIN_DOUBLE_SPEND` | Double spend / UTXO already spent | No | Bitcoin/UTXO |
| 3016 | `CHAIN_INVALID_SIGNATURE` | Invalid transaction signature | No | Universal |
| **Execution Errors (3100-3199)** |||||
| 3101 | `CHAIN_EXECUTION_REVERTED` | Smart contract execution reverted | No | EVM, Starknet, NEAR, TON |
| 3102 | `CHAIN_OUT_OF_GAS` | Out of gas during execution | No | EVM, Cosmos, TON |
| 3103 | `CHAIN_STACK_OVERFLOW` | Stack limit reached | No | EVM, TON |
| 3104 | `CHAIN_INVALID_OPCODE` | Invalid opcode encountered | No | EVM, TON |
| 3105 | `CHAIN_WRITE_PROTECTION` | Write in STATICCALL context | No | EVM |
| 3106 | `CHAIN_CONTRACT_SIZE_EXCEEDED` | Contract bytecode exceeds 24KB EIP-170 limit (Geth: 'max code size exceeded') | No | EVM |
| 3107 | `CHAIN_ACCOUNT_NOT_FOUND` | Account/contract does not exist | No | Cosmos |
| 3108 | `CHAIN_ZKEVM_OUT_OF_COUNTERS` | Polygon zkEVM prover exceeded circuit counter budget | No | EVM (Polygon zkEVM) |
| **State/Data Errors (3200-3299)** |||||
| 3201 | `CHAIN_BLOCK_NOT_FOUND` | Block not found | Yes | Universal |
| 3202 | `CHAIN_TX_NOT_FOUND` | Transaction not found | Yes | Universal |
| 3203 | `CHAIN_RECEIPT_NOT_FOUND` | Transaction receipt not found | Yes | EVM (Cosmos-EVM variant) |
| 3204 | `CHAIN_STATE_PRUNED` | State pruned/missing trie node | Yes | EVM |
| 3205 | `CHAIN_DATA_NOT_AVAILABLE` | Historical data not available | Yes | Universal |
| 3206 | `CHAIN_BLOCK_TOO_OLD` | Block results only for recent blocks | Yes | Cosmos |
| 3207 | `CHAIN_LOG_RESPONSE_TOO_LARGE` | Log query returned too many results | No | EVM |
| 3208 | `CHAIN_RESPONSE_TOO_LARGE` | The answer is larger than the node serves in one reply, and every node of the chain refuses it alike: CometBFT's `genesis` for a genesis over its fixed 16 MiB chunk ("use the genesis_chunked API instead"). The node's answer goes back; not the node's fault | No | CometBFT (Tendermint RPC) |
| **Solana-Specific (3300-3319) — Tier 2** |||||
| 3302 | `CHAIN_SOLANA_MISSING_LONG_TERM` | Slot skipped, or missing in long-term storage (-32009). A not-found row (C3 `not_found`, MAG-5279): asked of one more provider, then the node's reply goes back; not the node's fault. Read by its code, or by its words under any code but -32001 to -32007, whose own rows come first, and -32700, -32600 and -32602, which describe the request and may quote it (MAG-6412) | Yes | Solana |
| 3303 | `CHAIN_SOLANA_LEDGER_JUMP` | Missing due to ledger jump/snapshot (-32007) | Yes | Solana |
| 3304 | `CHAIN_SOLANA_BLOCKHASH_NOT_FOUND` | Blockhash not found/expired | No | Solana |
| 3305 | `CHAIN_SOLANA_SIMULATION_FAILED` | Transaction simulation failed (-32002) | No | Solana |
| 3306 | `CHAIN_SOLANA_SIGNATURE_VERIFY_FAILED` | Signature verification failure (-32003) | No | Solana |
| 3307 | `CHAIN_SOLANA_EXCLUDED_FROM_INDEX` | Excluded from account secondary indexes (-32010): this node leaves the key out of its indexes. Data scope (C3 `method_off`, MAG-6298): another provider is asked, the endpoint is not blamed | Yes | Solana |
| 3308 | `CHAIN_SOLANA_SIGNATURE_LENGTH_MISMATCH` | Signature length mismatch (-32013) | No | Solana |
| 3309 | `CHAIN_SOLANA_BLOCK_STATUS_UNAVAILABLE` | Block status unavailable (-32014) | No | Solana |
| 3310 | `CHAIN_SOLANA_TX_VERSION_UNSUPPORTED` | Transaction version not supported (-32015) | No | Solana |
| 3311 | `CHAIN_SOLANA_MIN_CONTEXT_SLOT_NOT_REACHED` | Minimum context slot not reached (-32016) | No | Solana |
| **Starknet-Specific (3320-3339) — Tier 2** |||||
| 3320 | `CHAIN_STARKNET_FAILED_TO_RECEIVE_TX` | Failed to receive tx (code 1) | No | Starknet |
| 3321 | `CHAIN_STARKNET_CLASS_NOT_FOUND` | Class hash not found (code 28) | No | Starknet |
| 3322 | `CHAIN_STARKNET_COMPILATION_FAILED` | Sierra to CASM compilation failed (code 56) | No | Starknet |
| 3323 | `CHAIN_STARKNET_CLASS_ALREADY_DECLARED` | Class already declared (code 51) | No | Starknet |
| 3324 | `CHAIN_STARKNET_CONTRACT_ERROR` | Contract error during execution (code 40) | No | Starknet |
| 3325 | `CHAIN_STARKNET_TX_EXEC_ERROR` | Tx exec error (code 41) | No | Starknet |
| 3326 | `CHAIN_STARKNET_INVALID_NONCE` | Invalid nonce (code 52) | No | Starknet |
| 3327 | `CHAIN_STARKNET_INSUFFICIENT_FEE` | Insufficient fee (code 53) | No | Starknet |
| 3328 | `CHAIN_STARKNET_INSUFFICIENT_BALANCE` | Insufficient balance (code 54) | No | Starknet |
| 3329 | `CHAIN_STARKNET_VALIDATION_FAILURE` | Validation failure (code 55) | No | Starknet |
| 3330 | `CHAIN_STARKNET_CONTRACT_NOT_FOUND` | Contract not found (code 20) | No | Starknet |
| 3331 | `CHAIN_STARKNET_BLOCK_NOT_FOUND` | Block not found (code 24) | No | Starknet |
| 3332 | `CHAIN_STARKNET_TX_HASH_NOT_FOUND` | Tx hash not found (code 29) | No | Starknet |
| 3333 | `CHAIN_STARKNET_DUPLICATE_TX` | Duplicate tx (code 59) | No | Starknet |
| 3334 | `CHAIN_STARKNET_TX_VERSION_UNSUPPORTED` | Unsupported tx version (code 61) | No | Starknet |
| 3335 | `CHAIN_STARKNET_UNEXPECTED_ERROR` | Unexpected error (code 63) | No | Starknet |
| **Bitcoin/UTXO-Specific (3340-3359) — Tier 2** |||||
| 3341 | `CHAIN_BITCOIN_VERIFY_ERROR` | Transaction verification failed (-25 / RPC_VERIFY_ERROR) | No | Bitcoin/UTXO |
| 3342 | `CHAIN_BITCOIN_VERIFY_REJECTED` | Transaction rejected by rules (-26 / RPC_VERIFY_REJECTED) | No | Bitcoin/UTXO |
| 3343 | `CHAIN_BITCOIN_ALREADY_IN_CHAIN` | Transaction already confirmed (-27 / RPC_VERIFY_ALREADY_IN_CHAIN) | No | Bitcoin/UTXO |
| 3344 | `CHAIN_BITCOIN_WALLET_INSUFFICIENT_FUNDS` | Wallet UTXO coin selection failed (-6 / RPC_WALLET_INSUFFICIENT_FUNDS). Distinct from EVM CHAIN_INSUFFICIENT_FUNDS (3003) which is a tx submission failure. | No | Bitcoin/UTXO |
| 3345 | `CHAIN_BITCOIN_INVALID_PARAMETER` | Invalid parameter, or a parameter this node cannot serve (-8 / RPC_INVALID_PARAMETER) that no narrower row reads. Data scope: another provider is asked, the endpoint is not blamed. A height above the node's tip (-8 "Block height out of range", "after current tip") and Zebra's -8 "Block not found" are CHAIN_BLOCK_NOT_FOUND | Yes | Bitcoin/UTXO |
| 3346 | `CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY` | Invalid address or key, or an object not found on this node (-5 / RPC_INVALID_ADDRESS_OR_KEY) that no narrower row reads. Data scope: another provider is asked, the endpoint is not blamed. Narrower -5 rows: block not found (CHAIN_BLOCK_NOT_FOUND), transaction not found (CHAIN_TX_NOT_FOUND), no -txindex (NODE_DATA_NOT_HELD), "invalid address" (USER_INVALID_ADDRESS) | Yes | Bitcoin/UTXO |
| 3347 | `CHAIN_BITCOIN_DESERIALIZATION_ERROR` | Raw data in the request could not be decoded (-22 / RPC_DESERIALIZATION_ERROR): a transaction ("TX decode failed"), a PSBT, a block or a header. The request's answer: not the endpoint's fault. Not retried, inside a 2xx or a 5xx, for a read or a write: a chain row's verdict decides the retry inside a 5xx too (`retryVerdict`, MAG-5248), so a read inside a 500 ends at the first reply | No | Bitcoin/UTXO |
| 3348 | `CHAIN_BITCOIN_TYPE_ERROR` | A parameter of a JSON type the method does not take (-3 / RPC_TYPE_ERROR). Data scope, as bitcoind versions disagree on some types: another provider is asked, the endpoint is not blamed. For example, the second parameter of sendrawtransaction and testmempoolaccept was the boolean allowhighfees up to v0.18 and is the amount maxfeerate since v0.19: a newer node refuses the boolean with -3 "Amount is not a number or string" | Yes | Bitcoin/UTXO |
| **NEAR-Specific (3360-3379) — Tier 2** |||||
| 3360 | `CHAIN_NEAR_UNKNOWN_BLOCK` | Block not found or garbage-collected (UNKNOWN_BLOCK) | Yes | NEAR |
| 3361 | `CHAIN_NEAR_UNKNOWN_CHUNK` | Chunk not found (UNKNOWN_CHUNK) | Yes | NEAR |
| 3362 | `CHAIN_NEAR_INVALID_SHARD_ID` | Shard ID does not exist (INVALID_SHARD_ID) | No | NEAR |
| 3363 | `CHAIN_NEAR_NOT_SYNCED_YET` | Node still syncing (NOT_SYNCED_YET) | Yes | NEAR |
| **Tron-Specific (3380-3399) — Tier 2** |||||
| 3380 | `CHAIN_TRON_BLOCK_HASH_NOT_HELD` | GetBlockServlet's `id must be legal block hash.` (MAG-5449, MAG-5250): an id that is no block hash, or a new block's hash asked of a node behind the others, which the router cannot tell apart. Another provider is asked and none is blamed: the flags 2020 `NODE_UNRECOGNIZED_ERROR` gave the row before it had its own verdict (node capability, retried). A row recognises the reply, so the success rate counts it C3 (`cannot_serve`, "behind"), never R-G's unknown. The condition, a block this node does not hold, reads as the DataScope contract above (as 3360 does). The node-capability flags are kept on purpose so retry and scoring stay as they were. Moving it to DataScope would stop the availability sample, so it is a follow-up | Yes | Tron |

### Layer D: User Errors (`USER_*` — range 4000-4999) — Category: External
Errors caused by malformed or invalid client requests — classified by nature of error, regardless of where caught (pre-forwarding by the router or returned by node).

Layer D codes are non-retryable but charge **normal CU** — the provider does real work on every call because the response is not cached (the next request from the same client may carry valid input). Only `SubCategoryUnsupportedMethod` errors get the zero-CU carve-out, because those responses *are* cached and the provider won't be hit again. Since MAG-2771 no registered code carries that subcategory (decision 11).

| Code | Name | Description | Retryable | Standard Code |
|------|------|-------------|-----------|---------------|
| 4001 | `USER_PARSE_ERROR` | Invalid JSON in request | No | A java-tron servlet parse error (§9.4). A node's JSON-RPC -32700 is 2027 since MAG-5248 |
| 4002 | `USER_INVALID_REQUEST` | Request is not a valid JSON-RPC/REST/gRPC object | No | REST HTTP 400 and kin. A node's JSON-RPC -32600 is 2026 since MAG-5248 |
| 4003 | `USER_INVALID_PARAMS` | Invalid method parameters | No | JSON-RPC -32602 |
| 4004 | `USER_INVALID_BLOCK_FORMAT` | Invalid block number format (e.g., non-hex) | No | MessageContains("hex string without 0x prefix" / "invalid block number" / "invalid block hash") |
| 4005 | `USER_INVALID_ADDRESS` | Invalid address format | No | MessageContains("bad address checksum" / "invalid address") |
| 4006 | `USER_REQUEST_TOO_LARGE` | Request body exceeds size limit | No | REST HTTP 413. A JSON-RPC 413 is 2026 since MAG-5248 |
| 4007 | `USER_INVALID_HEX` | Invalid hex encoding | No | MessageContains("hex string has odd length" / "invalid hex") |

---

## 2. Design: Error Code Format

Each router error has:
- **Router Code** (uint32): Internal code for logging, metrics, counting (1001, 2001, etc.)
- **Name** (string): Human-readable constant name (`PROTOCOL_CONNECTION_TIMEOUT`)
- **Category** (enum): `Internal` (router-introduced) or `External` (pass-through)
- **SubCategory** (enum): Finer classification (e.g., `SubCategoryUnsupportedMethod`)
- **Retryable** (bool): Whether the error warrants retry on a different provider
- **Description** (string): Human-readable explanation

A verdict name is either a registered router verdict, with the code above, or **a chain's own**,
defined in its lava-specs spec by a row that gives it a class and reason (PRD
`PER-CHAIN-ERROR-CLASSIFICATION-PRD.md` §2.3; MAG-5606). A chain's own verdict has no number: it is
named in logs, metrics (`smartrouter_errors_total{error_name}`) and `relay_end` like any other, its
flags follow its class (C2 not retryable; C3 retryable on the data-scope or capability axis; C4 the
rate limit; C5 the node at fault), and it equals no other verdict under `errors.Is`. Because a chain
may give one name another class than its parent does, one `error_name` can carry a different
`retryable` per `chain_id`.

### Visibility Scope
Router error codes are **internal only** — they live within the router, between router and endpoint:
- The user and the node never see router codes
- External responses always use standard protocol codes (JSON-RPC, gRPC, HTTP)
- router codes appear in **logs and metrics only**

---

## 3. Design: Tiered Error Classification System

Errors are classified in three tiers, by the chain's family and the reply's transport:

1. the family's own rows (`chainErrorMappings`, Tier 2), which read every transport;
2. on REST only, the rows of the node software behind the family's REST interface
   (`chainInterfaceErrorMappings`, Tier 2b, §9.1). A chain with no family gets every node
   software's REST rows;
3. the transport's generic rows (`genericErrorMappings`, Tier 1), of which a row in one node
   software's words reads only the chains that run it (scoped generic rows, below).

The first row that matches decides; a reply no row matches is `UNKNOWN_ERROR`.

### Chain Families

A chain's family comes from its spec's imports. `protocol/common/error_registry.go` names the family of each spec that imports nothing (`rootChainFamilies`); when the router loads its spec catalog (`staticspec.Load`), `RegisterChainFamilies` gives every other spec the family of its first import that has one, through the imports' own imports. HOD1 imports ETH1 and is `EVM`; PEP imports DOGE, which imports BTC, and is `Bitcoin`; CANTO imports ETH1 before the Cosmos SDK specs and is `EVM`, EVMOS imports COSMOSSDK50 first and is `CosmosSDK`. A spec added to lava-specs is classified with its parent's rows without a router release, and a spec with imports is never listed by hand, so its family cannot disagree with them (MAG-5246).

`GetChainFamilyOrDefault` returns `ChainFamilyUnknown` (a dedicated sentinel, NOT `EVM`) when a chain has no family — Tier-2 lookups against the sentinel intentionally miss so classification falls through to transport-scoped Tier-1 matchers rather than silently inheriting another family's semantics. The REST chain rows (Tier 2b) are the exception: a chain with no family keeps every node software's, as every chain had them before MAG-5253 (§9.1), and the router warns at startup that the chain has no family.

`common.IsSolanaFamily` and chainlib's `isUTXOFamily` (the JSON-RPC 1.0 reply fixup) read the same families, so there is a single source of truth. `TestEveryLavaSpecHasAChainFamily` reads lava-specs main in the `lava-specs chain families` check (on every PR, on main and nightly) and fails when a spec gets no family, when a spec with imports is listed in `rootChainFamilies`, or when a chain is `Bitcoin` without importing BTC. The same check runs `TestLavaSpecRowsMatchTheRouterFamilies`, the family check of PRD §8.2 (MAG-5607): for every enabled chain and interface it serves, the error rows the chain gets from lava-specs (through every import, in §2.5's order) must give the verdicts its family's rows on main give it, apart from the rows that stay in router code (the ten Cosmos broadcast refusal rows and XRP's `te[fmlr]` catch-all). It fails on a lava-specs change that gives a chain rows its family doesn't have or takes some away, gives a write verdict, or leaves a section the router can't read, until the switch deletes the family tables. The Tron, Stellar and Aptos tables came after Step 1 and are not yet in lava-specs (`familiesNotYetInSpecs`); a family table in neither list fails the required unit-tests. So do the family tables keyed by interface (`chainInterfaceErrorMappings`, Tier 2b), which no root spec carries yet: the check compares none of them, each is named in `interfaceTablesNotYetInSpecs`, and one that isn't fails the required unit-tests. A difference PRD §8.2 lets stand is declared in `declaredDifferences`, and a declaration that no longer matches fails. Row classes are the validator's to check (`cmd/specvalidate`). That check is not required, so a spec merged in lava-specs never blocks a smart-router merge; the required unit-tests skip both tests, and run the family check's own cases on catalogs built in the test.

| ChainFamily | Root specs (every spec importing one takes its family) |
|-------------|-----------|
| `EVM` | ETH1, HYPERLIQUID, ETHBEACON |
| `Solana` | SOLANA |
| `Bitcoin` | BTC |
| `CosmosSDK` | IBC, TENDERMINT, ETHERMINT, COSMOSWASM, COSMOSSDK45DEP |
| `Starknet` | STRK |
| `Aptos` | APT1 |
| `Sui` | SUI |
| `NEAR` | NEAR |
| `XRP` | XRP |
| `Stellar` | XLM |
| `TON` | TON |
| `Tron` | TRX |
| `Cardano` | CARDANO |
| `Tezos` | TEZOS |
| `Substrate` | POLKADOT, POLKADOTASSETHUB, KUSAMA, KUSAMAASSETHUB, POLYMESH, ACA, AVT, BITTENSOR, BSX, ENJ, ENJIN, HYDRATION, LIT, TRAC, XRT |
| One chain each | ALEO, ALGORAND, ARWEAVE, AVALANCHEP, CANTON, CASPER, CONCORDIUM, DCR, FUELNETWORK, ICP, ION, IOTA, KASPA, MINA, MONERO, MORALIS, MULTIVERSX, QUAI, SC, SQDSUBGRAPH, STACKS, VECHAIN — no rows yet, except MULTIVERSX's one REST row (§9.1) |
| `PolygonZkEVM` | (no chain IDs currently map to this family — matchers live in Tier-1 EVM) |
| `Unknown` | sentinel — Tier-2 lookups miss and fall through to Tier-1; on REST, every node software's REST rows (§9.1) come first |

### Classification Logic

```go
func ClassifyError(connectionError *RouterError, chainFamily ChainFamily, transport TransportType, errorCode int, errorMessage string) *RouterError {
    // Step 0: If caller already identified a connection-level error, use it directly
    if connectionError != nil {
        return connectionError
    }

    // Step 1: Check chain-specific mappings (Tier 2)
    // These override generic mappings where retryability differs
    if chainMappings, ok := ChainErrorMappings[chainFamily]; ok {
        for _, mapping := range chainMappings {
            if mapping.Matcher.Matches(errorCode, errorMessage) {
                return mapping.RouterError
            }
        }
    }

    // Step 1b: REST replies only. What the node software behind the family's REST interface
    // writes in its error body (§9.1)
    if transport == TransportREST {
        for _, mapping := range ChainInterfaceErrorMappings[chainFamily][TransportREST] {
            if mapping.Matcher.Matches(errorCode, errorMessage) {
                return mapping.RouterError
            }
        }
    }

    // Step 2: Fall back to generic semantic mappings (Tier 1)
    // Only check matchers applicable to this transport type
    // (e.g., EVM/JSON-RPC chains skip gRPC matchers, Cosmos/gRPC chains skip HTTP matchers),
    // and of the rows in one node software's words only those the chain reads (scoped generic
    // rows, below). ClassifyErrorIn takes the chain's scope; ClassifyError, the family's.
    for _, mapping := range GenericErrorMappingsFor(FamilyScope(chainFamily))[transport] {
        matcher := mapping.Matcher
        if scoped, ok := matcher.(familyScopedMatcher); ok { // an onlyOn row
            if !slices.Contains(scoped.families, chainFamily) {
                continue
            }
            matcher = scoped.ErrorMatcher
        }
        if matcher.Matches(errorCode, errorMessage) {
            return mapping.RouterError
        }
    }

    // Step 3: Unknown error
    return UNKNOWN_ERROR
}

// ClassifyMessage is a convenience wrapper for when the transport is genuinely unknown.
// It tries all transports in order (JsonRPC → REST → gRPC) and returns the first
// non-unknown classification. Prefer ClassifyError with an explicit transport when
// the transport is known, to avoid false matches across transport boundaries.
func ClassifyMessage(code int, message string) *RouterError {
    for _, transport := range []TransportType{TransportJsonRPC, TransportREST, TransportGRPC} {
        if c := ClassifyError(nil, -1, transport, code, message); c != RouterErrorUnknown {
            return c
        }
    }
    return RouterErrorUnknown
}
```

**Scoped generic rows.** A generic row in one node software's words reads only the chains that run
it, and keeps its place in the match order there. `onlyWhereEVMJSONRPC` scopes a row to the chains
that serve EVM JSON-RPC (`ChainScope.ServesEVMJSONRPC`): those of the `EVM` and `Quai` families, and
any chain whose spec enables `eth_sendRawTransaction` in an enabled JSON-RPC collection, whatever its
family. The router records the second when it loads the chain's spec (`RegisterEVMJSONRPCChain`), so a
chain that adds EVM JSON-RPC in lava-specs reads these rows with no list to update. Sei and Evmos (Cosmos
SDK), the Substrate chains with an EVM and VeChain serve it; TRX's spec disables
`eth_sendRawTransaction`, so TRX does not. `init` builds the generic table twice, with these rows and
without them, and `ClassifyErrorIn` picks one by the chain's scope (`genericErrorMappingsFor`). A caller
that knows the chain classifies with `ChainScopeOf(chainID)`; one that knows only the family gets
`FamilyScope`, which serves EVM JSON-RPC on `EVM` and `Quai` alone. A chain proxy's error handler
(chainlib's `handleAndClassify`) knows its chain and reads by its spec too. `ShouldRetryError` knows no
chain and reads none of these rows: the sender has already wrapped the error with the verdict it read in
the chain's scope, and a verdict that is not retried decides before any text is read. `onlyOn` scopes a
row to families.

| row | read on | elsewhere |
| --- | --- | --- |
| "already known", "AlreadyKnown", "known transaction" → `CHAIN_TX_ALREADY_KNOWN` | chains that serve EVM JSON-RPC | the chain's own duplicate row (XRPL `tefALREADY`, Bitcoin -27, Starknet 59), else no verdict from these words (MAG-5489) |
| geth's refusals of the transaction itself, under its -32000: its bytes ("typed transaction too short", an rlp error that names a transaction type, a value over 256 bits), its signature ("invalid sender: …"), a protocol limit or its blobs → `CHAIN_TX_REJECTED`, `CHAIN_INVALID_SIGNATURE`, `CHAIN_GAS_LIMIT_EXCEEDED`, `CHAIN_GAS_TOO_LOW`, `CHAIN_TX_UNDERPRICED` (MAG-5268) | chains that serve EVM JSON-RPC | no verdict from these words |
| The transaction words of geth, Erigon and Nethermind: "nonce too low", "nonce is too low" → `CHAIN_NONCE_TOO_LOW`; "nonce too high", "nonce is too high" → `CHAIN_NONCE_TOO_HIGH`; "InsufficientFunds", "insufficient MaxFeePerGas", "insufficient sender balance" → `CHAIN_INSUFFICIENT_FUNDS`; "intrinsic gas too low", "IntrinsicGas", "gas limit below intrinsic gas" → `CHAIN_GAS_TOO_LOW`; "exceeds block gas limit" → `CHAIN_GAS_LIMIT_EXCEEDED`; "replacement transaction underpriced", "could not replace existing tx" → `CHAIN_TX_REPLACEMENT_UNDERPRICED`; "transaction underpriced", "underpriced", "fee too low" → `CHAIN_TX_UNDERPRICED`; "txpool is full" → `CHAIN_MEMPOOL_FULL`; "max fee per gas less than block base fee" → `CHAIN_MAX_FEE_BELOW_BASE` (MAG-5854) | chains that serve EVM JSON-RPC | the chain's own row for the same refusal (XRPL `tefPAST_SEQ` and `terPRE_SEQ`, Starknet 52 to 54, the Cosmos SDK's sequence and fee rows and broadcast codes, bitcoind -6, -25 and -26, Stellar `TRY_AGAIN_LATER`), else no verdict from these words: `UNKNOWN_ERROR` under a 2xx, and under any other status the status decides. The slot-already-used signatures still read "nonce too low" on every chain (§5.2 of the PRD) |
| "insufficient funds" → `CHAIN_INSUFFICIENT_FUNDS` | every chain: not the EVM node software's words alone. The Cosmos SDK writes them (x/bank, in a failed `abci_query`'s log, such as a simulation's), bitcoind's wallet calls do (-4 from `fundrawtransaction`), and Solana's own sentences carry them | |
| -32000 → `NODE_SERVER_ERROR` | chains that serve EVM JSON-RPC | `UNKNOWN_ERROR` under a 2xx, retried and not blamed; under any other status the status decides (MAG-5248 items 2 and 3) |

### Transport Types

```go
type TransportType int

const (
    TransportJsonRPC TransportType = iota // EVM, Solana, Bitcoin, etc. (includes WebSocket subscriptions)
    TransportREST                          // Aptos, Stellar, some Cosmos endpoints
    TransportGRPC                          // Cosmos SDK chains
)
```

Generic matchers are partitioned by transport so that `ClassifyError` only evaluates relevant matchers for the given chain's protocol.

### Matcher Types

```go
type ErrorMatcher interface {
    Matches(errorCode int, errorMessage string) bool
}

// Concrete matchers:
// CodeEquals(-32009)              — exact error code match
// MessageContains("nonce too low") — substring match in error message
// MessageRegex(`missing.*storage`) — regex match
// HTTPStatusEquals(429)           — HTTP status code match
// HTTPStatusContains(429)         — a status the router wrote into the message ("HTTP 429: …"),
//                                   never a number in the node's own text (MAG-5324)
// GRPCCodeEquals(codes.Unavailable) — gRPC status code match
```

### Connection Error Pre-Detection

Before calling `ClassifyError`, callers must call `DetectConnectionError(err)` on the raw Go error and pass the result as `connectionError`. This handles errors that can't be detected via code/message matching alone (e.g. `context.Canceled`, `context.DeadlineExceeded`, `net.Error` timeouts, `ECONNREFUSED`). It also falls back to string matching for errors wrapped without `%w` where `errors.Is` can't traverse the chain.

```go
func DetectConnectionError(err error) *RouterError {
    // errors.Is checks (properly wrapped errors)
    // net.Error timeout check
    // String fallback for non-%w wrapped errors ("context deadline exceeded", "context canceled")
    // ECONNREFUSED via net.OpError
    // GRPCReplyLostError: a gRPC call whose connection or stream ended after the stream to the
    // node opened and before the node's status arrived; read before the string rows, which may
    // name it only with a code that says the request may have reached the node (1005), else 1006
    // GRPCCallUndeliveredError: a gRPC call the router's own client failed before any stream
    // to the node was open; its text is read by the layers above first, and what no row
    // names lands on PROTOCOL_PROVIDER_UNAVAILABLE (1012)
}
```

`ClassifyError` Step 0 returns `connectionError` immediately if non-nil — so a detected connection error **always** takes precedence and can never produce `UNKNOWN_ERROR`.

A gRPC status needs the wrapper because grpc-go words a connection it could not use as `UNAVAILABLE`, the code a node also sends when it is shutting down; the code alone cannot tell the two apart. `routersession.GRPCDirectRPCConnection` reads the stream instead (`grpc.Peer` is set only once a stream to the node is open) and wraps the status in `GRPCCallUndeliveredError` when there was none, so a refused gRPC dial disables its endpoint as `unreachable`, as a refused JSON-RPC dial does. The wrapper's text has the node's address replaced (`common.NewGRPCCallUndeliveredError`); the rows still read the fault from it. A node's own `UNAVAILABLE` arrives on an open stream and stays `NODE_SERVICE_UNAVAILABLE` (2006).

An open stream is not enough on its own: grpc-go also writes `UNAVAILABLE` when the connection breaks during the call ("error reading from server: ... connection reset by peer"). The connection's stats handler records whether the node's status frame arrived (`common.GRPCStatusFrame`). When it did not, a status grpc-go writes for a broken call (`UNAVAILABLE`, a stream reset, a stream closed without a status) is wrapped in `GRPCReplyLostError`: no reply, `PROTOCOL_CONNECTION_RESET` (1005) or `PROTOCOL_CONNECTION_CLOSED` (1006), so another provider is asked, the endpoint is counted, and a write it carried may have run (MAG-5130). A server asking the router to slow down, by a stream reset with `ENHANCE_YOUR_CALM` or by a GOAWAY with it before it closed the connection, is wrapped too, and read as JSON-RPC and REST read the same frame on a stream the server received: `NODE_HTTP2_RATE_LIMITED` (2025), a rate limit, so the endpoint is held off, not counted, that may have reached the node, so a write cut off this way is unclear (MAG-5865). A read every provider cut off this way is answered `UNAVAILABLE` with `NO_PROVIDER_ANSWER`, as JSON-RPC and REST answer it with their 502, and with the router's general sentence, "the router could not complete the request", not "no provider answered the request": 2025 is not one of the codes that mean no upstream answered (`common.NoAnswerFailure`), so the relay carries no client-facing verdict for it. It used to get grpc-go's own `RESOURCE_EXHAUSTED` or `UNAVAILABLE` and its text, as if a node had sent it. Both grpc-go texts come only on a stream the server took: a GOAWAY closes every stream above its last stream id at once with grpc-go's own draining status, and grpc-go sends that call again by itself. The wrapper's text has the socket's addresses replaced. A gateway's non-gRPC HTTP reply stays a reply. Every reply the gRPC listener writes itself to a call (a unary call, or a server stream that cannot start), rather than a node's status it passes on, names its router error, one of the names JSON-RPC publishes in `error.data.router_error`, in the `Router-Error` trailer and as the reason of a `google.rpc.ErrorInfo` detail on the status (domain `smartrouter`), whose metadata holds the guid and, on a write, `write_outcome` and `tx_hash`; the guid is in `router-guid` too (MAG-5131). The trailer is for the clients that cannot read a status's details (gRPC-Web, Node.js). A node's reply carries neither, so a client tells the router's `UNAVAILABLE` or `DEADLINE_EXCEEDED` from a node's by them. An open server stream the router ends itself carries none of them, nor `router-guid` in its trailers: it ends with the subscription manager's bare `UNAVAILABLE` ("upstream refused the subscription", "upstream subscription lost", "router is shutting down", or a client that did not keep up with its pushes). Rules for streams and subscriptions wait for their own chapter, so on a stream a client cannot yet tell the router's `UNAVAILABLE` from a node's. Nor does the listener's own `grpc.health.v1` `Check` for a service name other than the server's own (`""`) carry them: it is `NOT_FOUND` "unknown service". The status follows the router error: `REQUEST_REFUSED` is `INVALID_ARGUMENT` for a request the caller must fix and `UNIMPLEMENTED` for a method or call shape the router does not serve; `PROVIDER_UNAVAILABLE` (a pinned provider, or a sticky session's fleet claim, the router cannot ask, or a pin on a provider the request's own `router-providers-block` names), `NO_PROVIDERS` (no provider can serve the request, and it was sent to none) and `NO_PROVIDER_ANSWER` (the request was sent and no provider answered it) are `UNAVAILABLE`, `NO_PROVIDER_ANSWER` being `DEADLINE_EXCEEDED` when every provider timed out or the request's time ran out before an attempt came back; `ROUTER_FAULT`, a failure the router marks as its own (`common.RouterFault`), a handler that stopped, a call without a method name, or a read that failed for a reason no other router error names with no provider asked, is `INTERNAL`; and `OUTCOME_UNKNOWN`, a write that may have run, is `UNKNOWN`, the one router reply with that status. A server stream that cannot start names its router error too: `REQUEST_REFUSED` for a request the method cannot read (`INVALID_ARGUMENT`), a method that does not stream (`UNIMPLEMENTED`) and the subscription limit (`RESOURCE_EXHAUSTED`), and otherwise `UNAVAILABLE` with `NO_PROVIDER_ANSWER` when a provider was asked to open it and `NO_PROVIDERS` when none was. A write the listener answers itself is `UNAVAILABLE` only when its reply says it was not sent (`Router-Write-Outcome: not_sent`), and `UNKNOWN` otherwise. When no provider answered, the gRPC listener replies `UNAVAILABLE` (`DEADLINE_EXCEEDED` when a provider timed out and none answered) with "no provider answered the request", never the transport error. A relay that fails for any other reason the listener has no reply of its own for gets the status of the router error it reads from the failure: a cross-validation the providers cannot staff is `NO_PROVIDERS`, one whose answers did not settle it `NO_PROVIDER_ANSWER`; a pin the router cannot use, or no provider to serve the request (an empty pool, every endpoint disabled or too far behind the chain tip, a JSON request the router could build for no provider), is read as JSON-RPC's reply to a write that was not sent reads it (`chainlib.NotServedRouterReplyCode`); then the request's time running out, `NO_PROVIDER_ANSWER`; then a read that named a provider in `Router-Provider-Address`, `NO_PROVIDER_ANSWER`; and the rest, which the router did not expect, `ROUTER_FAULT`. A value the caller must fix is `INVALID_ARGUMENT` (below). Outside cross-validation, `Router-Provider-Address` errs toward "may have been sent": it can name a provider whose one attempt never left the router, never the reverse. The router sets it only outside cross-validation, so a cross-validated read always looks unsent there; every way one fails carries a cross-validation failure reason or an error a rule before this one reads, so no reply is wrong for it. A refusal the router made itself is answered with its own sentence alone, without the fields the router logs beside it (`common.RouterSentence`), with each address in it withheld (`common.RedactAddresses`). When the refusal's own words wrap a sentinel, its words are the sentence, not the sentinel's (`common.WithRouterSentence`): a pin the router cannot use ("Selected provider not available", for a `router-select-provider` name that is blocked or unusable for the request, primary or backup; "Selected provider name matches more than one provider"; "Sticky session provider cannot take this request; a sticky request is not served by another provider"; "pinned provider is too far behind the chain tip; a pinned request is not served by another provider"), a pinned node the request cannot be sent to again ("Selected provider cannot be retried" for a busy one, "Sticky session provider cannot be retried" for a sticky session's node that already failed the request), a cross-validation the providers cannot staff (such as "requested cross-validation maxParticipants exceeds available candidate endpoints", with `insufficient-capacity` or `insufficient-groups` in the trailers), and "all endpoints failed consistency pre-validation". A cross-validation whose answers did not settle it gets the router's verdict, "cross-validation failed: insufficient successful responses" or "cross-validation failed: successful responses did not reach a diverse quorum", with the reason in the trailers. A request no provider can take gets "No pairings available.", and one whose add-on no provider serves "No Providers For Addon". A value the caller must fix (`common.NewCallerRefusal`), a cross-validation header the router cannot use or a header gRPC cannot send, gets `INVALID_ARGUMENT` with its own sentence and the guid in `router-guid`. A call on a chain spec that serves nothing on gRPC, a spec switched off as a whole (`"enabled": false`) or one whose gRPC collection is switched off and that does not list the method, fails to parse before any provider is picked (`common.APINotSupportedError`: the parser holds no collection for it). It gets the listener's refusal of a method the spec switches off, `UNIMPLEMENTED`, `REQUEST_REFUSED`, "The router does not serve this method", in masked builds too; nothing is sent. A write to one of the bundled transaction methods whose outcome the router cannot tell gets `UNKNOWN` with its `OUTCOME_UNKNOWN: ` sentence from its write verdict ([gRPC write verdicts](RELAY-END-EVENT.md#grpc-write-verdicts)); any other call that fans out to every provider and whose outcome is unclear gets `UNKNOWN` with "transaction status unclear: …" and the reason. Both name `OUTCOME_UNKNOWN`. Every other failure gets "the router could not complete the request". The relay's own headers, such as the cross-validation failure headers, still come in the trailers, and the reason is in the router's log under that guid. Masked builds keep their masked reply, `UNKNOWN` with the guid in its message and in `router-guid` and no router error (no `Router-Error` trailer, no detail), except for a value the caller must fix, which keeps its `INVALID_ARGUMENT`, sentence and router error there, as the listener's other refusals do.

Unary gRPC relays reconcile endpoint health across a request's attempts using
the configured provider name as its identity across URLs. A successful relay
starts a new sequence of consecutive failures for its endpoint.

### Matching Rules

1. **`GenericErrorMappings` is evaluated in declaration order — first match wins.** Matchers MUST be ordered most-specific first. A broader matcher placed before a narrower one will shadow it silently.
2. **Safety nets (required in Phase 1):**
   - **Shadow detection test:** A unit test that iterates every pair of matchers and fails if a broader matcher appears before a narrower one it would shadow.
   - **Real-world fixture tests:** A `testdata/` directory containing actual error responses captured from each node client (Geth, Erigon, Nethermind, Solana validator, Bitcoin Core, etc.). Table-driven tests run every fixture through `ClassifyError` and assert the expected router error code. When a new client variant surfaces in production as `UNKNOWN_ERROR`, its message is added to the fixtures.
3. **A JSON-RPC internal error (-32603) is read with its `data` (MAG-5325).** CometBFT answers most failures as -32603 "Internal error" with the reason in `data`, so the text classified is `common.JSONRPCErrorText`'s "Internal error: <data>", in a 2xx (the JSON-RPC and Tendermint readers, batch elements included) and under a 5xx (`ExtractNodeErrorDetails`). Every other code keeps its message alone, so a revert's hex `data` never reaches the message rows. CometBFT's rows run before the -32603 row on the JSON-RPC table, by CometBFT's own sentences, on every chain family: 28 of the 48 chains that serve Tendermint RPC have no Cosmos SDK family. They read a sentence only where the readers write it (at the start of the text, behind "HTTP <status>: ", or at the start of a batch element), and only under -32603 or under the HTTP status a batch or the sender's status pass is classified with. A text the revert row reads as a revert is left to it: a reply under any other code keeps its verdict.

   | `data` (cometbft v0.38) | Code |
   | --- | --- |
   | `tx already exists in cache` | 3007 `CHAIN_TX_ALREADY_KNOWN` |
   | `mempool is full: …`, `mempool is still rechecking …` | 3009 `CHAIN_MEMPOOL_FULL` |
   | `Tx too large. Max size is …` | 3010 `CHAIN_TX_TOO_LARGE` |
   | `tx pre check: tx size is too big: …` | 3010 `CHAIN_TX_TOO_LARGE` |
   | `…: tx parse error`, with at most the SDK's source after it: the Cosmos SDK's `ErrTxDecode`, which celestia-app's CheckTx answers for bytes that do not decode (MAG-6471) | 3014 `CHAIN_TX_REJECTED`: not at fault under any status; no retry under a 2xx, and under CometBFT's 500 for a GET the retry follows the status (a `check_tx` read's attempt is filed `NODE_INTERNAL_ERROR` and retried); a write forwards the node's answer under a 2xx, and under that 500 keeps `OUTCOME_UNKNOWN`, as before (`WriteAnswerHeldUnderAStatus`) |
   | `height N is not available, lowest height is M` | 3204 `CHAIN_STATE_PRUNED` |
   | `height N must be less than or equal to the current blockchain height M` | 3201 `CHAIN_BLOCK_NOT_FOUND` |
   | `tx (HASH) not found` | 3202 `CHAIN_TX_NOT_FOUND` |
   | `timed out waiting for tx to be included in a block` | 2019 `NODE_ABORTED` |
   | `height must be greater than 0, but got N`, `heights must be non-negative`, `page should be within [1, N] range, given M` with M below 1, an `order_by` error, `maximum query length exceeded`, a search query that does not parse or compile (bare from `tx_search` and `block_search`, behind `failed to parse query: ` from `subscribe`, with any character inside a quoted string), `no evidence was provided`, `evidence.ValidateBasic failed: …`, `failed to add evidence: Invalid evidence: …`, `error during searching for a hash in the query: encoding/hex: …` (a `tx.hash` that is not hex), `there are N chunks, M is invalid` | 4003 `USER_INVALID_PARAMS`: the first node's answer, no retry |
   | `min height N can't be greater than max height M`, `page should be within [1, N] range, given M` with M of 1 or more | 3205 `CHAIN_DATA_NOT_AVAILABLE`: retried, not at fault. CometBFT clamps a range to the node's own base and height, and counts pages from its own index |
   | `transaction indexing is disabled`, `block indexing is disabled` (`tx_index.indexer = "null"`); `the TxIndexer.Get method is not supported`, `the TxIndexer.Search method is not supported`, `the BlockIndexer.Search method is not supported` (the psql indexer, which serves no lookup or search); `node is not persisting abci responses` (v0.34, v0.37), `node is not persisting finalize block responses` (v0.38, v1.0) (`storage.discard_abci_responses`) | 2002 `NODE_METHOD_NOT_SUPPORTED`: retried, not at fault. The node's config leaves the capability out, and another node may have it |
   | `genesis response is large, please use the genesis_chunked API instead` | 3208 `CHAIN_RESPONSE_TOO_LARGE`: the first node's answer, no retry, not at fault. CometBFT's chunk size is fixed (16 MiB), so every node of the chain answers it alike |
   | `could not find results for height #N`, `could not find validator set for height #N`, `could not find consensus params for height #N: <the database's error>` | 3205 `CHAIN_DATA_NOT_AVAILABLE`: retried, not at fault. The node does not hold them for that height: state it pruned, or never had after a state sync |
   | anything else | 2003 `NODE_INTERNAL_ERROR`, as before |

   `broadcast_tx_commit` prefixes a mempool refusal with `error on broadcastTxCommit: `; the rows allow it. A batch is classified with its HTTP status for a code. A row anchored on an element's "Internal error: " gives an element's internal error with a sentence above the verdict it gets alone; with any other data it keeps main's batch verdict, `UNKNOWN_ERROR`, and the data reaches no row after it. A batch's text joins its elements' messages, which may echo the caller, so that row blames no endpoint.

   The configuration sentences are the same in v0.34, v0.37, v0.38 and v1.0. A Cosmos SDK node passes some of them on through its gRPC services: the transaction index's (`transaction indexing is disabled`, `the TxIndexer.Get method is not supported`, `the TxIndexer.Search method is not supported`) from GetTx, and from GetTxsEvent behind "failed to search for txs: ", and `could not find validator set for height #N` from GetValidatorSetByHeight. The gRPC table reads them at the start of the status message under Unknown (2) or Internal (13), and the Cosmos gateway's REST rows under its 500, with the verdicts above (`cometBFTRelayedSentence`); the HTTP client's "error in json rpc client, ..." wrapper is allowed ahead of the sentence. The others are not served through the SDK's gRPC services.

   GetTxsEvent hands on `tx_search`'s answers to the query as sent the same way, behind "failed to search for txs: " under Internal (13), and the gateway under its 500: `maximum query length exceeded`, a query that does not parse or compile, and a `tx.hash` that is not hex. The Cosmos gateway's REST rows read them under its 500 as `USER_INVALID_PARAMS` (`cometBFTRelayedRequestRESTRows`, built from the same list as the JSON-RPC rows). Such an answer may quote the query, so these rows open the REST list of each family that reads the gateway's rows, ahead of the gateway's other rows, of the Sidecar's and MultiversX's rows on a chain with no family, and of the generic REST rows; the chain family's own rows still run first (the Cosmos SDK's "account sequence mismatch", "insufficient fee(s)" and "account not found" read anywhere in a message), as they do for a Tendermint RPC reply. The gRPC table does not read them: under Internal (13) they keep `NODE_INTERNAL_ERROR`, the verdict the results manager's record gives a gRPC reply, which it reads as the router's JSON for the status. GetTxsEvent never hands on an `order_by` sentence (it sends `asc`, `desc` or none) or a page below 1 (it asks for page 1 at least).

4. **An application's own text takes no verdict about the node.** A failed `abci_query` answers inside an ordinary reply with the application's code, codespace and log. The Tendermint reader writes it as `common.ABCIQueryFailureMessage`, "abci query failed: code <code>, codespace <codespace>: <log>". The log is the application's text, not the node's: an application error, or a CosmWasm contract's own error. `ClassifyError` skips every row whose verdict speaks for the node, at fault (`EndpointAtFault`) or rate-limited (`IsRateLimited`), for a text the reader wrote that way. Rows about the request or the chain still apply ("insufficient funds", "account not found"), and a log no such row reads is `UNKNOWN_ERROR`, as before. It is the move the JSON-RPC table makes for a revert's reason, which is read before the message rows.

   A CosmWasm smart query whose run failed is read the same way on gRPC and REST. `common.CosmWasmQueryFailure` reads wasmd's error for it by the description of the error it wraps: `query wasm contract failed` around the contract's own error, `wasmvm error` around the contract virtual machine's, `no such contract` for an address that holds no contract, and Cosmos SDK's `out of gas` for a query that used up its gas. It reads each form a node sends (`<text>: <description>`, and `codespace <codespace> code <code>: <description>: <text>`). From wasmd v0.51 on, a VM error about the VM's own storage, cosmwasm-vm's `Cache error: …` (such as `Error opening Wasm file for reading` or `Wasm file does not exist`) or `Hash doesn't match stored data`, stays the node's: it is read right after libwasmvm's `Error calling the VM: ` at the start of the VM's text, where a contract's text does not reach. A node fault whose text a contract could also write is read as the contract's. The gRPC reader writes such a message on `cosmwasm.wasm.v1.Query/SmartContractState` under `UNKNOWN`, and the REST reader writes the gateway's 500 for it on `/cosmwasm/wasm/v1/contract/{address}/smart/{query_data}` (`{"code": 2, "message": …}`), as `common.ContractQueryFailureMessage`, "contract query failed: <the node's text>". The rows that speak for the node are skipped for it as for a failed `abci_query`, the REST 500 status rows included, and so is the gRPC transport's own rate-limit reading of the same text. Any other method, path, status, gateway code or message keeps its reading: a node's own `UNAVAILABLE` or 500 on the smart query is still the node's.

### Mapping Registration

All mappings live in the central registry file:

```go
// Tier 2: Chain-specific (checked first, overrides generic)
var ChainErrorMappings = map[ChainFamily][]ChainErrorMapping{
    Solana: {
        {CodeEquals(-32009), CHAIN_SOLANA_MISSING_LONG_TERM},   // a not-found row: one more provider
        {CodeEquals(-32007), CHAIN_SOLANA_LEDGER_JUMP},         // retryable
        {CodeEquals(-32002), NODE_SOLANA_UNHEALTHY},             // retryable
    },
    Bitcoin: {
        {CodeEquals(-13),    NODE_BITCOIN_WARMUP},              // retryable
        {CodeEquals(-25),    NODE_BITCOIN_INITIAL_DOWNLOAD},    // retryable
        {CodeEquals(-10),    CHAIN_BITCOIN_VERIFY_ERROR},       // non-retryable
        {CodeEquals(-11),    CHAIN_BITCOIN_VERIFY_REJECTED},    // non-retryable
        {CodeEquals(-100),   CHAIN_BITCOIN_INSUFFICIENT_FUNDS}, // non-retryable
    },
    Starknet: {
        {CodeEquals(28),     CHAIN_STARKNET_CLASS_NOT_FOUND},
        {CodeEquals(51),     CHAIN_STARKNET_CLASS_ALREADY_DECLARED},
        {CodeEquals(56),     CHAIN_STARKNET_COMPILATION_FAILED},
        {CodeEquals(40),     CHAIN_STARKNET_CONTRACT_ERROR},
    },
    // ... other chains
}

// Tier 1: Generic semantic (fallback), partitioned by transport type
var GenericErrorMappings = map[TransportType][]GenericMapping{
    TransportJsonRPC: {
        // The EVM node software's transaction words are all scoped like this one (§3, MAG-5854):
        // "nonce too high", "underpriced", "txpool is full" and the rest, not listed here.
        {onlyWhereEVMJSONRPC(MessageContains("nonce too low")), CHAIN_NONCE_TOO_LOW}, // scoped: see §3
        {MessageContains("insufficient funds"),     CHAIN_INSUFFICIENT_FUNDS},  // every chain: see §3
        {MessageContains("execution reverted"),     CHAIN_EXECUTION_REVERTED},
        {onlyWhereEVMJSONRPC(MessageContains("already known")), CHAIN_TX_ALREADY_KNOWN}, // scoped: see §3
        {MessageContains("missing trie node"),      CHAIN_STATE_PRUNED},
        {MessageContains("historical state"),       CHAIN_STATE_PRUNED},
        {MessageContains("block not found"),        CHAIN_BLOCK_NOT_FOUND},
        {MessageRegex(`(?i)block #?\w+ not found`), CHAIN_BLOCK_NOT_FOUND},
        {CodeEquals(-32601),                        NODE_METHOD_NOT_FOUND},
        {CodeEquals(-32602),                        USER_INVALID_PARAMS},
        {CodeEquals(-32700),                        USER_PARSE_ERROR},
        {onlyWhereEVMJSONRPC(CodeEquals(-32000)),   NODE_SERVER_ERROR},   // generic fallback — specific messages matched above
        // ...
    },
    TransportREST: {
        {HTTPStatusEquals(429),                     NODE_RATE_LIMITED},
        {HTTPStatusEquals(503),                     NODE_SERVICE_UNAVAILABLE},
        {HTTPStatusEquals(404),                     NODE_DATA_NOT_HELD},   // REST only; see §9
        {HTTPStatusEquals(405),                     NODE_METHOD_NOT_ALLOWED},
        // ...
    },
    TransportGRPC: {
        {GRPCCodeEquals(codes.Unavailable),         NODE_SERVICE_UNAVAILABLE},
        {GRPCCodeEquals(codes.Unimplemented),       NODE_UNIMPLEMENTED},
        // HTTP status message matchers also appended at init() — HTTP status strings
        // can appear in gRPC error messages when the underlying transport is HTTP
        // (e.g. protocol errors classified in relaycore's setErrorResponse)
        // ...
    },
}
```

### Adding a New Chain
1. **If its spec imports one that has a family (an EVM chain importing ETH1, say):** it takes that family when the router loads the catalog. Zero code changes. **If its spec imports nothing:** name its family in `rootChainFamilies`; the `lava-specs chain families` check fails until it has one.
2. **If it has unique errors with different retryability:** add rows, and new `RouterError` constants in the registry if no verdict fits. Where a row goes depends on whose words it reads:
   - what the family's node software says on every interface: `chainErrorMappings` (Tier 2). `TestFamilyWideRowsLeaveAnotherNodeSoftwaresRESTReplies` fails if such a row reads another node software's REST replies on the family's chains;
   - what one node software writes in a REST error body: `chainInterfaceErrorMappings` (Tier 2b, REST only), under each family whose chains' REST interface runs it;
   - what one node software says over JSON-RPC or gRPC: the generic table of that transport, scoped with `onlyOn` or `onlyWhereEVMJSONRPC` (§3, scoped generic rows). The JSON-RPC table also reads Tendermint RPC replies, so write the row in its node software's own shape (anchored, or gated on the node's code): CANTO serves both.

---

## 4. Design: Central Error Registry

Single file: `protocol/common/error_registry.go`

```go
// ErrorCategory — top-level grouping: internal (router-introduced) vs external (pass-through)
type ErrorCategory int

const (
    Internal ErrorCategory = iota // Errors introduced by the router — user would never see these without it
    External                      // Pass-through errors — user would get the same error talking to the node directly
)

// ErrorSubCategory — finer classification within each category.
// Subcategories carry behavioral implications the relay path branches on
// (retries, CU charging, caching, endpoint health scoring).
type ErrorSubCategory int

const (
    SubCategoryNone              ErrorSubCategory = iota
    SubCategoryUnsupportedMethod                         // zero retries, zero CU, cached response, no provider scoring
    SubCategoryRateLimit                                 // endpoint is healthy but busy; apply backoff, do not mark unhealthy
    SubCategoryDataScope                                 // endpoint does not hold the data; keep retrying elsewhere, but do not score it
    SubCategoryNodeCapability                            // endpoint does not offer this capability; keep retrying elsewhere, but do not score it
)

func (sc ErrorSubCategory) IsUnsupportedMethod() bool { return sc == SubCategoryUnsupportedMethod }
func (sc ErrorSubCategory) IsRateLimit() bool         { return sc == SubCategoryRateLimit }
func (sc ErrorSubCategory) IsDataScope() bool         { return sc == SubCategoryDataScope }
func (sc ErrorSubCategory) IsNodeCapability() bool    { return sc == SubCategoryNodeCapability }

// EndpointAtFault resolves the four subcategories plus category and retryability into the single
// question the endpoint-health counter asks: is this POSITIVE evidence the endpoint is broken?
// Deliberately not Retryable — that answers "would asking someone else help", a routing question.
// An unclassified error returns false: absence of information is not fault.
func (le *RouterError) EndpointAtFault() bool


// RouterError is the central error definition
type RouterError struct {
    Code        uint32
    Name        string
    Category    ErrorCategory
    SubCategory ErrorSubCategory
    Description string
    Retryable   bool
}

// Registry: all errors defined in one place (unexported — access via lookup
// helpers). Populated at package-init time and never mutated at runtime, so
// readers access it lock-free on the hot classification path.
var errorRegistry = map[uint32]*RouterError{...}

// Internal lookup helpers (unexported — callers should use ClassifyError or
// the subcategory predicates rather than raw registry lookups):
func getRouterError(code uint32) *RouterError
func getRouterErrorByName(name string) *RouterError

// Public chain-family helpers
func GetChainFamily(chainID string) (ChainFamily, bool) // ok=false when unknown
func GetChainFamilyOrDefault(chainID string) ChainFamily // returns ChainFamilyUnknown sentinel when unknown

// Public classification entry points
func ClassifyError(connErr *RouterError, family ChainFamily, transport TransportType, code int, msg string) *RouterError
func ClassifyMessage(code int, msg string) *RouterError // transport + chain unknown

// Retry-policy predicates. IsUnsupportedMethodError keys off SubCategory
// (zero-CU carve-out + caching). IsNonRetryableNodeError keys off
// RouterError.Retryable directly so every terminal classification short-circuits
// retries, not only unsupported methods.
func IsUnsupportedMethodError(chainID string, statusCode int, message string) bool
func IsNonRetryableNodeError(chainID string, statusCode int, message string) bool
func IsNonRetryableNodeErrorWithContext(family ChainFamily, transport TransportType, statusCode int, message string) bool

// NodeErrorClassification aggregates the retry-related flags derived from a
// single ClassifyError lookup. IsNonRetryable is the authoritative retry signal;
// IsUnsupportedMethod is a strict subset that also drives the zero-CU carve-out
// and caching policy.
type NodeErrorClassification struct {
    IsNonRetryable      bool
    IsUnsupportedMethod bool
}

// ClassifyNodeErrorForRetry is the preferred entry point on hot error paths —
// one lookup produces all three flags, avoiding the JSON-RPC→REST→gRPC scan
// the individual predicates perform when the caller doesn't know transport.
func ClassifyNodeErrorForRetry(family ChainFamily, transport TransportType, errorCode int, message string) NodeErrorClassification

// Metrics callback registration (single-writer, atomic-pointer reads on hot path)
func SetErrorMetricsCallback(cb ErrorMetricsCallback)
func EmitErrorMetric(routerError *RouterError, chainID string) // metric only, no log

// Structured logging entry points (fire metric + emit log)
func LogCodedError(description string, err error, routerError *RouterError, chainID string, chainErrorCode int, chainErrorMessage string, attrs ...utils.Attribute) error
func LogCodedWarning(description string, err error, routerError *RouterError, chainID string, chainErrorCode int, chainErrorMessage string, attrs ...utils.Attribute) error
```

---

## 5. Design: Standardized Logging Integration

Extend existing `FormatError` with a coded error helper:

```go
// Dedicated coded error helper — auto-populates structured fields
utils.FormatCodedError(PROTOCOL_CONNECTION_TIMEOUT, err,
    utils.LogAttr("provider", providerAddr),
)
```

Log output automatically includes:
- `error_code`: numeric code (1001)
- `error_name`: string name (PROTOCOL_CONNECTION_TIMEOUT)
- `error_category`: layer (protocol/node/blockchain/user)
- `retryable`: bool
- `chain_error_code`: original chain error code (e.g., -32009) — for Tier 1 generic codes
- `chain_error_message`: original chain error message — for debugging
- Standard structured attributes (provider, chainId, method, etc.)

---

## 6. Implementation Checklist

### Phase 1: Foundation
- [x] Create `protocol/common/error_registry.go` with `RouterError` struct, `ErrorCategory` enum, and all error code constants
- [x] Define all error codes from the taxonomy (Layers A-D) in the registry
- [x] Implement `ChainFamily` enum and chain ID → family mapping
- [x] Implement `TransportType` enum and chain ID → transport mapping
- [x] Implement `ErrorMatcher` interface with concrete matchers (`CodeEquals`, `MessageContains`, `MessageRegex`, `HTTPStatusEquals`, `GRPCCodeEquals`)
- [x] Implement `ClassifyError` function with two-tier lookup (chain-specific first, generic fallback)
- [x] Define all `ChainErrorMappings` (Tier 2) and `GenericErrorMappings` (Tier 1)
- [x] Add lookup helpers (`GetError`, `GetErrorByName`, `IsRetryable`, `GetCategory`)
- [x] Write unit tests for the registry and classification logic
- [x] Write shadow detection test to verify no broader matcher shadows a narrower one in `GenericErrorMappings`
- [x] Create `testdata/` directory with real error response fixtures from each node client (Geth, Erigon, Nethermind, Solana validator, Bitcoin Core, Starknet, etc.)
- [x] Write table-driven fixture tests that run every fixture through `ClassifyError` and assert expected router error code

### Phase 2: Logging Integration
- [x] Add `FormatCodedError` helper to `utils/log.go` that takes a `RouterError` code
- [x] Ensure coded errors emit `error_code`, `error_name`, `error_category`, `retryable`, `chain_error_code`, `chain_error_message` fields in structured logs
- [x] Add Prometheus counter that auto-increments per error code (`smartrouter_errors_total{code, name, category, retryable, chain_id}`)
- [x] Write unit tests for coded error logging

### Phase 3: Migrate Existing Errors — Protocol Layer
- [x] Map existing `protocol/relayprotocol/protocolerrors/errors.go` codes to new registry
- [x] Map existing `protocol/routersession/errors.go` to new registry
- [x] Map existing `protocol/chaintracker/errors.go` to new registry
- [x] Map existing `protocol/common/errors.go` to new registry
- [x] Map existing `protocol/chainlib/common.go` errors to new registry
- [x] Map existing `protocol/performance/errors.go` to new registry
- [ ] Map existing `ecosystem/cache/handlers.go` errors to new registry _(intentionally deferred — cache layer has no production call site for ClassifyError; revisit if cache errors need structured metrics)_
- [x] Update `protocol/chainlib/node_error_handler.go` to use `ClassifyError` and registry codes
- [x] Replace `IsUnsupportedMethodError()` pattern matching with `RouterError.SubCategory.IsUnsupportedMethod()` check
- [x] Replace `IsUnsupportedMethodMessage()` in `protocol/common/errors.go` with registry-based classification
- [x] Update `protocol/rpcsmartrouter/error_mapper.go` to use `ClassifyError` and registry codes
- [x] Migrate `relayInnerDirect()` in `protocol/rpcsmartrouter/rpcsmartrouter_server.go` to use `RouterError` classification for endpoint health decisions (replace ad-hoc 5xx/429/timeout checks with `RouterError.Category` and `RouterError.Retryable`)

### Phase 4: Migrate Existing Errors — API Interface Layer
- [x] Update `protocol/common/return_errors.go` to use registry for JSON-RPC/REST error responses
- [x] Update JSON-RPC error handler to classify and log with codes
- [x] Update REST error handler to classify and log with codes
- [x] Update gRPC error handler to classify and log with codes
- [x] Update TendermintRPC error handler to classify and log with codes

### Phase 5: Migrate Existing Errors — Relay Path
- [x] Add `RouterError *RouterError` field to `RelayError` struct in `protocol/relaycore/relay_errors.go`
- [x] Call `ClassifyError` when creating `RelayError` in `results_manager.go` (`setErrorResponse` and `setValidResponse`)
- [x] Populate `RelayError.RouterError` in the smart-router path (`direct_rpc_relay.go` → pass classification from `ClassifyDirectRPCError` into the relay response flow)
- [x] Update `GetBestErrorMessageForUser` to prefer external errors (`CHAIN_*`, `NODE_*`) over internal (`PROTOCOL_*`) when selecting the best error for the user
- [x] Update `protocol/relaycore/relay_processor.go` to propagate codes
- [x] Populate `RelayResult.IsNonRetryable` from `ClassifyError` so `relay_processor.HasNonRetryableUserFacingErrors` honors `RouterError.Retryable=false` for every terminal classification — not only `SubCategoryUnsupportedMethod`. Prior to this, node errors like `CHAIN_EXECUTION_REVERTED`, `CHAIN_OUT_OF_GAS`, and `CHAIN_DOUBLE_SPEND` were retried across providers despite `Retryable=false` in the registry.

### Phase 6: Metrics & Observability
- [x] Verify Prometheus counter `smartrouter_errors_total{code, name, category, retryable}` works end-to-end
- [x] Update `protocol/metrics/rpc_logs.go` to use error codes (smartrouter_errors_total auto-fires via LogCodedError)
- [x] Verify error codes appear in existing dashboards/alerts (smartrouter_errors_total emits all labels needed for dashboards)

### Phase 7: Refactor — Replace Legacy Errors with RouterError
- [x] Remove `UnsupportedMethodError` / `SolanaNonRetryableError` custom types, replace with `RouterWrappedError` + `RouterError.SubCategory` / `RouterError.Retryable`
- [x] Update `ShouldRetryError()` in `node_error_handler.go` to use registry's `Retryable` field
- [x] Make `RouterError` implement `error` interface with `Error()`, `Is()`, `ABCICode()` for drop-in replacement
- [x] Add `RouterWrappedError` + `NewRouterError()` for wrapping errors with classification that supports `errors.Is`

---

## 7. Decisions Made

1. **User Error boundary**: `USER_*` errors include cases detected both pre-forwarding by the router AND returned by the node (e.g., `-32602 Invalid params`). Classification is by nature of error, not where it's caught.

2. **Error code visibility**: Router error codes are **internal only** — visible in logs and metrics. They live within the router, between router and endpoint. Users and nodes never see router codes. External responses use standard protocol codes (JSON-RPC, gRPC, HTTP).

3. **Chain-specific codes**: **Tiered approach (Option A hybrid)**. Distinct router codes exist for chain-specific errors where retryability or failover differs from the generic pattern (Solana -32009, a not-found row asked of one more provider, vs -32007, a pruned row asked of every provider, both retryable since MAG-5279; Bitcoin warmup, Starknet class errors, etc.). All other errors use generic semantic codes with chain detail in log attributes.

4. **x/ module errors**: Out of the registry's scope. This repository has no Cosmos SDK modules; a Cosmos chain's own errors reach the router as a node's answer and are classified like any other.

5. **`RouterError` is a classification struct that also implements `error`.** It implements `Error()`, `Is()`, and `ABCICode()`. It is metadata *about* an error — used for logging, metrics, and retry decisions — but it can also participate in `errors.Is` chains. To attach classification to a real error (so both the original message and the classification travel together), use `RouterWrappedError` via `NewRouterError(classified, originalErr.Error())`. Callers use `errors.As(err, &RouterWrappedError{})` to extract the `*RouterError` from a wrapped error. _(Updated in Phase 7 — original design had RouterError as pure metadata; reversed to enable retry/health decisions via errors.Is.)_

6. **Transport-scoped generic matching**: `ClassifyError` accepts a `TransportType` parameter. Generic (Tier 1) matchers are partitioned by transport (JSON-RPC, REST, gRPC) so that EVM/JSON-RPC chains never evaluate gRPC matchers and vice versa. Within a transport, a row in one node software's words reads only the chains that run it (§3, scoped generic rows): the EVM node software's duplicate rows, its transaction words and its -32000 read the chains that serve EVM JSON-RPC, by family or by spec (MAG-5489, MAG-5854).

7. **Unsupported methods use `SubCategoryUnsupportedMethod`.** Codes 2001, 2008, 2009, and 2010 have `SubCategory: SubCategoryUnsupportedMethod`. This replaces the current pattern-matching approach (`IsUnsupportedMethodError`, `IsUnsupportedMethodMessage`) with a subcategory check via `RouterError.SubCategory.IsUnsupportedMethod()`. The special behavior (zero CU, cached response, no provider scoring) is derived from the subcategory. The retry short-circuit itself runs off the registry's `Retryable` flag — see Decision 10. _(Note: 2002 `NODE_METHOD_NOT_SUPPORTED` was removed from this list during Phase 7 review — it represents a method that exists but is disabled on this node, which is a retryable condition on a different provider. It has `Retryable: true` and no subcategory.)_ _(Superseded by decision 11: no registered code carries `SubCategoryUnsupportedMethod` any more.)_

8. **Two-level error grouping: Category + SubCategory.** Category is `Internal` (errors the router introduces — protocol layer) vs `External` (errors the user would get regardless of the router — node, chain, user input). SubCategory provides finer classification within each category (e.g., UnsupportedMethod, Connection, Session, ChainExecution, ChainState, UserInput). SubCategories to be finalized before Phase 1 implementation.

9. **Transparent hop: original errors pass through unchanged.** The router is a transparent hop — the user always receives the original error from the node, unmodified. On gRPC (MAG-5129) that is the node's status code, message and details, with the router's credentials withheld, a PERMISSION_DENIED, UNAUTHENTICATED or RESOURCE_EXHAUSTED included. On those three, which are about the router's own account, the account the details name (a project number, a consumer id, an account email) is withheld the same way, and the rest of the details pass as sent (MAG-5134); a server stream the node ends with one of those three before its first message moves to the next node within the relay retry limit, as a unary call is retried (MAG-5849), and ends UNAVAILABLE, as before, when no node takes it or after its first message. `RouterError` classification is metadata for internal use only (logging, metrics, endpoint health). Unknown/unmatched errors default to `CategoryExternal` because they are node pass-throughs. _(Clarification added in Phase 7: `handleAndClassify` wraps classified errors in `RouterWrappedError` on the **Go error return path** — this is internal plumbing for retry/health decisions and never reaches the user. The actual node response body travels separately and is always returned unmodified to the user. The "transparent hop" principle applies to the response body, not the internal Go error return.)_

10. **Retryable is the primary retry signal, not SubCategory.** The retry state machine short-circuits on `RouterError.Retryable=false` via `RelayResult.IsNonRetryable`, populated at classification time in `direct_rpc_relay.go` and carried onto the relay's result in `rpcsmartrouter_server.go`. This covers every terminal classification — `CHAIN_EXECUTION_REVERTED`, `CHAIN_OUT_OF_GAS`, `CHAIN_DOUBLE_SPEND`, `CHAIN_INVALID_SIGNATURE`, all of 3000-range — not only unsupported methods. SubCategory continues to govern adjacent policy: `SubCategoryUnsupportedMethod` triggers the zero-CU carve-out and caching, and `SubCategoryRateLimit` drives backoff without marking the endpoint unhealthy. `SubCategoryDataScope` is the third such axis and the one Retryable cannot express: the errors are retryable (a pruned endpoint's miss may be another endpoint's hit; the retry no longer adds the archive extension, so it reaches an archive endpoint only if selection picks one or the caller sent `router-extension: archive`, which MAG-4142 settled as the supported route) yet must stay out of the availability signal, because the endpoint answered truthfully about its own data scope. `rpcsmartrouter.shouldFailSessionForResult` reads all three. Layer D user-input errors are non-retryable but charge normal CU — the provider does real work because responses are not cached. `relay_processor.HasNonRetryableUserFacingErrors` keys off the `IsNonRetryable` flag rather than re-classifying, so adding a new non-retryable error type requires no state-machine changes.

11. **A node's refusal of its own is retried on another provider (MAG-2771).** A refusal ends the request only if it is a fact about the chain. A `NODE_*` refusal is a claim the node makes about itself — the methods it serves, the routes its front end knows, the credentials it was given — so it is provider-local until a peer confirms it. `NODE_METHOD_NOT_FOUND` (2001), `NODE_UNIMPLEMENTED` (2008), `NODE_ENDPOINT_NOT_FOUND` (2009), `NODE_METHOD_NOT_ALLOWED` (2010) and `NODE_UNAUTHORIZED` (2016) are therefore `Retryable: true` with `SubCategoryNodeCapability`, alongside 2002 and 2018: the request goes to another provider, and the endpoint that refused is neither blamed nor scored. `NODE_LIMIT_EXCEEDED` (2011) is left out for now: a `-32005` is usually a cap on the request that every provider shares, and its `SubCategoryRateLimit` hold-off would spread to every provider a retry reached, so retrying it needs its own hold-off design. On the wire a method a provider's plan disables cannot be told apart from one that does not exist (MAG-2735: one provider answered `-32601` for `net_listening` while its peer served it). With two providers, being wrong in the retry direction costs one extra call on a request that was already failing; being wrong in the other is a customer-visible failure. `CHAIN_*` and `USER_*` codes are the same answer from every node and stay non-retryable. Writes are unchanged: a stateful relay is already delivered to every upstream at once, and `relaypolicy` never re-sends one (MAG-5232). Two rules keep the retry honest. A method the spec does not list (a `Default-` API: a typo, a scanner, another chain's method) is forwarded only because the spec cannot rule it out, so its refusal stays final (`relaypolicy`, `UnlistedMethodRefused`). And when a peer ends the request with a non-retryable answer, that answer is what the caller gets, not the refusal that came first (`relaycore.processNonCrossValidationResult`).

12. **A Bitcoin not-found is asked of one more provider, then answered (MAG-4448).** bitcoind's -5 not-found replies, "No such mempool or blockchain transaction" and "Transaction not in mempool" (`CHAIN_TX_NOT_FOUND`), "Block not found" and "Block hash not found" (`CHAIN_BLOCK_NOT_FOUND`), follow the rulebook's not-found rule (`common.IsNotFoundAnswer`). Each row reads bitcoind's own sentence where it opens the message, behind the `HTTP <status>: ` the router writes ahead of a non-2xx reply's text or without it (MAG-6412): a -5 that quotes the request after words of its own, such as createrawtransaction's "Invalid Bitcoin address: <output>", is bitcoind's other -5 below, whatever the request carried. On a single read, one more provider is asked after the first not-found. If it has the data, its answer goes to the client. If it also says not found, the request ends at once (`relaypolicy`, `NotFound`), without waiting for an attempt still out: the client gets the first not-found, inside the node's 500 for a JSON-RPC 1.0 request, and the request counts as a success. As an answer, a not-found settles the faults held for the read's other providers (`readFaultHolder`, MAG-6332): a provider that wrote a fault in its error document on a read another provider answered with a not-found takes its strike, as it does when another provider answers with data. Each not-found attempt counts as an answer, and the provider that gave it takes no strike, availability failure or error mark: the direct dispatcher scores the attempt as data scope, then hands the relay processor the 500's body as the node's reply, as the same reply inside a 200 already is. After the first not-found, no attempt is sent while another is still out, neither a retry nor a hedge, so a third provider is not asked while the second may still answer. A provider that fails without answering is not the one more provider: the request goes on to another, within the error limit. Nor is one that stays silent for a whole attempt window, counted from its dispatch: the ticker then sends one hedge in its place, so a silent provider holds the read for at most about two windows, not the whole budget. A retry after an answer still waits for a silent provider, so a slow first provider and its hedge stay two calls. Only one such hedge is sent: if it too fails without answering while the silent provider is still out, the request waits for that one. Since MAG-5279 the rule covers every not-found row too (`common.IsNotFoundRow`): a verdict that declares class C3 with reason `not_found`, in the registry or in a chain's spec row. Solana's -32009 is one; its words under a JSON-RPC request error (-32700, -32600, -32602) are the request's, and get the verdict that code's generic row gives (MAG-6412). Such a row is read inside a 2xx or a 4xx, and inside a JSON-RPC 5xx whose body carries its JSON-RPC error, as bitcoind's 500 to a JSON-RPC 1.0 request does: a well-formed error is read by its code whatever the status (rulebook Part I §1). The rule counts these rows on every interface. Every other -5 and -8 reply still fails over up to the error limit: the -8 height past the tip (the behind row, rulebook Reference Q146), Zebra's -8 "Block not found", the -5 "use -txindex" (`NODE_DATA_NOT_HELD`), and bitcoind's other -5 (`CHAIN_BITCOIN_INVALID_ADDRESS_OR_KEY`, an RPC_INVALID_ADDRESS_OR_KEY that no narrower Bitcoin row reads, C3 `pruned`: a node with no transaction index, or one that has not reached the height, while another may answer; whether it should be a not-found row is an open product question) included. So do the router's own `CHAIN_BLOCK_NOT_FOUND`, `CHAIN_TX_NOT_FOUND`, `CHAIN_RECEIPT_NOT_FOUND` and `NODE_DATA_NOT_HELD` on other chains, and a C3 of any other reason, because their rows also read a node that is behind or pruned. NEAR's `UNKNOWN_BLOCK` and `UNKNOWN_CHUNK` (C3 pruned: not produced yet, or garbage-collected on this node) and Starknet's codes 24 and 29 (C3 behind: not seen yet by this node) are such rows, not not-found rows (R&D ruling 12-09). Writes are unchanged: they are stateful broadcasts.

13. **A JSON-RPC null for a block named by its number is asked of one more provider, then answered (MAG-5933).** A single read that names a block by its number and is answered `"result": null` in a 2xx follows the same not-found rule as item 12. A load-balanced vendor whose nodes are not all at the head answers `eth_getBlockByNumber` and `eth_getBlockReceipts` with null for a block the chain has, and the router's own tip cannot tell that miss from the truth: a caller that reads the head from the provider furthest ahead names a block one or two past the router's tip, and the router has no fresh tip while its polls are stale. So every height is asked of one more provider. The direct dispatcher files the reply as `NODE_DATA_NOT_HELD` (data scope: no strike, no availability failure, no latency reward) and flags it a not-found answer (`RelayResult.IsNotFoundAnswer`). If the one more provider holds the block, its answer goes to the client. If it also answers null, the client gets the null as the answer, with no node-error header, and it is never cached. A null that is the truth, such as a block not produced yet, costs one extra call. Under cross-validation the null is an answer from the start and counts toward the quorum. A tag (`latest`, `safe`, `finalized`), a write, a batch and a subscription are served as before.

## 8. Chains Analyzed

| Chain Family | Unique Error System? | Tier 2 Codes Needed? | Details |
|---|---|---|---|
| **EVM** (ETH, Arbitrum, Optimism, Base, Polygon, Avalanche, Blast, Sonic) | No — all use standard -32000 range | No (message-based differentiation only) | L2 sequencer errors differ by message, not code |
| **Polygon zkEVM** | Partial — `out of counters` is unique | Yes (1 code) | Prover constraint, non-retryable, no equivalent elsewhere |
| **Solana** | Yes — codes -32001 to -32011 | Yes (4 codes in Layer C, 1 in Layer B) | -32009 (a not-found row: one more provider) and -32007 (pruned: every provider) fail over differently; both are retryable since MAG-5279 |
| **Bitcoin/UTXO** | Yes — codes -1 to -111 | Yes (5 codes) | Warmup, initial download, verify errors, UTXO-specific |
| **Starknet** | Yes — 25+ codes (1-63) | Yes (4 codes) | Class system entirely unique, compilation errors |
| **NEAR** | Yes — hierarchical error types | Yes (2 codes in Layer C, 1 in Layer B) | Shard/chunk unavailability retryable on diff provider |
| **XRP/Ripple** | Yes — tec/tef/tel/tem/ter system | Yes (3 codes) | Most complex; prefix determines retryability |
| **TON** | Partial — TVM exit codes + custom HTTP | Yes (3 codes) | Lite-server timeout retryable, message expired retryable |
| **Aptos** | Partial — custom REST error format | No (generic codes sufficient) | Error format differs but semantics map to generic codes |
| **Stellar** | Yes — typed error URIs + result_codes | No (generic codes sufficient) | Horizon is REST-based, HTTP codes sufficient for retry decisions. Stellar RPC's `sendTransaction` answers inside a 200: PENDING and DUPLICATE are successes (the transaction is in the network); TRY_AGAIN_LATER is a node error, `CHAIN_MEMPOOL_FULL`, not at fault and not held off (stellar-core's queue declined it now: an account's pending transaction, a full queue's fee floor, or a hash applied within the last ten ledgers); ERROR is `CHAIN_INVALID_SEQUENCE` for txBAD_SEQ, else `CHAIN_TX_REJECTED` (MAG-5448) |
| **Cosmos SDK** | Standard — tx_response.code | No (generic codes sufficient) | Standard patterns, well-covered by generic tier. A broadcast refusal is classified by its code (§10) |
| **Tron** | Partial — a broadcast's response code inside a 200, and java-tron servlet errors inside a 200 | Yes (1 code, range 3380-3399) | §10; §9.4: GetBlockServlet's `id must be legal block hash.` is 3380 `CHAIN_TRON_BLOCK_HASH_NOT_HELD` (MAG-5250) |

## 9. REST replies: any status outside 2xx is a node error

REST has no error object, so the "is this a node error" question JSON-RPC answers from the
envelope has to be answered from the status. Twelve REST chain families were probed live on
2026-09-27 (Cosmos gRPC-gateway, Horizon, Aptos, Substrate sidecar, Tezos, Algorand, Beacon,
Stacks, Tron, TON, nodeos, MultiversX). No status-code *range* separates a chain's refusal from a
success across them: Horizon reports a rejected transaction as a 400 problem document and a
missing account as a 404, Aptos a pruned version as a 410, Cosmos a missing transaction as a 404
and a bad address as a 500, the sidecar a missing block hash as a 500. Every one of those is the
node answering "no". Investigation evidence is recorded in MAG-3972, MAG-3974 and MAG-3976.

So `RestMessage.CheckResponseError` treats **every status outside 2xx as a node error** (a 429
keeps its rate-limit handling; a 2xx is a success unless it answers a stateful write, or a
`POST /cosmos/tx/v1beta1/txs` that the chain's spec does not list, with a Cosmos transaction error —
a read's `tx_response.code`, such as a GET of a transaction that ran out of gas, is the
transaction's record and not a node error (MAG-5326) — or, on java-tron's HTTP API paths, it is
java-tron's servlet error (9.4), or it answers a write with an HTML page (§9.5); a status of 0 is
"not set" and reads as a success). The body travels to the caller
unchanged. What "node error" changes is the same as on JSON-RPC:

- A write broadcast keeps waiting for a sibling's success instead of taking the first refusal
  as the result (the empty-404 incident: a gateway's empty 404 ended the fan-out while the other
  vendor broadcast the transaction). This is the whole of what MAG-3972/3974/3976 need.
- The error registry classifies the reply, and its REST status rows decide the rest.
- Every REST node error is counted the way a JSON-RPC one is (`smartrouter_errors_total`), recorded
  in the request's `relay_end` as a `node_error` attempt, and logged as "received node error reply
  from provider" at DEBUG. The reply carries `router-identified-node-error: true` only when its body
  is a JSON error document and its status is not 401, 402 or 403 (§9.6). It is not cached — no
  non-2xx reply ever was.

### 9.1 Status rows — current verdicts

Retried = the registry marks it retryable, so the relay policy has no stop reason until the
retry budget is spent (`relaycore.RelayRetryLimit`, default 3 ⇒ up to 4 upstream calls). At fault
= `RouterError.EndpointAtFault`, which drives `MarkUnhealthy` and the endpoint's consecutive-refusal
counter (`--bench-after`, default 50, reset only by a 2xx) — and, through
`shouldFailSessionForResult`, the availability signal. One exception, reads whose fault the node
wrote as its own error document (MAG-5417 for GraphQL, then the other interfaces): a GraphQL errors
list, a JSON-RPC or Tendermint RPC error object (alone or in a batch, inside a 2xx or under a 5xx
the registry does not read as a gateway's), or a REST JSON body. Such a fault counts toward
`--bench-after` only once another provider answers the same request, and not at all when none does
(`readFaultHolder`). Another url of the same provider is not another provider: a provider is its
configured name across all its urls, and its own answer settles none of its held faults. A fault
held across a reset of its endpoint's health (a relay the endpoint served, an operator's reset, a
passed verification, a probe's re-enable, a provider-relay connection re-established) does not
count when the answer comes (`routersession.Endpoint.HeldStrike`). Such a fault is still retried
and still lowers the provider's score. A not-found the
not-found rule answers with (items 12 and 13 above) is such an answer, as data is: a read that ends
on one, or goes on past one, counts the faults held for its other providers then, and any later one
at once (MAG-6332). It is the not-found the relay processor counts, read by the verdict the read's
policy acts on, on every interface (`relaycore.WithNotFoundAnswerHook`): a reply the processor reads
as something else, such as a -32009 whose message names a connection fault (alone or as a batch's
element), settles nothing, and neither does a not-found read after the request ended. Nor does a
not-found to a request that itself carries the words of a row that reads a not-found: a node may quote
the request in its own error, so the rows can read the request's words in the reply
(`common.RequestCarriesNotFoundWords`). A batch is asked of
another provider only when `--disable-batch-request-retry` is false. Counted at once, as before: a
write, the router's own health check, a gRPC fault (an `INTERNAL` is reconciled per request by
provider name under the same two rules, `routersession.RequestEndpointHealth`), and a fault read
from anything else (a page, a text body, a 502 or a
504, a transport failure). Two more REST faults are held the same way (§9.6, MAG-5254): a read's 2xx
that is not the node's answer, and a redirect the REST sender did not follow. A read whose failures
are all held faults, those two included, makes one attempt past the retry budget, its deciding
attempt, when a provider it has not asked could take it and none of its attempts is still out: to the
backup tier when it has asked primaries only (`relaypolicy`, `DecisionReasonDecidingAttempt`). Its
answer counts the held faults. The client waits one attempt window for it; it then runs on after the
read to its own budget, at most one at a provider at a time. A broadcast the spec does not list (a
POST to Cosmos SDK's broadcast path), relayed and retried as a read, is no read here
(`RestMessage.IsRead`): it sends a transaction, and makes no deciding attempt.

**Order is the contract.** Rows run specific-to-general: what the node *said*, then what status it
used. A status code is the fallback, never the specialisation.

**A missing route or a disallowed method is read by its status.** No generic REST row reads "endpoint
not found", "route not found", "path not found" or "method not allowed" in a body, so the generic
rows below decide such a reply by its status, as they decide any other: a 404 is
`NODE_DATA_NOT_HELD`, retried and not blamed; a 405 `NODE_METHOD_NOT_ALLOWED` and a 501
`NODE_UNIMPLEMENTED`, retried and not blamed; a 400, 413, 422 or another status the table files as
the caller's is not retried; a 408 and every 5xx but 501 are retried and blamed. No row claims a JSON
500 with these words as the node's answer, so a REST write whose every copy answered one gets the
router's `OUTCOME_UNKNOWN`. Routers up to v1.8.0 read those phrases under any status as
`NODE_ENDPOINT_NOT_FOUND` or `NODE_METHOD_NOT_ALLOWED`, retried and not blamed, and forwarded such a
JSON 500 to a write's client as the node's answer. A 5xx whose body was not JSON, or whose status may
have passed the request on (a gateway's 502 or 504), was still struck by its status.

**What one node software writes is a chain row.** The Substrate sidecar, the Cosmos gRPC-gateway,
nodeos, MultiversX and toncenter each word their errors their own way, so their rows are keyed by chain family
and transport (`chainInterfaceErrorMappings`) and run after the family's own rows and before the
generic table (MAG-5253). A refused transaction's message carries the node's log, which is free
text, so the broadcast-refusal rows (§10) read it by its code before any chain row does:
`chainInterfaceVerdict` runs them ahead of a family's list, as they open the generic REST table, and
`ClassifyErrorIn` then reads that table from past them, so they run once.
`TestRESTChainRowsLeaveARefusedBroadcastToItsCode` walks every row of every list and checks that a
refusal carrying its text keeps the refusal's verdict.
They classify the chains that run that software, on the REST transport; the same body from any other
chain, including a chain of a family that owns other rows here, is read by the generic rows below,
which means by its status: a Substrate chain's 400 "unknown block" is `USER_INVALID_REQUEST`, as
an Aptos chain's is. The REST transport includes a GraphQL write,
which `ApiInterfaceToTransport` classifies as REST; no chain with these rows serves GraphQL today.
The family's own rows (`chainErrorMappings`) stay family-wide and read every interface, so
`TestFamilyWideRowsLeaveAnotherNodeSoftwaresRESTReplies` checks that none of them reads the REST
replies of another node software on that family's chains (HEDERA's mirror node, ETHBEACON's beacon
node, EOS's nodeos, CANTO's gateway, XLM's Horizon, and Blockdaemon's Universal API, the REST interface
lava-specs gives BTC, which the other `Bitcoin` specs import). It also checks that a reply from software
the family has no REST rows for is read as the generic table reads it. `EVM` has no family-wide
rows today, so for `EVM` that second half is what it checks: the gateway's and nodeos's rows against
the mirror node's and the beacon node's replies. CANTO imports ETH1 before the Cosmos SDK specs and
EOS imports ETH1, so both are `EVM` and the `EVM` REST rows are the gateway's and nodeos's.

**The tier is REST's only.** `chainInterfaceVerdict` reads no other transport, and
`TestChainInterfaceRowsAreRESTOnly` fails if the table keys one. A row there runs ahead of every
generic row of its transport, the broadcast-refusal rows included. A broad
`EVM` row keyed to JSON-RPC would read a CANTO Tendermint RPC broadcast refusal's log ("account …
not found") as `CHAIN_TX_NOT_FOUND`, which is retried, where the refusal's code makes it
`CHAIN_ACCOUNT_NOT_FOUND`, which is not. A row written for one node software's JSON-RPC or gRPC
replies belongs in the generic table of that transport, scoped to the chains that run it (§3, scoped
generic rows): `onlyOn` for its families, `onlyWhereEVMJSONRPC` for the EVM node software's words.
There it keeps its place after that table's refusal and code rows. The JSON-RPC table also reads
Tendermint RPC replies (`ApiInterfaceToTransport` folds `tendermintrpc` into JSON-RPC), so such a row
reads those of its chains too, CANTO's for an `EVM` row: write it in its node software's own shape
(anchored, or gated on the node's code) so no Tendermint reply matches it.

**A chain with no family keeps every node software's REST rows.** Its node software is not known,
so no row can be ruled out, and a root spec missing from `rootChainFamilies` or a custom static spec
would otherwise lose the rows below without a word. Such a chain's REST replies are read as
every chain's were before MAG-5253, except that the rows now run ahead of the generic table, as a
family's do.

**The key is the family and the transport.** The router has no attribute that names a chain's node
software, so the family stands in for it. Within a family the chains with a REST interface run the
same software on it, except `EVM`. Its REST rows also read the REST replies of the other EVM chains
with a REST interface: ETHBEACON and HEDERA, with their testnets. The gateway's rows read EOS's, and
nodeos's row reads CANTO's. No reply from those chains is known to carry these words. If one turns up,
the fallback is to scope the `EVM` REST rows by chain id: nodeos's to EOS and EOST, the gateway's to
CANTO. That costs a list a new chain must be added to.

| chains | matched on | code | retried | at fault |
| --- | --- | --- | --- | --- |
| CosmosSDK, EVM (CANTO's gateway) | `500` + CometBFT's answer to a `tx_search` query as sent, which GetTxsEvent hands on (`maximum query length exceeded`, a query that does not parse or compile, a `tx.hash` that is not hex), at the start of the message, behind "failed to search for txs: " | `USER_INVALID_PARAMS` | no | no |
| Substrate (sidecar) | the sentence "Specified block number is larger than the current largest block", at the start of the message | `CHAIN_BLOCK_NOT_FOUND` | yes | no (data-scope) |
| Substrate (sidecar) | `500` + "unable to retrieve header and parent" | `CHAIN_BLOCK_NOT_FOUND` | yes | no (data-scope) |
| CosmosSDK, EVM (CANTO's gateway) | the sentence "requested block height is bigger then the chain length", at the start of the message | `CHAIN_BLOCK_NOT_FOUND` | yes | no (data-scope) |
| CosmosSDK, EVM (CANTO's gateway) | `500` + "is not available, lowest height" | `CHAIN_STATE_PRUNED` | yes | no (data-scope) |
| CosmosSDK, EVM (CANTO's gateway) | `500` + "decoding bech32 failed" | `USER_INVALID_PARAMS` | no | no |
| CosmosSDK, EVM (CANTO's gateway) | `500` + CometBFT's "transaction indexing is disabled", "the TxIndexer.Get method is not supported" or "the TxIndexer.Search method is not supported", at the start of the message | `NODE_METHOD_NOT_SUPPORTED` | yes | no (node-capability) |
| CosmosSDK, EVM (CANTO's gateway) | `500` + CometBFT's "could not find validator set for height #N", at the start of the message | `CHAIN_DATA_NOT_AVAILABLE` | yes | no (data-scope) |
| EVM (EOS's nodeos) | `400` + nodeos's message "Unknown Block", at the start of the message with nothing after it | `CHAIN_BLOCK_NOT_FOUND` | yes | no (data-scope) |
| MultiversX | `500` + "transaction not found" | `CHAIN_TX_NOT_FOUND` | yes | no (data-scope) |
| TON (toncenter) | `500` + `LITE_SERVER_…: cannot find block …: ltdb: block not found` (or `lt`, `ts` or `seqno not in db`), and the same behind getTransactions' "cannot compute block with specified transaction: " | `CHAIN_BLOCK_NOT_FOUND` | yes | no (data-scope) |
| TON (toncenter) | `500` + `LITE_SERVER_…: cannot locate transaction in block with specified logical time` | `CHAIN_TX_NOT_FOUND` | yes | no (data-scope) |
| TON (toncenter) | `500` + `LITE_SERVER_…: cannot apply external message to current state : ` and then "inbound external message rejected by …" or "Failed to unpack account state" | `CHAIN_TX_REJECTED` | no | no |
| TON (toncenter) | `500` + `LITE_SERVER_…: cannot send external message : duplicate message` | `CHAIN_TX_ALREADY_KNOWN` | no | no |
| TON (toncenter) | `500` + `INVALID_BAG_OF_CELLS: …` or `Failed to unpack Message` | `USER_INVALID_PARAMS` | no | no |

**toncenter answers every error with a 500** (MAG-6272): `{"ok":false,"error":"…","code":500}` on v2, and
`{"error":"…"}` on v3's `/message`. The text is tonlib's: `LITE_SERVER_`, the node's error code in words
(`NOTREADY`, `UNKNOWN`), and the node's own text. So the status says nothing about the node, and a row reads
only a text a healthy node writes about the request, at the start of the message: a refused message's text goes
on with the log of the contract that refused it. Every other text under the `500` stays
`NODE_INTERNAL_ERROR`, at fault: a node that did not answer (`LITE_SERVER_NETWORK`), timed out, or is not
ready for another reason. The contract's exit code is not read, because it is the contract's own: a stale seqno is
33 on wallet v3 and v4 and 133 on v5. The bodies were captured on 2026-12-28, except the duplicate's, which is
written from the node's source.

A write takes none of these rows as the node's answer (`restWriteAnswersHeldUnderAStatus`, §10): the client keeps
getting `OUTCOME_UNKNOWN`, as before the rows. A wallet answers a message that already ran with the stale-seqno
refusal, and a duplicate is one the node took, so neither says the write did not run.

The generic REST rows, for every chain:

| matched on | code | retried | at fault |
| --- | --- | --- | --- |
| `400` `406` `411` `412` `414`–`417` `428` `431` | `USER_INVALID_REQUEST` | no | no |
| `401` `402` `403` `407` `426` `451` | `NODE_ACCESS_DENIED` (2018); a read's `407` `426` `451`: `NODE_UNRECOGNIZED_ERROR` (2020, §9.6) | yes | no (node-capability) |
| `404` | `NODE_DATA_NOT_HELD` | yes | no (data-scope) |
| `405` | `NODE_METHOD_NOT_ALLOWED` | yes | no (node-capability) |
| `408` | `NODE_SERVICE_UNAVAILABLE` | yes | yes |
| `409` | `CHAIN_TX_ALREADY_KNOWN`; a read's: `NODE_UNRECOGNIZED_ERROR` (2020, §9.6) | no; a read's yes | no |
| `410` | `CHAIN_STATE_PRUNED` | yes | no (data-scope) |
| `413` | `USER_REQUEST_TOO_LARGE` | no | no |
| `422` | `USER_INVALID_PARAMS` | no | no |
| `429` | `NODE_RATE_LIMITED` | yes | no (capacity) |
| `500` `503` `520`–`527` `530`, otherwise | `NODE_INTERNAL_ERROR` / `NODE_SERVICE_UNAVAILABLE` / `NODE_SERVER_ERROR` | yes | **yes** |
| `501` | `NODE_UNIMPLEMENTED` | yes | no (node-capability) |
| `502` `504` | `NODE_BAD_GATEWAY` / `NODE_GATEWAY_TIMEOUT` | yes | yes |
| Aptos (chain row): an Aptos error with `error_code` `mempool_is_full`, which Aptos sends under `507` | `CHAIN_MEMPOOL_FULL` | no | no |
| any other `5xx` (`505`–`511`, `528`, `529`, `531`–`599`) | `NODE_UNLISTED_SERVER_ERROR` (2022) | yes | yes |
| no row (including every `3xx`) | `UNKNOWN_ERROR`; on a read anything else no row reads is `NODE_UNRECOGNIZED_ERROR` (2020, §9.6), and a `1xx` or `3xx` never gets here: it is no answer, `NODE_URL_REFUSED` (2021) | yes | no, but **scored** by the availability gate; on a read not scored |

Two rules hold the "at fault" column together:

- **A reply the node produced by refusing the request is never the endpoint's fault.** It answered
  truthfully about what it holds (`404`, `410`, a pruned height) or what its configuration will
  serve (`401`–`451`), and neither is evidence it cannot serve. Blaming it walks the refusal
  counter and disables the URL for *every* path, which is how a vendor gating one path behind a
  plan, or one wrong shared credential, could take an endpoint out.
- **A 5xx the router cannot read as the caller's answer still is.** The four `500` chain rows above
  are gated on bodies probed live on 2026-09-27, so an empty, HTML or unexplained 500 stays
  `NODE_INTERNAL_ERROR` and at fault. Four families answer a caller's mistake with a 500 (finding
  3 of the research doc), and excusing *every* 500 to cover them would have thrown away the signal
  for a genuinely broken node. The same reading decides the session's score: a JSON `500` whose
  verdict does not blame the endpoint is scored by that verdict, not by its status (§9.2, MAG-4061).

These rows live in the REST-only table on purpose: on JSON-RPC and gRPC a bare 400 or 403 is a
gateway or WAF in front of the node, where "unknown ⇒ retry elsewhere" stays the right call.
`TestRESTStatusRowsDoNotReachOtherTransports` pins that `ClassifyError` on those two transports is
untouched — but note that the transport-looping helpers (`IsNonRetryableNodeError`,
`IsUnsupportedMethodError`, `chainlib.IsUnsupportedMethodError`) walk the REST table whatever the
caller's transport is, so a REST row can still be reached from a JSON-RPC call site.
`TestRESTRowsDoNotBreakTheUnsupportedMethodCarveOut` covers that reach.

### 9.2 A REST 5xx keeps the node's own JSON reply

`relayInnerDirect` used to turn every 5xx except 501 into a Go error before the reply was read, so
when every node answered Horizon's `503 {"tx_status":"TRY_AGAIN_LATER"}` the client got a
router-made 500. It now skips a 5xx whose body is JSON and whose status the registry does not mark
`MayHaveReachedNode` (`rpcInterfaceMessages.ServerErrorIsNodeReply`). `502`/`504`/`522`/`524` keep
the old path: a gateway that failed may already have forwarded the request, so a write's outcome
stays "unclear". Blame and retry are unchanged by this step — the status rows above still decide
them. Since MAG-4481 a read that fails on that old path still reaches the client as the node's own
status and body; only a write whose outcome is unclear gets the router's 500. A node's answer under
any status but a 2xx, sent in a content coding, is decoded by its sender before anything reads it:
the classification, the readings that decide whether the reply is served as the node's own, the
write rules and the results manager all read the node's text, and the router's decode of it is
bounded at 1 MiB across its codings. Every reply that forwards a node's answer sends it decoded,
without a `Content-Encoding`: one served as the node's own reply (a 4xx, a REST or GraphQL 501, a
5xx a chain's row claims) as one a failed relay forwards, over HTTP as in a WebSocket frame. A
coding the router does not know, on a body that is JSON as it came, is read as no coding. An answer
the router cannot decode (a coding it does not decode, a body that does not decode as its header
says, one whose decode runs past 1 MiB) is never forwarded, and another upstream is asked: a request
that no other upstream answered gets the router's 502. A write's copy so answered may have run, so a
write no copy of which the router could read gets the router's unknown outcome. A 429 is the
exception: it goes back as the node's 429 with its `Retry-After` and no body. An answer under any
status of 400 or more in a lone `gzip`, which the transport inflates before anything reads it, is
inflated within the same 1 MiB. One that runs past it is not read, with the same 502, but for a 429,
which goes back as above. A lone `gzip` under a status below 400, a `3xx` included, is inflated by
the transport as a success is, before its sender reads it, so the 1 MiB bound does not apply to it:
its bound is 128 MiB. One that runs past that is not read either, with the same 502 on a read and
the same unknown outcome on a write. A failed answer forwarded over HTTP carries the node's
`Retry-After` as it came (MAG-6466).

A `5xx` no status row names (`505`–`599`) stays on the old path, unless a chain's own row reads its
body as the node's error (`common.ChainClaimsServerErrorReply`). The table's contract is
"what the node SAID, then what status it used", and GraphQL's own rows already decide a reply under
any 5xx, so such a reply is the node's answer: a node error with the row's verdict, served to the
client, and scored by that verdict rather than its status (`shouldFailSessionForResult`). Only rows
in `chainServerErrorReplyRows` claim a reply, each a chain's structured error read by its own error
code. Today that is Aptos: a transaction its mempool does not take, for a full mempool or a sender
over its per-account capacity, is answered `507` with `error_code` `mempool_is_full` (aptos-core
`api/src/transactions.rs`). The REST reader writes such a body as `common.AptosErrorMessage`, so the
row reads the code and not the free text. The transaction was not submitted: `CHAIN_MEMPOOL_FULL`,
not at fault, and on a broadcast a sibling's acceptance still wins. A body no such row reads keeps
`NODE_UNLISTED_SERVER_ERROR`.

A JSON `500` is claimed too, whenever its verdict does not put the endpoint at fault (MAG-4061),
whichever row gives it: a REST chain row (§9.1: a Cosmos pruned height or malformed address, a Sidecar
unknown block hash, a MultiversX missing transaction, a block a TON node does not hold), a family row (a Cosmos `account sequence
mismatch` on `/cosmos/tx/v1beta1/simulate`, `insufficient fees`). Those verdicts
already took no strike, but the session release read the `500` before them and scored the endpoint
as failed, so it lost availability on every such answer: a client asking for a pruned height, or a
wallet simulating with a stale sequence, lowered the score of every endpoint it reached. A claimed
`500` is now scored by its verdict. This is the rule JSON-RPC already keeps for a 5xx with a body
(`answerInsideStatusError`, MAG-5674). A `500` whose verdict blames the endpoint (empty, or a body
no row knows: `NODE_INTERNAL_ERROR`) is not claimed and is still scored. A client's Tendermint GET
that CometBFT answered with its JSON-RPC error under a `500` (`uriServerErrorIsNodeReply`) is scored
the same way, by its body's verdict, as the same error inside a JSON-RPC POST's `200` is.

Only a JSON body is claimed, under any status. The rows read free text, so without that check a
proxy's HTML or plain-text page that quotes a row's words (`transaction not found` in a stack trace)
would be served as the node's answer and excused. The `500` claim is for the `500` only, the status
the `CodeAndMessage(500, …)` rows were written from: under a `502`, `503` or `504` such a body keeps
its status's reading. The two rows that read a node's sentence at the start of the message, whatever
the status (`restNodeSentence`: the Sidecar's "Specified block number is larger than the current
largest block", Cosmos's "requested block height is bigger then the chain length"), give their
verdict under any status, and so are claimed under a JSON `500` as well.

An attempt that fails on that path is recorded (the coded log line, the error metric, relay_end's
`error_code`, the unclear-write check) by `relaycore`'s `setErrorResponse`, which reads the error's
text, `HTTP 507 Insufficient Storage`, on the gRPC table. Those text rows name only the statuses
`httpStatusRows` lists, so on REST a status they leave as `UNKNOWN_ERROR` is read by its status on
the table above instead: a `505`–`599` is recorded as `NODE_UNLISTED_SERVER_ERROR`, as the sender
files it, and its `MayHaveReachedNode` keeps a write answered with one "unclear" (MAG-5490).

### 9.3 Decisions taken in review

Raised on PR #448 and settled there. Recorded because each one is a place where the obvious
reading was the wrong one.

1. **401/403 are not at fault.** Retryable, node-capability. See the first rule in 9.1.
2. **A 500 that is the caller's answer is not at fault** — but only the probed shapes, not every
   500. See the second rule in 9.1.
3. **A 404 is retried.** It keeps the lagging-node and gateway case working, at up to 3 upstream
   calls per not-found read, which is the dominant REST read pattern (a client polling for an
   unmined transaction). Accepted together with 6, which is what makes the cost bearable. On a path
   the spec does not list, a read's 404 ends the request after the first provider since MAG-5254
   (§9.6): the node does not serve the path.
4. **400, 409, 413 and 422 are not retried.** The research doc made every blockchain
   error retryable only because it deferred retry-worthiness to a later step; the probe data
   settles it, and no other node can answer these. 405 and 501 were in this list until MAG-2771:
   each is the gateway's own refusal of a verb or a route, which another provider may not share,
   so both are now retried (decision 11). On a REST read a bare 409 is retried since MAG-5254: it is
   no transaction there, and another provider may serve the read (§9.6).
5. **Message rows above status rows.** The ordering contract in 9.1. On a REST read a 401, 402 or
   403 is decided by its status ahead of every row since MAG-5254 (§9.6).
6. **A node error reply logs at DEBUG**, not ERROR, whether or not the endpoint is at fault. The
   metric is unchanged (`LogCodedNodeAnswer` fires `EmitErrorMetric` exactly as `LogCodedError`
   does), so `smartrouter_errors_total` keeps counting every attempt, and the request's
   `relay_end` records each one as a `node_error` attempt.

7. **The broadcast fix and the status map ship together.** Change 1 alone would make every REST
   non-2xx a node error with no row to govern it, and the table's default for a status with no
   row is "unknown": retried on up to three providers *and* scored by the availability gate. A
   Horizon 400 `transaction_failed` would cost three upstream calls and three availability hits,
   worse than main, where it was a success. The map is what makes change 1 safe to deploy
   (decided 2026-10-02 on PR #448).

### 9.4 Not covered by this rule, on purpose

- Tron and TON report errors inside a 200 body (`{"Error":…}`, `{"code":"SIGERROR"}`,
  `{"ok":false}`) and need a body check per chain family — §5 step 2, a separate decision. Tron's
  broadcast refusal (`{"code":"SIGERROR"}` on `/wallet/broadcasttransaction` and
  `/wallet/broadcasthex`) is read since MAG-5323 (§10). Tron's
  `{"Error": "<class> : <message>"}`, which java-tron's servlets answer every exception with, is
  read since MAG-5449, on java-tron's HTTP API paths only (`/wallet/`, `/walletsolidity/`,
  `/walletpbft/`): elsewhere a 2xx object whose one member is `Error` is that endpoint's answer.
  It is a node error. The rate limiter's whole message,
  `class java.lang.IllegalAccessException : lack of computing resources`, is `NODE_RATE_LIMITED`
  (held off, not scored). Every other message is read by the exception class java-tron writes
  first, never by the message after it, which often holds the request's own text:

  | Exception class | Code |
  | --- | --- |
  | `org.tron.core.services.http.JsonFormat$ParseException`, `org.tron.json.JSONException`, `com.alibaba.fastjson.JSONException` | 4001 `USER_PARSE_ERROR` |
  | `com.google.protobuf.InvalidProtocolBufferException`, `java.lang.NumberFormatException`, `org.bouncycastle.util.encoders.DecoderException`, `java.security.InvalidParameterException`, `java.lang.IllegalArgumentException` | 4003 `USER_INVALID_PARAMS` |
  | `org.tron.core.exception.ContractValidateException` | 3014 `CHAIN_TX_REJECTED` |
  | any other class (a `NullPointerException`, a store failure, ...) | 2020 `NODE_UNRECOGNIZED_ERROR`: another provider is asked, none is blamed or scored |

  The request's own mistake ends at the first node, since every node answers it the same.
  `GetBlockServlet` writes two sentences without a class, each matched whole:
  `num must be non-positive number.` is 4003 `USER_INVALID_PARAMS`, and
  `id must be legal block hash.` is 3380 `CHAIN_TRON_BLOCK_HASH_NOT_HELD`, because a node behind the
  others also answers it for a new block's hash: retried without blame, as 2020 is, but a reply a
  row recognises, so C3 in the success rate, where 2020 under a 200 is R-G's unknown. TON's `{"ok":false}` inside a 200 is not read. TON's
  `/sendBoc` refuses with a 500, which this section already reads.
- An **empty 2xx** to a write is still served as the answer and still ends a broadcast, as is a
  plain-text or binary 2xx, unless the write's chain declares `plain_text` and the list does not
  name the write (§9.5, MAG-6260). §9.5 explains why only HTML is read on every chain.
- A 5xx whose body is the JSON literal `null` passes `json.Valid` and reaches the client as the
  node's reply (MAG-4060).
- Cross-validation counts only successes toward a quorum, so on a REST interface under a CV
  policy identical not-found answers no longer form one. No tenant runs CV on REST today.

### 9.5 An HTML page in place of a write's reply (MAG-3971)

A write is sent to every provider at once, and the first success ends the broadcast. A CDN or
WAF in front of a node can answer with a 200 that is not the node's answer: an HTML page such as
a Cloudflare challenge or a maintenance page. Read as a success, the first such page to arrive
would end the broadcast and be the client's reply, and a sibling's real result (Horizon's
`201 PENDING` with the hash) would be cut off.

So on a **write** (an api the spec marks stateful), `RestMessage.CheckResponseError` treats a
2xx as a node error when its body is an **HTML page**: after any whitespace and byte order mark
it starts with `<!doctype html`, `<html`, `<head`, `<body` or `<!--`, in any letter case. A binary
reply can begin with the byte `<`, so that alone does not count. No chain answers a write with HTML.

The REST parser sets `RestMessage.IsWrite` from the spec, so the one check that the sender, the
results manager and cross-validation all call gives the same verdict. The sender flags the reply
as a node error as well, so the health gate never counts it as proof the endpoint served. The
registry reads it as retryable and not the endpoint's fault, so the provider is not scored. When
every provider answers the same, no copy served the write, and the client gets the router's
`OUTCOME_UNKNOWN` reply, HTTP 500 with `Router-Write-Outcome: unknown` (MAG-5256).

**An empty 2xx is not read on every chain, on purpose.** A gateway can send one, but it is also the normal
success of real writes:

| Chain, endpoint | Success reply |
|---|---|
| Ethereum Beacon `POST /eth/v2/beacon/blocks`, `POST /eth/v2/beacon/pool/attestations` (two of the 25 Beacon endpoints the spec marks as writes) | 200, no body |
| Algorand `POST /v2/transactions/async` | 200, no body |

As a node error, an empty 2xx would make those writes wait for every sibling, and beside a sibling
that hangs or fails it turns an accepted write into an "unclear" reply at the end of the write
budget: 500 "unclear" at 60 s instead of 200 at 0.01 s. Telling a
gateway's empty 200 from a node's needs the spec to say which write endpoints always answer
with a body, and `plain_text` says it (below).

On a chain that declares nothing, every other 2xx body also stays a success, because real chains
answer a write with it:

| Chain, endpoint | Success reply |
|---|---|
| Bitcoin Esplora `POST /tx` | 200, `text/plain`, the bare txid |
| Arweave `POST /tx` | 200, the text `OK` |
| Aptos `POST /transactions` | 202, BCS binary when the client asks for it |
| Stacks, Tezos, Cardano submit | a bare JSON string, `"<txid>"` |

The response headers (`Content-Type: text/html`, Cloudflare's `cf-mitigated`) are not read: the
shared check receives only the body and the status.

**A chain that declares `plain_text` reads its writes' 2xx as JSON only** (MAG-6260, decision 2
of MAG-5256; Avi, 2026-12-06), through the opt-in its reads follow (§9.6): on a write the list
does not name, a 2xx that is not valid JSON, an empty or plain-text body included, is not the
node's answer (`RestMessage.IsNotTheNodesWriteAnswer`). Any valid JSON value is an answer, a bare
string included, and a 204 or 205, empty by protocol, stays a success. The sender and the results
manager read such a reply as they read an HTML page above: a node error, retryable and not the
endpoint's fault, so it does not end the broadcast. When no copy served the write, the write's
outcome reads such a copy as one that may have run, and the client gets the router's
`OUTCOME_UNKNOWN` reply, HTTP 500 with `Router-Write-Outcome: unknown`. A chain whose writes answer
with no body or with text (Beacon's block publish, Esplora's txid) names those writes in the list,
as `"POST /eth/v2/beacon/blocks"`, and keeps them as successes.

A read's 2xx is read by §9.6: an HTML page is its answer unless its chain declared `plain_text`.

### 9.6 A REST read's reply, in the chapter's order (MAG-5254)

Rulebook Part V §3.1 to §3.5 orders the checks on a reply to a REST read. The router's rows read
the reply first, as on every interface (the chain's rows, then the REST table above), and
`common.RESTReadVerdict` puts the chapter's rules on top, in the sender (`sendRESTRelay`) and in the
results manager alike. A read is a request that is neither a write (stateful) nor a broadcast
(`RestMessage.IsRead`; an unlisted `POST /cosmos/tx/v1beta1/txs` is a broadcast), and the sender, the
results manager and the prefix (`ReplyContext.RESTRead`) share that one notion. A write and a
broadcast keep the rows' verdict: what their reply proves about the transaction is the write
outcome's to read. Only a redirect is filed alike on both: one the request did not follow is
`NODE_URL_REFUSED` (below), which is no answer on a read and a copy that may have run on a write. GraphQL reads its own rows (MAG-5121) and is unchanged.

| A read's reply | Verdict | Retried | At fault |
| --- | --- | --- | --- |
| a 2xx that is not valid JSON (an HTML page, text, an empty body), on a chain that declared `plain_text` and a method the list does not name (`RestMessage.IsNotTheNodesAnswer`) | `NODE_BAD_GATEWAY` | yes | yes, once another provider answered the same request |
| `401` `402` `403`, whatever the body (also ahead of the chain's spec rows, `ClassifyPrefix`) | `NODE_ACCESS_DENIED` | yes | no |
| `1xx` `3xx` the read did not follow: off the configured url's own site, https to http, past ten hops, or a 301, 302 or 303 to a read of another method than GET or HEAD (`routersession.RedirectsSameSite`); the attempt ends with no answer | `NODE_URL_REFUSED` | yes | yes, once another provider answered the same request |
| a bare `409`, the `407` `426` `451` the table reads as access denied, a `4xx` no row names, anything no row reads | `NODE_UNRECOGNIZED_ERROR` | yes | no, and not scored |
| anything else | the rows' verdict | as above | as above |

**The JSON-only rule is a chain's opt-in.** A chain whose spec's errors section declares `plain_text`,
an empty list included, reads its REST reads' 2xx answers as JSON only, except on the methods the list
names; any valid JSON value is an answer, a bare string included (R-D6). Its writes' 2xx follow the
same list (§9.5, MAG-6260). A chain that declares nothing
keeps every 2xx body as the answer, an HTML page included: some chains serve stored documents, HTML
among them (Arweave's transaction data), and only the chain's list can say which reads those are.
The opt-in does not wait on the spec rows' stage, whose go/no-go reads node errors only and cannot see
these replies; like the rows, it acts only when every spec source is pinned (`common.RegisterChainPlainText`, PRD §5.4).
JSON decoding keeps `"plain_text": []` apart from a missing key, and the merge keeps it on every chain
that imports the one that declares it (`ErrorsSection.DeclaresPlainText`): a child of an opted-in
chain is opted in too, whatever its `inherit` says (PRD §2.1, revision 15), and can only name more
methods. The validator refuses an entry that
is not `"VERB name"` (the verb, one space, then the api's name as the spec writes it, spaces
included) or that names no REST api the chain or an import declares
(`specvalidate.plainTextAPIs`): the list matches a read's or a write's method exactly, so a typo
would leave the read or the write it meant JSON-only.

**Redirects: a read follows its own site's, a write its own site's 307 or 308** (Avi, 2026-12-06 and
2026-12-08). A REST read follows a redirect to the configured url's own host or a subdomain of it
(the hostname, the port ignored), http to https allowed and never https to http, up to ten hops (`routersession.RedirectsSameSite`).
Arweave's gateway answers a read of `/{id}` by redirecting to a subdomain of its own, and only the
site the operator configured may answer for it. A GET or HEAD read follows any such redirect. A read
of another method (java-tron's HTTP API reads by POST) follows a 307 or 308 only, which Go sends
again with its method and body; a 301, 302 or 303 would turn it into a GET without its body, another
request, so it is not followed (`followsRedirect`). Each followed hop carries the url's auth headers,
as Go's client forwards them on a same-site hop, and its `auth-query`, which the router adds to the
hop as to the first request. A redirect anywhere else is not followed: the url's headers would go
with it. A write or a broadcast follows its own site's 307 or 308 only, whatever its method
(`RedirectsSameSiteResend`, from `RestMessage.IsRead` through `routersession.RESTRedirects`; Avi,
2026-12-08): Go sends that hop again with the same method and body, and the server that answered it
says it did not take the request, so the transaction is delivered once. A 301, 302 or 303 would turn the
write into a GET without its body, and a redirect off the url's own site would send the signed
transaction somewhere the operator did not configure: neither is followed. A redirect the request did
not follow ends the attempt with no answer to serve (`routersession.ErrRedirectNotFollowed`, `NODE_URL_REFUSED`).
On a write the copy may have run, whatever the redirect's status (MAG-6236; Avi, 2026-12-08,
ticket 5256: a 301-303 hop on a write stays "may have run"): the write reached the url, and a
redirect does not prove the node behind it did not run the transaction first, so
`unclearWriteOutcomeFor` reads the copy as "may have run" and the client gets the router's
unclear-write reply. Beside another copy's answer under a 2xx that the transaction is already in a
mempool (Cosmos's code 19), the redirect does not make the write unknown by itself, as a 503 does
not (`mainsHandling`): that answer goes back as it came. A broadcast that is not a write is not
stateful and keeps the 502. It is the
upstream's answer, not a router protocol error (`isProtocolFailure`). The checks (boot verification, the spec re-verifier, `smart-router
health`, `smart-router test`) send through chainlib's REST proxy with the same policy, so a url that
redirects off-site fails its checks as it fails its relays.

**A read fault's endpoint strike counts only once another provider answered the same request.** A
read's 2xx that is not the node's answer and a read's redirect not followed are held in the request's
`readFaultHolder`, as a GraphQL read's errors-document fault is (MAG-5417): the endpoint strike
(`--bench-after`) counts only once another provider answered the same request, and not at all when
none did. The provider's score is not held: `shouldFailSessionForResult` scores an unfollowed
redirect (an error) and a non-JSON 2xx (a retryable node error no carve-out excuses) at once. The
read is still retried. A write's or a broadcast's redirect not followed is not held: its strike
counts at once.

**What the client gets when no provider's redirect was followed** on a read, and on a broadcast that is not a write, is the router's own 502, in Part I's
envelope with the sentence for no answer (MAG-5255): `NO_PROVIDER_ANSWER`, `No provider answered this
request.` The redirect is named only in the router's log line, under the reply's guid. Nothing of the
redirect reaches the client: no `Location`, no body. The REST endpoint
poller follows the same rule as a read and fails its poll on a redirect it did not follow, so a url's
polls and relays agree.

On a path the spec does not list (the relay policy's `UnlistedMethodRefused`), a read's `404`, `405`
or `501` ends the request after the first provider, and every other reply asks another: a `401`,
`402` or `403` is the provider refusing the router, not the path, and any other status (a `409`, a
`418`, a reply no row reads) is not the node saying the path isn't there
(`ResultsSummary.HasNodeCapabilityRefusal`). A broadcast the spec does not list keeps main's rule:
only a capability refusal ends it, so a `404` from one node does not.

`router-identified-node-error: true` goes only on a reply whose body is a JSON object or array, and
never on a `401`, `402` or `403` (a `429` is never a node error). A page, plain text or an empty body
goes back without it. That is narrower than the chapter's "the chain's REST error shape": no spec
carries REST error shapes yet, and a JSON document is the shape every REST node in the catalog writes
its errors in.

`smartrouter_errors_total{error_name="NODE_ACCESS_DENIED", apiInterface="rest"}` now counts every
provider refusal of the router on a REST read, whatever its body said, so an alert on a dead key can
read it.

## 10. A broadcast refused inside a success (MAG-5323)

Four write paths answer a refused transaction with HTTP 200 or gRPC OK. Read as a success, the
refusal ended a stateful broadcast whenever it arrived first, while another node took the
transaction. Each is now a node error, read on its request only (the method or path, never the
chain), as XRPL's submit is (MAG-4033):

| Path | Refusal | Not a refusal |
| --- | --- | --- |
| Tendermint RPC `broadcast_tx_sync` | `result.code` ≠ 0 | |
| Tendermint RPC `broadcast_tx_commit` | `result.check_tx.code` ≠ 0 | `result.tx_result.code` ≠ 0: the transaction ran |
| gRPC `cosmos.tx.v1beta1.Service/BroadcastTx` | `tx_response.code` ≠ 0 at height 0 | a height: `BROADCAST_MODE_BLOCK` (before SDK v0.47), the transaction ran |
| Tron `/wallet/broadcasttransaction`, `/wallet/broadcasthex` | `result` false or absent, with a `code` other than `SUCCESS` | |
| REST `POST /cosmos/tx/v1beta1/txs` | `tx_response.code` ≠ 0 at height 0 | a height: `BROADCAST_MODE_BLOCK` (before SDK v0.47), the transaction ran; a GET of a transaction |

`broadcast_tx_async` answers before CheckTx and is not read. A Tendermint batch keeps the batch rule.

The reader writes the message the registry classifies: `cosmos tx refused: code <code>, codespace
<codespace>: <log>` and `tron tx refused: <code>: <message>`. Their rows are Tier-1 on the
transports the readers run on (CANTO serves Cosmos interfaces and is an EVM chain), and the Cosmos
rows also open the CosmosSDK Tier-2 list, so the code decides before a log's words. Each set ends
in a catch-all, so a refusal is never `UNKNOWN_ERROR`, which is retried and scored.

| Refusal | Code | At fault |
| --- | --- | --- |
| Cosmos `sdk` 32 | `CHAIN_INVALID_SEQUENCE` | no |
| Cosmos `sdk` 19 | `CHAIN_TX_ALREADY_KNOWN` | no |
| Cosmos `sdk` 13 | `CHAIN_INSUFFICIENT_FEE` | no |
| Cosmos `sdk` 5 | `CHAIN_INSUFFICIENT_FUNDS` | no |
| Cosmos `sdk` 4 | `CHAIN_INVALID_SIGNATURE` | no |
| Cosmos `sdk` 9 | `CHAIN_ACCOUNT_NOT_FOUND` | no |
| Cosmos `sdk` 11 | `CHAIN_OUT_OF_GAS` | no |
| Cosmos `sdk` 20 | `CHAIN_MEMPOOL_FULL` | no |
| Cosmos `sdk` 21 | `CHAIN_TX_TOO_LARGE` | no |
| any other Cosmos code or codespace | `CHAIN_TX_REJECTED` | no |
| Tron `SIGERROR` | `CHAIN_INVALID_SIGNATURE` | no |
| Tron `DUP_TRANSACTION_ERROR` | `CHAIN_TX_ALREADY_KNOWN` | no |
| Tron `TOO_BIG_TRANSACTION_ERROR` | `CHAIN_TX_TOO_LARGE` | no |
| Tron `BANDWITH_ERROR` | `CHAIN_INSUFFICIENT_FUNDS` | no |
| Tron `SERVER_BUSY` | `NODE_RATE_LIMITED` (held off) | no |
| Tron `BLOCK_UNSOLIDIFIED` | `NODE_METHOD_NOT_SUPPORTED` | no |
| Tron `NOT_ENOUGH_EFFECTIVE_CONNECTION` with "P2P broadcast failed." | `CHAIN_TX_ALREADY_KNOWN` | no |
| Tron `NO_CONNECTION`, any other `NOT_ENOUGH_EFFECTIVE_CONNECTION` | `NODE_SERVICE_UNAVAILABLE` | **yes** |
| any other Tron code | `CHAIN_TX_REJECTED` | no |

A refusal about the transaction is no fault of the node, though some are the node's own view of it:
a lagging node's sequence (32), its minimum gas price (13), its mempool (19, 20). It neither resets
the endpoint's failure count nor adds to it, and it is never an availability failure. It closes the
session as an answer, as every non-retryable node error does, so on Tron, whose broadcasts are not
hanging apis, it still gives the optimizer an availability sample with the refusal's latency. Only a
refusal that comes after a sibling's acceptance is released without a score. A Tron node with too
few peers broadcasts nothing, which is its health, as XRPL's `noNetwork` is. "P2P broadcast failed."
is not that: java-tron sends it after it took the transaction into its pending pool, when every peer
had already announced the transaction, so the node holds it and is not blamed. `BLOCK_UNSOLIDIFIED` is
not about the transaction either (MAG-6912): the node's operator set java-tron's
`unsolidifiedBlockCheck`, off by default, so it takes no transaction while the chain's head is too far
past its last solidified block. Another node may take the same transaction. The lag comes from the
network, when too few block producers are up, so every node with the setting refuses at once and each
still serves reads: none is blamed or held off. Every refusal sets
`router-identified-node-error: true` when it reaches the client, and is counted in
`smartrouter_errors_total` under its code. A gRPC refusal is the node's protobuf message, so it is
not redacted: a rewritten string would break it. It is the one node error reply that is not, read by
its method and status; the router's JSON for a failed gRPC status is redacted like any other.

celestia-app refuses bytes that do not decode outside a success: its CheckTx returns the Cosmos
SDK's error (`ErrTxDecode`, `sdk` 2 "tx parse error") instead of a coded response (MAG-6471). Over
gRPC, `BroadcastTx` answers `UNKNOWN` with `codespace sdk code 2: tx parse error: …`. On a chain of
the Cosmos SDK family, the Cosmos SDK's gRPC list reads that status on `BroadcastTx`, and no other:
`CHAIN_TX_REJECTED`, the verdict the table above gives a coded decode refusal, not `UNKNOWN_ERROR`,
and `rejected`. The answering node refused the bytes before the SDK's CheckTx ran, so the copy did
not run there. Whether bytes decode is the node binary's: the decoder also refuses, as
`ErrTxDecode`, an unknown field and a message type the node's interface registry does not resolve
(`x/auth/tx/decoder.go`). Nodes on the chain's binary decode alike; a node on another binary,
during an upgrade for example, may decode bytes this one refused. A copy that took them makes the
write `accepted`, and one that may have run makes it unknown: `finishGRPCWrite` takes an accepted
copy first, then one that may have run, then a refusal. celestia-app v11.0.0 decodes a blob
transaction's inner transaction with the same decoder (`handleBlobCheckTx` in `app/check_tx.go`,
`ValidateBlobTxSkipCommitment` in `x/blob/types/blob_tx.go`), so an inner transaction that does not
decode answers the same status, and the list reads it the same; that is from the source, not a
capture. Every other status is not the list's, so the gRPC status table reads it as it did, and the
spec rows' comparison sees it: the results manager files a status the list reads by the list first
(`ChainRowVerdict`), which skips the comparison. That includes another code in the same form. The
SDK's gRPC server answers `BroadcastTx` with one before its node has a block (`sdk` 26, "invalid
height: … is not ready; please wait for first block"), which is no refusal of the transaction, and
no node was seen to answer a write with a code the refusal rows name in that form. The blob
module's own refusals (its codespace's codes) were not probed, and the list declines them.
Tendermint RPC's -32603 "Internal error" with the sentence in its `data` is read by a CometBFT row
(Matching Rules, 3). The decoder's error ahead of the sentence can quote the transaction (a
message's type URL), so such a reply's text is not read for a connection fault, as CometBFT's
sentences that can quote the request are not. A write takes it as the node's answer under a 2xx
only: under the 500 CometBFT answers a GET with, the copy may have run, as it did when the row did
not read it (`writeAnswersHeldUnderAStatus`), while the endpoint's health and the session's score
read the row's verdict. The gateway answers the same bytes on REST with HTTP 500 and the gRPC
status's message (`{"code": 2, "message": "codespace sdk code 2: tx parse error…"}`): celestia-app's
broadcast does, and so do every Cosmos SDK chain's decode api, `POST /cosmos/tx/v1beta1/decode`, and
a `GET /cosmos/tx/v1beta1/txs/{hash}` of a stored transaction the node's binary cannot decode. No row
reads that message. The REST reader of a broadcast write, a `POST /cosmos/tx/v1beta1/txs` the spec
lists as a write, writes it as the broadcast checker writes a refusal
(`CosmosGatewayTxDecodeRefusalMessage`: `cosmos tx refused: code 2, codespace sdk: tx parse error…`),
which the refusal rows read as `CHAIN_TX_REJECTED`, as they read cosmoshub's 200 with a code-2
`tx_response`: the 500 is the node's answer (`ChainClaimsServerErrorReply`), the endpoint takes no
strike, and its text is not read for a connection fault. A write does not take it as the node's
answer under the 500 (`restWriteAnswersHeldUnderAStatus`): the copy may have run, as it did before
the reader wrote it so, and a broadcast every copy answers with it keeps `OUTCOME_UNKNOWN` until the
chain's REST write rows read the copy's body. On any other request, the decode api, a transaction's
read, simulate, and a broadcast the spec does not list, the 500 stays `NODE_INTERNAL_ERROR`, and the
read is asked of another node, which may run another binary.

A Cosmos REST `POST /cosmos/tx/v1beta1/txs` refusal was already a node error to the relay processor
(§9). The sender now flags it too, and it is classified by its code, because the `raw_log` alone is
empty on some refusals (MAG-5451). A GET of a transaction that was included and failed answers the
same shape. It is the answer, an error to neither the relay processor nor the sender (§9, MAG-5326).

## 11. The error record, shapes and answer rows (MAG-5595, PRD §2.2, §2.4, §3.1)

Step 0 of the per-chain error classification epic (MAG-5592; `PER-CHAIN-ERROR-CLASSIFICATION-PRD.md`)
gives every reader of a failed or refused reply one thing to build and one thing for a spec row to
match: the **error record**, `common.ErrorRecord`.

| Field | Content |
|---|---|
| `Interface` | the api's interface, one of five; the router's rows still read the transport it folds into (`ApiInterfaceToTransport`) |
| `Status` | the HTTP status as received, on GraphQL too (an extension code never makes a status); the gRPC status code on grpc; 0 on a WebSocket frame |
| `Code` | the chain's code: a `json.Number` (a JSON-RPC `error.code`, a shape's integer), a string (a GraphQL `extensions.code`, a shape's `<space>/<code>`), nil for none |
| `Text` | `error.message`; on REST the shape's message, else the body's `message`, `error` or `error.message`, else the body; a GraphQL error's `message`; the gRPC status message. Never prefixed with the status |
| `Detail` | JSON as received: `error.data`, a GraphQL error's `extensions`, a gRPC node error's status details as a JSON array, one protojson object per detail (MAG-5129) |
| `Path` | a GraphQL error's path |
| `InSuccess` | a shape, or a chain's reply check in router code, found the error inside a 2xx |

**Where it is built.** `chainlib.RecordsFromReply` reads a reply through the interface's standard
place for an error (`common.ReadJSONRPCReply`, `ReadGraphQLReply`, `ReadRESTReply`, `ReadGRPCReply`)
and through the chain's **shapes** (`common.ApplyErrorShapes`, PRD §2.4: JSON pointers to where a
chain's code, codespace and message sit, with a `when` check for an error inside a success; the
first shape that applies wins, a missing or wrong-type `code` pointer leaves it unapplied, a missing
`message` pointer leaves the interface's standard text). One record per batch element and per GraphQL
error. The results manager builds them for every node error it files and for every upstream answer a
protocol error carries (`routersession.HTTPStatusError`'s body), the cache tiers for a cached node
error they serve; they ride on `RelayResult.ErrorRecords`. Where a chain's reply check is still router
code (XRPL's engine result, Tendermint's response code, Cosmos' `tx_response` on REST), the record's
text is what the check found, and the shape Step 1 writes for it will give it its code.

**What it changes today: nothing.** The record is built beside the inputs the router's rows read,
not in their place: `common.ClassifyRecord` gives those rows the same inputs from the record (the
body code or the status, the status put back ahead of the text on a JSON-RPC non-2xx), and
`TestClassifyRecordKeepsTheLegacyFixturesVerdicts` holds every legacy fixture to it. The spec rows
that match the record are read beside the router's rows (MAG-5606), and the switch lets them classify
(MAG-5609): see §12. The spec's
`errors` section (`spectypes.ErrorsSection`: rows, shapes, `write_rows`, `plain_text`, `inherit`) is
decoded and carried on `Spec.Errors`, and validated at boot with `cmd/specvalidate`'s rules
(lava-specs CI is to run them too): a section that fails, or one a chain imports, is replaced by a
refused section, with no rows or shapes and none inherited, before the parser reads the spec
(`specvalidate.Chain`, `smartrouter_spec_policy_fallback`; MAG-5847). Spec expansion merges it with
the sections the chain imports (§12).

**Answer rows** (`common.MatchAnswerRow`, PRD §2.2 `answer: true`) read a reply's answer rather than
an error: a success row (`write: took_it`) or a not-found row (`C3 not_found`) names its methods and
matches the value `at` a JSON pointer by `code` (JSON type and value, null included) or `present`. A
success row with `at` reads a write copy's body under any status; a row without `at` reads a 2xx
only. On GraphQL a row names fields, never aliases: `GraphQLMessage.Occurrences` lists each root
field with the alias the reply carries it under, and `MatchAnswerRowPerOccurrence` reads each
occurrence with the alias replaced by the field's name, so `{ tx: transaction(digest) }` answering
`{"data": {"tx": null}}` matches a row's `/data/transaction`, and the same field asked twice under two
aliases is read twice.

**Fixtures per interface.** `protocol/chainlib/testdata/reply_fixtures.json` holds replies as nodes
send them, one per interface at least, each with the node software and version it came from; each
runs through its interface's reader, the fixture's shapes and the record, and the record's verdict
through `ClassifyRecord`. The two contract fixtures the ticket asks for are there: a GraphQL reply
with a `data` object and `errors: []` is an answer (`{"data": null}` without errors and `errors: []`
without data are bare, `C5`), and a shape whose `code` resolves and whose `message` pointer is missing
applies with the interface's standard text.

One finding for MAG-5254: the REST rows give a 404 two verdicts by which input carries it — the status
as the code reads `NODE_DATA_NOT_HELD` (`httpStatusCodeMappings`), the status in the text reads
`NODE_ENDPOINT_NOT_FOUND` (`httpStatusMessageMappings`). The record carries the status in its own
field and so reads the first, as the live REST sender does.

## 11. The matching order: the prefix ahead of spec rows, and the XRP rows that stay in code (MAG-5597, PRD §3.2, §5.1, §5.5)

`common.ClassifyInOrder` runs the PRD's order on a reply's record, first match wins, and says which
stage decided (`Verdict.Stage`):

| Stage | PRD step | What decides |
|---|---|---|
| `no_reply` | 1 | a connection-level fault the caller found (`DetectConnectionError`, `DetectConnectionErrorInReplyText`); a reply's text names none when it is an application's text (a failed `abci_query`'s log) or CometBFT's answer to the request as the caller sent it in a sentence that can quote the request (v1.0's `order_by` sentence ends with the value sent, a query that does not parse or compile quotes the query, evidence that does not validate can quote the evidence; the list the CometBFT request rows giving `USER_INVALID_PARAMS` are built from marks them). Such an answer is read where the Tendermint RPC rows read it, and as a Cosmos SDK node hands it on through GetTxsEvent: the REST message, the gRPC status message, and that message in the router's JSON for a gRPC status. A batch that holds an application's text or such an answer is not read for one, its other elements included; an answer that quotes nothing leaves the text read as before |
| `write_row` | 2 | on a write copy, once the chain's `write_rows` names the interface, its success and duplicate rows (`write: took_it`); a success row with `at` reads the body under any status, a plain success beats a duplicate; `Verdict.TookIt` |
| `status` | 3 | HTTP 429 → `NODE_RATE_LIMITED`, whatever the body, on every interface; on gRPC RESOURCE_EXHAUSTED the chain's over-limit row (`class: C2, reason: over_limit`) first |
| `xrp_first` | 4.1 | the router-owned XRP rows that come first: `tooBusy`/`slowDown`, `tefALREADY`, `noPermission`/`forbidden` (`xrpFirstRows`) |
| `spec_row` | 4.2 | the chain's rows (`common.MatchErrorRow`), filtered by interface, method and scope, every match key holding |
| `router_rows` | 4.3, 6 | the router's own tables through `ClassifyRecord`: the XRP catch-all and the family rows, then the transport rows with their status rows |

**The prefix** (steps 1 to 3, §5.1) is router code ahead of every spec row, whatever a row's text says,
with the two exceptions the rulebook sets as hooks: the write rows at step 2 and the over-limit row at
step 3. `common.ClassifyPrefix` is the prefix alone; the results manager runs it on every node error
and then, when it leaves the reply to the rows, today's `ClassifyError` with the inputs those rows
read today. What the prefix decides today is main's verdict: no direct sender files a 429 as a node
error (MAG-3030: the attempt fails on the status alone), so a 429 reaching the rows is a rate limit on
every interface already. The rulebook's other status rules, 401, 402 and 403 and gRPC
PERMISSION_DENIED and UNAUTHENTICATED as `C6` whatever the body, are MAG-5248 item 1's (JSON-RPC),
MAG-5254 item 3's (REST) and MAG-5132's (gRPC) to add to `ClassifyPrefix`; until they land those
replies reach the rows, text first, as on main. The status a stage reads is the record's `Status`,
never a number in the body: the `HTTPStatusContains` text rows (`httpStatusMessageMappings`) are
transport rows at `router_rows`, where `evm_http_429` and `evm_http_503` keep their verdicts, and a
body text beginning `HTTP 503: ` under a 200 is read there, not at `status`.

**Error rows** (`MatchErrorRow`) match the record: `status` as a number is the HTTP status (on gRPC
only a gateway's, D12), as a name the gRPC status (`GRPCStatusCodeNamed`); `code` by JSON type and
value; `contains` case-insensitively and `regex` (RE2) on the text, or on the detail with `field:
detail` (a null or absent detail matches nothing); `path` on GraphQL as false, true or a root field.
A row with no match key is inert. A row's `error` names a registry error (`RouterErrorByName`) or the
chain's own verdict, which the chain's policy defines (`ChainErrorPolicy.VerdictOf`, §12).

**The XRP rows** (§5.5): `xrpFirstRows` run ahead of the family table in `ClassifyError` and at
`xrp_first` in `ClassifyInOrder`; the `te[fmlr]…` catch-all stays in the family table, after the spec
rows, so a spec row for `tefPAST_SEQ` or `terPRE_SEQ` decides before it. Each first row's token is its
own, so the split changes no verdict. With no policy at all (reduced coverage, whole-source fallback,
PRD §8.3) `tefPAST_SEQ` still reaches the family row and the §5.2 signature, and `tooBusy` the rate
limit.

**Tests.** `TestClassificationOrder` is the PRD §8.2 "Order" table, each case tagged `rulebook` where
main already gives that verdict or with the ticket that changes it and the case asserted in main's
form; `TestClassificationOrderKeepsTodaysVerdicts` holds Bitcoin's `-26` fee text, Agave's
`-32005` "behind by 429 slots" and a rate-limit phrase inside gRPC 3/5/10/11/12 to their code rows;
`TestClassificationOrderXRPRows` the XRP rows at their stages.

## 12. The spec reader, the side by side and the switch (MAG-5606, MAG-5848, MAG-5609; PRD §2.5, §4, §7)

**Inheritance.** `DoExpandSpec` merges a chain's `errors` section with its imports' as it merges the
api collections (`spectypes.MergeErrorsSections`): the chain's new rows first, then each import's rows
in import order, a replaced row in its parent row's place, a disabled one dropped, a diamond's rows
once; shapes the same way whatever `inherit` says; `plain_text` adds the imports' methods, and a list any of them declares, an empty one included,
stays a list (the chain's opt-in, MAG-5254);
`write_rows` is the chain's own. What a chain takes from its imports is one method's answer,
`ErrorsSection.TakesFromParents(part)` for rows, shapes, `plain_text` and `write_rows`, which the merge
reads for each: `inherit: false` drops the rows only, and a section the router can't read, the refused
one included, takes nothing. A reader resolving a chain's policy asks it rather than reading `Inherit`
or `Refused` itself (MAG-5847). The expanded spec carries the result, a new value: a catalog's
section never changes. `spectypes.ResolveErrors` gives the same result from unexpanded specs, for the
validator and the family check. A graph error (two imports defining one id differently, a disabling
entry naming nothing, one name with two classes, an import cycle) never fails the expansion: the boot
check refuses the chain's policy, `rule_violation` for the spec whose merge found it and
`dependency_invalid` for its dependants.

**The policy.** The boot registers each chain's effective section as its policy
(`common.ChainErrorPolicy`, `RegisterChainErrorPolicy`); a refused section, or one with no rows and no
shapes, registers none. The chain's own verdicts live there, never in the registry (its maps are
init-only, and `registerError` refuses a second definition of a name). A row naming a registered
verdict resolves to the router's own `*RouterError`, the pointer its logic compares. Records are read
through the chain's shapes, its imports' included, and a REST api is named verb and route
(`ErrorRowMethod`). The ten Cosmos broadcast refusal rows run as a router stage ahead of the spec rows
(`StageCosmosRefusal`, decided 29 Nov): they read the checker's text, which a shape would replace.

**The side by side.** On every node error the results manager compares the chain's spec rows with
the family rows at the family stage, the same stages ahead of it on both sides
(`CompareAtFamilyStage`): `smartrouter_spec_error_rows_hits_total` per row, and
`smartrouter_spec_error_rows_mismatch_total` with `kind` `differ`, `code_only` (a family row the spec
lacks, counted even when the transport rows give the same verdict) or `spec_only`. Only the six tables
Step 1 moved are the family stage (`SpecRowFamilies`); Tron, Stellar and Aptos stay.

**The validator over effective rows** (`specvalidate.Chain`, the same in lava-specs CI): a source on
the router's allowlist (`SourceOrigins`), pinned to a tag or commit; a gRPC shape only on a method whose
definition the router bundles (none until MAG-5128); a migrated verdict's class against the router's
flags; the write-safety replay of the router's evidence (`common.WriteSafetyEvidence`) through each
chain's rows as write copies; and a parent's write verdict that reaches a stateful api only a
descendant has, which the descendant restates or disables.

**The generated row tests** (`specvalidate rows`, `specvalidate.RowTests`; PRD §8.2, MAG-5847): for each
row of each enabled chain's effective policy, a positive reply built from the row's own keys (one per
regex alternative, as the spec wrote it) and a near-miss with one key changed, each run through the
chain's complete policy as at stage `all` (`ChainErrorPolicy.Classify`). Each case records the winning
row, verdict, class, reason and write verdict, and the row's source. A row that wins none of its
positive replies is unreachable: an earlier row, or a router stage ahead of the rows (the 429, the XRP
rows that come first, the Cosmos refusal rows), takes all of them. A code on an interface whose replies
can't carry one (REST and gRPC, without a shape that points at a code) is reported too. `-base` runs
them only on the chains whose effective policy, served interfaces, enabled flag, boot result or family
differs from the base catalog's (a chain that turns on an interface changes no policy, but can change
what its rows reach), and marks the changed rows. The replies are built, not read from the row's
source: these tests don't fetch it.

**The switch** (`--spec-error-rows-stage`, `common.SpecRowsStage`): `shadow` (default) counts the spec
rows and acts on none; `reads` lets them decide reads, ahead of the family table, in the results
manager and in each sender (the JSON-RPC status pass, MAG-1870, still runs after them); `all` reads
and writes, and a chain's `write_rows` acts on the interfaces it declares
(`smartrouter_spec_write_rows`). A policy acts only when every spec source the router loaded is
pinned to one lava-specs commit (PRD §5.4, MAG-5609; `smartrouter_spec_rows_may_act`): with a bundle
(`--bundled-spec-dir`) every chain's section is the bundled one, whatever `--use-static-spec` source
its apis came from; a router with an unpinned source counts the rows and never uses them, and its
boot warns when the stage is past `shadow`. The family tables stay in code at every stage; they go in the release
after `all` passes its canary.

## 13. JSON-RPC and Tendermint RPC replies, in the chapter's order (MAG-5248)

Rulebook Part IV, sections 3.1 to 3.6 and Appendix F row F2. The rows still decide what they read;
`common.JSONRPCReplyVerdict` puts the chapter's order around them, in the JSON-RPC sender and in the
results manager alike, and the prediction tools read it through `common.JSONRPCReplyOnTop`.

| Reply | Verdict | Retried | Blamed |
| --- | --- | --- | --- |
| 401 / 402 / 403, whatever the body (also ahead of spec rows, `ClassifyPrefix`) | 2016 / 2018, refuses us (C6) | yes | no |
| An error no row reads, under a 2xx (an unmatched -32000, any unknown code) | 2020, unknown | yes | no |
| An error no row reads, under any other status | the status rows below | | |
| An error a row reads, under any other status (rulebook Part I: its code and message decide "whatever the HTTP status"). A 400, 404, 405, 409, 413 or 422 with -32603 is the node's fault (C5): until MAG-5248 round 5 the sender added the status's node-capability flag to the row's verdict, which excused it and ended a method the spec does not list | the row's, every flag; the MAG-1870 status pass may only make it terminal | by the verdict | by the verdict |
| A node's -32700 (parsers differ: a stricter parser can refuse a body the router accepted) | 2027 (C3) | yes | no |
| A node's -32600 | 2026 (C3) | yes | no |
| A chain row's verdict inside a 5xx (family rows, spec rows). Solana's -32009 (a not-found row, MAG-5279) and -32010 (a feature one node turned off, MAG-6298) are retryable, so they fail over by their own verdicts | the row's, for the retry too | by the verdict | by the verdict |
| A bare 400, 404, 405, 409 (no chain row), 413, 501 and any other 4xx | 2020 / 2009 / 2010 / 2026 / 2008 (C3) | yes | no |
| A bare 408, 500, 502, 503, 504 and any other 5xx | 2006 / 2003 / 2015 / 2006 / 2014 / 2022 (C5) | yes | yes |
| A 2xx with no JSON-RPC reply to a request with an id (empty, `{}`, no result and no error) | 2028 (C5) | yes | yes |
| A batch reply whose count or ids are not the batch's (ids checked where the reply carries them) | 2028 (C5); a read's is the node's reply, served with `router-identified-node-error` when no provider answers (956-8) | as a batch is | yes: a read's once another provider answers when it carries an error object (held, #914), else at once; a write copy's at once |
| A write batch answered by one error element for the whole batch, under id null, no id or an id the batch sent: geth refuses a batch over its limit so, with -32600 "batch too large", before any call in it runs (956-13) | the node's error reply, read as any failed write batch's is, by its text: 2020, unknown, for geth's; served as it came | as a write is | no |
| A 1xx or a 3xx: none is followed on a relay, a check or a poll. On a relay it is the node's reply (rulebook R-A), whatever its body; served as it came, without its Location, only when every provider failed (R-K). A write copy's may have run | 2020, unknown | yes | no |
| A Tendermint `abci_query` with `result.response.code` not 0 and no chain row marking it not found or behind | an answer (C1), never cached | no | no |

Removed vendor rows (decided 12 Nov, section 3.3; updated 15 Nov): Alchemy's -32600 "unsupported
method", QuickNode's "blocked method", the 429 a gateway mirrors into a body's code (MAG-4165),
Tatum's "pending state is not supported", the generic "... is not available", the "rate limit" and
"too many requests" wording rows (Tatum's -16429 under 200 among what they caught: now unknown, not
held off), and, on JSON-RPC only, the Cloudflare 520 to 530 rows. A rate limit is read by the 429
status and by a provider's own code and sentence together (proxyd, Ankr, QuickNode's -32007). -32005's
two meanings stay with their own ticket (4410).

A write's outcome keeps its direction: 401, 402 and 403 were refused by status already; 2026 keeps
the forwarding of 4002 and 4006, and 2027 that of 4001 (a node that could not parse the write did not
run it); under a 2xx a write keeps main's handling.

A method the spec does not list (the relay policy's `UnlistedMethodRefused`) ends after the first
provider only when that node refuses the method: -32601, a "not supported" row, or a bare 404, 405 or
501, as on main (rulebook Part I, "Unknown methods": "Only a node's method refusal ends it, per
interface"). Each other "retried: yes" row above asks another provider there too, because it does not
say the method is not served: 2016 and 2018 refuse the router (a C6 "is retried elsewhere like any
C6"), 2020 is an unknown reply, and 2026 and 2027 are a request this node rejects or cannot parse
that another may accept (`ResultsSummary.HasNodeCapabilityRefusal`). Alchemy's -32600 `"Unsupported method: <m> on <NETWORK>"`
is a 2026 like any -32600: main's vendor row read it as not supported and ended the request there;
with the row removed, every provider is asked.
