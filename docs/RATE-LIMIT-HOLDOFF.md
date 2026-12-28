# Rate-limit hold-off registry

`protocol/holdoff` is the shared answer to "an upstream said 429 — when may we ask it
again?". Every path that sends requests upstream records rate limits into one
`holdoff.Registry` and consults it before sending, instead of growing a private backoff.
Production consumers use the process-wide `holdoff.Shared`; composition roots may inject
another registry, and tests use `NewRegistry` or the jitter-free `NewRegistryWithClock`.

## Semantics

- **Tiered keying.** A 429 holds off the endpoint URL that returned it. When 2 distinct
  URLs of one provider are held off at once, the hold-off escalates to the provider — a
  vendor cap is account-wide, and per-URL keying alone would let the process keep
  hammering the account through the provider's other URLs. The provider is one configured
  entry: its name on one chain and api-interface (`holdoff.ProviderKey`), so an escalation
  holds that entry and not the same name on other chains or interfaces (MAG-4732). The
  provider-wide hold-off ends when its longest-held member does.
- **Retry-After is the floor.** When the upstream said how long to wait
  (`common.RetryAfterFrom` on the typed error, or `RelayResult.RetryAfter` for a gRPC
  status, whose refusal completes the relay and so returns no error), the hold-off is at
  least that long, bounded at 1h including jitter. Otherwise a per-URL exponential: 30s
  doubling per consecutive strike, capped at 30m before jitter. Jitter extends each
  hold-off by up to +20% and never shortens it, so a fleet held off by one vendor-wide
  limit does not return in a synchronized burst.
- **One strike per hold-off.** A strike is a hold-off that ended in another 429, not a
  429. A 429 that arrives while the URL is still held off — by its own hold-off or by its
  provider entry's escalation — adds no strike and leaves the hold-off where it is
  (`RecordRateLimit` returns what is left of it), unless its Retry-After asks for longer,
  which extends the hold-off to the ask, still without a strike (Part I R-H). A URL held
  only by the escalation no longer gets a strike and a hold-off of its own (MAG-5061), but
  Retry-After stays its floor: an ask shorter than the escalation still moves the URL's own
  hold-off to it, so when a sibling's answer drops the escalation the URL stays held to the
  vendor's wait. Only an ask past the whole pause extends it and is `recorded`. A
  vendor's per-second quota answers a burst with one 429 per request already in flight;
  counted one strike each, seven 429s inside one second took a 30s hold-off to
  the 30m cap (MAG-4386: QuickNode, 28 real 429s in about 2s, 31-35 min). The
  provider-name escalation is still checked on every 429.
- **Only Retry-After is read.** Vendor quota headers are not: QuickNode answers a 429 with
  `x-ratelimit-reset: 1` and no Retry-After. Under the floor rule a window shorter than
  the 30s first hold-off changes nothing; the header's unit differs by vendor
  (delta-seconds, epoch seconds, milliseconds), and the floor rule means a misread can
  only lengthen a hold-off; and the relay path never sees it, because the reply-header
  filter (MAG-3104) keeps only Retry-After and Date before the 429 is typed.
- **An answer clears; a refusal, an unknown reply or a fault does not.** An upstream that
  answered a relay — a success, a caller's error, a node error that is the answer, or a
  "cannot serve here" (C3: data it does not hold, a request it turned down, a bare 4xx
  other than 401, 402 and 403) — is no longer refusing us for load: the URL's strikes and
  the provider escalation are dropped, and later failures reach their normal handling at
  the normal cadence. A 401, 402 or 403 (the provider refusing the router), an unknown
  reply (a 1xx or 3xx, an error no row reads under a 2xx), a fault and a timeout clear
  nothing (rulebook Part I, glossary, "Hold-off": "a fault on a relay or a probe, a
  refusal on any path, and a timeout clear nothing"; MAG-5248, `UnscoredReply.ClearsPause`).
  An answer recorded under a provider's name clears the URL's url-only entry too
  (the key the chain tracker and the WS / gRPC subscriptions record under), so a relay
  served by the URL lifts their hold-off as well. Strike memory becomes eligible for reclamation after 1h of quiet and is
  reclaimed lazily on the next recorded 429 anywhere in the registry. The one consumer
  that does not clear on every answer is the chain tracker: a poll clears only a hold-off
  the tracker's own 429 set — it clears only what it recorded, so its poll never drops a
  subscription's hold-off on the same URL — and it never clears the relay path's entry (see
  its row in the consumer map). A probe or re-verify that got no answer (timeout, refused or
  reset connection) clears nothing either.
- **Internal only.** The registry and the Retry-After values drive internal retry and
  scheduling decisions. Nothing here is surfaced to the customer: a forwarded 429 carries the
  node's own `Retry-After` as it came, never the hold-off the registry computed.
- **A batch of reads refused for rate may be sent again; a write never is.** When every
  failure so far was a rate limit, the retry policy sends a batch of reads again even with
  batch retries off: the upstream refused before executing anything. The normal retry limits
  still bound it, and it does not extend to a ticker hedge, which fires with a relay still in
  flight. A write (a stateful relay), single or in a batch, is sent once to each provider and
  never again, whatever its copies answered (MAG-5232, Part I R-L): a 429 from a gateway in
  front of the node does not prove the node did not run it, and a second send can come back as
  a refusal of bytes that already ran. For the same reason a JSON-RPC, Tendermint RPC or REST
  write that a copy answered with 429 has an unknown outcome, every copy throttled or one beside a
  401, 402 or 403: the client gets the router's OUTCOME_UNKNOWN reply (on REST HTTP 500 in Part
  I's envelope, MAG-5256) with the transaction's hash where the chain has a formula, and is told
  to look it up before signing a new one. A GraphQL write's is unknown too (MAG-5122).
- **A fully capped chain answers with the node's own 429.** When every attempt was refused
  for rate, the client gets the upstream's 429 and its body as is, as for any other answer a
  node gave (MAG-4481; it was a router-made 503 before), with the node's `Retry-After` as it
  came (Part I R-K; MAG-6466). Next to another upstream's error status the answers rank by kind
  (Part I R-K, MAG-5232): a 503 beside two 429s is the 503, and a 429 beside a 401, 402 or 403
  is the 429. A refusal that carries no node status to forward (a 429 on
  a WebSocket handshake, a gRPC RESOURCE_EXHAUSTED) is answered with a plain 429. A node's 429
  whose body is in a content coding the router cannot decode still holds the endpoint off, and it
  goes back as the node's 429 with its `Retry-After` and no body: the router cannot mask the body
  (Part I R-A), and it does not answer for the node's throttle with a status of its own. A
  WebSocket frame, which has no status, carries the router's `NO_PROVIDER_ANSWER` error in its
  place (MAG-6466). A server's
  HTTP/2 ENHANCE_YOUR_CALM is not such a refusal: it carries no status and is no typed 429, so a
  read every attempt of which it cut off is answered as one no provider answered
  (`NO_PROVIDER_ANSWER`: 502 on JSON-RPC, Tendermint RPC and REST, `UNAVAILABLE` on gRPC since
  MAG-5865, where it used to be grpc-go's own status and text). A JSON-RPC or
  Tendermint RPC, REST or GraphQL write is the exception: its outcome is unknown, as the bullet
  above says.
- **What counts as a 429.** An HTTP 429 status on any transport, a WebSocket upgrade the
  upstream rejected with 429, a gRPC status whose text names a rate limit (or
  RESOURCE_EXHAUSTED with a retry delay: on the request path read from the reply's header or
  trailer metadata, since a status-only reply has no header block; on a streaming
  subscription from the stream's trailer only), a server's HTTP/2 stream reset or GOAWAY with
  ENHANCE_YOUR_CALM (`NODE_HTTP2_RATE_LIMITED` on a stream the server received, which may have
  reached the node, so a write cut off by it is unclear, on gRPC too since MAG-5865;
  `NODE_RATE_LIMITED` on JSON-RPC and REST for a GOAWAY on a stream it never received, which
  grpc-go sends again by itself), and a JSON-RPC error body
  with code 429 or a provider's own rate-limit code and sentence (Ankr's -32090 "too many
  requests", QuickNode's -32007 "request limit reached", proxyd's "over rate limit" on EVM
  chains) — the shape a gateway answers with on an open WebSocket connection or inside a 200,
  where no status reaches the transport layer (`common/error_classifier.go`, JSON-RPC table).
  A batch reply carries no one code: it is a rate limit when every element is one by its own
  code and message (`common.JSONRPCBatchRateLimit`). A node's wording ("rate limit", "too many
  requests") is still a rate limit on JSON-RPC, on every chain, until the release that ships
  MAG-5248 items 2 and 3; the provider rows decide once it goes (MAG-5487). A node's
  "enhance_your_calm" is not: the HTTP/2 signal is read from the transport's own error. The
  router's own head and block-hash reads take the wording where no row named the error
  (`common.RateLimitWording`), so they keep it when the rows go. On GraphQL, an error coded
  RESOURCE_EXHAUSTED inside a 200 (Sui's rate and query-cost limit), read through the request
  message's own classification on the relay path and by both head-poll fetchers alike
  (MAG-4378). On a read only one without a `path` holds off: with a `path` it is a limit on one
  field, not a quota on our traffic, and is retried on another provider without a hold-off
  (MAG-5121). A mutation still holds off on either.

## Query APIs

- `HeldOff(provider, url)` answers the endpoint-level yes/no question.
- `ReadyAt(provider, url)` returns the later of the URL and provider-wide deadlines for
  soonest-to-expire selection. It returns the zero time for absent **and expired** state.
- `URLReadyAt(provider, url)` returns the later of the url-only entry (the chain tracker, WS and gRPC
  subscriptions) and the relay path's (provider, url) entry: when the url is free under every key
  it is recorded by. The chain tracker's poll and the probe loop read it.
- `ProviderReadyAt(provider, urls)` answers whether the provider is held as a whole and when
  it next has a URL worth trying. `urls` are the provider's urls that could serve the request
  being placed (usable, able to answer a relay, serving its add-on, extensions and internal
  path): the caller knows them, the registry only knows URLs that answered 429. The provider
  is held while it is escalated or while every one of `urls` is held; a url with no
  entry is free (MAG-4732).

## Consumer map

The registry never sleeps and never decides policy — each consumer defines what "held
off" means on its path. This table is the catalog; add a row when wiring a new consumer.

| Path | What "held off" means there | Records into the registry | Status |
| --- | --- | --- | --- |
| Spec re-verification (`spec_reverifier.go`) | The urls are the ones the router dials, so on a chain with internal paths a bare url is one url per path (the url the router dials for that path, the key the relay path records a 429 under), each held, skipped and cleared on its own (MAG-4214). A held url is not asked: the pass reads it as only rate-limited, so it keeps its last verdict — its url refusal and the refusals of its add-ons, since none of its checks ran — and the provider's other urls are still checked — a url refused for a capability problem comes back while a sibling is busy (MAG-4733). Only when every url is held is the probe skipped, returning the rate-limit error so reconciliation stays inconclusive — membership unchanged, streak untouched — without spending a request | 429 from `Validate`, and a server's HTTP/2 ENHANCE_YOUR_CALM that cuts a check off, which `chainlib.IsRateLimitFailure` reads as one (`common.RefusedForRate`, MAG-5866): the url is throttled and keeps its last verdict instead of being refused, and `Validate` stops its zero-delay retries. Recorded under the url that answered it (MAG-4733): a relay url under the provider entry's key, a websocket url under the url alone (the WS path's key), so a socket's 429 never counts toward the entry's escalation. Results are merged per url (one url configured twice is one url) and every 429 is recorded before any answer, so the outcome does not depend on config order and an answer never clears a 429 the same pass met on the same url. Each url that answered clears its own entry; a url the pass did not send a request to (held off, or a retry kept its verdicts without dialing it) changes nothing, and a pass that never ran (a config error) clears nothing | live |
| Verification retries (`verification_retry.go`, MAG-3950) | A failing check's next retry is scheduled no earlier than the first of its provider's dialed urls comes out of its hold-off, whatever its backoff says: the pass asks only the urls that are not held, so one free url is enough (MAG-4733); a provider retried while still in the pairing goes through the spec re-verification row's probe, so a held provider is not probed | through spec re-verification's probe; the retry of a provider out of the pairing records nothing | live |
| Hot relay path (endpoint selection) | A rate-limited relay releases its session with no QoS sample in either direction, and selection prefers providers that are not held off — a provider is held only while every url of it that could serve the request is held — and inside a provider it hands out a url that is not held before one that is (MAG-4732), except in the last chance, which first ranks a url by its state — in rotation, then head-stalled, then switched off — and keeps this order only within a rank (MAG-4734); when every candidate is held off, the soonest-to-expire one stays in — the customer is never answered with a synthesized 429. A write broadcast is the exception: a stateful request goes to every enabled provider, held off or not — primaries, and backups under `--stateful-to-backup`; with every primary of its route ejected, every backup (each through an endpoint that is on) and every ejected primary, 10 at most, whatever the flag, except a write under the cost strategy, pinned with `router-select-provider`, sticky, cross-validated, on a route the cache add-on serves, or on a route no primary serves, which keeps the fallback chain (MAG-5232) — because the hold-off chooses which provider a request goes to and a broadcast goes to all of them. A provider still limiting answers the write with a 429, which is not the answer, so the broadcast waits for the others; one that has recovered lands it (MAG-4388). A write that reaches a single provider keeps the hold-off: a sticky write, the fleet claim a write proposes for a new sticky session, and every write under the cost strategy, which does not broadcast | 429 relay results, in each shape: typed HTTP error, 2xx-body/gRPC classification, and a server's HTTP/2 ENHANCE_YOUR_CALM, a transport error with neither (MAG-5487) | live |
| Chain tracker / endpoint poller (`chaintracker/chain_tracker.go`, `endpointstate/endpoint_monitor.go`) | Records its own 429s under the url alone — the key the WS and gRPC subscription paths use — never under the relay path's (provider, url) key: relay selection holds a provider off while every url of it that could serve the request is held, so a tracker entry there would hold a relay url off whenever its tracker is limited, and a backup-tier leg with no relay traffic would never be cleared. Reads both keys: the first fetch waits out an existing hold-off before each attempt, and a rate-limited attempt ends the init burst instead of retrying into the limit — the applied hold-off rides the start error as its Retry-After, and the monitor's start retry waits it out with the tracker in `retrying_start` naming the 429, never `starting` with no error; the dedicated poll waits out the applied hold-off (Retry-After when sent, else the strike schedule) and whatever the registry holds for the url — a relay's, a probe's or a subscription's hold-off, or the provider escalation. Its timer wakes at the normal cadence and reads the registry on every wake: while the url is held off nothing is sent, not even the poll scheduled before the hold-off began, and the next wake looks again (MAG-4387). It used to fold the hold-off into one timer when the timer was armed, so a poll already scheduled went out into the limit and a hold-off lifted early was slept out in full — after a burst of 429s that froze the url's tip for up to 35 minutes while relays on the url were answered. The idle wake burst does not poll a url that is held off: `WakePoll` sends nothing and returns `chaintracker.ErrorPollNowHeldOff` (also the typed 429, remaining wait as Retry-After), and the burst counts the url as not polled. An explicit `/debug/poll-now` still polls, as an explicit `router-select-provider` outranks a relay hold-off. Because each wake reads the registry, an answer recorded for the url by anyone — a relay included — resumes the poll within one interval. A held wake runs at the base cadence, not the failure backoff: a refused poll counts as a failed one, and the backoff it built up would otherwise delay the resume by up to a minute. Clears its url-only entry only after its own 429 was answered; a fetch that got no answer (timeout, refused or reset connection) clears nothing | The typed 429 from the head or block-hash fetch — an HTTP 429, a refused ws handshake, or a JSON-RPC error body the registry reads as a rate limit (code 429, a provider's rate-limit row) or, where no row named the error, one saying "rate limit" or "too many requests" (`common.RateLimitWording`, MAG-5487), which `chainlib.RateLimitedReplyError` types for the body form on both fetchers — `chainlib.ChainFetcher` and the per-endpoint `endpointstate.EndpointPoller` behind every per-url tracker, including its `CustomMessage` behind the SVM (Solana / KOII) latest-slot poll via `chainlib.RateLimitedErrorBody` (MAG-4165); and a server's HTTP/2 ENHANCE_YOUR_CALM that cuts the fetch off, a stream reset or a GOAWAY with no status, read as the relay path reads it (`common.RefusedForRate`, MAG-5866) | live |
| Probe loop (`runProbeCycleCore` in `rpcsmartrouter_server.go`) | Busy, not dead: an endpoint whose observation went stale while its url is held off under either key (`URLReadyAt`) is left out of its provider's QoS sample — neither healthy nor counted — and a provider whose every endpoint is in that state sends no sample that cycle. A stale url used to be scored availability 0 every cycle for the length of the hold-off, routing reads away from a healthy vendor that only asked us to slow down (MAG-4387). A fresh observation is judged as usual, held off or not, and the proactive re-enable pass is unaffected | Nothing — read only | live |
| WS subscriptions (`direct_ws_subscription_manager.go`) | A rate-limited connect/subscribe is held off instead of scored (no availability sample), and the subscribe moves on to the next endpoint, up to the relay retry limit (MAG-4730). A subscribe the node refuses with an error is read by the registry: held off when it reads as a rate limit, scored only when it puts the endpoint at fault, and otherwise neither, since the node answered. An XRP Ledger node's refusal is read by its error name, as on the relay path. A CometBFT node's refusal is read by the reason in its -32603's data, the whole data: `max_subscriptions_per_client N reached` (the router puts many clients' subscriptions on one upstream connection, and CometBFT allows a client 5 by default) and `already subscribed` are neither held off nor scored (`NODE_SUBSCRIPTION_LIMIT`). `max_subscription_clients N reached` (`NODE_SUBSCRIPTION_CAPACITY`) holds the url off for subscriptions alone, in a registry of the manager's own that only its selection reads, with this registry's escalation and clearing: the url's relays and its chain tracker's poll go on. A subscribe the router never sent is not scored and holds nothing off: its params make no request, or on an XRP Ledger chain name nothing to follow or name what no node reads, or every connection the url's pool may open already carries an XRP Ledger subscription, which takes a connection of its own (subscriptions to streams alone share one, each client handed its own streams' frames); an XRP Ledger subscription that follows an account, a book or an account's history never takes the url's last free connection, which is left to a subscription to streams, unless the pool may open one connection only. Within the urls in rotation, a url that would refuse a subscription (its pool has no place for it, or it is held off for subscriptions) comes after every one that would not, the sticky url and the backup tier's included, so a full primary tier spills to a backup in rotation with room; it still comes before any url out of rotation, and chosen when every url in rotation would refuse, it answers itself. A full pool is read live, so the url is back once a subscription on it ends. A restore takes its new connection in its old one's place, so every subscription of a full pool restores, and retries the dial on the pool's ladder. An XRP Ledger connection is closed when its subscription ends, whatever the node answered the unsubscribe, so no later subscription receives what the node still sends on it. Selection skips held endpoints while something ready this subscribe has not tried remains among the urls of the same rotation rank, so a held url in rotation still comes before a ready one out of rotation (MAG-4161), and the pool's reconnect ladder is floored by the dial's Retry-After. While selection reaches a usable url before a live subscription's own — a url in rotation while its own is out of rotation, or a primary in rotation while it is on a backup — a client arriving for it is still served by it at once, and the router opens a replacement on the usable url in the background, which the clients arriving after it join; the clients already on the old one stay (MAG-5405), until its url has been out of rotation for the head-stall grace, or longer after an earlier end, while another url could take them: then they are ended, for them to subscribe again (MAG-5868, `left_rotation` in [SUBSCRIPTION-END-EVENT.md](SUBSCRIPTION-END-EVENT.md)). A url held off, after a 429 or for subscriptions alone, is not usable for this and is sent no replacement during its hold-off, and a hold-off on the subscription's own url never keeps a client off it. A replacement is the router's own request: its attempts give no score sample, and a url where one failed is held off for replacements alone, in a registry of the manager's own, on the probe backoff (30 s, doubling to 30 min while replacements keep failing there) until a subscribe there is answered; clients' own subscribes still go to it. The failure says which feeds it is held off for (MAG-6836): that feed alone, when the node answered with an error the registry reads as about the request (`RequestOrDataAnswer`: a kind of subscription it does not offer, params it does not take), since the node may serve the others; every feed of the method, when the node does not know the method (`NODE_METHOD_NOT_FOUND`) and the method is of one kind of feed, as Solana's `blockSubscribe` is and `eth_subscribe`, whose params name the kind, is not; and every feed after any other failure: a url that was not reached, failed, limited the router's rate or refused its key with an HTTP status, or an answer the registry does not know. A key refused inside a JSON-RPC error whose code is a request's (-32600) reads as the first of these. An answer clears what holds the url off for its own feed, alone or with others. A client that waited on a replacement that opened nothing takes over where the replacement's walk ended, its failed attempts counted as the client's own, rather than try their urls again. With the global subscription limit set to reject, no replacement opens, so one feed never holds two places of it: the arriving clients join the old subscription. A live subscription takes new clients again once no usable url comes before its own. Keyed per WS URL — no provider name exists on this path, so vendor-tier escalation does not apply | 429 handshakes and subscribe failures | live |
| WS / gRPC transports | Recognition first: a 429 on the WS upgrade or a corroborated gRPC rate limit produces the typed sentinel these consumers key on | handshake / metadata 429s | live |
| gRPC streaming subscriptions (`direct_grpc_subscription_manager.go`) | Selection skips held-off endpoints while something ready this subscribe has not tried remains among the urls of the same rotation rank, as on the WS path; the full tier stays when nothing is. A live stream whose url selection reaches a usable url before is replaced in the background on the same terms as the WS path, its arriving clients served by it at once, hold-offs, the replacement hold-off, the walk a waiting client takes over, reject mode and the return to rotation included (MAG-5405). A gRPC stream opens before the node answers, so a replacement has failed also when the node ends its stream, with any status, before the first message and within the restore's stable time, 30 s (MAG-6553). The status says which feeds the url is then held off for (MAG-6835): that feed alone, with a status that refuses the request itself (`INVALID_ARGUMENT`, `NOT_FOUND`, `OUT_OF_RANGE`, `ALREADY_EXISTS`, `FAILED_PRECONDITION`) or gives no reason (`OK`, `CANCELLED`), since the node may serve the others; every feed of the method, with `UNIMPLEMENTED`; and every feed with any other status. A replacement that could not be opened holds the url off by its reason (MAG-6836): for that feed alone, when the method's definition does not read its request; for every feed of the method, when the node gives no definition of it, a node that serves no reflection included, or one that does not stream; and for every feed, when the url was not reached or the lookup failed or was refused. A url held off for a feed's replacements does not count as one that could take that feed's clients off a url out of rotation (MAG-5868), on either path. It still counts for every other feed, so when a node refuses every feed, or every method, one by one with such an answer, the clients of the others are ended after the grace although that url refuses them too. A stream's first message on the url, a client's or a replacement's, clears whatever holds the url off for its own feed, alone or with others; its open alone clears nothing. A stream the upstream ends for rate holds its endpoint off. Before the stream's first message the subscription moves on to the next endpoint at once, within the relay retry limit (MAG-5849); after it, the client's resubscribe goes elsewhere. A stream's first message clears the hold-off. Keyed per URL, as on the WS path | Corroborated rate limits that end a stream (`common.RateLimitFromGRPC`, retry delay read from the stream's trailer) | live |

## Metrics

The registry emits its own events, so every consumer is covered without wiring
(labels, buckets, and PromQL recipes in [METRICS.md](METRICS.md#rate-limit-hold-off)):

- `smartrouter_rate_limit_holdoffs_total{provider, event}` (`provider` is the plain name, summed over chains and interfaces) — `recorded` (a 429 held an
  endpoint off), `escalated` (counted on the transition to a provider-wide hold-off),
  `cleared` (an answer dropped a standing penalty), `suppressed` (a 429 that arrived
  while its endpoint was already held off, by its own hold-off or by its provider's
  escalation: it adds no strike and, unless its Retry-After asks for longer, moves nothing,
  but shows how hard the vendor kept refusing; Part I R-H's name).
- `smartrouter_rate_limit_holdoff_seconds{provider}` — histogram of applied hold-offs,
  showing upstream Retry-After magnitudes against the exponential default.

The replacement hold-off of the WS and gRPC subscription managers is not a rate limit, so its
registry (`NewUnmeteredRegistry`) emits none of these (MAG-6835). Each one is a log line at info, `a
replacement failed on an endpoint, sending it no replacement for a while`, with the `endpoint`, the
`method` and `hashedParams` of the subscriptions it covers (`any` when it covers them all), and how
long it lasts, `holdoff`. A gRPC method is written `sui.rpc.v2.SubscriptionService.SubscribeEvents`,
with a dot before its name: the log's redaction would cut it at a slash.

URL-shaped registry keys (the ws path) are reduced to scheme://host before they become a
label — node URLs can embed API keys and must never reach a Prometheus series.

## Relation to `common/retry_after.go`

`protocol/common/retry_after.go` captures — it parses `Retry-After` and attaches it to
the typed rate-limit error at every HTTP call site. `protocol/holdoff` consumes — it
turns those values into "don't ask this endpoint again yet". Capture without a consumer
is inert; consumers without capture guess. Keep both wired.
