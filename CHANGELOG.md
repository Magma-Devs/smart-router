# Changelog

All notable changes to smart-router are documented here. Each release
section is also published verbatim as the body of its GitHub release —
see [RELEASING.md](docs/RELEASING.md) for the workflow.

Versions follow [Semantic Versioning](https://semver.org/). Commit hashes
in `### Changes` link to the canonical commit on GitHub via reference-style
links collected at the bottom of each section.

## v1.8.8 — 2026-12-30

### Highlights

This release changes the behavior of shared sticky sessions: if a provider goes down or is removed, the session now immediately moves to an available provider and stays there instead of failing until its claim expires. Operators must upgrade their `cache-be` cache servers to this version to enable this failover, as older cache servers will retain the previous failing behavior. Under the hood, the router's HTTP listeners have been migrated from Fiber v2 to `fiber v3`. Relay operations now avoid unnecessary overhead by extracting block heights and hashing cross-validated replies directly from the raw payload without decoding the response. Finally, error rows in the specification validator can now explicitly cite node software for Plasma, Juno, Arbitrum, Celo, 0G, Sonic, Fetch.ai, Neutron, Monero, and XDC.

### Changes

#### ⚠ Breaking changes
- fix(routersession,cache,performance)!: move a shared sticky session off a provider that is gone or down (MAG-6881) ([#1133]) [`c2134506`]
  - a shared sticky session no longer fails until its claim expires when its provider is removed or down. It is served by another provider, and stays there. A cache server (cache-be) older than this change keeps the old behaviour until it is upgraded.

#### Dependency updates
- chore(deps): move the router's listeners from fiber v2 to fiber v3 (MAG-6555) ([#1095]) [`cacb430f`]

#### New Features
- feat(specvalidate): error rows may cite the Plasma, Juno, Arbitrum, Celo, 0G, Sonic, Fetch.ai, Neutron, Monero and XDC node software (MAG-6709) ([#1123]) [`8ea2b29d`]

#### Bug fixes
- refactor(rpcsmartrouter): wire the shared sticky claim registry in a function a test can reach (MAG-6865, MAG-6868) ([#1130]) [`ba9fafca`]
- fix(routersession,cache,performance)!: move a shared sticky session off a provider that is gone or down (MAG-6881) ([#1133]) [`c2134506`]

#### Other work
- perf(relaycore): hash a cross-validated reply without decoding it (MAG-3087) ([#1135]) [`ceddf23b`]
- perf(parser,rpcsmartrouter): read a reply's block height without decoding the reply (MAG-3087) ([#1136]) [`fb6085af`]

[#1095]: https://github.com/magma-Devs/smart-router/pull/1095
[#1123]: https://github.com/magma-Devs/smart-router/pull/1123
[#1130]: https://github.com/magma-Devs/smart-router/pull/1130
[#1133]: https://github.com/magma-Devs/smart-router/pull/1133
[#1135]: https://github.com/magma-Devs/smart-router/pull/1135
[#1136]: https://github.com/magma-Devs/smart-router/pull/1136
[`8ea2b29d`]: https://github.com/magma-Devs/smart-router/commit/8ea2b29d27768c45424c6dc72698103f85ececd5
[`ba9fafca`]: https://github.com/magma-Devs/smart-router/commit/ba9fafcac506a95f2236be3df986aef267c741a9
[`c2134506`]: https://github.com/magma-Devs/smart-router/commit/c21345069c1441a15aa409988e2dc8362ca6b36f
[`cacb430f`]: https://github.com/magma-Devs/smart-router/commit/cacb430fd50e7f455590c33a461d20abff58aa32
[`ceddf23b`]: https://github.com/magma-Devs/smart-router/commit/ceddf23b8cd220ff10d2d1be03ee14b4e23ba78a
[`fb6085af`]: https://github.com/magma-Devs/smart-router/commit/fb6085af8494e441fe7977acd9cfc3d5d64808aa

## v1.8.7 — 2026-12-28

### Highlights

This release refines failover and holdoff behaviors, ensuring that nodes refusing specific gRPC subscriptions or replacement requests are penalized only for those individual methods rather than globally. Upstream error handling now correctly triggers a fallback provider when a Solana node excludes a key from its indexes, when Toncenter returns a 500 status for missing blocks, or when a URL freezes after returning an impossibly high block number. Protocol parsing adjustments allow REST API `{name=**}` placeholders to properly span multiple path segments and modify Filecoin pruning checks to query the preceding epoch when encountering a null round. Caching and validation logic now strictly bounds the lifetime of merged answers to match the underlying cache retention, while boot-time checks immediately reject schemeless gRPC node URLs instead of failing during active relays. Finally, the router explicitly sends its own `User-Agent` header to upstream nodes and exports new metrics tracking the number of URLs actively in rotation and on fallback for each route.

### Changes

#### New Features
- feat(metrics): count each route's urls in rotation and on fallback (MAG-6837) ([#1115]) [`69e174aa`]

#### Bug fixes
- fix(chainlib): a pruning check that meets a Filecoin null round asks for the epoch before it (MAG-6400) ([#1120]) [`d9f388cd`]
- fix(chainlib): send the router's own User-Agent to nodes (MAG-6401) ([#1121]) [`205d9f55`]
- fix(chainlib): a {name=**} placeholder in a REST api name spans path segments (MAG-6218) ([#1118]) [`f04cf870`]
- fix(routersession): refuse a gRPC node url without a scheme at boot, not on every relay (MAG-6219) ([#1119]) [`8ec65cb4`]
- fix(chainlib): inflate the reply to a router check within the bounds of a relay's reply (MAG-6858) ([#1112]) [`c231ffa9`]
- fix(rpcsmartrouter,cache): a merged answer is handed out no longer than the cache keeps it (MAG-6850) ([#1114]) [`a7c8851f`]
- fix(rpcsmartrouter,holdoff): a node that refuses one gRPC subscription's request is held off for that subscription alone (MAG-6835) ([#1107]) [`efd41ada`]
- fix(rpcsmartrouter,routersession): a replacement a node refuses or cannot open holds the url off for that subscription or method alone (MAG-6836) ([#1116]) [`c6f318da`]
- fix(rpcsmartrouter): mark a url that freezes after it once answered a far-too-high block (MAG-6848) ([#1113]) [`333bb8ff`]
- fix(common): read toncenter's 500 for a block it does not hold or a message it refuses (MAG-6272) ([#1117]) [`325fcc0c`]
- fix(common): ask another provider when a Solana node excludes the key from its indexes (MAG-6298) ([#1122]) [`de030205`]

#### Build process updates
- build: move the toolchain to Go 1.27.5 (MAG-5342) ([#709]) [`cdcd335c`]

[#1107]: https://github.com/magma-Devs/smart-router/pull/1107
[#1112]: https://github.com/magma-Devs/smart-router/pull/1112
[#1113]: https://github.com/magma-Devs/smart-router/pull/1113
[#1114]: https://github.com/magma-Devs/smart-router/pull/1114
[#1115]: https://github.com/magma-Devs/smart-router/pull/1115
[#1116]: https://github.com/magma-Devs/smart-router/pull/1116
[#1117]: https://github.com/magma-Devs/smart-router/pull/1117
[#1118]: https://github.com/magma-Devs/smart-router/pull/1118
[#1119]: https://github.com/magma-Devs/smart-router/pull/1119
[#1120]: https://github.com/magma-Devs/smart-router/pull/1120
[#1121]: https://github.com/magma-Devs/smart-router/pull/1121
[#1122]: https://github.com/magma-Devs/smart-router/pull/1122
[#709]: https://github.com/magma-Devs/smart-router/pull/709
[`205d9f55`]: https://github.com/magma-Devs/smart-router/commit/205d9f55f7489da4b399addea68fc954c5c7d4d2
[`325fcc0c`]: https://github.com/magma-Devs/smart-router/commit/325fcc0cf20a57e764dfebc004fa7481975dea4b
[`333bb8ff`]: https://github.com/magma-Devs/smart-router/commit/333bb8ff8549ba434afa53f2cb2e0d316cb37cc7
[`69e174aa`]: https://github.com/magma-Devs/smart-router/commit/69e174aa91a81ace6c1a25c7a8bef5714e30307b
[`8ec65cb4`]: https://github.com/magma-Devs/smart-router/commit/8ec65cb417c2eea239e65126f5496516d9221e56
[`a7c8851f`]: https://github.com/magma-Devs/smart-router/commit/a7c8851fcc68331325e1caa0598d30468ea6b927
[`c231ffa9`]: https://github.com/magma-Devs/smart-router/commit/c231ffa90d6362bc84f6ab38f8b920bb82f1a83a
[`c6f318da`]: https://github.com/magma-Devs/smart-router/commit/c6f318da6dadaa677963ea66514bb2f06382f258
[`cdcd335c`]: https://github.com/magma-Devs/smart-router/commit/cdcd335c230a0d1e7f15bdf486d976276ba1a415
[`d9f388cd`]: https://github.com/magma-Devs/smart-router/commit/d9f388cda9ff23eb0471693097f665d16a692f40
[`de030205`]: https://github.com/magma-Devs/smart-router/commit/de030205468fcdbe3cc4e065e7251628492c1a25
[`efd41ada`]: https://github.com/magma-Devs/smart-router/commit/efd41ada20e1836643113ad430a0ff50b7271f58
[`f04cf870`]: https://github.com/magma-Devs/smart-router/commit/f04cf8706759c951a1051a78e7742576a202d241

## v1.8.6 — 2026-12-28

### Highlights

This release adds new routing controls, allowing operators to target a specific backup node by name using the `router-select-provider` header and ensuring that requests with `router-extension: none` bypass archive nodes regardless of letter case. Caching logic now stores empty block traces for blocks containing zero transactions and retains responses about the newest block for a fraction of the chain's block time. Conversely, the router explicitly skips writing to the cache for requests that exclude specific nodes or supply undefined `router-extension` names. Protocol handling includes fixes to map Cosmos requests carrying the `x-cosmos-block-height: 0` header to the latest block and to properly forward gRPC replies whose byte payloads happen to parse as JSON. Finally, connection and state management adjustments enforce a strict time limit on initial chain tracker fetches and ensure that RPC calls exceeding their deadline leave the shared connection intact.

### Changes

#### New Features
- feat(rpcsmartrouter,cache): keep an answer about the newest block for a share of a block (MAG-6777) ([#1098]) [`243f7229`]
- feat(rpcsmartrouter,cache): keep the empty answer of a block trace for a block with no transactions (MAG-6842) ([#1106]) [`f4d02048`]
- feat(routersession): router-select-provider reaches a backup provider by name (MAG-6802) ([#1109]) [`ef861ec1`]

#### Bug fixes
- refactor: rename the Go types and files that still describe a consumer (MAG-6690) ([#1069]) [`25d8a093`]
- refactor(qos,routersession,rpcsmartrouter): remove the latency score list nothing reads (MAG-6715) ([#1077]) [`692a50fe`]
- fix(chaintracker): each fetch of a tracker's first read has a time limit (MAG-6724) ([#1082]) [`af1ad319`]
- fix(rpcclient): a call whose deadline has passed leaves the shared connection alone (MAG-4037) ([#1084]) [`24d6ecf2`]
- fix(chainlib): a gRPC reply whose bytes also read as JSON reaches the client (MAG-6723) ([#1080]) [`4f105fcb`]
- fix(chainlib): read a Cosmos request with x-cosmos-block-height: 0 as one about the latest block (MAG-6712) ([#1074]) [`e90d71be`]
- fix(chainlib): a router-extension name the spec does not define no longer gets its own cache entry (MAG-6687) ([#1072]) [`e1cd2668`]
- fix(rpcsmartrouter,chainlib,common): router-extension: none keeps archive off a request, and a name counts in any letter case (MAG-6713) ([#1075]) [`ce48ecf3`]
- fix(rpcsmartrouter,common): never cache the answer to a request that excludes nodes (MAG-6688) ([#1073]) [`ce0e2da2`]

#### Documentation updates
- docs(routersession): the release pass after an epoch update runs in a goroutine, not in a defer that sleeps first (MAG-6714) ([#1110]) [`3c2fe601`]
- docs: use the router's own names in comments, docs and the cache help (MAG-6689) ([#1070]) [`3750f321`]

#### Other work
- perf(score): the percentile digest is rebuilt only when the decay changes a weight (MAG-6726) ([#1085]) [`e00b5030`]

[#1069]: https://github.com/magma-Devs/smart-router/pull/1069
[#1070]: https://github.com/magma-Devs/smart-router/pull/1070
[#1072]: https://github.com/magma-Devs/smart-router/pull/1072
[#1073]: https://github.com/magma-Devs/smart-router/pull/1073
[#1074]: https://github.com/magma-Devs/smart-router/pull/1074
[#1075]: https://github.com/magma-Devs/smart-router/pull/1075
[#1077]: https://github.com/magma-Devs/smart-router/pull/1077
[#1080]: https://github.com/magma-Devs/smart-router/pull/1080
[#1082]: https://github.com/magma-Devs/smart-router/pull/1082
[#1084]: https://github.com/magma-Devs/smart-router/pull/1084
[#1085]: https://github.com/magma-Devs/smart-router/pull/1085
[#1098]: https://github.com/magma-Devs/smart-router/pull/1098
[#1106]: https://github.com/magma-Devs/smart-router/pull/1106
[#1109]: https://github.com/magma-Devs/smart-router/pull/1109
[#1110]: https://github.com/magma-Devs/smart-router/pull/1110
[`243f7229`]: https://github.com/magma-Devs/smart-router/commit/243f7229fc046a859f907bb2675b07e742d8bea6
[`24d6ecf2`]: https://github.com/magma-Devs/smart-router/commit/24d6ecf2787454b6b4db01b869c8c7401456b796
[`25d8a093`]: https://github.com/magma-Devs/smart-router/commit/25d8a09359e429c3f82b37dd70fb2b77746f58df
[`3750f321`]: https://github.com/magma-Devs/smart-router/commit/3750f321c6b3d803d9f3eb5ad670e9c9d74e99ec
[`3c2fe601`]: https://github.com/magma-Devs/smart-router/commit/3c2fe6010b2971c903501285efc13222ade0a1c6
[`4f105fcb`]: https://github.com/magma-Devs/smart-router/commit/4f105fcbec6b6ab7c428e43fbdcddbfff55e9c25
[`692a50fe`]: https://github.com/magma-Devs/smart-router/commit/692a50feefe5ab3a2922b25ef81098c9f85357cc
[`af1ad319`]: https://github.com/magma-Devs/smart-router/commit/af1ad319d2d18c13c34d3fa22478eaf1454c6007
[`ce0e2da2`]: https://github.com/magma-Devs/smart-router/commit/ce0e2da256630ef4c06117ab9231b01d31696403
[`ce48ecf3`]: https://github.com/magma-Devs/smart-router/commit/ce48ecf32562df2e3ed914410b3da8e227c168c9
[`e00b5030`]: https://github.com/magma-Devs/smart-router/commit/e00b5030c91e432accf78cf590b1d3d9e96fe84f
[`e1cd2668`]: https://github.com/magma-Devs/smart-router/commit/e1cd266881061dbd78b875311f0beb8f5c973b34
[`e90d71be`]: https://github.com/magma-Devs/smart-router/commit/e90d71beb1c1f755232588c9bf5ec1bcc1808ede
[`ef861ec1`]: https://github.com/magma-Devs/smart-router/commit/ef861ec172da4a3dd40c4021778078c15772fc45
[`f4d02048`]: https://github.com/magma-Devs/smart-router/commit/f4d02048228aefcfe4e37cdb18558c614db0e5f6

## v1.8.5 — 2026-12-27

### Highlights

This release introduces a breaking change to upstream response handling for large payloads. The router will no longer serve a node's gzip-compressed reply under an HTTP status below 400 if it inflates to more than 128 MiB; instead, it drops the payload, queries another provider, and returns its own error to the client (or an unknown outcome for writes) if all providers fail. Beyond this change, the router now coalesces identical read requests in flight to share a single provider call, operating both locally within a single instance and across multiple routers connected to the same Redis store. Caching logic now generates a single cache key for JSON-RPC requests regardless of their JSON whitespace or layout, accompanied by new metrics that count requests sharing these normalized keys. For cross-validated requests, operators can now configure the router to compare a single named field within the replies rather than the entire payload. Finally, chain tracking and endpoint state management have been adjusted to poll unused backups on a slow heartbeat, enforce a strict 400 ms polling limit on nodes regardless of the chain's block time, and accurately mark a URL as head-stalled against the global chain tip rather than the highest block that specific URL previously answered.

### Changes

#### ⚠ Breaking changes
- fix(routersession)!: inflate a node's reply in a lone gzip within 128 MiB under a status below 400 (MAG-6493) ([#1054]) [`2098e28f`]
  - a node's reply in a lone gzip under a status below 400 that inflates past 128 MiB is no longer served. Another provider is asked, and when none answers, the client gets the router's own error, or the unknown outcome on a write.

#### New Features
- feat(rpcsmartrouter,cache,metrics): identical reads in flight together on one router share one provider call (MAG-6797) ([#1099]) [`46b711ef`]
- feat(rpcsmartrouter,cache,metrics): identical reads in flight together on two routers of one RESP store share one provider call (MAG-6798) ([#1101]) [`1f298d15`]
- feat(chainlib): one cache key for a JSON-RPC request however its JSON is laid out (MAG-6667) ([#1071]) [`e20fc71c`]
- feat(chainlib,metrics,rpcsmartrouter): count the requests whose cache key another spelling would share (MAG-6799) ([#1100]) [`a1941bd7`]
- feat(rpcsmartrouter): a cross-validated request can compare one named field of the replies (MAG-6645) ([#1096]) [`2bdb09f0`]
- feat(endpointstate,rpcsmartrouter): poll a backup nobody uses on a slow heartbeat (MAG-4275) ([#1104]) [`79774438`]

#### Bug fixes
- fix(endpointstate): the chain tracker polls a node at most every 400 ms, however short the chain's block time (MAG-6730) ([#1079]) [`474555da`]
- refactor(rpcsmartrouter): the cache lookup and the cache write take their key from one function (MAG-6806) ([#1102]) [`5152b2d1`]
- fix(rpcsmartrouter): mark a url head-stalled against the chain tip, not the highest block a url ever answered (MAG-4632) ([#858]) [`7a832eee`]
- fix(endpointstate): the same-block count that marks a stuck node follows the 400 ms poll limit (MAG-6844) ([#1105]) [`9af0a641`]
- fix(routersession): the pause after an epoch update no longer runs under the router's lock (MAG-6714) ([#1076]) [`e13e2e84`]
- fix(routersession)!: inflate a node's reply in a lone gzip within 128 MiB under a status below 400 (MAG-6493) ([#1054]) [`2098e28f`]

#### Documentation updates
- docs(chaintracker): what the 30 s WebSocket poll does to the chain's height and its majority vote (MAG-6851) ([#1108]) [`0b68858b`]
- docs(staticspec,metrics): the last text that says the router image bundles specs (MAG-6521) ([#1050]) [`30a52035`]

#### Build process updates
- ci: run the PR title check and the labeler on pull_request (MAG-6727) ([#1081]) [`6cce90c3`]

#### Other work
- perf(endpointstate,chaintracker,rpcsmartrouter): poll a WebSocket url every 30 s when an HTTP url of its provider reads the head (MAG-6734) ([#1088]) [`df6788c1`]
- perf(chainlib): a batch's api name is joined once (MAG-6725) ([#1083]) [`7d7c9d19`]

[#1050]: https://github.com/magma-Devs/smart-router/pull/1050
[#1054]: https://github.com/magma-Devs/smart-router/pull/1054
[#1071]: https://github.com/magma-Devs/smart-router/pull/1071
[#1076]: https://github.com/magma-Devs/smart-router/pull/1076
[#1079]: https://github.com/magma-Devs/smart-router/pull/1079
[#1081]: https://github.com/magma-Devs/smart-router/pull/1081
[#1083]: https://github.com/magma-Devs/smart-router/pull/1083
[#1088]: https://github.com/magma-Devs/smart-router/pull/1088
[#1096]: https://github.com/magma-Devs/smart-router/pull/1096
[#1099]: https://github.com/magma-Devs/smart-router/pull/1099
[#1100]: https://github.com/magma-Devs/smart-router/pull/1100
[#1101]: https://github.com/magma-Devs/smart-router/pull/1101
[#1102]: https://github.com/magma-Devs/smart-router/pull/1102
[#1104]: https://github.com/magma-Devs/smart-router/pull/1104
[#1105]: https://github.com/magma-Devs/smart-router/pull/1105
[#1108]: https://github.com/magma-Devs/smart-router/pull/1108
[#858]: https://github.com/magma-Devs/smart-router/pull/858
[`0b68858b`]: https://github.com/magma-Devs/smart-router/commit/0b68858bf80d8b02f60bb200e9ec5ba8c0863cee
[`1f298d15`]: https://github.com/magma-Devs/smart-router/commit/1f298d15c102901623740fbcabdf3b96a4d7f361
[`2098e28f`]: https://github.com/magma-Devs/smart-router/commit/2098e28f88eb2cc5378e73dca88d293c57887ba1
[`2bdb09f0`]: https://github.com/magma-Devs/smart-router/commit/2bdb09f01f2c468eea3dcb4e05ae968bbe65f959
[`30a52035`]: https://github.com/magma-Devs/smart-router/commit/30a52035681beb5171e71f13d735a5522d9c245c
[`46b711ef`]: https://github.com/magma-Devs/smart-router/commit/46b711efea10742006c977b6c909466dfa27b4e2
[`474555da`]: https://github.com/magma-Devs/smart-router/commit/474555da5bae2ce60ad60b07f512a524933a75b4
[`5152b2d1`]: https://github.com/magma-Devs/smart-router/commit/5152b2d1099ee51a424ba2335b14f56b20a592b8
[`6cce90c3`]: https://github.com/magma-Devs/smart-router/commit/6cce90c340b23a7eede030bc96ea1d93254d4952
[`79774438`]: https://github.com/magma-Devs/smart-router/commit/797744388851161ae7c102409f4d6834995d8ee4
[`7a832eee`]: https://github.com/magma-Devs/smart-router/commit/7a832eee8d8b3c287100aa319c815a20b12138b8
[`7d7c9d19`]: https://github.com/magma-Devs/smart-router/commit/7d7c9d191f28b54ffb2ff4c86095520ade12c7fe
[`9af0a641`]: https://github.com/magma-Devs/smart-router/commit/9af0a64109ea5e70fea226384d591ebed4a4ce3a
[`a1941bd7`]: https://github.com/magma-Devs/smart-router/commit/a1941bd7130e2b3c1a876dacdbffeb5f2a444653
[`df6788c1`]: https://github.com/magma-Devs/smart-router/commit/df6788c10b77ceb83168172aec1a94ec4d831efe
[`e13e2e84`]: https://github.com/magma-Devs/smart-router/commit/e13e2e84194a54ec690e2e0e208f84b98619848b
[`e20fc71c`]: https://github.com/magma-Devs/smart-router/commit/e20fc71c6d57e3e7809863e3be37e5780eb35c06

## v1.8.4 — 2026-12-24

### Highlights

This release introduces two breaking changes to upstream response handling and error metric classification. First, the router now decodes and strips the `Content-Encoding` header from non-2xx upstream responses (such as 4xx, REST/GraphQL 501, and Tendermint GET 500 errors); if a response cannot be decoded, the router drops it, queries another provider, and returns a `502 NO_PROVIDER_ANSWER` if all fail. Second, SREs must update their observability dashboards because the `relay_end` log, request `error_code`, and `smartrouter_errors_total` metric now classify 5xx errors based on their JSON-RPC payload rather than HTTP status text; for example, a 500 status with `-32602` now reports as `USER_INVALID_PARAMS` instead of `NODE_INTERNAL_ERROR`, and Cloudflare 520-530 statuses report as `NODE_UNLISTED_SERVER_ERROR` while counting as `provider_fault` in `smartrouter_requests_outcome_total`. Beyond these changes, the router introduces a new metric to measure how many blocks behind the chain head a served latest-block answer is, providing direct visibility into upstream provider lag. Caching logic has also been expanded to retain block traces requested by hash for two minutes and to store pages of Starknet events once their corresponding blocks reach finality. Finally, to ensure predictable routing, spec rows now only activate when all spec sources are pinned to a single `lava-specs` commit, and the router explicitly bypasses the cache for Tron `getaccountbalance` queries to avoid serving false zero balances from nodes lacking history.

### Changes

#### ⚠ Breaking changes
- fix(routersession,relaycore,common,rpcsmartrouter)!: read and forward a node's answer under any status but a 2xx decoded from its Content-Encoding, and never forward one the router cannot decode (MAG-6492) ([#1055]) [`67fe8f87`]
  - a 4xx, a REST or GraphQL 501, a GraphQL 5xx the rows read and a Tendermint GET 500 with the node's JSON-RPC error, sent in a content coding, now reach the client decoded and without a Content-Encoding, read as the same answer in no coding is. One the router cannot decode is no answer: another provider is asked, the client gets the router's 502 NO_PROVIDER_ANSWER when none answers (the router's 500 on GraphQL, as for any answer the transport cannot read), and a write every copy of which was so answered gets OUTCOME_UNKNOWN.
- fix(relaycore,rpcsmartrouter,common)!: file an attempt that went out under the verdict its sender gave it, not under its error's text (MAG-6556) ([#1066]) [`4765ed9e`]
  - relay_end's attempt error_code, the request's error_code taken from it, and smartrouter_errors_total's error_name change for an upstream's JSON-RPC or Tendermint RPC 5xx: a 500 carrying -32602 is USER_INVALID_PARAMS (was NODE_INTERNAL_ERROR), a 500 carrying a code-3 revert is CHAIN_EXECUTION_REVERTED, a 500 carrying -32700 is NODE_PARSE_ERROR, a 503 carrying -32603 is NODE_INTERNAL_ERROR (was NODE_SERVICE_UNAVAILABLE), and a 507 with no body is NODE_UNLISTED_SERVER_ERROR (was UNKNOWN_ERROR), as a REST 507 already is. The body decides the same way under a 502 and a 504: a 502 or 504 carrying -32603 is NODE_INTERNAL_ERROR (was NODE_BAD_GATEWAY or NODE_GATEWAY_TIMEOUT). Where the status decides, a 5xx no JSON-RPC status row names is NODE_UNLISTED_SERVER_ERROR: Cloudflare's 520, 521, 523, 525 to 527 and 530 (was NODE_SERVER_ERROR), 522 and 524 (was NODE_GATEWAY_TIMEOUT), and any other from 505 up (was UNKNOWN_ERROR). smartrouter_requests_outcome_total counts a request answered with one of the last with no body as provider_fault (was unknown).

#### Dependency updates
- chore(deps): bump the github-actions group with 2 updates ([#1094]) [`4c2c69f3`]
- chore(deps): bump golang.org/x/net from 0.64.0 to 0.65.0 ([#1092]) [`e8cd8fea`]
- chore(deps): bump github.com/valyala/fasthttp from 1.83.0 to 1.84.0 ([#1093]) [`ead4b416`]
- chore(deps): bump github.com/itchyny/gojq from 0.12.20 to 0.12.21 ([#1089]) [`d9b88ddc`]
- chore(deps): bump github.com/go-viper/mapstructure/v2 from 2.5.0 to 2.6.0 ([#1090]) [`2fa0f0b3`]
- chore(deps): bump github.com/vektah/gqlparser/v2 from 2.5.66 to 2.5.67 ([#1091]) [`ddfe4fea`]

#### New Features
- feat(metrics,rpcsmartrouter): measure how many blocks behind the head a served latest-block answer is (MAG-6755) ([#1097]) [`d809e98b`]
- feat(staticspec,common,metrics,rpcsmartrouter): spec rows act only when every spec source is pinned to one lava-specs commit (MAG-5609) ([#1056]) [`4a272cc7`]
- feat(rpcsmartrouter,cache): keep a block trace asked for by hash for two minutes (MAG-6732) ([#1086]) [`11778e6d`]
- feat(rpcsmartrouter,common): keep a page of Starknet events once the blocks it covers are final (MAG-6733) ([#1087]) [`a2c6be9d`]

#### Bug fixes
- fix(common,chainlib): read a NEAR error's cause name into the error record, so the NEAR spec rows can match it (MAG-6509) ([#1049]) [`e293c15c`]
- fix(rpcsmartrouter): never cache Tron's getaccountbalance, whose 0 may only mean the node keeps no balance history (MAG-6551) ([#1062]) [`e88ee19e`]
- fix(common,chainlib): a spec row that names a node fault is not applied to an application's own text, and a Secret Network contract's query error is its own text (MAG-5858) ([#1058]) [`b988eeb8`]
- fix(common,chainlib): refuse a request path with a segment the router does not read as one path, leave out a query pair a node url's name reserves in nested form, and encode control characters in HTTP reply headers (MAG-5699) ([#1059]) [`441099a5`]
- fix(rpcsmartrouter,chainlib): hold a url off for replacements when the node ends a replacement's gRPC stream before its first message, and record a failed replacement's walk in the relay_end of the client that took it over (MAG-6553) ([#1065]) [`95c556a5`]
- fix(routersession,relaycore,common,rpcsmartrouter)!: read and forward a node's answer under any status but a 2xx decoded from its Content-Encoding, and never forward one the router cannot decode (MAG-6492) ([#1055]) [`67fe8f87`]
- fix(rpcsmartrouter,routersession,relaycore): a held read fault counts once a different provider answers, and a reset clears faults held before it (MAG-5867) ([#1060]) [`d15f5ed1`]
- fix(common,relaycore,rpcsmartrouter): count a JSON-RPC 5xx whose body is a request or data answer as the same body inside a 200 (MAG-5674) ([#1061]) [`0c400163`]
- fix(rpcsmartrouter): an XRP Ledger subscription to an account, a book or an account's history leaves a url's last free connection to subscriptions to streams (MAG-6557) ([#1067]) [`451464c1`]
- fix(relaycore,rpcsmartrouter,common)!: file an attempt that went out under the verdict its sender gave it, not under its error's text (MAG-6556) ([#1066]) [`4765ed9e`]
- fix(common,ci): the family check compares on every core and prints what it found before its time limit (MAG-6562) ([#1063]) [`f741cc81`]

[#1049]: https://github.com/magma-Devs/smart-router/pull/1049
[#1055]: https://github.com/magma-Devs/smart-router/pull/1055
[#1056]: https://github.com/magma-Devs/smart-router/pull/1056
[#1058]: https://github.com/magma-Devs/smart-router/pull/1058
[#1059]: https://github.com/magma-Devs/smart-router/pull/1059
[#1060]: https://github.com/magma-Devs/smart-router/pull/1060
[#1061]: https://github.com/magma-Devs/smart-router/pull/1061
[#1062]: https://github.com/magma-Devs/smart-router/pull/1062
[#1063]: https://github.com/magma-Devs/smart-router/pull/1063
[#1065]: https://github.com/magma-Devs/smart-router/pull/1065
[#1066]: https://github.com/magma-Devs/smart-router/pull/1066
[#1067]: https://github.com/magma-Devs/smart-router/pull/1067
[#1086]: https://github.com/magma-Devs/smart-router/pull/1086
[#1087]: https://github.com/magma-Devs/smart-router/pull/1087
[#1089]: https://github.com/magma-Devs/smart-router/pull/1089
[#1090]: https://github.com/magma-Devs/smart-router/pull/1090
[#1091]: https://github.com/magma-Devs/smart-router/pull/1091
[#1092]: https://github.com/magma-Devs/smart-router/pull/1092
[#1093]: https://github.com/magma-Devs/smart-router/pull/1093
[#1094]: https://github.com/magma-Devs/smart-router/pull/1094
[#1097]: https://github.com/magma-Devs/smart-router/pull/1097
[`0c400163`]: https://github.com/magma-Devs/smart-router/commit/0c400163b68cac9b4dbb496d01afe7988d0bb803
[`11778e6d`]: https://github.com/magma-Devs/smart-router/commit/11778e6d9e7d961ebd6cf629dec9b40e57821796
[`2fa0f0b3`]: https://github.com/magma-Devs/smart-router/commit/2fa0f0b39a0967c2b26d1180608354fc5e17010e
[`441099a5`]: https://github.com/magma-Devs/smart-router/commit/441099a561294933e945009195494f11d96a3aa7
[`451464c1`]: https://github.com/magma-Devs/smart-router/commit/451464c13585d4c9dcdd7c7c0357f59062d10ed1
[`4765ed9e`]: https://github.com/magma-Devs/smart-router/commit/4765ed9ee3e4abd865804a74a37918ed2544ce92
[`4a272cc7`]: https://github.com/magma-Devs/smart-router/commit/4a272cc7bea25e6f9caf2a699b7d06a6b849436d
[`4c2c69f3`]: https://github.com/magma-Devs/smart-router/commit/4c2c69f3f8215011c317845f61ae6b4d5eb8a826
[`67fe8f87`]: https://github.com/magma-Devs/smart-router/commit/67fe8f87b93238ff8e91766de667c4afa74d90d7
[`95c556a5`]: https://github.com/magma-Devs/smart-router/commit/95c556a503519798b355f24e4de8a71778431325
[`a2c6be9d`]: https://github.com/magma-Devs/smart-router/commit/a2c6be9d653bef6c26685560aa5752c9cc519b94
[`b988eeb8`]: https://github.com/magma-Devs/smart-router/commit/b988eeb86b6b4e95ce5906dd27929b784d8b4277
[`d15f5ed1`]: https://github.com/magma-Devs/smart-router/commit/d15f5ed16f4292c8bf90f01e86d08b8f2d79fa2f
[`d809e98b`]: https://github.com/magma-Devs/smart-router/commit/d809e98b385d27881be913a0e76f5fb6bd8945db
[`d9b88ddc`]: https://github.com/magma-Devs/smart-router/commit/d9b88ddc0b960831aa8c3cf0f09ada8852fab0c7
[`ddfe4fea`]: https://github.com/magma-Devs/smart-router/commit/ddfe4feabb150138342d5052129ce2b1a9095b9e
[`e293c15c`]: https://github.com/magma-Devs/smart-router/commit/e293c15cda3116b6904b8d3ee161d3a5bdf1b470
[`e88ee19e`]: https://github.com/magma-Devs/smart-router/commit/e88ee19eb9081668f309e7dae1727cda7aea5038
[`e8cd8fea`]: https://github.com/magma-Devs/smart-router/commit/e8cd8fea0a9b3d46cc2d2360930214f8de145420
[`ead4b416`]: https://github.com/magma-Devs/smart-router/commit/ead4b416da89ffd8afc4a6649600eb150d1e08da
[`f741cc81`]: https://github.com/magma-Devs/smart-router/commit/f741cc814249fa94ee84508e444e489c181a8196

## v1.8.3 — 2026-12-23

### Highlights

This release expands observability into the finalization-aware caching layer by introducing detailed metrics for cache decision-making. Operators can now monitor counters that track the specific reasons why the router skipped a cache lookup, recorded a cache miss, or declined to store an upstream RPC reply. Exposing these granular cache states allows SREs to better diagnose unexpected upstream traffic volumes and verify cache configurations across JSON-RPC, REST, and gRPC endpoints. These new metrics provide direct visibility into how often requests bypass the cache due to finalization constraints or uncacheable payloads, enabling integrators to accurately measure and tune the router's offload efficiency.

### Changes

#### New Features
- feat(metrics,rpcsmartrouter): count why the cache skipped a lookup, missed, or did not store a reply (MAG-6631) ([#1068]) [`25def585`]

[#1068]: https://github.com/magma-Devs/smart-router/pull/1068
[`25def585`]: https://github.com/magma-Devs/smart-router/commit/25def585a2382fc53152c7c668a7c0711a92b21c

## v1.8.2 — 2026-12-22

### Highlights

Clients submitting Cosmos SDK gRPC `BroadcastTx` requests must now parse the node's `UNKNOWN` status alongside `Router-Write-Outcome: rejected` and a `Router-Tx-Hash` for parse errors, replacing the router's previous `OUTCOME_UNKNOWN` response. Applications will now receive failed upstream responses, such as 5xx or 429 statuses, fully decoded and stripped of their `Content-Encoding` header, while operators should expect undecodable errors or payloads exceeding 1 MiB to trigger provider failover or return a 502 `NO_PROVIDER_ANSWER` rather than forwarding the raw body. Integrators using cross-validation will see requests succeed when a quorum of providers returns the expected reply in full, marking `contained: true` in the compliance record and moving nodes that merely append extra fields into `router-cross-validation-agreeing-providers` without incrementing the `smartrouter_cross_validation_mismatch_total` metric. Additionally, operators configuring REST node URLs with base paths must account for the router now appending a trailing slash to root path requests across checks, relays, and endpoint polls. Beyond these breaking changes, this release expands observability by introducing metrics for request and reply payload sizes, internal router latency, provider connection states, and upstream subscription counts. Finally, the router automatically retries canonical block trace nonce failures, correctly interprets Cosmos REST 500 broadcast errors as transaction refusals, and optimizes memory usage by reading HTTP bodies of unknown length into reused 64 KB buffers.

### Changes

#### ⚠ Breaking changes
- fix(chainlib,common,rpcsmartrouter)!: read a Cosmos SDK chain's refusal of bytes that do not decode as the chain refusing the transaction, over gRPC and Tendermint RPC (MAG-6471) ([#1037]) [`cd224b5c`]
  - on a Cosmos SDK chain, a gRPC BroadcastTx whose every copy answers UNKNOWN "codespace sdk code 2: tx parse error..." now gets the node's UNKNOWN status with Router-Write-Outcome: rejected and Router-Tx-Hash, where it got the router's OUTCOME_UNKNOWN. A Tendermint RPC write's answer is unchanged: the node's answer under a 200, OUTCOME_UNKNOWN under a GET's 500.
- fix(routersession,relaycore,chainlib,common,rpcsmartrouter)!: decode a node's failed answer from its Content-Encoding before it is read and masked, and forward it decoded (MAG-6466) ([#1036]) [`277fced6`]
  - a node's failed answer in a content coding, a 5xx or a 429, is classified by its decoded body, and every reply that forwards a node's failed answer sends it decoded and masked, without a Content-Encoding, over HTTP as in a WebSocket frame. The router decodes at most 1 MiB of a failed answer, across its codings. A failed answer the router cannot decode (a coding it does not decode, a body that does not decode as its Content-Encoding says, or one whose decode runs past 1 MiB) is never forwarded: a 429 goes back as the node's 429 with its Retry-After and no body, and under a 5xx another provider is tried, and when none answers the client gets the router's NO_PROVIDER_ANSWER 502. An answer of 400 or more in a lone gzip, a 4xx included, is inflated within the same 1 MiB: past it, a 429 goes back as above, and under any other status the answer is not read, so another provider is tried, with the same 502 when none answers. A failed answer forwarded over HTTP carries the node's Retry-After as it came. A failed answer under a coding token the router does not know, on a body that is JSON as it came, is read as no coding.
- fix(relaycore,rpcsmartrouter)!: cross-validation agrees on a reply that enough providers contain in full (MAG-5820) ([#842]) [`29fd2674`]
  - a cross-validated request whose providers' replies differ only by a field some of them add succeeds with the reply every counted provider sent in full, where it failed with no-agreement and HTTP 500. A provider that only adds or omits a field moves from router-cross-validation-disagreeing-providers to -agreeing-providers and no longer increments smartrouter_cross_validation_mismatch_total. In the compliance record such a provider is agreed with its own digest, and the record and relay_end's cross_validation carry contained: true when no response hash reached the quorum.
- fix(common,chainlib,rpcsmartrouter)!: send a REST request for the root path to a node url's path with its trailing slash, for checks, relays and polls alike (MAG-6534) ([#1052]) [`fa78d375`]
  - a REST request for the root path "/" on a node url with a path goes to that path with one trailing slash (".../KEY/", and ".../KEY/?network=mainnet" for a node url with a query) from a provider's checks, its relays and the REST endpoint poller alike, where v1.8.1 sent ".../KEY" from all three. v1.8.0 sent ".../KEY/" from the checks (".../KEY//" under a node url ending in "/") and ".../KEY" from relays and the poller. A client's GET / on a REST chain whose spec serves the root (APT1, BTC, XLM, ARWEAVE) and APT1's head poll now reach such a url at its trailing slash. An empty request path and a node url with no path are unchanged.

#### Dependency updates
- chore(deps): bump marocchino/sticky-pull-request-comment from 3.0.5 to 4.0.0 in the github-actions group ([#1044]) [`2fa9e7ee`]
- chore(deps): bump google.golang.org/grpc from 1.85.0 to 1.86.0 ([#1041]) [`3bbe987e`]
- chore(deps): bump github.com/fasthttp/websocket from 1.5.3 to 1.5.12 ([#1042]) [`d56b22dd`]
- chore(deps): bump github.com/klauspost/compress from 1.20.5 to 1.21.0 ([#1043]) [`4aff206c`]
- chore(deps): bump github.com/valyala/fasthttp from 1.82.0 to 1.83.0 ([#1039]) [`2cf0e9b8`]
- chore(deps): bump github.com/vektah/gqlparser/v2 from 2.5.64 to 2.5.66 ([#1040]) [`1b769df3`]

#### New Features
- feat(metrics,common,routersession,rpcsmartrouter): measure request and reply sizes, the router's own latency and its connections to providers (MAG-6172) ([#949]) [`1685a233`]
- feat(specvalidate): error rows may cite mx-chain-go, the MultiversX node behind its gateway (MAG-6397) ([#1047]) [`7a4d9420`]
- feat(metrics,rpcsmartrouter): count, per provider, the subscriptions the router holds upstream and the notifications they deliver (MAG-6535) ([#1053]) [`d4dbe933`]

#### Bug fixes
- fix(common,keeper,ci): declare the rows lava-specs #302 to #328 add in the family check, list their 9 writes, and give the check 25 minutes (MAG-6475) ([#1033]) [`80ed1322`]
- fix(rpcsmartrouter,relaycore): retry canonical block trace nonce failures and file them as the node's fault (MAG-6020) ([#896]) [`9156ff2b`]
- fix(chainlib,common,rpcsmartrouter)!: read a Cosmos SDK chain's refusal of bytes that do not decode as the chain refusing the transaction, over gRPC and Tendermint RPC (MAG-6471) ([#1037]) [`cd224b5c`]
- fix(routersession,relaycore,chainlib,common,rpcsmartrouter)!: decode a node's failed answer from its Content-Encoding before it is read and masked, and forward it decoded (MAG-6466) ([#1036]) [`277fced6`]
- fix(specfetcher): read a tree url whose branch name has a slash (MAG-6163) ([#948]) [`ddad2a17`]
- fix(relaycore,rpcsmartrouter)!: cross-validation agrees on a reply that enough providers contain in full (MAG-5820) ([#842]) [`29fd2674`]
- fix(chainlib,common,rpcsmartrouter): read the Cosmos gateway's REST 500 for a broadcast whose bytes do not decode as the chain refusing the transaction (MAG-6471) ([#1046]) [`decdf285`]
- fix(endpointstate,metrics): a url on an internal path that declares no head of its own gets no tracker or probe score, as Avalanche's /C/avax (MAG-6533) ([#1051]) [`27b15c3d`]
- fix(common,chainlib,rpcsmartrouter)!: send a REST request for the root path to a node url's path with its trailing slash, for checks, relays and polls alike (MAG-6534) ([#1052]) [`fa78d375`]

#### Documentation updates
- docs(relay-end): say what status holds over gRPC (MAG-6118) ([#941]) [`bc811078`]

#### Build process updates
- ci(unit-tests): split the race leg across three runners, as protocol/rpcsmartrouter now takes 27 of its 30 minutes under the race detector (MAG-6488) ([#1045]) [`dcca46b3`]

#### Other work
- perf(routersession): read a body of unknown length into reused 64 KB buffers (MAG-5810) ([#856]) [`097870b9`]

[#1033]: https://github.com/magma-Devs/smart-router/pull/1033
[#1036]: https://github.com/magma-Devs/smart-router/pull/1036
[#1037]: https://github.com/magma-Devs/smart-router/pull/1037
[#1039]: https://github.com/magma-Devs/smart-router/pull/1039
[#1040]: https://github.com/magma-Devs/smart-router/pull/1040
[#1041]: https://github.com/magma-Devs/smart-router/pull/1041
[#1042]: https://github.com/magma-Devs/smart-router/pull/1042
[#1043]: https://github.com/magma-Devs/smart-router/pull/1043
[#1044]: https://github.com/magma-Devs/smart-router/pull/1044
[#1045]: https://github.com/magma-Devs/smart-router/pull/1045
[#1046]: https://github.com/magma-Devs/smart-router/pull/1046
[#1047]: https://github.com/magma-Devs/smart-router/pull/1047
[#1051]: https://github.com/magma-Devs/smart-router/pull/1051
[#1052]: https://github.com/magma-Devs/smart-router/pull/1052
[#1053]: https://github.com/magma-Devs/smart-router/pull/1053
[#842]: https://github.com/magma-Devs/smart-router/pull/842
[#856]: https://github.com/magma-Devs/smart-router/pull/856
[#896]: https://github.com/magma-Devs/smart-router/pull/896
[#941]: https://github.com/magma-Devs/smart-router/pull/941
[#948]: https://github.com/magma-Devs/smart-router/pull/948
[#949]: https://github.com/magma-Devs/smart-router/pull/949
[`097870b9`]: https://github.com/magma-Devs/smart-router/commit/097870b92bd4cef7f5fbf9b81123841bba513afb
[`1685a233`]: https://github.com/magma-Devs/smart-router/commit/1685a2332e339a8f4059108a3bd1228acb969270
[`1b769df3`]: https://github.com/magma-Devs/smart-router/commit/1b769df3e1fc38d6a2ba4f530d567f91948b5e07
[`277fced6`]: https://github.com/magma-Devs/smart-router/commit/277fced6a3b072fc83a9e02a82d9ef5b4285d264
[`27b15c3d`]: https://github.com/magma-Devs/smart-router/commit/27b15c3d88915cbb58fbe63bc684a57412297f7d
[`29fd2674`]: https://github.com/magma-Devs/smart-router/commit/29fd26745bd0b3f83011cff5d8d8196d817cd290
[`2cf0e9b8`]: https://github.com/magma-Devs/smart-router/commit/2cf0e9b8220be0cc38d5f9b087bfcd39a8de3cca
[`2fa9e7ee`]: https://github.com/magma-Devs/smart-router/commit/2fa9e7ee577fb044bcc4ad9746e57b62f460c372
[`3bbe987e`]: https://github.com/magma-Devs/smart-router/commit/3bbe987eb1062bb8948fc4969830439e5554278e
[`4aff206c`]: https://github.com/magma-Devs/smart-router/commit/4aff206c89c9cc9dee244be84eddde60c11f9e0d
[`7a4d9420`]: https://github.com/magma-Devs/smart-router/commit/7a4d9420f119dfac73d56f1957a1632d7fe99df0
[`80ed1322`]: https://github.com/magma-Devs/smart-router/commit/80ed132291afa303d8d30053aa700b6b1208f070
[`9156ff2b`]: https://github.com/magma-Devs/smart-router/commit/9156ff2bbabb371e83eb7e4c9912a50c59511c93
[`bc811078`]: https://github.com/magma-Devs/smart-router/commit/bc81107882e5b8d5b0e6e2321c789811a6e293c4
[`cd224b5c`]: https://github.com/magma-Devs/smart-router/commit/cd224b5cb70bc5248c0feb30b83a1e42049637cd
[`d4dbe933`]: https://github.com/magma-Devs/smart-router/commit/d4dbe933fd69671f775ccadcd7df519426c0fe10
[`d56b22dd`]: https://github.com/magma-Devs/smart-router/commit/d56b22dd6e8591c71aa78ee5816f690f6bcbca7a
[`dcca46b3`]: https://github.com/magma-Devs/smart-router/commit/dcca46b329cf8d1fe0440c57ba88ba82ef2600b2
[`ddad2a17`]: https://github.com/magma-Devs/smart-router/commit/ddad2a175ecbbc55cc5cd3453044153317532e1c
[`decdf285`]: https://github.com/magma-Devs/smart-router/commit/decdf28573f1a7134529f2f2ef6c760f0135b1f9
[`fa78d375`]: https://github.com/magma-Devs/smart-router/commit/fa78d37527bc0d1de2c42a6ebfb9ef5046a016b3

## v1.8.1 — 2026-12-16

### Highlights

Version 1.8.1 removes bundled `lava-specs` from the router image, requiring operators to supply a spec source at deploy time or pass `--use-static-spec` to prevent boot failures. Clients must now match on the error code because transport error text is no longer in the reply, parse a standard JSON-RPC error object for failed WebSocket requests since `{"Error_Received": ...}` is gone, and read HTTP 200 with `OUTCOME_UNKNOWN` as a signal that a write may have run. Operators must send a write in its own request if a batch also holds a request needing an add-on, stop using the `router-force-cache-refresh` header to replace cached entries for other callers, expect an "api is disabled" refusal when calling a method from a disabled collection, and lower `router-cross-validation-*` headers or name more groups if they trigger a 400 `REQUEST_REFUSED` by making staffing impossible. Upstream routing now bounds writes waiting on silent nodes to a 60-second window before reporting an unclear outcome, while full provider verification decouples from epoch boundaries to run on an independent `--verifications-interval` schedule. Telemetry accuracy improves as `smartrouter_requests_outcome_total` counts each client request exactly once to keep caller mistakes out of node error metrics, and REST writes now extract transaction hashes directly from replies across multiple chains. Finally, the router tightens protocol responses by returning precise HTTP statuses for unserved REST paths, appending a `Router-Error` trailer to gRPC failures, and evaluating REST and JSON-RPC replies strictly in rulebook order to ensure only a provider's actual faults count against its QoS score.

### Changes

#### ⚠ Breaking changes
- fix(common)!: the error reply names no host that Go writes on its own (MAG-6084) ([#928]) [`6e4cc661`]
  - a router error reply that named a host in Go's certificate or DNS wording reads [address] there.
- fix(common,chainlib,rpcsmartrouter)!: read a failed CosmWasm smart query on gRPC and REST as the contract's answer, not the node's (MAG-5858) ([#912]) [`9d59c18b`]
  - the error code of these replies' metrics, log lines and relay_end moves. A failed smart query's text no longer takes an at-fault or rate-limit code on gRPC, and the gateway's 500 for it is no longer NODE_INTERNAL_ERROR on REST; a text no other row reads is UNKNOWN_ERROR. relay_end's error for such a reply is "contract query failed: <the node's text>". The client's reply is unchanged.
- fix(chainlib,common,relaycore,routersession,rpcsmartrouter)!: answer a failed gRPC call with the router's sentence for its kind of failure (MAG-5837) ([#940]) [`57e403ac`]
  - a gRPC call whose relay failed, other than the listener's refusals, its unserved-call and not-sent replies and its no-answer reply, is answered with the router's own sentence for the kind of failure, or "the router could not complete the request", instead of "Failed to SendRelay ErrMsg: " and the error's text. A refusal whose own words wrap a sentinel is answered with those words, for example "Selected provider not available" rather than "Header-selected provider is not a valid provider for this request". A cross-validation header the router cannot use, and a header value gRPC cannot send, are answered INVALID_ARGUMENT instead of UNKNOWN, in masked builds too; every other status code is unchanged. The request id is in the router-guid trailer.
- fix(cache,routersession,performance,metrics)!: a pod trusts a sticky claim for as long as the registry holds it, and claimed counts only the writes that made one (MAG-4128) ([#946]) [`570ac1ca`]
  - the values of two outcomes of smartrouter_csm_sticky_claims_total change. claimed no longer includes refused writes, and lost_race no longer grows while a claim's epoch has run out and the registry still holds the claim.
- fix(common)!: read nodeos's unknown block by its whole message, and CometBFT's answer to a query it could not read by its rows (MAG-5860) ([#936]) [`2b4b45c5`]
  - on an EVM chain and on a chain with no family, a REST 400 whose message holds "unknown block" inside other text is USER_INVALID_REQUEST and is not asked of another provider, where it was CHAIN_BLOCK_NOT_FOUND. relay_end and the node-error log line record CometBFT's answer to the request as the caller sent it with the rows' verdict, never as a connection fault named inside what it quotes. CometBFT's answer to a condition that does not compile behind a subscribe's prefix, or whose quoted string holds a line break, is USER_INVALID_PARAMS and is not retried, where it was NODE_INTERNAL_ERROR. CometBFT's answer to a query that GetTxsEvent hands on, under the REST gateway's 500 on a CosmosSDK, EVM or no-family chain, is USER_INVALID_PARAMS where it was NODE_INTERNAL_ERROR: not retried, and not counted against the endpoint.
- fix(chainlib,rpcsmartrouter,common)!: answer each read of a batch holding a write with a compact error, and read the batch's writes and ids when it is parsed (MAG-5939) ([#937]) [`11cebbc3`]
  - on JSON-RPC and Tendermint RPC over HTTP, in the router's own reply to a batch that holds a write and that no provider served, a read's error object carries router_error alone in error.data: its guid is gone from the body and stays in the Router-Guid header. Over a WebSocket, which has no headers, a read's error.data keeps the guid beside router_error.
- fix(rpcsmartrouter)!: an EVM send a node already holds is accepted, ahead of every other copy (MAG-5242) ([#950]) [`5ef7071b`]
  - a served EVM JSON-RPC transaction send carries Router-Write-Outcome: accepted and Router-Tx-Hash. When a copy answers "already known" and none served the send, the client gets that reply, HTTP 200 without router-identified-node-error, in place of another copy's "nonce too low", 5xx or 429, or the router's OUTCOME_UNKNOWN reply.
- fix(common)!: stop blaming the endpoint for geth's refusals of the transaction itself (MAG-5268) ([#945]) [`b7fc4158`]
  - on chains that serve EVM JSON-RPC, these replies under geth's -32000 move from NODE_SERVER_ERROR to CHAIN_TX_REJECTED, CHAIN_INVALID_SIGNATURE, CHAIN_GAS_LIMIT_EXCEEDED, CHAIN_GAS_TOO_LOW or CHAIN_TX_UNDERPRICED in the metrics, log lines and relay_end of a reply under a 2xx. They are no longer retried on another node or held against the endpoint, and a write that gets one under a status whose body the router reads (a 500, a 400) answers with the node's reply instead of the router's unknown outcome.
- fix(rpcsmartrouter,common,routersession)!: bound how long a write waits for a silent node (MAG-4067) ([#922]) [`e8394491`]
  - a write whose copies are refused beside a silent node, or that no node answers, is reported unclear after its copy budget, max(window, 60s) capped by the processing budget, instead of after the whole processing budget (180s by default). A node that would accept after that budget is reported unclear and takes a hang strike.
- fix(rpcsmartrouter,routersession,common,metrics)!: spread full provider verification independently of epochs (MAG-2887) ([#897]) [`5ce86368`]
  - full provider verification no longer runs at the epoch boundary. Each chain verifies on its own --verifications-interval schedule (default 15m, plus up to --verifications-jitter, default 2m), first 2 to 17 minutes after boot. An epoch boundary no longer re-enables disabled endpoint urls. They come back through the health prober, a successful relay, or a full pass that verifies them.
- fix(chainlib,common,rpcsmartrouter)!: give each gRPC reply the router writes itself the status of its router error, and name that error in a Router-Error trailer and an ErrorInfo detail (MAG-5131) ([#944]) [`0182ff3c`]
  - gRPC replies the router writes itself change status. A failure that ended UNKNOWN now ends UNAVAILABLE (PROVIDER_UNAVAILABLE, NO_PROVIDERS or NO_PROVIDER_ANSWER), DEADLINE_EXCEEDED (NO_PROVIDER_ANSWER) or INTERNAL (ROUTER_FAULT), and UNKNOWN is left for a write that may have run (OUTCOME_UNKNOWN). A call on a chain spec that serves nothing on gRPC is UNIMPLEMENTED with "The router does not serve this method", not UNKNOWN; a call without a method name is INTERNAL, not UNAVAILABLE. Each of these replies, and a server stream that cannot start, gains a Router-Error trailer with the router error's name and a google.rpc.ErrorInfo detail (domain smartrouter, reason the same name, metadata guid, write_outcome and tx_hash). On JSON-RPC and Tendermint RPC, a write not sent because selection refused its pin as already failed is -32091 PROVIDER_UNAVAILABLE, "The selected provider cannot be asked - this transaction was not sent.", instead of -32093 NO_PROVIDER_ANSWER, "No provider answered - this transaction was not sent.", and the reads of a batch that holds such a write follow it. A masked build's fallback for a relay that failed is unchanged: UNKNOWN, with Router-Guid and no Router-Error.
- fix(common,chainlib,rpcsmartrouter)!: send the node url's path as the JSON-RPC sender does, for relays and checks alike, and collapse an encoded leading slash (MAG-5259) ([#921]) [`a69541d5`]
  - the node url's own path reaches the node as net/http sends the node url itself, as the JSON-RPC sender does, on REST relays, Tendermint RPC URI GETs, the REST endpoint poller and a provider's REST and Tendermint RPC URI checks; those checks now ask for the path and query the relays ask for; an internal path's url puts the path under the node url's path, its query after it and one slash between them; and a REST path with encoded leading slashes is read and sent as one with a single slash. For a node url with a query or a trailing slash, the url derived for an internal path changes, so its per-url series restart under a new url label.
- fix(common,chainlib,relaycore,relaypolicy,routersession,rpcsmartrouter,endpointstate,specvalidate)!: read a REST read's reply in the rulebook's order of checks (MAG-5254) ([#924]) [`8f820e48`]
  - on a REST read, a 401, 402 or 403 is decided by its status whatever its body; a bare 409 and every other 4xx outside the status table are retried on another provider; on a path the spec does not list, a 404, 405 or 501 ends the read after one provider and any other reply asks another; a reply no row reads is no longer counted against the provider's availability; a REST read, a url's REST checks included, follows a redirect only to its configured url's own site (a read of another method than GET or HEAD a 307 or 308 only) and a write follows its own site's 307 or 308 only, and a redirect not followed is answered with the router's own 502; router-identified-node-error appears on a JSON object or array only and never on a 401, 402 or 403; a chain that declares plain_text in its spec, an empty list included, reads its REST reads' non-JSON 2xx as a provider fault, and a plain_text entry must be "VERB name"; a read's 407, 426 and 451 are NODE_UNRECOGNIZED_ERROR (they were NODE_ACCESS_DENIED), so smartrouter_errors_total stops counting them as NODE_ACCESS_DENIED and on an unlisted path they ask another provider; a 3xx that is not a followed redirect (a 300 with no Location, a 304) or a 1xx gets the router's own 502 (NODE_URL_REFUSED) and a score failure, where the client used to get it as it came; and the router's own unclear-write reply (every copy of a write answered a 502, a 504 or an unlisted 5xx) no longer carries router-identified-node-error, since it is the router's reply, not a node's.
- fix(chainlib,rpcsmartrouter)!: answer a REST request the router refuses or cannot serve with the router's error object, and a method the path does not serve with 405 (MAG-5255, MAG-3525) ([#919]) [`3915396a`]
  - on REST, every reply the router writes itself is Part I's envelope, `{"error":{"code":"<router error>","message":"<one sentence>","data":{"router_error":…,"guid":…}}}`, with Router-Guid, not a string or a JSON document inside a string. A method the spec has no collection for gets 405 with Allow, the methods its path is served with (PUT and PATCH were 501, DELETE 204 with nothing done, a method the web framework does not know a plain-text 400); a HEAD of a path the spec serves with GET is served as that GET without its body (was 501); any method on a path no method is served on, a switched-off api, a path that cannot be read, a single cross-validation header or a bad value, and a router-providers-block that excludes every provider that could serve the request get 400 REQUEST_REFUSED (501 or 500); a body over the size limit and a header block over the read buffer get 400 (413, 431); no provider to serve the request, when no provider was asked, and cross-validation that cannot be staffed get 503 NO_PROVIDERS (500), and once a provider was asked the same causes get 502 NO_PROVIDER_ANSWER; a relay with nothing to forward, or whose provider connection broke in a way no row classifies, gets 502 NO_PROVIDER_ANSWER, and one whose budget ran out 504 (500); a no-answer reply in masked mode keeps its 502 or 504 and its router error instead of becoming a masked 500; on a spec with no enabled REST collection every method gets 400 REQUEST_REFUSED (501); a failed relay whose result carries a provider's status gets 502 NO_PROVIDER_ANSWER instead of that status, and ROUTER_FAULT is always 500; a write whose outcome is unknown gets 500 OUTCOME_UNKNOWN with Part I's sentence instead of "transaction status unclear: <reason>"; a method other than GET and HEAD on /favicon.ico gets 405 with Allow: GET, HEAD (the favicon route's bare 405). relay_end's status on a failed REST request is the status the client got (it was the relay result's: 0 for a refusal, 500 beside unstaffable cross-validation). A REST request refused for its method or its path is counted in smartrouter_errors_total as USER_INVALID_REQUEST, source client (it was NODE_ENDPOINT_NOT_FOUND). A HEAD where the spec has no GET collection, or where the path's GET is a write, gets 405 (501). A DELETE is relayed where the spec has a DELETE collection (204 with nothing done; no bundled spec has one). OPTIONS on /favicon.ico gets the CORS preflight's 204 with the CORS headers (the favicon route's 200 with Allow: GET, HEAD, OPTIONS and no CORS headers). Every reply the web framework writes itself (a size limit, an unknown method, any framework error) carries the listener's CORS headers (none). relay_end's error_code for a router-providers-block that excludes every provider that could serve the request is USER_INVALID_REQUEST (PROTOCOL_NO_PROVIDERS). A spec with no enabled REST collection is no longer counted as NODE_ENDPOINT_NOT_FOUND.
- build!: the router image carries no lava-specs; the spec version is chosen at deploy time (MAG-6194) ([#958]) [`763fb2eb`]
  - an image run with no --use-static-spec refuses to start, where v1.8.0 boots on its bundled specs, and a spec source that cannot be loaded at boot stops the router, where v1.8.0 falls back to its bundled specs.
- fix(rpcsmartrouter,chainlib,routersession)!: state a REST write's outcome when no copy served it, with the router's reply for an unknown or unsent write (MAG-5256) ([#925]) [`30181302`]
  - on REST, a write whose outcome is unknown gets HTTP 500 with OUTCOME_UNKNOWN in Part I's envelope, Part I's sentence and Router-Write-Outcome: unknown, where it got "transaction status unclear: <reason> ...". A write every copy answered with a 5xx, a 429, a bare 404, 405, 409 or 410, a 3xx or an HTML 2xx gets that reply instead of a node's reply, and so does a bare caller status (a 400) beside a copy that may have run, and so does the node's refusal under a 2xx beside such a copy, and so does a 401, 402 or 403 beside such a copy. A write every copy refused with 401, 402 or 403 gains Router-Write-Outcome: rejected. A write that was not sent gets the router's reply that says so, under its router error's status, with Router-Write-Outcome: not_sent. On every interface, the router's own reply to a write no longer carries the node's Content-Type or Retry-After. On REST, JSON-RPC, Tendermint RPC and GraphQL, a write whose copies were redirected to a target that refused the connection gets OUTCOME_UNKNOWN, where it got the not-sent reply, and so does one whose copies were redirected by a 301, 302 or 303 to a target that answered, where it got the target's refusal, the target's reply or the target's acceptance.
- fix(common,rpcsmartrouter): a node url whose path ends in an internal path serves it as it stands, a query or trailing slash after it included (MAG-5259) ([#968]) [`db9dd981`]
  - a node url that declares no internal-path, and whose path ends in an internal path of its chain's spec followed by a query or a trailing slash, is now dialed as configured for that path, where the router asked for the path a second time; a node url whose query, not its path, ends in an internal path now derives that path's url. For such a url the config_effective event's derived urls change and its per-url series move: the doubled url's series end, the configured url carries that path's series (on a spec with a root collection, its internal_path label changes from "" to the path), and a url derived from a query that spelled the path starts series of its own.
- fix(common,chainlib)!: send a client's encoded slash to the node as the client wrote it, and read the path both ways (MAG-5259) ([#976]) [`1927378c`]
  - a client's REST or Tendermint RPC URI path reaches the node with its escapes as the client wrote them, "%2F" (either case) included, where the router decoded it and encoded it afresh: ".../denoms_metadata/ibc%2FX" is no longer sent as ".../ibc/X", nor "/a%41b" as "/aAb". A path with dot segments, a path that starts with an encoded slash, and a path net/http cannot send as written still go decoded, an inner "%2F" included. A REST path holding "%2F" that a node keeping "%2F" inside its segment reads as a switched-off api is refused as that api, with the router's 400 REQUEST_REFUSED, where it was relayed (".../supply/ibc%2FX" on COSMOSHUB). One that such a node reads as a write, where the decoded path is a read, is handled as that write.
- fix(common,relaycore,chainlib,rpcsmartrouter)!: ask one more provider about every not-found row, read Solana's -32009 as one, and refuse a subscription method over HTTP (MAG-5279) ([#953]) [`3d7ce263`]
  - a Solana read answered with -32009 goes on to one more provider that answers, and the client gets that provider's data or, when it has none either, the node's -32009. Before, the first provider's reply was the answer, except inside a JSON-RPC 5xx, where every provider was asked. With batch retries switched on (--disable-batch-request-retry=false), a batch every element of which answers a not-found (Solana's -32009, bitcoind's -5 transaction or block not-found) goes on to one more provider that answers; before, a Solana one was forwarded at once and a bitcoind one failed over to every provider. A Solana batch with another failed element beside its -32009 now fails over to every provider; before, it was forwarded at once. CHAIN_SOLANA_MISSING_LONG_TERM is now retryable, data scope, class C3 reason not_found. On JSON-RPC and Tendermint RPC over HTTP, a subscription method, or a batch that holds one, now gets HTTP 400 REQUEST_REFUSED and no provider is called; before, it was relayed. chainlib.NewSolanaNonRetryableError and chainlib.IsSolanaNonRetryableError are removed.
- fix(chainlib,rpcsmartrouter,common)!: answer a JSON-RPC or Tendermint RPC request the router refuses or cannot serve with its own code, status and the caller's id (MAG-5247) ([#955]) [`cde8579f`]
  - the router's own JSON-RPC and Tendermint RPC replies, over HTTP and in WebSocket frames, change code (-32000/555 to -32090..-32096; the router's own -32601 is gone), status (refusals 500/429 to 400, a parse error 200 to 400 under id null, no provider 500 to 503), error.data (router_error_code and router_error_name give way to router_error) and wording (a no-answer reply no longer names its cause). A request that names no method is refused with 400 instead of relayed. A Tendermint GET's {"error": "<text>"} body becomes a JSON-RPC error object under id -1.
- fix(rpcsmartrouter,chainlib,relaycore,common)!: refuse cross-validation only the caller's own headers make impossible with 400 REQUEST_REFUSED (MAG-6223) ([#1004]) [`4c127812`]
  - cross-validation that only the caller's own router-cross-validation-* headers make impossible is refused with HTTP 400 REQUEST_REFUSED (INVALID_ARGUMENT on gRPC) instead of the no-provider 5xx (UNAVAILABLE on gRPC); a client that retried it must lower its headers or name more groups instead.
- fix(common)!: a REST body that names a missing route or a disallowed method is read by its status (MAG-5840) ([#994]) [`4df21882`]
  - a REST reply whose body names a missing route or a disallowed method is classified by its HTTP status. A 400, 413, 422 or another status the table files as the caller's now ends the request with the node's reply instead of going to another provider. A 408 and every 5xx but 501 count against the endpoint. A REST write whose every copy answered a JSON 500 with such a body gets the router's OUTCOME_UNKNOWN (HTTP 500) instead of the node's reply.
- fix(common)!: read the EVM node software's transaction words only on a chain that serves EVM JSON-RPC (MAG-5854) ([#1001]) [`0e74be23`]
  - on a chain that does not serve EVM JSON-RPC, a JSON-RPC or Tendermint RPC error in one of these wordings no longer gets the EVM verdict (CHAIN_NONCE_TOO_LOW, CHAIN_GAS_TOO_LOW and the rest), which ended the request on the first node. Under a 2xx it is UNKNOWN_ERROR, retried on another provider and not blamed. Under any other status, the status decides.
- fix(chainlib)!: an HTTP request pinned to a provider the router cannot use is answered with the router's sentence alone (MAG-6116) ([#997]) [`508fffbc`]
  - on GraphQL, a failure the router states in a sentence of its own (a pin it cannot use, a cross-validation it cannot staff, an empty pool) carries that sentence alone instead of the router's full error text. A masked build now carries that sentence, where its reply carried no text before.
- fix(routersession)!: a gRPC call cut off by HTTP/2 ENHANCE_YOUR_CALM may have reached the node, so a write cut off this way is unclear (MAG-5865) ([#993]) [`ea03e50f`]
  - on gRPC, a call every provider cut off with an HTTP/2 ENHANCE_YOUR_CALM no longer gets grpc-go's RESOURCE_EXHAUSTED or UNAVAILABLE and its text. A write gets UNKNOWN with OUTCOME_UNKNOWN, and a read gets UNAVAILABLE with NO_PROVIDER_ANSWER. relay_end reads write_unknown or no_answer, with NODE_HTTP2_RATE_LIMITED on the attempts.
- fix(rpcsmartrouter,chainlib)!: end a subscription whose url left rotation and stayed out for the head-stall grace, so its clients subscribe again elsewhere (MAG-5868) ([#1008]) [`3f74f493`]
  - a WebSocket client whose subscription is on a url that left rotation, and stayed out for the head-stall grace while another url could take it, has its connection closed with 1013, and a gRPC client's stream ends with UNAVAILABLE; a WebSocket write subscription gets its final outcome-unknown frame instead and is never sent again. subscription_end is schema 2, with the end_reason left_rotation, and connection_end is schema 2, with the close_reason subscription_left_rotation; every other field and value is as in schema 1.
- feat(chainlib,endpointstate,chaintracker,rpcsmartrouter)!: a node url's methods list keeps the router's own checks and head polls off it too, where another url of its provider runs them (MAG-5861) ([#1007]) [`c1d08fca`]
  - a node url whose `methods` list leaves out the method the head is read with (eth_blockNumber on an EVM chain, the head request of a custom-head chain), in a provider entry with another url that is tracked, no longer gets a chain tracker of its own. It has no `rpc_endpoint_url_latest_block` series, its `rpc_endpoint_url_block_tracking` reads 0 instead of 1, and /debug/endpoint-state shows it as not_tracked_by_design. The provider's head comes from the tracked url. A url with no such sibling is polled as before.
- fix(common,chainlib,rpcsmartrouter)!: a node url baked to one internal path serves the spec's other paths beside it, not under it (MAG-6275) ([#987]) [`26ac88ef`]
  - a node url that declares no internal-path, and whose path ends in one of its chain's internal paths, is now dialed for each of the spec's other paths with that path in place of the one it ends in. Before, the router joined the other path under it. For such a url the config_effective event's derived urls change and its per-url series move: the doubled url's series end, and the swapped url starts series of its own. The provider can now serve those paths, which every check refused before. A url pinned to an internal-path is dialed as written, as before. A pinned url equal in full to a swapped one is merged with it, and one that differs in its key, timeout or add-ons is dialed beside it. So a config that pinned the other path's url next to an unpinned one can drop the pinned url.
- fix(common,chainlib,relaycore,routersession,rpcsmartrouter,metrics)!: read a JSON-RPC reply in the chapter's order, so only a provider's own fault blames it (MAG-5248) ([#956]) [`4240eea0`]
  - a JSON-RPC or Tendermint RPC provider url that redirects stops serving: its redirect is no longer followed, and when every provider redirects the client gets a node's 3xx without its Location header. A node's -32700 and -32600, a bare 4xx, an unknown error and a vendor's rate-limit wording are asked of another provider. Verdict names change in relay_end and smartrouter_errors_total: NODE_SERVER_ERROR becomes NODE_UNRECOGNIZED_ERROR; a node's -32700 is NODE_PARSE_ERROR (2027) and its -32600 NODE_REFUSED_REQUEST (2026), where they were USER_PARSE_ERROR and USER_INVALID_REQUEST (the USER_ names stay for the caller's own faults: the router's refusals, a batch element a node answers under id null, and other interfaces); and 2028 NODE_MALFORMED_REPLY is new. --batch-node-error-on-any defaults to true: a read batch with a failed element is a node error read by its worst element, carries router-identified-node-error and is never cached; a rate-limit element pauses its provider, and a provider-fault element counts toward --bench-after, held when it carries the node's error object. --batch-node-error-on-any=false restores the old reading, except for a batch reply whose element count or ids are not the batch's: that is NODE_MALFORMED_REPLY either way, and a read so answered is served as the node's reply with router-identified-node-error, never cached, and counted toward --bench-after, held when it carries the node's error object (main served a short array of results as an answer). An abci_query whose response code is not 0 no longer carries router-identified-node-error.
- feat(metrics,relaycore,rpcsmartrouter,common)!: count each client request once on smartrouter_requests_outcome_total by Part I R-D's closed list, and keep the caller's mistakes off node errors (MAG-5250) ([#954]) [`8bc99b8f`]
  - smartrouter_node_errors_total and GET /debug/relay-errors no longer count a caller's mistake (C2). A C2 inside a JSON-RPC 5xx now counts in rpc_endpoint_total_relays_serviced and smartrouter_requests_success_total, not in rpc_endpoint_total_errored and smartrouter_requests_failed_total. On every family, an unlisted method's label is cut to 64 bytes with control characters escaped (REST paths excepted), and an unlisted element of a batch label is shaped as it is alone, so those series change their method value. On TRX, "id must be legal block hash." reads CHAIN_TRON_BLOCK_HASH_NOT_HELD (3380), not NODE_UNRECOGNIZED_ERROR (2020), in smartrouter_errors_total, relay_end and the classified-error log line.
- fix(chainlib,common,rpcsmartrouter,holdoff)!: flag a batch with a failed element and keep it out of the cache, and count the 429s that arrive during a hold-off (MAG-5061) ([#952]) [`11923742`]
  - a 2xx JSON-RPC or Tendermint RPC batch reply with an element that is not an answer carries router-identified-node-error: true and is never cached under either value of --batch-node-error-on-any. This adds the header to a write batch with one send accepted and one refused, and to a read batch with a failed element beside an answer under --batch-node-error-on-any=false. A Tendermint abci_query application error is an answer: a batch whose failed elements are all such errors gets no header and is not cached. A cached batch with a failed element, or with an element count that differs from the request's, is passed over on both cache tiers, and a batch that holds a notification is no longer cached. A 429 that arrives during its provider's escalation no longer gives its URL a strike or a hold-off of its own; only its Retry-After can still hold the URL. A rate-limit refusal that arrives while its endpoint is already paused is counted as smartrouter_rate_limit_holdoffs_total{event="suppressed"}, a new event value.
- fix(chainlib)!: a REST reply whose node names no Content-Type is labelled by its body, not as application/json (MAG-6399) ([#1022]) [`f3f31866`]
  - on REST, a reply whose node sent no Content-Type no longer always carries application/json. A body that is not valid JSON carries text/plain; charset=utf-8 when it is valid UTF-8 and application/octet-stream when it is not, and an empty body carries no Content-Type. A failed relay's reply with no Content-Type from the node carries application/json when its body is valid JSON and application/octet-stream when it is not UTF-8, where both carried text/plain; charset=utf-8. A reply whose node sent a Content-Type header with no value carries the type of its body, where it carried text/plain; charset=utf-8. A valid JSON body on a relay that succeeded, and every reply whose node names a Content-Type, are unchanged, as are JSON-RPC, Tendermint RPC and GraphQL.
- fix(rpcsmartrouter)!: refuse a batch that holds a write and takes an add-on unless every write in it needs that add-on (MAG-6398) ([#1020]) [`3f75d715`]
  - a JSON-RPC or Tendermint RPC batch that holds a write needing an add-on and a write that does not need it is refused with REQUEST_REFUSED (-32090) and Router-Write-Outcome: not_sent; send each write in its own request.

#### Dependency updates
- chore(deps): bump the opentelemetry group with 7 updates ([#970]) [`3d97aa50`]
- chore(deps): bump github.com/tidwall/gjson from 1.20.7 to 1.21.3 ([#971]) [`bb0f4fd5`]
- chore(deps): bump github.com/valyala/fasthttp from 1.80.0 to 1.82.0 ([#972]) [`4f6e7046`]
- chore(deps): bump github.com/tidwall/sjson from 1.2.11 to 1.2.12 ([#973]) [`927e85ed`]
- chore(deps): bump github.com/ethereum/go-ethereum ([#974]) [`f8053a31`]

#### New Features
- feat(spec,specvalidate): the generated row tests, and one method for what a section takes from its parents (MAG-5847) ([#935]) [`6419d9ce`]
- feat(metrics,routersession,chainlib,endpointstate,rpcsmartrouter): count the router's own upstream requests by operation and outcome, and the gRPC request blocks it could not read (MAG-4563) ([#943]) [`dc38f8cc`]
- feat(rpcsmartrouter): name a REST write's transaction hash from its reply, or by its chain's formula (MAG-5257) ([#917]) [`9a345d06`]
- feat(specvalidate): a Substrate row may cite polkadot-sdk and substrate-api-sidecar (MAG-6217) ([#963]) [`f855398c`]
- feat(specvalidate): Stellar, Tezos and Cardano rows may cite stellar-horizon, tezos-mirror and cardano-ledger (MAG-6263) ([#967]) [`2522d6b4`]
- feat(rpcsmartrouter,routersession): a request header that limits cross-validation to named provider groups, and an epoch change during selection no longer drops the providers a request left out (MAG-6214) ([#980]) [`f275632e`]
- feat(rpcsmartrouter,relaycore): relay_end gives each answer of a cross-validated round its hash, and the agreement-threshold line names its request (MAG-5347) ([#986]) [`a792f24d`]
- feat(chainlib,endpointstate,chaintracker,rpcsmartrouter)!: a node url's methods list keeps the router's own checks and head polls off it too, where another url of its provider runs them (MAG-5861) ([#1007]) [`c1d08fca`]
- feat(rpcsmartrouter): name a REST write's transaction hash from the request on Bitcoin, Bitcoin Cash, Tron's JSON broadcast, every Sidecar submit, Celestia and Stellar's v0 envelope (MAG-6229) ([#1011]) [`c84207e5`]
- feat(specvalidate): error rows may cite the EVM, Quai, Tron, Avalanche, Filecoin, Stellar RPC, Aptos, EOS and MultiversX node software (MAG-6397) ([#1012]) [`5d05900d`]
- feat(specvalidate): error rows may cite the Flow EVM, Aleo, Linea, WEMIX, Stacks, Flare, X Layer and Berachain node software (MAG-5904) ([#1028]) [`5f47b3d5`]
- feat(metrics,relaycore,rpcsmartrouter,common)!: count each client request once on smartrouter_requests_outcome_total by Part I R-D's closed list, and keep the caller's mistakes off node errors (MAG-5250) ([#954]) [`8bc99b8f`]
- feat(rpcsmartrouter,routersession,metrics): probe a url that refuses the router and take it out of rotation when the probe is refused too (MAG-6269) ([#1010]) [`e948807f`]

#### Bug fixes
- fix(chainlib): read an XRP error inside a JSON-RPC batch element as a node error (MAG-5049) ([#927]) [`976555da`]
- fix(common)!: the error reply names no host that Go writes on its own (MAG-6084) ([#928]) [`6e4cc661`]
- fix(common,chainlib,rpcsmartrouter)!: read a failed CosmWasm smart query on gRPC and REST as the contract's answer, not the node's (MAG-5858) ([#912]) [`9d59c18b`]
- fix(chainlib,common,relaycore,routersession,rpcsmartrouter)!: answer a failed gRPC call with the router's sentence for its kind of failure (MAG-5837) ([#940]) [`57e403ac`]
- fix(cache,routersession,performance,metrics)!: a pod trusts a sticky claim for as long as the registry holds it, and claimed counts only the writes that made one (MAG-4128) ([#946]) [`570ac1ca`]
- fix(common)!: read nodeos's unknown block by its whole message, and CometBFT's answer to a query it could not read by its rows (MAG-5860) ([#936]) [`2b4b45c5`]
- fix(chainlib,rpcsmartrouter,common)!: answer each read of a batch holding a write with a compact error, and read the batch's writes and ids when it is parsed (MAG-5939) ([#937]) [`11cebbc3`]
- fix(rpcsmartrouter)!: an EVM send a node already holds is accepted, ahead of every other copy (MAG-5242) ([#950]) [`5ef7071b`]
- fix(routersession): mask a gRPC node error's message as the node wrote it (MAG-5941) ([#938]) [`d5e47822`]
- fix(utils): read a url's escaped quoted query value whole, and take its scheme only from its start (MAG-5838) ([#939]) [`06a5abae`]
- fix(common)!: stop blaming the endpoint for geth's refusals of the transaction itself (MAG-5268) ([#945]) [`b7fc4158`]
- fix(rpcsmartrouter,common,routersession)!: bound how long a write waits for a silent node (MAG-4067) ([#922]) [`e8394491`]
- fix(rpcsmartrouter,routersession,common,metrics)!: spread full provider verification independently of epochs (MAG-2887) ([#897]) [`5ce86368`]
- fix(rpcsmartrouter): each provider's verification retry starts at its due time, whatever another provider's retry on the chain is doing (MAG-5727) ([#951]) [`6798bfd7`]
- fix(chainlib,common,rpcsmartrouter)!: give each gRPC reply the router writes itself the status of its router error, and name that error in a Router-Error trailer and an ErrorInfo detail (MAG-5131) ([#944]) [`0182ff3c`]
- fix(rpcsmartrouter): /debug/verification shows a dark chain's cadence: when its next dark pass starts, and how many have started since it went dark (MAG-5728) ([#959]) [`0790ebb2`]
- fix(metrics,chainlib,rpcsmartrouter): keep no segment of 16 or more characters of an unmatched REST path in a method label, unless the spec names it (MAG-5258) ([#920]) [`5e75f917`]
- fix(common,chainlib,rpcsmartrouter)!: send the node url's path as the JSON-RPC sender does, for relays and checks alike, and collapse an encoded leading slash (MAG-5259) ([#921]) [`a69541d5`]
- fix(common,chainlib,relaycore,relaypolicy,routersession,rpcsmartrouter,endpointstate,specvalidate)!: read a REST read's reply in the rulebook's order of checks (MAG-5254) ([#924]) [`8f820e48`]
- fix(rpcsmartrouter): read the retry intervals once per schedule, so the retry loop no longer races a test that sets them back (MAG-6224) ([#964]) [`a096f510`]
- fix(chainlib,rpcsmartrouter): /debug/verification names a retried check's failure as the gauge does: failedAs latest-block for a check the head read failed (MAG-5729) ([#960]) [`a88b8765`]
- fix(rpcsmartrouter): a provider refused only for its configuration is not retried on a backoff; the full pass still re-checks it (MAG-5730) ([#961]) [`5ca8a17c`]
- fix(chainlib,rpcsmartrouter): verification logs say what happened: no ERROR line per undefined add-on, and "refusing node url" only once a refusal takes effect (MAG-5731) ([#962]) [`37f0c497`]
- fix(chainlib,rpcsmartrouter)!: answer a REST request the router refuses or cannot serve with the router's error object, and a method the path does not serve with 405 (MAG-5255, MAG-3525) ([#919]) [`3915396a`]
- fix(rpcsmartrouter,chainlib,routersession)!: state a REST write's outcome when no copy served it, with the router's reply for an unknown or unsent write (MAG-5256) ([#925]) [`30181302`]
- fix(common,rpcsmartrouter): a node url whose path ends in an internal path serves it as it stands, a query or trailing slash after it included (MAG-5259) ([#968]) [`db9dd981`]
- fix(routersession): ask a node's gRPC reflection one unlisted name at a time, and not at all for one reflection-timeout after it says it serves none (MAG-5834) ([#915]) [`97548f37`]
- fix(chainlib): find a body's signed bytes for a log line in one pass, not by a 67-copy regular expression (MAG-6268) ([#969]) [`80cda0b6`]
- fix(chainlib,relaycore,relaypolicy,routersession,rpcsmartrouter): count a JSON-RPC, Tendermint RPC or REST read's node error document toward --bench-after only once another provider answers the same request (MAG-5867) ([#914]) [`c6a6072b`]
- fix(chainlib): the chain router takes a node url whose path ends in an internal path as that path's endpoint, as the router's endpoint list does (MAG-5259) ([#975]) [`ec8339e9`]
- fix(common,chainlib)!: send a client's encoded slash to the node as the client wrote it, and read the path both ways (MAG-5259) ([#976]) [`1927378c`]
- fix(chainlib,rpcsmartrouter): a REST write's empty or plain-text 2xx follows the chain's plain_text opt-in (MAG-6260) ([#977]) [`fc4c8666`]
- fix(rpcsmartrouter): a REST write's or broadcast's redirect strike counts at once, and relay_end names the redirect that left a write open (MAG-6236) ([#965]) [`2745a1c1`]
- fix(common,keeper): ALGORANDIDX and MULTIVERSXAPI take their node's chain family, and MULTIVERSXAPI's POST /batch joins the write-method table (MAG-6304) ([#983]) [`5ed02cc4`]
- fix(common,relaycore,chainlib,rpcsmartrouter)!: ask one more provider about every not-found row, read Solana's -32009 as one, and refuse a subscription method over HTTP (MAG-5279) ([#953]) [`3d7ce263`]
- fix(rpcsmartrouter): serve a client at once from a displaced subscription and open the replacement in the background (MAG-5405) ([#830]) [`7665ae00`]
- fix(chainlib,rpcsmartrouter,common)!: answer a JSON-RPC or Tendermint RPC request the router refuses or cannot serve with its own code, status and the caller's id (MAG-5247) ([#955]) [`cde8579f`]
- fix(rpcsmartrouter,chainlib,relaycore,common)!: refuse cross-validation only the caller's own headers make impossible with 400 REQUEST_REFUSED (MAG-6223) ([#1004]) [`4c127812`]
- fix(rpcsmartrouter,chainlib): parse a gRPC reply's block on a copy of the request's message, not the message every provider shares (MAG-5680) ([#990]) [`b0b27eba`]
- fix(chainlib): a spec header declared with capital letters is forwarded to the node (MAG-6299) ([#985]) [`af47bedb`]
- fix(routersession): a write with a copy on a provider in rotation sends none to a primary out of rotation (MAG-6080) ([#996]) [`58bd8804`]
- fix(common,chainlib,chaintracker): the router's own head read takes a server's HTTP/2 ENHANCE_YOUR_CALM as a rate limit (MAG-5866) ([#989]) [`1a97ff8c`]
- fix(chainlib): take a REST write's values and an opaque body's pieces out of a log line in one pass, not one search each (MAG-6270) ([#1000]) [`aabdda25`]
- fix(rpcsmartrouter,chainlib): a gRPC stream the node ends with a refusal brings the node's trailers back, as a unary call's error does (MAG-5853) ([#992]) [`85f45abb`]
- fix(utils,common): mask a configured credential in its base64 forms, and a url's user:password pair (MAG-5940) ([#998]) [`18c7c365`]
- fix(common)!: a REST body that names a missing route or a disallowed method is read by its status (MAG-5840) ([#994]) [`4df21882`]
- fix(common)!: read the EVM node software's transaction words only on a chain that serves EVM JSON-RPC (MAG-5854) ([#1001]) [`0e74be23`]
- fix(chainlib)!: an HTTP request pinned to a provider the router cannot use is answered with the router's sentence alone (MAG-6116) ([#997]) [`508fffbc`]
- fix(routersession)!: a gRPC call cut off by HTTP/2 ENHANCE_YOUR_CALM may have reached the node, so a write cut off this way is unclear (MAG-5865) ([#993]) [`ea03e50f`]
- fix(rpcsmartrouter): a gRPC subscription whose stream the node ends before its first message moves to the next node (MAG-5849) ([#999]) [`04da6419`]
- fix(rpcsmartrouter,chainlib)!: end a subscription whose url left rotation and stayed out for the head-stall grace, so its clients subscribe again elsewhere (MAG-5868) ([#1008]) [`3f74f493`]
- fix(rpcsmartrouter): relay_end records a request the router refused before asking an upstream under the router's verdict, never as a connection fault (MAG-5835) ([#1002]) [`a2681efc`]
- fix(common,relaycore,rpcsmartrouter): a read that ends on a not-found answer applies the strikes held for its other providers (MAG-6332) ([#1003]) [`d80b7033`]
- fix(common,chainlib,rpcsmartrouter)!: a node url baked to one internal path serves the spec's other paths beside it, not under it (MAG-6275) ([#987]) [`26ac88ef`]
- fix(rpcsmartrouter): subscriptions to XRP Ledger streams alone share one upstream connection for each set of streams (MAG-5874) ([#1009]) [`a597b13f`]
- fix(rpcsmartrouter): a node url's methods list restricts subscriptions as it restricts relays (MAG-5678) ([#991]) [`9804dc60`]
- fix(keeper,rpcsmartrouter,common): the write-method table covers lava-specs main's new writes, COSMOSSDK53/54 name their REST broadcast's hash, and Polkadot Asset Hub's rows are declared (MAG-6409) ([#1014]) [`85bcb125`]
- fix(common,relaycore): a blob send's insufficient funds may have run (MAG-5268) ([#1013]) [`59f23365`]
- fix(chainlib): decode a request body once, within the body limit (MAG-6421) ([#1018]) [`808bdb28`]
- fix(common): a request quoted in a Solana or bitcoind error no longer reads as a not-found (MAG-6412) ([#1019]) [`2f5e00ac`]
- fix(common,chainlib,relaycore,routersession,rpcsmartrouter,metrics)!: read a JSON-RPC reply in the chapter's order, so only a provider's own fault blames it (MAG-5248) ([#956]) [`4240eea0`]
- fix(chainlib,common,rpcsmartrouter,holdoff)!: flag a batch with a failed element and keep it out of the cache, and count the 429s that arrive during a hold-off (MAG-5061) ([#952]) [`11923742`]
- fix(chainlib)!: a REST reply whose node names no Content-Type is labelled by its body, not as application/json (MAG-6399) ([#1022]) [`f3f31866`]
- fix(routersession): store a provider's used compute units atomically, as the provider sorts read them (MAG-6381) ([#1017]) [`789df05d`]
- fix(rpcsmartrouter)!: refuse a batch that holds a write and takes an add-on unless every write in it needs that add-on (MAG-6398) ([#1020]) [`3f75d715`]

#### Documentation updates
- docs(prd): rows act from a pinned spec commit, both windows are 7 days, and unmoved families' spec_only stays out of them (MAG-5609) ([#984]) [`a7c65382`]
- docs(prd): every node-software row is in the specs before reads, and the node's documentation admits a row (MAG-4910) ([#995]) [`adc15119`]
- docs(changelog): add the v1.8.1 section (MAG-6450) ([#1034]) [`5a069113`]
- docs(changelog): remove the v1.8.1 section (MAG-6450) ([#1035]) [`8a03d68d`]

#### Build process updates
- build!: the router image carries no lava-specs; the spec version is chosen at deploy time (MAG-6194) ([#958]) [`763fb2eb`]
- ci: give each test binary 30 minutes under the race detector, as protocol/rpcsmartrouter now takes more than 20 (MAG-6261) ([#966]) [`324baabd`]
- build(deps): move to Go 1.26.12 and golang.org/x/net v0.64.0 so govulncheck passes (MAG-6297) ([#981]) [`5818b3af`]

[#1000]: https://github.com/magma-Devs/smart-router/pull/1000
[#1001]: https://github.com/magma-Devs/smart-router/pull/1001
[#1002]: https://github.com/magma-Devs/smart-router/pull/1002
[#1003]: https://github.com/magma-Devs/smart-router/pull/1003
[#1004]: https://github.com/magma-Devs/smart-router/pull/1004
[#1007]: https://github.com/magma-Devs/smart-router/pull/1007
[#1008]: https://github.com/magma-Devs/smart-router/pull/1008
[#1009]: https://github.com/magma-Devs/smart-router/pull/1009
[#1010]: https://github.com/magma-Devs/smart-router/pull/1010
[#1011]: https://github.com/magma-Devs/smart-router/pull/1011
[#1012]: https://github.com/magma-Devs/smart-router/pull/1012
[#1013]: https://github.com/magma-Devs/smart-router/pull/1013
[#1014]: https://github.com/magma-Devs/smart-router/pull/1014
[#1017]: https://github.com/magma-Devs/smart-router/pull/1017
[#1018]: https://github.com/magma-Devs/smart-router/pull/1018
[#1019]: https://github.com/magma-Devs/smart-router/pull/1019
[#1020]: https://github.com/magma-Devs/smart-router/pull/1020
[#1022]: https://github.com/magma-Devs/smart-router/pull/1022
[#1028]: https://github.com/magma-Devs/smart-router/pull/1028
[#1034]: https://github.com/magma-Devs/smart-router/pull/1034
[#1035]: https://github.com/magma-Devs/smart-router/pull/1035
[#830]: https://github.com/magma-Devs/smart-router/pull/830
[#897]: https://github.com/magma-Devs/smart-router/pull/897
[#912]: https://github.com/magma-Devs/smart-router/pull/912
[#914]: https://github.com/magma-Devs/smart-router/pull/914
[#915]: https://github.com/magma-Devs/smart-router/pull/915
[#917]: https://github.com/magma-Devs/smart-router/pull/917
[#919]: https://github.com/magma-Devs/smart-router/pull/919
[#920]: https://github.com/magma-Devs/smart-router/pull/920
[#921]: https://github.com/magma-Devs/smart-router/pull/921
[#922]: https://github.com/magma-Devs/smart-router/pull/922
[#924]: https://github.com/magma-Devs/smart-router/pull/924
[#925]: https://github.com/magma-Devs/smart-router/pull/925
[#927]: https://github.com/magma-Devs/smart-router/pull/927
[#928]: https://github.com/magma-Devs/smart-router/pull/928
[#935]: https://github.com/magma-Devs/smart-router/pull/935
[#936]: https://github.com/magma-Devs/smart-router/pull/936
[#937]: https://github.com/magma-Devs/smart-router/pull/937
[#938]: https://github.com/magma-Devs/smart-router/pull/938
[#939]: https://github.com/magma-Devs/smart-router/pull/939
[#940]: https://github.com/magma-Devs/smart-router/pull/940
[#943]: https://github.com/magma-Devs/smart-router/pull/943
[#944]: https://github.com/magma-Devs/smart-router/pull/944
[#945]: https://github.com/magma-Devs/smart-router/pull/945
[#946]: https://github.com/magma-Devs/smart-router/pull/946
[#950]: https://github.com/magma-Devs/smart-router/pull/950
[#951]: https://github.com/magma-Devs/smart-router/pull/951
[#952]: https://github.com/magma-Devs/smart-router/pull/952
[#953]: https://github.com/magma-Devs/smart-router/pull/953
[#954]: https://github.com/magma-Devs/smart-router/pull/954
[#955]: https://github.com/magma-Devs/smart-router/pull/955
[#956]: https://github.com/magma-Devs/smart-router/pull/956
[#958]: https://github.com/magma-Devs/smart-router/pull/958
[#959]: https://github.com/magma-Devs/smart-router/pull/959
[#960]: https://github.com/magma-Devs/smart-router/pull/960
[#961]: https://github.com/magma-Devs/smart-router/pull/961
[#962]: https://github.com/magma-Devs/smart-router/pull/962
[#963]: https://github.com/magma-Devs/smart-router/pull/963
[#964]: https://github.com/magma-Devs/smart-router/pull/964
[#965]: https://github.com/magma-Devs/smart-router/pull/965
[#966]: https://github.com/magma-Devs/smart-router/pull/966
[#967]: https://github.com/magma-Devs/smart-router/pull/967
[#968]: https://github.com/magma-Devs/smart-router/pull/968
[#969]: https://github.com/magma-Devs/smart-router/pull/969
[#970]: https://github.com/magma-Devs/smart-router/pull/970
[#971]: https://github.com/magma-Devs/smart-router/pull/971
[#972]: https://github.com/magma-Devs/smart-router/pull/972
[#973]: https://github.com/magma-Devs/smart-router/pull/973
[#974]: https://github.com/magma-Devs/smart-router/pull/974
[#975]: https://github.com/magma-Devs/smart-router/pull/975
[#976]: https://github.com/magma-Devs/smart-router/pull/976
[#977]: https://github.com/magma-Devs/smart-router/pull/977
[#980]: https://github.com/magma-Devs/smart-router/pull/980
[#981]: https://github.com/magma-Devs/smart-router/pull/981
[#983]: https://github.com/magma-Devs/smart-router/pull/983
[#984]: https://github.com/magma-Devs/smart-router/pull/984
[#985]: https://github.com/magma-Devs/smart-router/pull/985
[#986]: https://github.com/magma-Devs/smart-router/pull/986
[#987]: https://github.com/magma-Devs/smart-router/pull/987
[#989]: https://github.com/magma-Devs/smart-router/pull/989
[#990]: https://github.com/magma-Devs/smart-router/pull/990
[#991]: https://github.com/magma-Devs/smart-router/pull/991
[#992]: https://github.com/magma-Devs/smart-router/pull/992
[#993]: https://github.com/magma-Devs/smart-router/pull/993
[#994]: https://github.com/magma-Devs/smart-router/pull/994
[#995]: https://github.com/magma-Devs/smart-router/pull/995
[#996]: https://github.com/magma-Devs/smart-router/pull/996
[#997]: https://github.com/magma-Devs/smart-router/pull/997
[#998]: https://github.com/magma-Devs/smart-router/pull/998
[#999]: https://github.com/magma-Devs/smart-router/pull/999
[`0182ff3c`]: https://github.com/magma-Devs/smart-router/commit/0182ff3ca26e4cee999d55ab852bc6c63042e16d
[`04da6419`]: https://github.com/magma-Devs/smart-router/commit/04da64190fca7720aa6099f2bcb42c7e43350849
[`06a5abae`]: https://github.com/magma-Devs/smart-router/commit/06a5abae0858bcc0d0a34522b64980028985f8fa
[`0790ebb2`]: https://github.com/magma-Devs/smart-router/commit/0790ebb2b6e487de78c6c1d41dff1277cf39acaa
[`0e74be23`]: https://github.com/magma-Devs/smart-router/commit/0e74be2342932c2cc4b8b8f237e999b4c0f49eca
[`11923742`]: https://github.com/magma-Devs/smart-router/commit/11923742c532d0097c16bbcdc5123a999896f07d
[`11cebbc3`]: https://github.com/magma-Devs/smart-router/commit/11cebbc38cf1ade6675f0b95dd2cd6ce126db1e8
[`18c7c365`]: https://github.com/magma-Devs/smart-router/commit/18c7c365351ef8924d6f1e31b137a48c8003dbb8
[`1927378c`]: https://github.com/magma-Devs/smart-router/commit/1927378c79110c86b01f420eeabeaa8bf1ebad37
[`1a97ff8c`]: https://github.com/magma-Devs/smart-router/commit/1a97ff8ce19ff9abaf427cdbc76b13ed17887dde
[`2522d6b4`]: https://github.com/magma-Devs/smart-router/commit/2522d6b4aec6fcaa9d5d987f91a35c96cffa2051
[`26ac88ef`]: https://github.com/magma-Devs/smart-router/commit/26ac88ef04ade3a2821829ef754665f2956ca684
[`2745a1c1`]: https://github.com/magma-Devs/smart-router/commit/2745a1c121f9bd8eddc42642126bbee6ac14c84c
[`2b4b45c5`]: https://github.com/magma-Devs/smart-router/commit/2b4b45c555cfe79899bd497d9e294ee8d9988868
[`2f5e00ac`]: https://github.com/magma-Devs/smart-router/commit/2f5e00ac7625b95388efd8448be3c3b4aeee2f4b
[`30181302`]: https://github.com/magma-Devs/smart-router/commit/30181302bf5275db67d7e1c8ae15bcb3a1f445f5
[`324baabd`]: https://github.com/magma-Devs/smart-router/commit/324baabd0a51dbf7f741485f9891c093435ea84e
[`37f0c497`]: https://github.com/magma-Devs/smart-router/commit/37f0c497e8dce2133ff9d0912f818328413c45b3
[`3915396a`]: https://github.com/magma-Devs/smart-router/commit/3915396aa0ded8b08b4b88d4c9ec8d7109a91ef2
[`3d7ce263`]: https://github.com/magma-Devs/smart-router/commit/3d7ce263347d657df65a9da6490530d93bbdecac
[`3d97aa50`]: https://github.com/magma-Devs/smart-router/commit/3d97aa50444867ab5d4bb39db109ca0c6ce265f5
[`3f74f493`]: https://github.com/magma-Devs/smart-router/commit/3f74f493ac334938d219f6c672d7ccd633c79b5a
[`3f75d715`]: https://github.com/magma-Devs/smart-router/commit/3f75d715a965a9ca9c2ec918f6a5748b7cdb0523
[`4240eea0`]: https://github.com/magma-Devs/smart-router/commit/4240eea01662221aaae231300025f098d78e5f30
[`4c127812`]: https://github.com/magma-Devs/smart-router/commit/4c127812ab985a8d757ea0d6f4a2ce2dc88e0373
[`4df21882`]: https://github.com/magma-Devs/smart-router/commit/4df218824721db7635932a66af2290c55f99dbed
[`4f6e7046`]: https://github.com/magma-Devs/smart-router/commit/4f6e70462d78b9a9d6b3539ea584f15279f5de2f
[`508fffbc`]: https://github.com/magma-Devs/smart-router/commit/508fffbc28c1ffecbb4fe4d1e5c773a13cf3de10
[`570ac1ca`]: https://github.com/magma-Devs/smart-router/commit/570ac1ca916baf3206b34f0d18333fa29c19617f
[`57e403ac`]: https://github.com/magma-Devs/smart-router/commit/57e403ac7d67a4a47a9af0bb3ac5d7b680e057be
[`5818b3af`]: https://github.com/magma-Devs/smart-router/commit/5818b3afe5556f5c859c20d5d73ed51ace80eb9a
[`58bd8804`]: https://github.com/magma-Devs/smart-router/commit/58bd88046f07b8564ed0d21872148d98c1441a9f
[`59f23365`]: https://github.com/magma-Devs/smart-router/commit/59f233659d85db5f85211a0076430f67fea63107
[`5a069113`]: https://github.com/magma-Devs/smart-router/commit/5a0691130cf929a18f2809dd90268c26fcdb0e00
[`5ca8a17c`]: https://github.com/magma-Devs/smart-router/commit/5ca8a17c7283845cbb9f25f7d9abbffaf5ff2c66
[`5ce86368`]: https://github.com/magma-Devs/smart-router/commit/5ce86368ad68bcc88bb31b549bd0fb930fdcdb60
[`5d05900d`]: https://github.com/magma-Devs/smart-router/commit/5d05900d932a74c324a6e0d26eaf03babb874420
[`5e75f917`]: https://github.com/magma-Devs/smart-router/commit/5e75f91729dd681d874fa1b47ded10d7a158abcf
[`5ed02cc4`]: https://github.com/magma-Devs/smart-router/commit/5ed02cc44e1562e531c520a965bb6d69063a0c07
[`5ef7071b`]: https://github.com/magma-Devs/smart-router/commit/5ef7071b8b3141d2c07e561d7bcfd06585a42b0c
[`5f47b3d5`]: https://github.com/magma-Devs/smart-router/commit/5f47b3d55acde2f3c6fcc0b0a38e855427c292ba
[`6419d9ce`]: https://github.com/magma-Devs/smart-router/commit/6419d9cea3be9fa1a67fe27a88619bd5c4d25f90
[`6798bfd7`]: https://github.com/magma-Devs/smart-router/commit/6798bfd7d5d1c17cf17b9f709baf6c5d76871ab4
[`6e4cc661`]: https://github.com/magma-Devs/smart-router/commit/6e4cc6617bc03f7904f6531383e317fb52026178
[`763fb2eb`]: https://github.com/magma-Devs/smart-router/commit/763fb2eb62d02f55b6e90e61ff140a48483dbc66
[`7665ae00`]: https://github.com/magma-Devs/smart-router/commit/7665ae0027f61022daa74b92152358a6e062d030
[`789df05d`]: https://github.com/magma-Devs/smart-router/commit/789df05d689fbc78764c9f62aa298b4accb7b6b1
[`808bdb28`]: https://github.com/magma-Devs/smart-router/commit/808bdb28baa4be088cbc42aae7e7580aac23ef4c
[`80cda0b6`]: https://github.com/magma-Devs/smart-router/commit/80cda0b672639790b95fb727c1f01b5d35f3dc64
[`85bcb125`]: https://github.com/magma-Devs/smart-router/commit/85bcb125fba06d6ad4c69494b77847ed7105a957
[`85f45abb`]: https://github.com/magma-Devs/smart-router/commit/85f45abb3e54614b5acd474aa182e83bf4adb6cd
[`8a03d68d`]: https://github.com/magma-Devs/smart-router/commit/8a03d68d4cff2eeefda9ff2b835b07f685c85bf8
[`8bc99b8f`]: https://github.com/magma-Devs/smart-router/commit/8bc99b8fe08f8e0336447cfb17233d3cdf1183ee
[`8f820e48`]: https://github.com/magma-Devs/smart-router/commit/8f820e4845587521acdc962e68a9960afff6884e
[`927e85ed`]: https://github.com/magma-Devs/smart-router/commit/927e85ed7f6538d47ae17f9739f507804c929da1
[`97548f37`]: https://github.com/magma-Devs/smart-router/commit/97548f3777af4f203a318fd5094b2d159627bfb2
[`976555da`]: https://github.com/magma-Devs/smart-router/commit/976555da08406ca22b03f60c63f67b0fee1b1eb9
[`9804dc60`]: https://github.com/magma-Devs/smart-router/commit/9804dc60878eb541cc88d166302c2ae915087c6e
[`9a345d06`]: https://github.com/magma-Devs/smart-router/commit/9a345d061a8d6c318d81df7ce4b1bd7d3ad2a2f6
[`9d59c18b`]: https://github.com/magma-Devs/smart-router/commit/9d59c18b696b2fb21e2865d26f14c7d54691e906
[`a096f510`]: https://github.com/magma-Devs/smart-router/commit/a096f5107300667439e8fce2ce7841548abe000f
[`a2681efc`]: https://github.com/magma-Devs/smart-router/commit/a2681efc95cedda5af169eeab01fe905e4e5f4a0
[`a597b13f`]: https://github.com/magma-Devs/smart-router/commit/a597b13fb268c4ef7b8d76eca05389266811e407
[`a69541d5`]: https://github.com/magma-Devs/smart-router/commit/a69541d542cd117fb2871c07ad219e7fb1548eed
[`a792f24d`]: https://github.com/magma-Devs/smart-router/commit/a792f24d7d84c9b36cb06680d9bb84c6287506bb
[`a7c65382`]: https://github.com/magma-Devs/smart-router/commit/a7c653828931a0ef0e75e2a5ecf47b5c82940132
[`a88b8765`]: https://github.com/magma-Devs/smart-router/commit/a88b8765246781d6c5cf9a2fdb9b83fd67a2820c
[`aabdda25`]: https://github.com/magma-Devs/smart-router/commit/aabdda25243b933eb246246a54f2f8c653c6f52c
[`adc15119`]: https://github.com/magma-Devs/smart-router/commit/adc15119dacd6ee4461654d24f16d341dd44a56a
[`af47bedb`]: https://github.com/magma-Devs/smart-router/commit/af47bedb0d9fb2d62c92a70e2d278d533b7c9eb0
[`b0b27eba`]: https://github.com/magma-Devs/smart-router/commit/b0b27eba478e31d56004418b754ceae5507bd3e2
[`b7fc4158`]: https://github.com/magma-Devs/smart-router/commit/b7fc4158853345fbcf1bb352427638202c850820
[`bb0f4fd5`]: https://github.com/magma-Devs/smart-router/commit/bb0f4fd56e89df6a65b97812778d916929a86ebe
[`c1d08fca`]: https://github.com/magma-Devs/smart-router/commit/c1d08fcacab96dff1282d76307517f885972ffd7
[`c6a6072b`]: https://github.com/magma-Devs/smart-router/commit/c6a6072bcdf8714fb9f7fec54e25a07b87997e07
[`c84207e5`]: https://github.com/magma-Devs/smart-router/commit/c84207e5207b1012799aae7f6062e1bef0b014d0
[`cde8579f`]: https://github.com/magma-Devs/smart-router/commit/cde8579fb6bf2ab4283e63e82cb2f674f7bd72d1
[`d5e47822`]: https://github.com/magma-Devs/smart-router/commit/d5e478226e29878b381e3cfa9ecd1bb1e81dc8da
[`d80b7033`]: https://github.com/magma-Devs/smart-router/commit/d80b70337c0b11b5e15cf5bdc5079c48702f75ce
[`db9dd981`]: https://github.com/magma-Devs/smart-router/commit/db9dd981c90b19127edffd82564cff509997cfde
[`dc38f8cc`]: https://github.com/magma-Devs/smart-router/commit/dc38f8ccb549dc81d04292a9f5b9b43b29badabe
[`e8394491`]: https://github.com/magma-Devs/smart-router/commit/e83944918765e566ef4919a1a916d8f53b68a6e3
[`e948807f`]: https://github.com/magma-Devs/smart-router/commit/e948807f65109ff94e6d61155b0b2eb217c6f223
[`ea03e50f`]: https://github.com/magma-Devs/smart-router/commit/ea03e50fe48747e07aecd15631de9c8920f6dd77
[`ec8339e9`]: https://github.com/magma-Devs/smart-router/commit/ec8339e9b2220cae71c06f6bb75b65b09ad995ae
[`f275632e`]: https://github.com/magma-Devs/smart-router/commit/f275632eee1815eeed977b853dca2749a334afa7
[`f3f31866`]: https://github.com/magma-Devs/smart-router/commit/f3f318663132b1b0d73e168d049373bc744b88e1
[`f8053a31`]: https://github.com/magma-Devs/smart-router/commit/f8053a312de110aac3921f1660197aa48ab6fb21
[`f855398c`]: https://github.com/magma-Devs/smart-router/commit/f855398c613aaf37902feaab64d20e49b21d31ab
[`fc4c8666`]: https://github.com/magma-Devs/smart-router/commit/fc4c86669bd426a6574537a438d2f1a2ca6fc751

## v1.8.0 — 2026-12-06

### Highlights

Version 1.8.0 lets a router be read from its own logs and metrics. Five new declared events (`config_effective`, `verification_end`, `connection_end`, `subscription_end` and `router_shutdown`) and a fuller `relay_end` are written at every log level, each with a contract document, and every release attaches a telemetry catalog generated from the code. The per-request narrative those events stand in for moves to debug, so a router at `--log-level info` writes far fewer lines. The router image bundles a lava-specs commit, boots on it with no `--use-static-spec`, and falls back to it when a spec source fails. More writes get a stated outcome: a gRPC transaction write carries `Router-Write-Outcome` and `Router-Tx-Hash`, and a JSON-RPC or Tendermint RPC write whose copy answered under a gateway status is reported as unknown.

Eleven changes are breaking. The next section says who has to change what before upgrading from v1.7.6.

### Breaking changes: what to change before you upgrade

#### Who has to do what

| If you | Then |
| --- | --- |
| send writes over JSON-RPC or Tendermint RPC | Read HTTP 200 with `OUTCOME_UNKNOWN` as "may have run" in the cases below, and send a write in its own request when the batch also holds a request that needs an add-on. |
| read WebSocket error frames | For a failed request, parse a JSON-RPC error object under the request's id: `{"Error_Received": ...}` is gone there. A failed subscribe or unsubscribe keeps that envelope, with the router's own sentence in `Error`. |
| match on the text of the router's error replies | Match on the error code. The transport error text is no longer in the reply. |
| send `router-force-cache-refresh` to replace a cached entry for other callers | It no longer does: the answer is not written to the cache. |
| call a method that only a disabled api collection declares | It is refused with "api is disabled". |
| run a cross-validation policy with a numeric `max-participants` beside node url `methods` lists | Keep the number at or below the providers that have a url for the method, or use `primary` or `all`. |
| configure gRPC node urls with `grpc-config` | Fix an invalid one: it can be refused at boot. |
| alert or chart on `smartrouter_protocol_errors_total` | Remove it. Read `smartrouter_errors_total` by its `PROTOCOL_*` `error_name`. |
| alert or chart on `NODE_INTERNAL_ERROR` for Cosmos chains | Expect lower counts: CometBFT's answers about its own configuration have their own codes. |

#### Writes on JSON-RPC and Tendermint RPC

- A write copy answered under HTTP 502, 504, 522, 524, or a 5xx no status row names, is a copy that may have run, whatever its body. A write with such a copy and none accepted gets HTTP 200 and `OUTCOME_UNKNOWN`, with `write_outcome` and `tx_hash`. In v1.7.6 a copy whose error the registry flags (insufficient funds, `-32601`, bitcoind's errors) got HTTP 500 "transaction status unclear" ([#860]).
- A reply that says the transaction's slot is used, under a status other than a 2xx and beside a copy that may have run, gets HTTP 200 and `OUTCOME_UNKNOWN` in place of the node's reply ([#860]).
- A request that holds a write takes no extension, named by the caller or added by the router. `Router-Extension-Unavailable` lists every extension it would have taken ([#860]).
- A batch that holds a write and a request that needs an add-on no write in it needs is refused before anything is sent. The client gets HTTP 200 with `Router-Write-Outcome: not_sent`, and each request with an id gets `REQUEST_REFUSED` (`-32090`) under its id: the write's says it was not sent, and every other request's says to send the write in its own request. Still sent as before: a write alone, a batch of writes, a write batched with reads that need no add-on, and a batch in which a write needs the batch's add-on ([#873]).
- The router's own reply to a batch with a UTF-8 byte order mark in front is a batch reply, one object per request with an id ([#860]).

#### WebSocket error frames

A failed JSON-RPC or Tendermint RPC request over WebSocket gets what an HTTP POST of the same request gets ([#875]):

- The node answered with JSON-RPC: its body as is.
- A write with an unknown outcome: the `OUTCOME_UNKNOWN` reply with `write_outcome` and `tx_hash`.
- The router answered (no node answer, a refused or unparsable request, or a node answer that is not JSON-RPC): a JSON-RPC error under the caller's id, `null` for a batch or a body that is not JSON. The text is in `error.data.error` and the request's guid in `error.data.guid`, since a frame has no `Router-Guid` header.

HTTP bodies are unchanged.

A failed subscribe or unsubscribe keeps its frame, `{"Error_Received": ...}` with `Error_GUID` and `Error`. Only the `Error` text changes ([#913]):

| The failure | `Error` in v1.8.0 |
| --- | --- |
| A subscribe that failed at an endpoint, or on the way to one | `could not start subscription` |
| A subscribe an upstream turned away with HTTP 429 | `could not start subscription ErrMsg: the upstream is rate limiting subscriptions (HTTP status 429 Too Many Requests)` |
| An unsubscribe whose call to the endpoint failed | `upstream unsubscribe failed` |
| A subscribe or unsubscribe the router refused itself | the router's sentence, as in v1.7.6 |

In v1.7.6 the first three carried the error's own text. With masked errors the frame carries the fixed sentence, where it carried the GUID alone. A subscribe whose upstream connection dropped mid-subscribe gets `could not start subscription`, where it got no answer.

#### The router's error replies

- A JSON-RPC, REST or Tendermint RPC reply where no provider answered is one sentence that names the kind of failure, for example `no answer from upstream: connection reset`. It holds no transport error text. `Router-Provider-Address` names the providers that were tried, and the router's log has the full error under `Router-Guid` ([#872]).
- The reply for an error no registry row classifies writes each url, and each IP address with its port, as `[address]` ([#872]).
- Where error text still names a node, as in `relay_end`'s `error` and `attempts[].message`, it names the node by its provider name, or by its url fingerprint when it has none, and writes an IP address as `[address]` ([#902], [#913]).

#### `router-force-cache-refresh`

A request carrying the header skips the cache lookup and the cache write. The caller gets a node's answer; requests without the header keep getting the cached entry until it expires. The header counts by its presence, so a value of `false` is a refresh too ([#740]).

#### Methods of a disabled api collection

A method that only a disabled api collection declares, the spec's own or an imported one, is refused with "api is disabled". In v1.7.6 it was relayed to the node as a `Default-` api. On the lava-specs catalog 273 methods in 25 specs go from relayed to refused: the disabled bundler, trace and blockdaemon add-ons of ABCORE, CELO, CONFLUX, FLARE, MONAD, TEMPO and others, and their testnets. Another 457 keys change only their error text ([#869]).

#### Cross-validation and node url `methods` lists

A policy whose `max-participants` is a number above the providers with a url for the request's method, on its add-on and extensions, gets `insufficient-capacity` before any relay. Releases since v1.7.2 answered such a request from the providers left whenever they reached the agreement threshold. `max-participants: primary` and `all` count only the providers with a url for the method, so a `methods` list alone never leaves them unmet while every configured provider is up ([#848]).

#### gRPC node urls and gRPC errors

- A gRPC node url whose `grpc-config` is invalid (`file` with no `descriptor-set-path`, an unknown `descriptor-source`, a `reflection-timeout` outside 100ms..30s) is refused at boot when its chain has another valid static gRPC url, and the chain is served from that one. Otherwise it is kept, with a warning. Either way it sends nothing, as in v1.7.6 ([#747]).
- A node's gRPC error reaches the client unchanged: its status code, message and details, and the trailers the chain spec passes. Credentials in the details are masked, and the raw `grpc-status-details-bin` trailer is not forwarded ([#747]).
- A request none of whose attempts went out gets `UNIMPLEMENTED` when every node asked answered, through its reflection, that it does not describe the method, and `UNAVAILABLE` when a lookup failed. On a write the reply carries `Router-Write-Outcome: not_sent` ([#747]).

#### Metrics

- `smartrouter_protocol_errors_total` is removed. Nothing wrote it. An attempt its upstream never answers is in `smartrouter_errors_total` under its `PROTOCOL_*` `error_name`, and in `smartrouter_requests_failed_total` for its provider and method ([#886]).
- `rpc_endpoint_fetch_block_success` and `rpc_endpoint_fetch_block_fails` count the chain tracker's fetches of a block by number, which run under `--enable-fork-detection`. Without it the two series stay absent ([#886]).

#### Error codes of CometBFT's answers

CometBFT answers a request its configuration or its stored data does not let it serve with `-32603` and the reason in `data`. These answers no longer count against the endpoint, and their error code in metrics, log lines and `relay_end` moves from `NODE_INTERNAL_ERROR` ([#911]):

| The node's answer | Code in v1.8.0 | The request |
| --- | --- | --- |
| "transaction indexing is disabled", "block indexing is disabled", the psql indexer's "method is not supported", "node is not persisting abci responses" or "finalize block responses" | `NODE_METHOD_NOT_SUPPORTED` | is asked of another provider |
| "could not find results for height", "could not find validator set for height", "could not find consensus params for height" | `CHAIN_DATA_NOT_AVAILABLE` | is asked of another provider |
| "genesis response is large, please use the genesis_chunked API instead" | `CHAIN_RESPONSE_TOO_LARGE` (3208, new) | ends with the first node's answer |
| `broadcast_tx_commit`'s subscription-limit refusal to a GET | `NODE_SUBSCRIPTION_CAPACITY` or `NODE_SUBSCRIPTION_LIMIT` | is the node's refusal, where the write's outcome was unknown |

A Cosmos SDK node passes the transaction index's answers and the missing validator set on through gRPC and its REST gateway. There they move to the same codes, from `UNKNOWN_ERROR` or `NODE_INTERNAL_ERROR`.

### Other changes an operator sees

#### Logs at `--log-level info`

- The declared events are written at every level. A router at `--log-level warn` writes their INFO lines too.
- These lines are debug: the received-request line ("Consumer received a new ..."), "Choosing providers", the `[StateMachine]` and cross-validation progress lines, "Relay received a node error", "direct RPC relay error", "endpoint produced no response before the budget ran out", the node-error reply and circuit-breaker lines, the backup tier's narrative, the per-poll and startup progress lines, "Validating providers", "Provider validated successfully" and "DirectWS: subscription started" ([#888], [#892], [#909], [#905], [#901]). `relay_end` and the events hold what they said. Measured in production, the per-request lines were 63.9% of a router's log bytes in one hour.
- "consistency fallback accepted stale endpoint batch" and "blocked provider list released" are removed. The first has a WARN line on the same request, and the second is one `provider_unblocked` event per block it ends ([#892], [#890]).
- A failed relay writes "failed relay, insufficient results" once, and a failed attempt writes one ERROR line where it wrote two ([#888]).
- `No Providers For Addon` is written once per request, and only when that is the client's reply ([#909]).
- Log lines, events and spans name a node by its provider name and url fingerprint, `node-a/7b58e34d`, under `endpoint`. The fingerprint is the `url` label of the per-url series. A span records `net.peer.name` as that name and no `http.url` ([#902]).

#### `smartrouter_errors_total`

Each failed attempt is counted once, under the verdict `relay_end` gives it. In v1.7.6 a client request whose only attempt failed on the wire added 3. A client request whose attempts all failed is counted once more under `source="request"`; `source="client"` selects the attempts. Thresholds tuned on the v1.7.6 counts need another look ([#894]).

#### Specs

- The image boots on its bundled specs with no `--use-static-spec`, where v1.7.6 refused to start. With sources, each source's specs load over the bundle in order ([#868]).
- A source that fails as a whole leaves the bundle for every chain and the router boots. `smartrouter_spec_source_fallback{reason}` says why: `host_unreachable`, `ref_not_found`, `not_archive` or `no_spec_parsed`. A file that fails beside good ones leaves its chains on the spec they had ([#868]).
- A source's `errors` sections never act. Every chain keeps the bundled section ([#868]).
- A binary run outside its image has no bundle and needs `--use-static-spec`, as in v1.7.6. `--bundled-spec-dir` (default `/smart-router/specs`) names the folder, and an empty value turns the bundle off ([#868]).

#### Tendermint RPC over GET

A client's GET (`/block?height=5`) reaches the node as that GET, under the node url's own path and query. In v1.7.6 it went as a JSON-RPC POST. A node's JSON-RPC error under a 500 is the node's reply, read by its body. A GET that names no method is answered by the router with JSON-RPC `-32601` and reaches no node ([#753]).

### What's new

#### Declared events

Each is one line with an `event` field and a `schema`, written at every log level. Select a line by `event`, never by message text.

| Event | Written | Contract |
| --- | --- | --- |
| `config_effective` | once at startup: every flag at its effective value, secrets withheld, and each provider's id, tier, chain, interface and urls by fingerprint ([#891]) | [CONFIG-EFFECTIVE-EVENT.md][v1.8.0-config-effective] |
| `verification_end` | once per listener when startup verification ends: each provider's verdict, every check with pass or fail and a reason from a fixed list ([#905]) | [VERIFICATION-END-EVENT.md][v1.8.0-verification-end] |
| `connection_end` | when a client's WebSocket connection ends: `close_reason`, `close_code`, duration, and the counts of frames, rate-limited frames, subscribes and pushes ([#900]) | [CONNECTION-END-EVENT.md][v1.8.0-connection-end] |
| `subscription_end` | when a client leaves a WebSocket or gRPC stream subscription: `end_reason`, duration, pushes, the provider ([#901], [#903]) | [SUBSCRIPTION-END-EVENT.md][v1.8.0-subscription-end] |
| `router_shutdown` | when the router stops on a signal, a FATAL line or a panic: the cause, uptime, whether the drain met its deadline, and what was open before and after it ([#904]) | [ROUTER-SHUTDOWN-EVENT.md][v1.8.0-router-shutdown] |
| `relay_end` | gains a `cross_validation` object on a cross-validated request: the rule, the round and, on a failure, the reason. `schema` stays 2 ([#899]) | [RELAY-END-EVENT.md][v1.8.0-relay-end] |
| `provider_blocked`, `provider_unblocked`, `provider_reconnected`, `provider_epoch_release`, `provider_reverified`, `provider_pool_empty` | the provider lifecycle lines, with their messages and fields kept and an `event` field added ([#890]); the telemetry catalog lists them ([#934]) | [PROVIDER-LIFECYCLE-EVENTS.md][v1.8.0-provider-lifecycle] |

#### Telemetry catalog and metrics

- Each release attaches `telemetry-catalog.json`: every metric family with its type, labels and unit, every declared event with its fields and level, the provider lifecycle events included, and the error registry. It is generated from the code, stamped with the release's version and commit, and listed in the signed `sha256sum.txt` ([#887], [#934]).
- `smartrouter_build_info{version, commit, spec_version}` is one series per process: the binary's version and commit, and the lava-specs commit its bundle names ([#885]).
- One thing has one label name: `method`, `endpoint_id` and `spec`. The 28 families that name one of them `function`, `provider_address`, `provider` or `chain_id` carry the canonical label beside it with the same value. Nothing is renamed or removed, and no series is added ([#889]).

#### Bundled specs and spec error rows

- Every router image bundles the lava-specs commit `main` had when the image was built. The image label `com.magmadevs.lava-specs.commit` and the release notes name it, and `smartrouter_spec_source_info{kind, source, commit}` reports the bundle and each source over it ([#868]).
- The router reads each chain's `errors` section together with its imports'. `--spec-error-rows-stage` says how far the spec rows decide replies: `shadow` (default) only counts them beside the router's own rows, `reads` lets them decide reads, and `all` writes too. At `shadow` no verdict, retry or score changes. `smartrouter_spec_error_rows_hits_total` and `smartrouter_spec_error_rows_mismatch_total` hold the comparison, and `smartrouter_spec_write_rows` reads 1 where a chain's write rows act ([#876]).

#### gRPC transaction writes

Every gRPC transaction write gets an outcome and its hash: the reply carries `Router-Write-Outcome` and `Router-Tx-Hash`, and `relay_end` records the transaction fields and each copy's node status and message. A rate limit that may have run (`RESOURCE_EXHAUSTED` on Cosmos and Concordium, a vendor edge's HTTP 429 on Sui) makes the write unknown ([#853]).

### Fixes and performance

- A sticky session keeps its node when its provider has no url for a request's method. That one request is served by a provider that has one, and nothing is pinned or claimed for it. Releases since v1.7.2 made the session pod-local, and refused the request under `--shared-state` ([#848]).
- A JSON REST 500 whose verdict does not put the endpoint at fault (a pruned height, a malformed address, a stale account sequence) no longer lowers the endpoint's score ([#877]).
- A subscribe whose caller gave up never blocks the connection's dispatch loop, and the node is told to end a subscription nobody holds ([#907]).
- A batch reply with elements the request did not send, or with an answer missing, never blocks the caller ([#908]).
- A url whose own pool had no room for a subscription keeps the client's affinity and spends no retry ([#861]).
- The example specs check the BTC and BTCT chain-id by block hash, so a Dash or Dogecoin node is not admitted as BTC ([#863]).
- A dropped log line builds nothing on the request path, and `relay_end` is marshalled once whatever the number of sinks ([#910]).
- The README's Supported Chains table names the network each row connects to: ARBITRUMN, BERA and MANTLE are mainnets, SONICT is Sonic Testnet and SUIT is Sui Testnet ([#878]).

### Changes

#### ⚠ Breaking changes
Each is described under "Breaking changes: what to change before you upgrade" above.

- fix(rpcsmartrouter,common,chainlib)!: a write's reply under a status is forwarded only for a verdict the registry flags (MAG-5232) ([#860]) [`74646297`]
- fix(routersession,rpcsmartrouter)!: a sticky session keeps its node for a method its provider has no url for, and allow-retry, backups and cross-validation follow node url methods lists (MAG-5857) ([#848]) [`7d4ce7b8`]
- fix(rpcsmartrouter,chainlib)!: refuse a batch that holds a write and a request that needs an add-on (MAG-5953) ([#873]) [`8449d173`]
- fix(chainlib)!: a failed WebSocket JSON-RPC request gets the node's answer, or the router's error under the caller's id (MAG-4478) ([#875]) [`1f29bbdf`]
- fix(cache)!: keep a router-force-cache-refresh request out of the cache both ways (MAG-1765) ([#740]) [`688f0a76`]
- fix(routersession,chainlib)!: return a node's gRPC error unchanged, and share a chain's method definitions across its providers (MAG-5129, MAG-5134) ([#747]) [`8e6b5096`]
- fix(chainlib)!: refuse a method whose api collection the spec disables, its own or an imported one (MAG-5931) ([#869]) [`fe7707d1`]
- fix(common,metrics)!: no address in the router's own error replies (MAG-5200) ([#872]) [`6c06e0d7`]
- fix(metrics,endpointstate,rpcsmartrouter)!: remove smartrouter_protocol_errors_total and write rpc_endpoint_fetch_block_{success,fails} (MAG-5989) ([#886]) [`55b0062d`]
- fix(common)!: a CometBFT node's answer about its own configuration or what it keeps is not the node failing (MAG-5859) ([#911]) [`aae8e66f`]
- fix(chainlib,rpcsmartrouter,metrics)!: answer a WebSocket subscribe or unsubscribe that fails with the router's own sentence, and write the endpoint's address as [address] in its reason (MAG-5836) ([#913]) [`b4e5b83f`]

#### Dependency updates
- chore(deps): bump the github-actions group with 3 updates ([#880]) [`66f9101c`]
- chore(deps): bump github.com/redis/go-redis/v9 from 9.23.0 to 9.24.1 ([#881]) [`24e4f8d7`]
- chore(deps): bump github.com/tidwall/gjson from 1.20.6 to 1.20.7 ([#882]) [`44efb50d`]
- chore(deps): bump github.com/alicebob/miniredis/v2 from 2.40.0 to 2.41.0 ([#883]) [`23325122`]

#### New Features
- feat(rpcsmartrouter,statetracker,build): every router image bundles lava-specs main, boots on it and falls back to it (MAG-5601) ([#868]) [`b871d89e`]
- feat(spec,specvalidate,common,relaycore,rpcsmartrouter): the spec reader with inheritance and the side by side, the validator's inherited-row rules, and the switch (MAG-5606, MAG-5848, MAG-5609) ([#876]) [`86310f8b`]
- feat(rpcsmartrouter): write one subscription_end event when a client's WebSocket subscription ends (MAG-6037) ([#901]) [`de253b7c`]
- feat(specvalidate): a Cardano row may cite Blockfrost's API definition (MAG-5345) ([#923]) [`edb47cf4`]
- feat(rpcsmartrouter): write subscription_end when a client's gRPC stream subscription ends (MAG-6042) ([#903]) [`765ee394`]
- feat(rpcsmartrouter): write one router_shutdown event when the router stops (MAG-6040) ([#904]) [`243f0bcc`]
- feat(rpcsmartrouter): write one structured event with each provider's startup verification verdict (MAG-6041) ([#905]) [`1fedc1ec`]
- feat(rpcsmartrouter): write one config_effective event at startup with every non-secret flag and each provider's id, tier and interfaces (MAG-5996) ([#891]) [`f987df5e`]
- feat(routersession,rpcsmartrouter): provider lifecycle lines are declared events written at every log level (MAG-5997) ([#890]) [`af4c8a52`]
- feat(rpcsmartrouter): relay_end carries a cross-validated request's rule and round (MAG-6036) ([#899]) [`b7942176`]
- feat(chainlib): write one connection_end event when a client's WebSocket connection ends (MAG-6035) ([#900]) [`dab19ae9`]
- feat(metrics,rpcsmartrouter): export smartrouter_build_info with the version, commit and bundled spec commit (MAG-5986) ([#885]) [`c732f6d7`]
- feat(telemetrycatalog,release): publish a telemetry catalog with each release, generated from the code (MAG-5990) ([#887]) [`b63eace1`]
- feat(metrics): write method, endpoint_id and spec beside function, provider_address, provider and chain_id (MAG-5991) ([#889]) [`a97b82a9`]
- feat(telemetrycatalog,routersession,rpcsmartrouter): the catalog lists the provider lifecycle events (MAG-5990) ([#934]) [`adf49765`]

#### Bug fixes
- fix(grpc): report transaction write outcomes and hashes (MAG-5128) ([#853]) [`d74ba794`]
- fix(rpcsmartrouter,common,chainlib)!: a write's reply under a status is forwarded only for a verdict the registry flags (MAG-5232) ([#860]) [`74646297`]
- fix(specs): check the bundled BTC and BTCT chain-id by block hash (MAG-5082) ([#863]) [`be4de348`]
- fix(rpcsmartrouter): send a client's Tendermint GET to the node as that GET (MAG-5267) ([#753]) [`f2ac0d9b`]
- fix(rpcsmartrouter): a url whose own pool had no room keeps the client's affinity, and pin which refusals spend a subscribe's retry (MAG-4730) ([#861]) [`ffbbe6f6`]
- fix(routersession,rpcsmartrouter)!: a sticky session keeps its node for a method its provider has no url for, and allow-retry, backups and cross-validation follow node url methods lists (MAG-5857) ([#848]) [`7d4ce7b8`]
- fix(rpcsmartrouter,chainlib)!: refuse a batch that holds a write and a request that needs an add-on (MAG-5953) ([#873]) [`8449d173`]
- fix(chainlib)!: a failed WebSocket JSON-RPC request gets the node's answer, or the router's error under the caller's id (MAG-4478) ([#875]) [`1f29bbdf`]
- fix(common,rpcsmartrouter): a JSON REST 500 whose verdict is not the endpoint's fault no longer lowers its score (MAG-4061) ([#877]) [`da2157d8`]
- fix(cache)!: keep a router-force-cache-refresh request out of the cache both ways (MAG-1765) ([#740]) [`688f0a76`]
- fix(routersession,chainlib)!: return a node's gRPC error unchanged, and share a chain's method definitions across its providers (MAG-5129, MAG-5134) ([#747]) [`8e6b5096`]
- fix(chainlib)!: refuse a method whose api collection the spec disables, its own or an imported one (MAG-5931) ([#869]) [`fe7707d1`]
- fix(common,metrics)!: no address in the router's own error replies (MAG-5200) ([#872]) [`6c06e0d7`]
- fix(rpcclient): a subscribe whose caller gave up never blocks the client's dispatch loop (MAG-6043) ([#907]) [`e3d79666`]
- fix(rpcclient): a batch reply with elements the request did not send never blocks the caller (MAG-6044) ([#908]) [`ecc04cb4`]
- fix(rpcsmartrouter): name a node by provider name or url fingerprint in events, log lines and spans (MAG-6039) ([#902]) [`879151e3`]
- fix(rpcsmartrouter,relaycore,common,metrics): count each failed attempt once in smartrouter_errors_total, and a failed client request apart (MAG-6003) ([#894]) [`812b59ba`]
- fix(metrics,endpointstate,rpcsmartrouter)!: remove smartrouter_protocol_errors_total and write rpc_endpoint_fetch_block_{success,fails} (MAG-5989) ([#886]) [`55b0062d`]
- fix(common)!: a CometBFT node's answer about its own configuration or what it keeps is not the node failing (MAG-5859) ([#911]) [`aae8e66f`]
- fix(chainlib,rpcsmartrouter,metrics)!: answer a WebSocket subscribe or unsubscribe that fails with the router's own sentence, and write the endpoint's address as [address] in its reason (MAG-5836) ([#913]) [`b4e5b83f`]

#### Documentation updates
- docs(design): PRD revision 14, the image build pulls lava-specs main until spec versioning lands (MAG-4910) ([#865]) [`af0aef5e`]
- docs(design): PRD revision 15, a chain with "inherit": false falls back with a parent whose section fails (MAG-4910) ([#884]) [`2d05d7af`]
- docs(readme): name the network each Supported Chains row really is (MAG-4255) ([#878]) [`fe83c5b1`]

#### Build process updates
- ci: the lava-specs workflow runs the spec validator over lava-specs main (MAG-5604) ([#871]) [`541d5666`]

#### Other work
- perf(routersession,chaintracker,chainlib,rpcsmartrouter): remove the backup-tier narrative and per-poll chatter that nothing reads (MAG-6046) ([#909]) [`6f67a01a`]
- perf(utils,chainlib,routersession,rpcsmartrouter): a dropped log line builds nothing on the request path, and relay_end is marshalled once (MAG-6047) ([#910]) [`afb93ece`]
- perf(relaycore,rpcsmartrouter): log each relay failure once and move ten unread INFO lines to debug (MAG-5998) ([#888]) [`af7f268b`]
- perf(chainlib,relaycore,routersession): move the per-request narrative to debug (MAG-6012) ([#892]) [`5c0da6f4`]

[#740]: https://github.com/magma-Devs/smart-router/pull/740
[#747]: https://github.com/magma-Devs/smart-router/pull/747
[#753]: https://github.com/magma-Devs/smart-router/pull/753
[#848]: https://github.com/magma-Devs/smart-router/pull/848
[#853]: https://github.com/magma-Devs/smart-router/pull/853
[#860]: https://github.com/magma-Devs/smart-router/pull/860
[#861]: https://github.com/magma-Devs/smart-router/pull/861
[#863]: https://github.com/magma-Devs/smart-router/pull/863
[#865]: https://github.com/magma-Devs/smart-router/pull/865
[#868]: https://github.com/magma-Devs/smart-router/pull/868
[#869]: https://github.com/magma-Devs/smart-router/pull/869
[#871]: https://github.com/magma-Devs/smart-router/pull/871
[#872]: https://github.com/magma-Devs/smart-router/pull/872
[#873]: https://github.com/magma-Devs/smart-router/pull/873
[#875]: https://github.com/magma-Devs/smart-router/pull/875
[#876]: https://github.com/magma-Devs/smart-router/pull/876
[#877]: https://github.com/magma-Devs/smart-router/pull/877
[#878]: https://github.com/magma-Devs/smart-router/pull/878
[#880]: https://github.com/magma-Devs/smart-router/pull/880
[#881]: https://github.com/magma-Devs/smart-router/pull/881
[#882]: https://github.com/magma-Devs/smart-router/pull/882
[#883]: https://github.com/magma-Devs/smart-router/pull/883
[#884]: https://github.com/magma-Devs/smart-router/pull/884
[#885]: https://github.com/magma-Devs/smart-router/pull/885
[#886]: https://github.com/magma-Devs/smart-router/pull/886
[#887]: https://github.com/magma-Devs/smart-router/pull/887
[#888]: https://github.com/magma-Devs/smart-router/pull/888
[#889]: https://github.com/magma-Devs/smart-router/pull/889
[#890]: https://github.com/magma-Devs/smart-router/pull/890
[#891]: https://github.com/magma-Devs/smart-router/pull/891
[#892]: https://github.com/magma-Devs/smart-router/pull/892
[#894]: https://github.com/magma-Devs/smart-router/pull/894
[#899]: https://github.com/magma-Devs/smart-router/pull/899
[#900]: https://github.com/magma-Devs/smart-router/pull/900
[#901]: https://github.com/magma-Devs/smart-router/pull/901
[#902]: https://github.com/magma-Devs/smart-router/pull/902
[#903]: https://github.com/magma-Devs/smart-router/pull/903
[#904]: https://github.com/magma-Devs/smart-router/pull/904
[#905]: https://github.com/magma-Devs/smart-router/pull/905
[#907]: https://github.com/magma-Devs/smart-router/pull/907
[#908]: https://github.com/magma-Devs/smart-router/pull/908
[#909]: https://github.com/magma-Devs/smart-router/pull/909
[#910]: https://github.com/magma-Devs/smart-router/pull/910
[#911]: https://github.com/magma-Devs/smart-router/pull/911
[#913]: https://github.com/magma-Devs/smart-router/pull/913
[#923]: https://github.com/magma-Devs/smart-router/pull/923
[#934]: https://github.com/magma-Devs/smart-router/pull/934
[`1f29bbdf`]: https://github.com/magma-Devs/smart-router/commit/1f29bbdf9815fb33dedd6cffb0b9a22d54c11619
[`1fedc1ec`]: https://github.com/magma-Devs/smart-router/commit/1fedc1ec13f451ca23ae0f13e7f3fb7db0ed8452
[`23325122`]: https://github.com/magma-Devs/smart-router/commit/2332512200ba1b5063b4ecc615a0122136aa956d
[`243f0bcc`]: https://github.com/magma-Devs/smart-router/commit/243f0bcc5a7cdc174a428e324dd3b8e074e798ff
[`24e4f8d7`]: https://github.com/magma-Devs/smart-router/commit/24e4f8d7d74013d19c0586329cd34dce34fac836
[`2d05d7af`]: https://github.com/magma-Devs/smart-router/commit/2d05d7afafeaaf3cfaf28d0ad56961a28c1343b6
[`44efb50d`]: https://github.com/magma-Devs/smart-router/commit/44efb50d25ca7f1d1302517c21ae938bffd58d12
[`541d5666`]: https://github.com/magma-Devs/smart-router/commit/541d56662a36d290fd57c07c6e24e1b3c2d60e9b
[`55b0062d`]: https://github.com/magma-Devs/smart-router/commit/55b0062d1acb55711c5cf07c1e3d06472c82799f
[`5c0da6f4`]: https://github.com/magma-Devs/smart-router/commit/5c0da6f4ca7c21e1e55a32dcf9cc27f475a23fea
[`66f9101c`]: https://github.com/magma-Devs/smart-router/commit/66f9101c7dcc6d0d802476bc2025b69519f04128
[`688f0a76`]: https://github.com/magma-Devs/smart-router/commit/688f0a767a160e6e698f7c8bca93ed5bce4eb0fa
[`6c06e0d7`]: https://github.com/magma-Devs/smart-router/commit/6c06e0d754d7cdcb5137af3c823b4aa91d2b61ef
[`6f67a01a`]: https://github.com/magma-Devs/smart-router/commit/6f67a01a7203e9d0e1ed42b0d76816edc404759c
[`74646297`]: https://github.com/magma-Devs/smart-router/commit/74646297d6b4429b0a4f376135e507d197f589f7
[`765ee394`]: https://github.com/magma-Devs/smart-router/commit/765ee3948232ebd7ab17ac782fa92b4d16476b3b
[`7d4ce7b8`]: https://github.com/magma-Devs/smart-router/commit/7d4ce7b8802ccfa43f017df991dbb1022f25a3d9
[`812b59ba`]: https://github.com/magma-Devs/smart-router/commit/812b59ba92f06a6432a3eadbbaa5c922097babab
[`8449d173`]: https://github.com/magma-Devs/smart-router/commit/8449d173ea9b283d455f9db95e22658b07429630
[`86310f8b`]: https://github.com/magma-Devs/smart-router/commit/86310f8b964d4a64bb42e8cb50f52489ec81b519
[`879151e3`]: https://github.com/magma-Devs/smart-router/commit/879151e3fca56d4cf9eec6954641a549e52277a2
[`8e6b5096`]: https://github.com/magma-Devs/smart-router/commit/8e6b5096fe7d519c88c10459d7cc6c73bb64dd16
[`a97b82a9`]: https://github.com/magma-Devs/smart-router/commit/a97b82a96bf1b49884ebbf81721349718570aae8
[`aae8e66f`]: https://github.com/magma-Devs/smart-router/commit/aae8e66f358ae63686367d08a8463222e2e34a67
[`adf49765`]: https://github.com/magma-Devs/smart-router/commit/adf497650cc61154f1ccc16d2b55766af10c231f
[`af0aef5e`]: https://github.com/magma-Devs/smart-router/commit/af0aef5edda6e14aea918440b7274fb83ad1bcc2
[`af4c8a52`]: https://github.com/magma-Devs/smart-router/commit/af4c8a528058a6aa09395ad6d9f1f6992784600e
[`af7f268b`]: https://github.com/magma-Devs/smart-router/commit/af7f268bc56b96aab31fd9185a4e415c2a25bc97
[`afb93ece`]: https://github.com/magma-Devs/smart-router/commit/afb93ece10239f93d224d0ff24d433a1a1413c7d
[`b4e5b83f`]: https://github.com/magma-Devs/smart-router/commit/b4e5b83fd3918368d3815c4f87b136afda37e563
[`b63eace1`]: https://github.com/magma-Devs/smart-router/commit/b63eace1d0278aa6680006d08a3bfe1f5451affd
[`b7942176`]: https://github.com/magma-Devs/smart-router/commit/b7942176e42dc5242f1984bae56ce02ca0b3f121
[`b871d89e`]: https://github.com/magma-Devs/smart-router/commit/b871d89e475433b2dda46c97734e4083ecb7454c
[`be4de348`]: https://github.com/magma-Devs/smart-router/commit/be4de348b97f049cd8c458c7dce0c22fc1ff1bd9
[`c732f6d7`]: https://github.com/magma-Devs/smart-router/commit/c732f6d724595bb617d9461e6d995e755d44da8f
[`d74ba794`]: https://github.com/magma-Devs/smart-router/commit/d74ba7945de4ca98f6a21534242ac6bf9c449b38
[`da2157d8`]: https://github.com/magma-Devs/smart-router/commit/da2157d884b866096a5b8920a9fd8b9d64db6d4a
[`dab19ae9`]: https://github.com/magma-Devs/smart-router/commit/dab19ae9ea70e8101e987c3185c97418c8f0cd07
[`de253b7c`]: https://github.com/magma-Devs/smart-router/commit/de253b7c82384f7d41def58ed2cb1b0f732a1432
[`e3d79666`]: https://github.com/magma-Devs/smart-router/commit/e3d79666004cded60c6c5e7d6b517d4d021cf48b
[`ecc04cb4`]: https://github.com/magma-Devs/smart-router/commit/ecc04cb4141f8ba9cc2b9e2381905d2f6b10105b
[`edb47cf4`]: https://github.com/magma-Devs/smart-router/commit/edb47cf45c0b3f5cb21031d456ba91ee0454c190
[`f2ac0d9b`]: https://github.com/magma-Devs/smart-router/commit/f2ac0d9b239ef0910cded7868916af8c2d17c915
[`f987df5e`]: https://github.com/magma-Devs/smart-router/commit/f987df5e15ca9c10aa530747a92401e434b5c00e
[`fe7707d1`]: https://github.com/magma-Devs/smart-router/commit/fe7707d15bad5c0c1ca4c1de9b3655ad864ec30e
[`fe83c5b1`]: https://github.com/magma-Devs/smart-router/commit/fe83c5b1494359b2b7f466f14fd58a119c71aec5
[`ffbbe6f6`]: https://github.com/magma-Devs/smart-router/commit/ffbbe6f64d31e1499d22d420820056b89c8fc9aa
[v1.8.0-config-effective]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/CONFIG-EFFECTIVE-EVENT.md
[v1.8.0-verification-end]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/VERIFICATION-END-EVENT.md
[v1.8.0-connection-end]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/CONNECTION-END-EVENT.md
[v1.8.0-subscription-end]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/SUBSCRIPTION-END-EVENT.md
[v1.8.0-router-shutdown]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/ROUTER-SHUTDOWN-EVENT.md
[v1.8.0-relay-end]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/RELAY-END-EVENT.md
[v1.8.0-provider-lifecycle]: https://github.com/magma-Devs/smart-router/blob/v1.8.0/docs/PROVIDER-LIFECYCLE-EVENTS.md

## v1.7.6 — 2026-12-01

### Highlights

Version 1.7.6 addresses connection lifecycle management within the RPC client and endpoint state tracker to prevent resource leaks during upstream instability. The router now actively preserves established JSON-RPC subscriptions when an upstream provider experiences temporary state changes or network interruptions. Alongside this subscription fix, the release corrects a bug that previously allowed interrupted requests to hang indefinitely. The gateway now explicitly finishes dropped calls, returning appropriate terminal states to the caller and freeing internal memory. For integrators, these fixes ensure more predictable client behavior and cleaner connection teardowns when upstream nodes fail.

### Changes

#### Bug fixes
- fix(endpointstate,rpcclient): preserve subscriptions and finish dropped calls (MAG-5934) ([#867]) [`17c04841`]

[#867]: https://github.com/magma-Devs/smart-router/pull/867
[`17c04841`]: https://github.com/magma-Devs/smart-router/commit/17c04841e77ebd603a47281ab6a247a68317b404

## v1.7.5 — 2026-12-01

### Highlights

Version 1.7.5 adjusts upstream routing behavior to improve JSON-RPC read reliability when querying specific block heights. If a JSON-RPC read requests a block by its number and receives a `null` response, the router no longer immediately returns this empty result to the caller. Instead, the gateway now triggers a failover to ask one additional provider before finalizing the response. This prevents false negatives caused by lagging upstream nodes that have not yet indexed the newly requested block. Beyond this routing fix, the release streamlines the compiled production binary by removing embedded test code, consolidating test fakes into a single implementation per role, and dropping the unused chain-tracker API to reduce the overall deployment footprint.

### Changes

#### Bug fixes
- refactor: move test code out of the router binary, drop unused chain-tracker API, and keep one test fake per role (MAG-4879) ([#772]) [`a7459dfd`]
- fix(rpcsmartrouter,relaycore): ask one more provider when a JSON-RPC read gets null for a block named by its number (MAG-5933) ([#866]) [`e4d9b732`]

[#772]: https://github.com/magma-Devs/smart-router/pull/772
[#866]: https://github.com/magma-Devs/smart-router/pull/866
[`a7459dfd`]: https://github.com/magma-Devs/smart-router/commit/a7459dfd49da318a7075f623c348fbb864e4cb91
[`e4d9b732`]: https://github.com/magma-Devs/smart-router/commit/e4d9b732ccdf2b96de3c027cbd3ef7870fc76946

## v1.7.4 — 2026-12-01

### Highlights

Version 1.7.4 introduces critical breaking changes to GraphQL write handling across all chains, requiring operators to update response parsing because writes refused by all upstream copies now return `Router-Write-Outcome: rejected`, while writes receiving only HTTP 429s—or 429s alongside 401, 402, or 403 statuses—now return HTTP 200 with an unknown reply instead of the vendor's 429. Furthermore, GraphQL writes that fail to send entirely now bypass masked mode to return HTTP 502 with `Router-Write-Outcome: not_sent` and a `NO_PROVIDER_ANSWER` code, and all GraphQL write replies now include a `Router-Tx-Hash` header when the digest is computable. Sui GraphQL error classification is also strictly overhauled: operators must adjust alerting because Sui writes that execute despite returning inside a 429 or 5xx now yield HTTP 200 with `Router-Write-Outcome: accepted`, while Sui read errors like version gaps or query timeouts now correctly trigger provider failover rather than failing the request, and parse failures or on-chain limits are now terminal caller errors. Beyond these breaking changes, observability and startup resilience are improved by expanding the `smartrouter_errors_total` metric to record the interface, sender, and subscription errors, and by automatically dropping chain error sections that fail validation at boot while incrementing a fallback gauge. Finally, this release stabilizes long-lived connections by failing new subscriptions over to the next endpoint up to the relay retry limit without penalizing URLs lacking subscription capacity, ensuring un-restorable WebSocket subscriptions receive a proper close frame, and correctly retrying HTTP rate limits that contain permanent JSON-RPC codes.

### Changes

#### ⚠ Breaking changes
- feat(chainlib,rpcsmartrouter)!: read Sui's GraphQL replies by Sui's own rows, and give an unknown write its digest (MAG-4909) ([#730]) [`dc098a1f`]
  - on Sui's GraphQL, a write copy that ran is served as HTTP 200 with its body and Router-Write-Outcome: accepted, also when it came back inside a 429 or a 5xx. A write that no copy ran, with a copy that may have run (a network refusal after submission, an object lock, an internal error, a timeout, no code, effects null, a bare 5xx), gets the router's unknown reply, HTTP 200 with write_outcome unknown and tx_hash, where it got the node's error or status. A Sui read error that the rows read as a provider behind or set lower, a simulate input not applied yet, a version gap, an operator limit or a query timeout is asked of another provider and not blamed: before, a BAD_USER_INPUT "behind" text and an operator limit or version gap were served as the caller's, and REQUEST_TIMEOUT and the internal error "Checkpoint in the future" were blamed on the provider. A codeless parse failure and an on-chain limit are served as the caller's, where they were retried, and so is an unsupported event filter, where it was asked of another provider. A null transaction or transactionEffects looked up by its digest is asked of one more provider, then served as an answer with no node-error header, and is never cached.
- feat(rpcsmartrouter,chainlib)!: say rejected or not_sent on every GraphQL write, add Router-Tx-Hash, and keep signed bytes out of the logs (MAG-5122) ([#773]) [`b36fba8a`]
  - a GraphQL write every copy refused gets Router-Write-Outcome: rejected. A GraphQL write every copy answered with 429, or with a 429 beside a 401, 402 or 403, gets HTTP 200 and the unknown reply in place of the vendor's 429, on every chain. A GraphQL write no copy of which was sent gets HTTP 502 with the message "no answer from upstream: not sent", write_outcome not_sent and tx_hash beside the code NO_PROVIDER_ANSWER, and masked mode no longer masks it. GraphQL write replies carry Router-Tx-Hash when the digest can be computed.

#### New Features
- feat(chainlib,rpcsmartrouter)!: read Sui's GraphQL replies by Sui's own rows, and give an unknown write its digest (MAG-4909) ([#730]) [`dc098a1f`]
- feat(rpcsmartrouter,chainlib)!: say rejected or not_sent on every GraphQL write, add Router-Tx-Hash, and keep signed bytes out of the logs (MAG-5122) ([#773]) [`b36fba8a`]
- feat(metrics,chainlib,relaycore,rpcsmartrouter): smartrouter_errors_total records the interface and who sent the attempt, and counts subscription errors (MAG-5598) ([#827]) [`ba34abb1`]
- feat(specvalidate,statetracker,metrics,rpcsmartrouter): drop a chain's errors section that fails validation at boot, with the fallback gauge and counter (MAG-5847) ([#862]) [`8f8bb219`]

#### Bug fixes
- fix(rpcsmartrouter): fail a new subscription over to the next endpoint, up to the relay retry limit (MAG-4730) ([#677]) [`19763f33`]
- fix: one init retry loop in the chain tracker, and a close frame for a WebSocket subscription the router could not restore (MAG-5022) ([#664]) [`e1010b1d`]
- fix(rpcsmartrouter): moving past a url with no room for a subscription spends none of its retries (MAG-4730) ([#859]) [`ab3264cc`]
- fix(rpcsmartrouter): reconcile gRPC endpoint health across relay attempts (MAG-5421) ([#852]) [`e9811162`]
- refactor(chainlib): share RPC message walks and resolve deduplication follow-ups (MAG-4924) ([#855]) [`3d59fbc4`]
- fix(relay): retry HTTP rate limits with permanent JSON-RPC codes ([#864]) [`dd93248d`]

#### Documentation updates
- docs(design): PRD for per-chain error classification in lava-specs (MAG-4910) ([#661]) [`935c0578`]

[#661]: https://github.com/magma-Devs/smart-router/pull/661
[#664]: https://github.com/magma-Devs/smart-router/pull/664
[#677]: https://github.com/magma-Devs/smart-router/pull/677
[#730]: https://github.com/magma-Devs/smart-router/pull/730
[#773]: https://github.com/magma-Devs/smart-router/pull/773
[#827]: https://github.com/magma-Devs/smart-router/pull/827
[#852]: https://github.com/magma-Devs/smart-router/pull/852
[#855]: https://github.com/magma-Devs/smart-router/pull/855
[#859]: https://github.com/magma-Devs/smart-router/pull/859
[#862]: https://github.com/magma-Devs/smart-router/pull/862
[#864]: https://github.com/magma-Devs/smart-router/pull/864
[`19763f33`]: https://github.com/magma-Devs/smart-router/commit/19763f33987c7548111874c1b4145af3a46ecad6
[`3d59fbc4`]: https://github.com/magma-Devs/smart-router/commit/3d59fbc40d4d2044c366aa7ec0848434e3a9b143
[`8f8bb219`]: https://github.com/magma-Devs/smart-router/commit/8f8bb219efb08b75e3fc840e9a709361ef8395d8
[`935c0578`]: https://github.com/magma-Devs/smart-router/commit/935c057835c9ec8268c79d0967b24cbc2a48fbc3
[`ab3264cc`]: https://github.com/magma-Devs/smart-router/commit/ab3264cc54c08e97f1cf4c4e1cbdcc14e4d4c04d
[`b36fba8a`]: https://github.com/magma-Devs/smart-router/commit/b36fba8af10979a801c747fb40dda7a9ddbb6435
[`ba34abb1`]: https://github.com/magma-Devs/smart-router/commit/ba34abb16bdf3b79c4efb2cfccc79cc78fbeed08
[`dc098a1f`]: https://github.com/magma-Devs/smart-router/commit/dc098a1f8e126ff9e680383016edf9e4c906da75
[`dd93248d`]: https://github.com/magma-Devs/smart-router/commit/dd93248d8aa3edc923cf625184eda25974757e0c
[`e1010b1d`]: https://github.com/magma-Devs/smart-router/commit/e1010b1dc36f35c2beaf9252e08a145094370343
[`e9811162`]: https://github.com/magma-Devs/smart-router/commit/e98111629729fa7c2b1cd3dc7314ec075b44dc15

## v1.7.3 — 2026-11-30

### Highlights

Version 1.7.3 introduces critical breaking changes to write handling and error classification, most notably that unserved JSON-RPC and Tendermint RPC writes now return HTTP 200 alongside the `Router-Write-Outcome` header and specific router error codes (such as `-32096 OUTCOME_UNKNOWN` or `-32091 PROVIDER_UNAVAILABLE`) instead of HTTP 5xx or 429 statuses, requiring operators to parse the response body for write failures rather than relying on HTTP status codes. Furthermore, writes are no longer retried after their initial fan-out—ignoring `router-relay-timeout` entirely—and batch requests containing writes now strictly return an array of individual response objects with matching `id` fields rather than a single `id: null` object, while writes requesting extensions via the `router-extension` header will now route as standard requests and return `Router-Extension-Unavailable`. Error classification strictness is also overhauled so that REST chain rows are keyed exclusively by interface family, requiring operators to update routing expectations and alerts because a 400 beyond-head error on an inapplicable chain family now maps to `USER_INVALID_REQUEST` without retries instead of `CHAIN_BLOCK_NOT_FOUND`. Additionally, EVM "already known" transaction errors are now restricted to chains serving EVM JSON-RPC, while unmatched `-32000` errors on non-EVM chains now map to `UNKNOWN_ERROR` under HTTP 2xx and no longer penalize the endpoint. Beyond these breaking changes, this release refines upstream routing by properly reading rate limits from individual batch elements and HTTP/2 `ENHANCE_YOUR_CALM` frames, while also ensuring NEAR errors are classified by their specific cause name so the correct NEAR row evaluates them. Finally, provider failover and stability are improved by preserving a provider's URL health at the epoch when a re-verification fails, counting GraphQL read faults toward the `--bench-after` threshold only when another provider successfully answers the same request, and restoring support for XRP Ledger subscriptions.

### Changes

#### ⚠ Breaking changes
- fix(common,rpcsmartrouter,statetracker)!: read the "already known" rows wherever the chain serves EVM JSON-RPC, and an unmatched -32000 elsewhere as unknown (MAG-5489) ([#778]) [`6efe8e34`]
  - on a chain that serves no EVM JSON-RPC, the error code of these replies' metrics, log lines and relay_end moves. A JSON-RPC error that says "already known", "AlreadyKnown" or "known transaction" moves from CHAIN_TX_ALREADY_KNOWN to the chain's own row or UNKNOWN_ERROR. On a read it is tried on another provider, so the client gets that provider's answer where it used to get the first node's error. A -32000 no row reads moves from NODE_SERVER_ERROR to UNKNOWN_ERROR under a 2xx, and is no longer counted against the endpoint; under any other status it takes its status's code. A reply the router forwards still goes to the client as the node sent it.
- fix!: tell a write's caller its outcome and hash in an HTTP 200 reply, and never send a write again (MAG-5232) ([#788]) [`b1f7db92`]
  - on JSON-RPC and Tendermint RPC, a write that no provider served gets HTTP 200 with the router's JSON-RPC error (-32096 OUTCOME_UNKNOWN, -32093 NO_PROVIDER_ANSWER, -32092 NO_PROVIDERS, -32091 PROVIDER_UNAVAILABLE) and Router-Write-Outcome. It used to get the node's 5xx or 429, a 500 "transaction status unclear", a 502, or the 500 of a refused strict pin. A write every copy answered with 429 is unknown. A node's own answer under a 5xx, such as bitcoind's errors or a "nonce too low" a gateway passes on, still goes back as it came. relay_end logs these writes with status 200. A write is never sent again after its fan-out, and ignores router-relay-timeout. When every provider failed, a provider fault beats a throttle or a refusal and a 429 beats a 403, on reads too. With every primary of its route ejected, a write reaches every backup and every ejected primary.
- fix(common)!: key chain rows by interface, so a node software's REST wording classifies its own chains only (MAG-5253) ([#813]) [`c294f583`]
  - a REST reply whose body is in the words of a node software its chain's family does not run is read by its status, not by that software's row; so is a GraphQL write, which is read as REST. The seven rows now read Substrate chains (the sidecar's two), CosmosSDK chains (the gateway's three), EVM chains (nodeos's and the gateway's, for EOS and CANTO), MultiversX chains (its one) and a chain with no family (all seven, as before). So a Substrate chain loses the gateway's, nodeos's and MultiversX's rows; a CosmosSDK chain the sidecar's, nodeos's and MultiversX's; an EVM chain the sidecar's and MultiversX's; a MultiversX chain the sidecar's, the gateway's and nodeos's; every other family, Sui's GraphQL writes included, all seven. Where a row no longer applies, a 400 beyond-head or "unknown block" body is USER_INVALID_REQUEST, not retried, where it was CHAIN_BLOCK_NOT_FOUND, retried on another provider; a 404 beyond-head body is NODE_DATA_NOT_HELD; a 500 with a beyond-head sentence, a pruned height, a malformed address, an unknown block hash or a transaction not found is NODE_INTERNAL_ERROR, blamed on the endpoint, where it got the row's verdict. On a family that owns rows, and on a chain with no family, a body carrying both a route phrase and a row's words takes the row. The error-code labels on those replies move with them.
- fix(rpcsmartrouter,chainlib)!: write replies under a status, per-request batch replies (MAG-5232) ([#850]) [`5badcf35`]
  - on JSON-RPC and Tendermint RPC, a write with a copy that may have run gets HTTP 200 and OUTCOME_UNKNOWN even when another copy is the node's own answer under a 4xx or 5xx, and so does a write every copy answered with EIP-1474's -32001 or -32002, a commit timeout, or the transaction already known, under a status. A batch holding a write gets an array, one object per request with an id, in place of one object with id null; a batch that no provider answered gets an array of the router's no-answer errors, outside masked mode; a batch of notifications gets no body. On every interface, a write that names extensions in router-extension is routed as one that names none, and its reply lists them in Router-Extension-Unavailable.

#### Bug fixes
- fix(common,rpcsmartrouter,statetracker)!: read the "already known" rows wherever the chain serves EVM JSON-RPC, and an unmatched -32000 elsewhere as unknown (MAG-5489) ([#778]) [`6efe8e34`]
- fix!: tell a write's caller its outcome and hash in an HTTP 200 reply, and never send a write again (MAG-5232) ([#788]) [`b1f7db92`]
- fix(routersession): read a failed type lookup only from the parser's exact unknown-type error, for every method's JSON request (MAG-5676) ([#846]) [`f0dd44af`]
- fix(chainlib,common): read a NEAR error by its cause name, so its own NEAR row classifies it (MAG-4253) ([#851]) [`11c4844c`]
- fix(rpcsmartrouter): keep a provider's url health at the epoch when its re-verify just failed (MAG-5855) ([#847]) [`233a4e4e`]
- fix(common)!: key chain rows by interface, so a node software's REST wording classifies its own chains only (MAG-5253) ([#813]) [`c294f583`]
- fix(common,chainlib,relaycore,rpcsmartrouter): read rate limits by provider code, batch element and HTTP/2 ENHANCE_YOUR_CALM (MAG-5487) ([#776]) [`536ccd5c`]
- fix(chainlib,rpcsmartrouter): count a GraphQL read's fault toward --bench-after only once another provider answers the same request (MAG-5417) ([#849]) [`10cddb9c`]
- fix(rpcsmartrouter,chainlib)!: write replies under a status, per-request batch replies (MAG-5232) ([#850]) [`5badcf35`]
- fix(rpcsmartrouter): serve XRP Ledger subscriptions (MAG-5830) ([#857]) [`5fa020a5`]

[#776]: https://github.com/magma-Devs/smart-router/pull/776
[#778]: https://github.com/magma-Devs/smart-router/pull/778
[#788]: https://github.com/magma-Devs/smart-router/pull/788
[#813]: https://github.com/magma-Devs/smart-router/pull/813
[#846]: https://github.com/magma-Devs/smart-router/pull/846
[#847]: https://github.com/magma-Devs/smart-router/pull/847
[#849]: https://github.com/magma-Devs/smart-router/pull/849
[#850]: https://github.com/magma-Devs/smart-router/pull/850
[#851]: https://github.com/magma-Devs/smart-router/pull/851
[#857]: https://github.com/magma-Devs/smart-router/pull/857
[`10cddb9c`]: https://github.com/magma-Devs/smart-router/commit/10cddb9cf977d2d461e5a438f7d6590719c1949b
[`11c4844c`]: https://github.com/magma-Devs/smart-router/commit/11c4844c54f1da20bddd1702f030b988db9efa19
[`233a4e4e`]: https://github.com/magma-Devs/smart-router/commit/233a4e4e8ddf5f737e1ba4250581a8b2a8f9cb5e
[`536ccd5c`]: https://github.com/magma-Devs/smart-router/commit/536ccd5cf00d356be9e368076d6ffd9d6e4f4753
[`5badcf35`]: https://github.com/magma-Devs/smart-router/commit/5badcf3562c2a6d617b59720faa2c1b95e8c4586
[`5fa020a5`]: https://github.com/magma-Devs/smart-router/commit/5fa020a5971ef5170f8c82fcbd9042c27e9e77c6
[`6efe8e34`]: https://github.com/magma-Devs/smart-router/commit/6efe8e3445a1354ebbf65bfb216b73cb6fc6baec
[`b1f7db92`]: https://github.com/magma-Devs/smart-router/commit/b1f7db927fdec55e9610420ff97a9b5952ac6bcf
[`c294f583`]: https://github.com/magma-Devs/smart-router/commit/c294f583a3810936807579fa48918f6a8920c532
[`f0dd44af`]: https://github.com/magma-Devs/smart-router/commit/f0dd44af3300bc2b86b9cdd2da218ba9f7459dfe

## v1.7.2 — 2026-11-29

### Highlights

Version 1.7.2 introduces several breaking changes to error handling and protocol strictness, starting with Stellar RPC `sendTransaction` broadcasts: refusals are now treated as node errors rather than successful answers, meaning clients will now see `router-identified-node-error: true` in the response, and ambiguous refusals alongside disconnected nodes now return HTTP 500 "transaction status unclear" instead of HTTP 200. Additionally, gRPC error reporting is strictly overhauled so that malformed JSON gRPC requests are rejected immediately with `INVALID_ARGUMENT` and the request ID in `router-guid` before any provider is selected, requiring clients to send strictly valid JSON instead of relying on the router to pass through malformed bodies that previously returned `Unknown` or falsely reported a write as submitted. Furthermore, gRPC subscriptions that fail to start now return the router's own status codes—such as `RESOURCE_EXHAUSTED` for limits or `UNIMPLEMENTED` for non-streaming methods—instead of raw error text, and CometBFT request errors now correctly map to `USER_INVALID_PARAMS` or `CHAIN_DATA_NOT_AVAILABLE` in metrics and logs instead of `NODE_INTERNAL_ERROR`, requiring operators to update any alerts depending on the old error codes. Beyond these breaking protocol corrections, this release refines upstream routing by ensuring bitcoind errors (`-8`, `-5`, `-22`, `-3`), java-tron `{"Error"}` 2xx responses, and Aptos HTTP 507 `mempool_is_full` replies correctly trigger provider failover rather than blaming the endpoint. Caching behavior is also tightened to never cache `null`, empty arrays `[]`, single-element batches, or pinned requests, while a new performance optimization caches gRPC reflection misses for one `reflection-timeout` to eliminate redundant node lookups. Finally, routing precision is improved by restricting running routers to the exact methods listed in a node URL's configuration, properly appending client REST paths under the node's configured path, and allowing head-stalled URLs to recover during idle chain periods.

### Changes

#### ⚠ Breaking changes
- fix(chainlib)!: treat a Stellar RPC sendTransaction refusal as the node's error, not the answer (MAG-5448) ([#784]) [`a82a793f`]
  - on Stellar RPC (XLM, XLMT) sendTransaction, a broadcast returns another node's PENDING or DUPLICATE instead of a TRY_AGAIN_LATER or ERROR that arrived first, and a refusal that reaches the client carries router-identified-node-error: true. A refusal next to a node whose connection was cut, or that never answered, now gets HTTP 500 "transaction status unclear" instead of the refusal with 200.
- fix(chainlib,rpcsmartrouter)!: a gRPC subscription that cannot start gets the router's own status, and an undelivered call's error writes the node's address as [address] (MAG-5697) ([#820]) [`17ed31a4`]
  - a gRPC client whose subscription cannot start gets the router's own status with router-guid, instead of the router's error text: RESOURCE_EXHAUSTED "subscription limit reached" at a subscription limit; INVALID_ARGUMENT for a request the method's input message does not read (JSON) or does not decode (binary); UNIMPLEMENTED "the method is not a server-streaming method" for a method the node does not describe as server-streaming; and UNAVAILABLE "subscription could not be started" otherwise.
- fix(routersession,chainlib,rpcsmartrouter)!: refuse a JSON gRPC request the method's message cannot read as the caller's mistake (MAG-5676) ([#791]) [`d22460c5`]
  - a gRPC request with a JSON body that is cut short, does not parse, or puts { or [ in front of other bytes gets INVALID_ARGUMENT, "the request message is not valid JSON for the method", with the request id in router-guid, before any provider is picked. A unary request whose JSON value does not fit the method's message gets the same answer, and no provider receives it. Before, such requests got Unknown, or UNAVAILABLE for a cut-short read, and a write was reported as possibly submitted.
- fix(common,chainlib)!: read CometBFT's request errors, a failed abci_query's log and the REST block-beyond-head sentences by who they are about (MAG-5829) ([#821]) [`41d037cd`]
  - the error code of these replies' metrics, log lines and relay_end moves. CometBFT's request errors move from NODE_INTERNAL_ERROR to USER_INVALID_PARAMS or CHAIN_DATA_NOT_AVAILABLE. A failed abci_query's log no longer takes an at-fault or rate-limit code. A REST 400 that quotes a beyond-head sentence moves from CHAIN_BLOCK_NOT_FOUND to USER_INVALID_REQUEST. relay_end's error for a failed abci_query is "abci query failed: code <code>, codespace <codespace>: <log>". A caller's mistake is answered by the first node. The client's body is unchanged.

#### Dependency updates
- fix(deps): bump fasthttp to v1.80.0 so GO-2026-4950 leaves the SBOM (MAG-5794) ([#824]) [`06d90c6f`]

#### New Features
- feat(specvalidate): the spec validator's per-section rules, the errors schema and the write-method export (MAG-5604) ([#828]) [`bda1e2b0`]

#### Bug fixes
- fix(rpcsmartrouter): never cache a result of null or [], a batch with one, or a pinned request's answer (MAG-5249) ([#819]) [`501e6be5`]
- fix(common,rpcsmartrouter): send a client's REST path under the node url's own path, and the node url's parameters as configured (MAG-5699) ([#825]) [`f2768a21`]
- fix(chainlib)!: treat a Stellar RPC sendTransaction refusal as the node's error, not the answer (MAG-5448) ([#784]) [`a82a793f`]
- fix(chainlib,rpcsmartrouter): treat java-tron's single-member {"Error"} 2xx as a node error (MAG-5449) ([#781]) [`5ede8284`]
- fix(common): read bitcoind's -8 and -5 by their own rows, so another provider is asked and the endpoint is not blamed (MAG-4448) ([#748]) [`113dede4`]
- fix(common,rpcsmartrouter): read bitcoind's -22 and -3 by their own rows, and score a JSON-RPC 5xx by the answer in its body (MAG-5674) ([#789]) [`e63b8954`]
- fix(rpcsmartrouter): let a head-stalled url come back while its chain is idle (MAG-5742) ([#816]) [`8854ad67`]
- fix(chainlib,rpcsmartrouter): treat an HTML 2xx reply to a REST write as a node error (MAG-3971) ([#796]) [`916fe549`]
- fix(common): STRKS is Starknet through its import of STRK, not a family root of its own (MAG-5607) ([#838]) [`9f4447b9`]
- fix(routersession): remember for one reflection-timeout what a node does not describe, so a JSON gRPC request for it costs the node one lookup (MAG-5831) ([#823]) [`e735a5f2`]
- fix(utils,parser,chainlib,rpcsmartrouter): redact a log field before it is cut, a node's message in the head read's error and the health rows, and a quoted url query value (MAG-5698) ([#826]) [`16715b70`]
- fix(chainlib,rpcsmartrouter)!: a gRPC subscription that cannot start gets the router's own status, and an undelivered call's error writes the node's address as [address] (MAG-5697) ([#820]) [`17ed31a4`]
- fix(routersession,chainlib,rpcsmartrouter)!: refuse a JSON gRPC request the method's message cannot read as the caller's mistake (MAG-5676) ([#791]) [`d22460c5`]
- fix(common,chainlib)!: read CometBFT's request errors, a failed abci_query's log and the REST block-beyond-head sentences by who they are about (MAG-5829) ([#821]) [`41d037cd`]
- fix(routersession,rpcsmartrouter): a node url's methods list restricts what a running router sends it (MAG-5667) ([#787]) [`9ca7fdd2`]
- fix(routersession,rpcsmartrouter): match the node's NotFound by its whole text, and give a failed type lookup its own error (MAG-5676) ([#843]) [`1946d2bf`]
- fix(common,chainlib,rpcsmartrouter): read Aptos's 507 mempool_is_full as the node's refusal of the transaction, not a provider fault (MAG-5832) ([#829]) [`1caa90cb`]

#### Other work
- perf(chainlib,relaycore): scan a JSON-RPC batch element once, and read a clean reply for a node error once (MAG-5810) ([#831]) [`71cc58a3`]

[#748]: https://github.com/magma-Devs/smart-router/pull/748
[#781]: https://github.com/magma-Devs/smart-router/pull/781
[#784]: https://github.com/magma-Devs/smart-router/pull/784
[#787]: https://github.com/magma-Devs/smart-router/pull/787
[#789]: https://github.com/magma-Devs/smart-router/pull/789
[#791]: https://github.com/magma-Devs/smart-router/pull/791
[#796]: https://github.com/magma-Devs/smart-router/pull/796
[#816]: https://github.com/magma-Devs/smart-router/pull/816
[#819]: https://github.com/magma-Devs/smart-router/pull/819
[#820]: https://github.com/magma-Devs/smart-router/pull/820
[#821]: https://github.com/magma-Devs/smart-router/pull/821
[#823]: https://github.com/magma-Devs/smart-router/pull/823
[#824]: https://github.com/magma-Devs/smart-router/pull/824
[#825]: https://github.com/magma-Devs/smart-router/pull/825
[#826]: https://github.com/magma-Devs/smart-router/pull/826
[#828]: https://github.com/magma-Devs/smart-router/pull/828
[#829]: https://github.com/magma-Devs/smart-router/pull/829
[#831]: https://github.com/magma-Devs/smart-router/pull/831
[#838]: https://github.com/magma-Devs/smart-router/pull/838
[#843]: https://github.com/magma-Devs/smart-router/pull/843
[`06d90c6f`]: https://github.com/magma-Devs/smart-router/commit/06d90c6fbb2d9154bdc1c8a958a74fd760625ecc
[`113dede4`]: https://github.com/magma-Devs/smart-router/commit/113dede4ae286645fa961d137f1f6fc0f9d89fef
[`16715b70`]: https://github.com/magma-Devs/smart-router/commit/16715b70be91af523f3136380fdbcc5ae39d7a95
[`17ed31a4`]: https://github.com/magma-Devs/smart-router/commit/17ed31a49ee12e53222bf836610284a5b275400d
[`1946d2bf`]: https://github.com/magma-Devs/smart-router/commit/1946d2bf449ecb919a94138a56186dba365ac7c6
[`1caa90cb`]: https://github.com/magma-Devs/smart-router/commit/1caa90cb18a1511b254acb83385ad070176f901b
[`41d037cd`]: https://github.com/magma-Devs/smart-router/commit/41d037cd7da4686dca3da6937fc0782defb62db6
[`501e6be5`]: https://github.com/magma-Devs/smart-router/commit/501e6be5357cde810f8d5a6028915edd660a117a
[`5ede8284`]: https://github.com/magma-Devs/smart-router/commit/5ede828439f03f63e7dc0e71732456f3e1e4e227
[`71cc58a3`]: https://github.com/magma-Devs/smart-router/commit/71cc58a37e170c227a7594b4c01222c4acb513bb
[`8854ad67`]: https://github.com/magma-Devs/smart-router/commit/8854ad67ddb9b377bf5db40594d965f5b325c080
[`916fe549`]: https://github.com/magma-Devs/smart-router/commit/916fe549ee0f2259e8496a06a8bf793f0ef4d783
[`9ca7fdd2`]: https://github.com/magma-Devs/smart-router/commit/9ca7fdd25f72a15a1c03304575f090141a334793
[`9f4447b9`]: https://github.com/magma-Devs/smart-router/commit/9f4447b9d77d110f89667ad4b0982a83aed47889
[`a82a793f`]: https://github.com/magma-Devs/smart-router/commit/a82a793f9d74390c3131dd4d17bb94801c0b3f75
[`bda1e2b0`]: https://github.com/magma-Devs/smart-router/commit/bda1e2b0ba07477362a954f6ddc9328cfcbb83bc
[`d22460c5`]: https://github.com/magma-Devs/smart-router/commit/d22460c54f17af9dc1e8e4711c7c37a3a0d14ef4
[`e63b8954`]: https://github.com/magma-Devs/smart-router/commit/e63b89546ab0608d767dcfad9faa8ab602d55e0d
[`e735a5f2`]: https://github.com/magma-Devs/smart-router/commit/e735a5f22eac0f223675b399834a5dabf70dd5f9
[`f2768a21`]: https://github.com/magma-Devs/smart-router/commit/f2768a2126979215af82533c227f48fccaef517a

## v1.7.1 — 2026-11-26

### Highlights

Version 1.7.1 introduces several breaking changes that require operator action, starting with the removal of the bundled `LAVA` chain specification from the `specs/` directory; configurations serving LAVA must now explicitly load it via `--use-static-spec https://github.com/Magma-Devs/lava-specs`. Additionally, requests directed by the `router-select-provider` header no longer fail over to other nodes by default, and the `router-select-provider-strict` header is completely removed; clients must now send `router-select-provider-allow-retry: true` to retain the previous hedging and retry behavior. gRPC error handling is also strictly overhauled: unserved methods and bidirectional streams now return `UNIMPLEMENTED` instead of `UNKNOWN` or hanging, unanswered calls return `UNAVAILABLE` or `DEADLINE_EXCEEDED` rather than `UNKNOWN`, and the `grpc.health.v1` endpoint now correctly answers instead of returning `INTERNAL`. Furthermore, refused transaction broadcasts on Tendermint, Cosmos, and Tron—along with CometBFT errors parsed from `error.data`—are now treated as node errors rather than successful answers, injecting `router-identified-node-error: true` into the response and logging the exact refusal code in the `smartrouter_errors_total` metric instead of `UNKNOWN_ERROR` or `NODE_INTERNAL_ERROR`. Beyond these strict protocol corrections, this release stabilizes stateful write methods so that a `slot-already-used` reply never triggers a retry, flattens XRP Ledger WebSocket requests for `rippled` compatibility, and ensures that node-cancelled WebSocket subscriptions correctly terminate the client connection.

### Changes

#### ⚠ Breaking changes
- fix(routersession,chainlib)!: a gRPC connection cut during the call is no reply, and the client gets the router's own status without addresses (MAG-5130) ([#810]) [`b2118372`]
  - a gRPC caller whose call no provider answered gets UNAVAILABLE (DEADLINE_EXCEEDED when a provider timed out and none answered) with the router's sentence and router-guid, instead of UNKNOWN with the {"Error_GUID","Error"} text. A connection cut during the call gives that reply, or the next provider's answer, instead of status 14 with grpc-go's text.
- fix(chainlib)!: treat a refused broadcast as the node's error on Tendermint, Cosmos gRPC and Tron, not the answer (MAG-5323) (#769) ([#811]) [`5e4fc577`]
  - on Tendermint RPC broadcast_tx_sync and broadcast_tx_commit, Cosmos gRPC BroadcastTx, and Tron /wallet/broadcasttransaction and /wallet/broadcasthex, a broadcast returns another node's acceptance instead of a refusal that arrived first, and a refusal that reaches the client carries router-identified-node-error: true. A refusal next to a node that did not answer (silent, timed out, or cut off after the request was sent) now ends as "transaction status unclear" with HTTP 500, not as the refusal; with a silent node that comes when the write's budget runs out. smartrouter_errors_total counts each refusal under its code, and relay_end reports it as node_error. A Tron NO_CONNECTION, or a NOT_ENOUGH_EFFECTIVE_CONNECTION before the node took the transaction, now counts toward --bench-after and the availability score. A Tron SERVER_BUSY holds the endpoint off.
- fix(chainlib,rpcsmartrouter)!: refuse the gRPC calls the router does not serve before any provider, and answer the gRPC health check (MAG-5133) ([#764]) [`7909b9c0`]
  - a gRPC caller now gets UNIMPLEMENTED for a method the chain spec switched off (was UNKNOWN), for a server stream the spec does not name (was UNKNOWN), and for a client stream or a two-way stream (were relayed as a single-reply call, or hung). The grpc.health.v1 service now answers (it failed with INTERNAL).
- chore!: drop the bundled Lava chain spec and the remaining Lava names (MAG-5749) ([#818]) [`91d14eac`]
  - the bundled specs/ directory no longer holds the LAVA chain. A config that serves LAVA loads its spec from the lava-specs catalog (--use-static-spec https://github.com/Magma-Devs/lava-specs).
- fix(chainlib,common)!: read CometBFT's error.data, so a duplicate, a full mempool or a pruned height is not the endpoint's fault (MAG-5325) ([#794]) [`4d65bde5`]
  - the error-code label of these replies' metrics and log lines moves from NODE_INTERNAL_ERROR to the codes above, and the logged message carries the data. The client's body is unchanged.
- fix(chainlib)!: flag a refused Cosmos REST broadcast as the node's error and classify it by its code (MAG-5451) ([#783]) [`b2040a3a`]
  - a Cosmos REST broadcast that every node refuses now carries router-identified-node-error: true. Its smartrouter_errors_total label is the refusal's code instead of UNKNOWN_ERROR or an HTTP status row. When nodes refuse with different codes, the client gets the first refusal, not the one the old rows called non-retryable. A refusal that arrives after a sibling's acceptance no longer resets the refuser's failure count. relay_end's error and error_code name the refusal and its code row.
- fix(protocol)!: a router-select-provider request is answered by the named node or fails; router-select-provider-allow-retry opts in to failover (MAG-5711) ([#802]) [`5fd3f4a8`]
  - a request with router-select-provider is no longer retried or hedged on another node, and is no longer served by a fresher node when the named node lags the chain tip. Send router-select-provider-allow-retry: true with it to keep the previous behaviour. router-select-provider-strict is removed and has no effect.

#### Dependency updates
- fix(deps): bump gorilla/websocket to the commit that fixes GO-2026-6278 (MAG-5732) ([#808]) [`556d077b`]
- chore(deps): bump the github-actions group across 1 directory with 2 updates ([#836]) [`00f1b29c`]
- chore(deps): bump github.com/tidwall/gjson from 1.20.3 to 1.20.6 ([#834]) [`55cce94a`]
- chore(deps): bump github.com/tidwall/sjson from 1.2.9 to 1.2.11 ([#832]) [`336cbfe0`]
- chore(deps): bump github.com/klauspost/compress from 1.20.4 to 1.20.5 ([#833]) [`d8850ab5`]
- chore(deps): bump golang.org/x/net from 0.62.0 to 0.63.0 ([#835]) [`f45706c2`]

#### New Features
- feat(chainlib,rpcsmartrouter): read each copy of a Sui gRPC send by Sui's rows, and record its digest (MAG-5186) ([#767]) [`44ad6d55`]
- feat(keeper,relaycore): write methods stay stateful whatever the spec says, and a slot-already-used reply never refuses a write or sends it again (MAG-5593) ([#812]) [`550ad9e0`]
- feat(common,chainlib,relaycore): the error record every reader builds, the shapes engine, the answer rows and replies as fixtures per interface (MAG-5595) ([#814]) [`76c23d20`]
- feat(common,relaycore): the classification order — the prefix ahead of spec rows, and the XRP rows that stay in code (MAG-5597) ([#815]) [`8abd9576`]

#### Bug fixes
- fix(chainlib): publish the gRPC listener's address once its parser is set up, and skip one allocation count under -race (MAG-5710) ([#799]) [`1b393242`]
- fix(release): list breaking chore commits and chore(deps) bumps in the generated changelog (MAG-5733) ([#809]) [`3e2d2e5b`]
- fix(routersession,chainlib)!: a gRPC connection cut during the call is no reply, and the client gets the router's own status without addresses (MAG-5130) ([#810]) [`b2118372`]
- fix(chainlib)!: treat a refused broadcast as the node's error on Tendermint, Cosmos gRPC and Tron, not the answer (MAG-5323) (#769) ([#811]) [`5e4fc577`]
- fix(chainlib,rpcsmartrouter)!: refuse the gRPC calls the router does not serve before any provider, and answer the gRPC health check (MAG-5133) ([#764]) [`7909b9c0`]
- fix(routersession,chainlib): stop four unit tests flaking under load, at their causes (MAG-4919) ([#771]) [`2631e5ea`]
- fix(routersession): keep the blocks an add-on release does not readmit, and never claim a sticky session to a dead primary (MAG-5078) ([#749]) [`eacb8cdc`]
- fix(routersession): flatten XRP Ledger WebSocket requests so rippled reads them (MAG-5452) ([#782]) [`18e9a1aa`]
- fix(rpcsmartrouter): a gRPC RESOURCE_EXHAUSTED that asks for a wait is a rate limit (MAG-5488) ([#777]) [`de0fb8e8`]
- fix(routersession,rpcsmartrouter): release a JSON gRPC relay this node gave no method definition for without scoring or benching its endpoint (MAG-5675) ([#790]) [`ae305470`]
- fix(common): file a REST 5xx no status row names as a provider fault (MAG-5490) ([#779]) [`54cabc56`]
- fix(common): read an HTTP status only where the router wrote it, not inside a node's own text (MAG-5324) ([#795]) [`59252ced`]
- fix(chainlib,common)!: read CometBFT's error.data, so a duplicate, a full mempool or a pruned height is not the endpoint's fault (MAG-5325) ([#794]) [`4d65bde5`]
- fix(chainstate): keep a load balancer's bad backend from moving a single-endpoint tip (MAG-5080) ([#766]) [`a49ffa1b`]
- fix(chainlib)!: flag a refused Cosmos REST broadcast as the node's error and classify it by its code (MAG-5451) ([#783]) [`b2040a3a`]
- fix(chainlib): read a Cosmos tx_response code as a node error on the broadcast only, not on a read (MAG-5326) ([#792]) [`16cee79c`]
- fix(chainstate): let a single-url tip that starts on a load balancer's absurd block give way to the honest head (MAG-5450) ([#785]) [`b64640e5`]
- fix(tracing): record a gRPC relay's status code as rpc.grpc.status_code, not http.status_code (MAG-5444) ([#805]) [`1a91a755`]
- fix(chainlib,grpcproxy): answer a request whose body does not decode with an error, and keep serving when a handler fails (MAG-5673) ([#786]) [`aaf35420`]
- fix(chainlib,rpcsmartrouter): run a url's own checks before its add-ons', and make a check the deadline cut off cost nothing (MAG-3950) ([#801]) [`8d2aede8`]
- fix(protocol)!: a router-select-provider request is answered by the named node or fails; router-select-provider-allow-retry opts in to failover (MAG-5711) ([#802]) [`5fd3f4a8`]
- fix(rpcsmartrouter,relaycore): name a request on the cross-validation events and /debug/relay-errors as relay_end names it (MAG-5422) ([#793]) [`6f91c6b3`]
- fix(rpcsmartrouter): advance the rs_ subscription id counter by a random stride, like the numeric ids (MAG-5438) ([#804]) [`65f74295`]
- fix(chainlib): end a WebSocket subscription the node cancels, instead of dropping the cancel frame (MAG-5327) ([#807]) [`7dc62a37`]

#### Other work
- chore!: drop the bundled Lava chain spec and the remaining Lava names (MAG-5749) ([#818]) [`91d14eac`]

[#749]: https://github.com/magma-Devs/smart-router/pull/749
[#764]: https://github.com/magma-Devs/smart-router/pull/764
[#766]: https://github.com/magma-Devs/smart-router/pull/766
[#767]: https://github.com/magma-Devs/smart-router/pull/767
[#771]: https://github.com/magma-Devs/smart-router/pull/771
[#777]: https://github.com/magma-Devs/smart-router/pull/777
[#779]: https://github.com/magma-Devs/smart-router/pull/779
[#782]: https://github.com/magma-Devs/smart-router/pull/782
[#783]: https://github.com/magma-Devs/smart-router/pull/783
[#785]: https://github.com/magma-Devs/smart-router/pull/785
[#786]: https://github.com/magma-Devs/smart-router/pull/786
[#790]: https://github.com/magma-Devs/smart-router/pull/790
[#792]: https://github.com/magma-Devs/smart-router/pull/792
[#793]: https://github.com/magma-Devs/smart-router/pull/793
[#794]: https://github.com/magma-Devs/smart-router/pull/794
[#795]: https://github.com/magma-Devs/smart-router/pull/795
[#799]: https://github.com/magma-Devs/smart-router/pull/799
[#801]: https://github.com/magma-Devs/smart-router/pull/801
[#802]: https://github.com/magma-Devs/smart-router/pull/802
[#804]: https://github.com/magma-Devs/smart-router/pull/804
[#805]: https://github.com/magma-Devs/smart-router/pull/805
[#807]: https://github.com/magma-Devs/smart-router/pull/807
[#808]: https://github.com/magma-Devs/smart-router/pull/808
[#809]: https://github.com/magma-Devs/smart-router/pull/809
[#810]: https://github.com/magma-Devs/smart-router/pull/810
[#811]: https://github.com/magma-Devs/smart-router/pull/811
[#812]: https://github.com/magma-Devs/smart-router/pull/812
[#814]: https://github.com/magma-Devs/smart-router/pull/814
[#815]: https://github.com/magma-Devs/smart-router/pull/815
[#818]: https://github.com/magma-Devs/smart-router/pull/818
[#832]: https://github.com/magma-Devs/smart-router/pull/832
[#833]: https://github.com/magma-Devs/smart-router/pull/833
[#834]: https://github.com/magma-Devs/smart-router/pull/834
[#835]: https://github.com/magma-Devs/smart-router/pull/835
[#836]: https://github.com/magma-Devs/smart-router/pull/836
[`00f1b29c`]: https://github.com/magma-Devs/smart-router/commit/00f1b29c873cbb8af45158dfb73f2f99e76a3a7f
[`16cee79c`]: https://github.com/magma-Devs/smart-router/commit/16cee79cde192d433d2fed3e51e42592a2ddd963
[`18e9a1aa`]: https://github.com/magma-Devs/smart-router/commit/18e9a1aa3d0c4f54b721dc1fe48d1eecd2a0dc20
[`1a91a755`]: https://github.com/magma-Devs/smart-router/commit/1a91a75522e22eb653a8d528029a1e5b588dfafe
[`1b393242`]: https://github.com/magma-Devs/smart-router/commit/1b393242769691f8d7ae6a0b889bc334e68a72bd
[`2631e5ea`]: https://github.com/magma-Devs/smart-router/commit/2631e5eae86d38510019d724543d6bea13f4d8eb
[`336cbfe0`]: https://github.com/magma-Devs/smart-router/commit/336cbfe04a7aa9fc512dd6ce6fbc53017ed419bc
[`3e2d2e5b`]: https://github.com/magma-Devs/smart-router/commit/3e2d2e5b27bfe32ff92f584fbc3eb8083e0ebfb3
[`44ad6d55`]: https://github.com/magma-Devs/smart-router/commit/44ad6d55f35985a05a4df15ef9172f2f6843d1eb
[`4d65bde5`]: https://github.com/magma-Devs/smart-router/commit/4d65bde5271de61da51013bf2d16ba8d48d01113
[`54cabc56`]: https://github.com/magma-Devs/smart-router/commit/54cabc56a2415e7fae61584c5807498bd71a1c91
[`550ad9e0`]: https://github.com/magma-Devs/smart-router/commit/550ad9e0cd0f03682564e86367f1ece2da3bb64f
[`556d077b`]: https://github.com/magma-Devs/smart-router/commit/556d077bfedd23ce97b664b3a97c51d67ce8f726
[`55cce94a`]: https://github.com/magma-Devs/smart-router/commit/55cce94a80760db7c9532693a19743364a9e5342
[`59252ced`]: https://github.com/magma-Devs/smart-router/commit/59252ced3086b72d8d49609ea7a0755259fc17db
[`5e4fc577`]: https://github.com/magma-Devs/smart-router/commit/5e4fc577c4cc6dfb414d5383f0f2371fdba5ea80
[`5fd3f4a8`]: https://github.com/magma-Devs/smart-router/commit/5fd3f4a8b20dc877c7f2367e5643185a56befe3a
[`65f74295`]: https://github.com/magma-Devs/smart-router/commit/65f74295138428431b1313e0dd3409a919949064
[`6f91c6b3`]: https://github.com/magma-Devs/smart-router/commit/6f91c6b3f7bba3c41d00825cc0bb961a1984cf54
[`76c23d20`]: https://github.com/magma-Devs/smart-router/commit/76c23d20417cd8a7d457035e0ea8c1b248f128b1
[`7909b9c0`]: https://github.com/magma-Devs/smart-router/commit/7909b9c077669882971b1f70b1550c58de78bcfd
[`7dc62a37`]: https://github.com/magma-Devs/smart-router/commit/7dc62a37ae9c9ab9dbd2b833d4d6309939ad8403
[`8abd9576`]: https://github.com/magma-Devs/smart-router/commit/8abd95764b034e00a88daf4648732fc7eff8d4cc
[`8d2aede8`]: https://github.com/magma-Devs/smart-router/commit/8d2aede8402eb25287412be261499a03f0a42c69
[`91d14eac`]: https://github.com/magma-Devs/smart-router/commit/91d14eac5ab347cba325f801a248059b5eecb2c6
[`a49ffa1b`]: https://github.com/magma-Devs/smart-router/commit/a49ffa1b3f216e83f714bfd9b3aeb4b654f46361
[`aaf35420`]: https://github.com/magma-Devs/smart-router/commit/aaf35420d83dd53bb80a2e10b585219adb4d9072
[`ae305470`]: https://github.com/magma-Devs/smart-router/commit/ae3054704b908f49989932fb9ad2144db2315aba
[`b2040a3a`]: https://github.com/magma-Devs/smart-router/commit/b2040a3af119ef0c7d1caa6fae68d421eb83125b
[`b2118372`]: https://github.com/magma-Devs/smart-router/commit/b211837200af382b3a0f21dade25690f38939e94
[`b64640e5`]: https://github.com/magma-Devs/smart-router/commit/b64640e58c78332d935f068d7e37cf2a49a44054
[`d8850ab5`]: https://github.com/magma-Devs/smart-router/commit/d8850ab510e62f5442b7a6efe1b380de0d4092ef
[`de0fb8e8`]: https://github.com/magma-Devs/smart-router/commit/de0fb8e88bc89155e5658128c277dd6c78d7edab
[`eacb8cdc`]: https://github.com/magma-Devs/smart-router/commit/eacb8cdcf700c04e269b32d34b3cac25dd01d513
[`f45706c2`]: https://github.com/magma-Devs/smart-router/commit/f45706c27009d97ca70022b0871b82d51039b3e7

## v1.7.0 — 2026-11-23

### Highlights

> [!WARNING]
> **Breaking: a hard cut with no compatibility alias.** Every `Lava-*` / `lava-*` name the router owns on the wire has a new name, and so do `Smart-Router-Version`, `smartrouter-internal-probe` and the default health path `/lava/health`. A router of this version understands only the new names; every earlier router understands only the old ones. No name is accepted in both spellings, in either direction. A request that still carries an old directive header gets no error: the router does not recognise the header, does not apply it and does not forward it to the node. A client that still reads an old reply header finds it absent. A probe on the old health path no longer reaches the health handler. Rename every name listed under "Breaking changes: what to change before you upgrade" on the client, gateway and monitoring side in the same window as the router upgrade.

Version 1.7.0 is version 1.6.9 plus one change, [#693]: the router's wire surface moves off the `Lava-*` / `lava-*` names. Reply headers become `Router-*`, directive headers become `router-*`, `Smart-Router-Version` becomes `Router-Version`, `smartrouter-internal-probe` becomes `router-internal-probe`, and the default health path moves from `/lava/health` to `/router/health`. The gRPC metadata keys, the websocket limit headers, the header the chain fetcher sends upstream, the internal gRPC trailers, the cache-key salt for explicit extension requests, the gRPC proxy codec name and one JSON field of `RelaySession` and `Badge` move with them. Only names change: the header values, the statuses and the reply bodies are the ones 1.6.9 sends, apart from the text listed under "Text that changes with the names". The `smartrouter` binary, its flag names, its config keys and its `smartrouter_*` metric names keep their names. An upgrade from 1.6.8 or earlier also takes every change of 1.6.9, including its 18 breaking changes; see "Upgrading from v1.6.8" below.

### Breaking changes: what to change before you upgrade

Each table lists every renamed name, old on the left and new on the right, in the spelling of the router's code. HTTP header names are case-insensitive, and the HTTP listeners write each name with every word capitalized (`router-user-request-type` is sent as `Router-User-Request-Type`), so match them without regard to case. On the gRPC interface the same names travel as metadata keys, which gRPC lowercases (`router-guid`, `router-provider-address`).

#### Reply headers

Headers the router adds to a reply. 28 names.

| Old name | New name | Sent |
|---|---|---|
| `Lava-Provider-Address` | `Router-Provider-Address` | the provider that answered, `Cached` on a cache hit, or the comma-separated list of the providers tried |
| `Lava-Retries` | `Router-Retries` | when the request was retried at least once |
| `Lava-Guid` | `Router-Guid` | the request id, on replies and on the router's own refusals |
| `Lava-Relay-Protocol` | `Router-Relay-Protocol` | the protocol of the upstream connection that served the request |
| `Lava-Write-Outcome` | `Router-Write-Outcome` | the verdict of a GraphQL write |
| `Lava-Extension-Unavailable` | `Router-Extension-Unavailable` | when the request asked for an extension no node offers |
| `Lava-Relay-Timeout-Applied` | `Router-Relay-Timeout-Applied` | when the request carried `router-relay-timeout` |
| `Lava-Cache-Tier` | `Router-Cache-Tier` | when the request carried `router-debug-relay` |
| `Lava-Cache-Outcome` | `Router-Cache-Outcome` | when the request carried `router-debug-relay` |
| `Lava-Cache-Backend` | `Router-Cache-Backend` | on a cache hit, under `--debug-relays` |
| `Lava-Errored-Providers` | `Router-Errored-Providers` | when the request carried `router-debug-relay` and a provider errored |
| `Lava-Node-Errors-providers` | `Router-Node-Errors-Providers` | when the request carried `router-debug-relay` and a node returned an error |
| `Lava-Reported-Providers` | `Router-Reported-Providers` | the constant is renamed; no code path sends it |
| `lava-user-request-type` | `router-user-request-type` | the API name of the request, on every relayed reply |
| `lava-stateful-api` | `router-stateful-api` | on a stateful API |
| `lava-fast-tx-participants` | `router-fast-tx-participants` | on a stateful API, the providers that received the request |
| `lava-parsed-requested-block` | `router-parsed-requested-block` | when the request carried `router-debug-relay` |
| `lava-identified-node-error` | `router-identified-node-error` | when the reply is the node's own error |
| `lava-hedge-triggered` | `router-hedge-triggered` | when a hedge attempt was sent |
| `lava-selection-stats` | `router-selection-stats` | under `--enable-selection-stats` |
| `lava-cross-validation-status` | `router-cross-validation-status` | on a cross-validated request |
| `lava-cross-validation-all-providers` | `router-cross-validation-all-providers` | on a cross-validated request |
| `lava-cross-validation-agreeing-providers` | `router-cross-validation-agreeing-providers` | on a cross-validated request |
| `lava-cross-validation-disagreeing-providers` | `router-cross-validation-disagreeing-providers` | on a cross-validated request |
| `lava-cross-validation-pending-providers` | `router-cross-validation-pending-providers` | on a cross-validated request |
| `lava-cross-validation-failure-reason` | `router-cross-validation-failure-reason` | on a failed cross-validation |
| `lava-cross-validation-plurality-size` | `router-cross-validation-plurality-size` | on a failed cross-validation |
| `lava-cross-validation-plurality-providers` | `router-cross-validation-plurality-providers` | on a failed cross-validation |

`Provider-Latest-Block` keeps its name.

#### Directive headers

Request headers a client sends to steer one request. 10 names. The router strips a directive before the request reaches the node and before the cache key is built. Under the old name the header is not a directive: it does not apply, and the request is handled as if the header were absent.

| Old name | New name |
|---|---|
| `lava-select-provider` | `router-select-provider` |
| `lava-select-provider-strict` | `router-select-provider-strict` |
| `lava-stickiness` | `router-stickiness` |
| `lava-providers-block` | `router-providers-block` |
| `lava-extension` | `router-extension` |
| `lava-relay-timeout` | `router-relay-timeout` |
| `lava-force-cache-refresh` | `router-force-cache-refresh` |
| `lava-debug-relay` | `router-debug-relay` |
| `lava-cross-validation-max-participants` | `router-cross-validation-max-participants` |
| `lava-cross-validation-agreement-threshold` | `router-cross-validation-agreement-threshold` |

#### Other router headers

The two headers that carried neither prefix join the same family. 2 names.

| Old name | New name | Kind |
|---|---|---|
| `Smart-Router-Version` | `Router-Version` | reply header, sent when the request carried `router-debug-relay` |
| `smartrouter-internal-probe` | `router-internal-probe` | directive header that marks monitoring traffic, so that it does not count as activity for idle mode |

The router treats every reply header whose name starts with `router-` as its own: a node's reply header with that prefix never reaches the client, whatever the chain spec declares. That rule covered the `lava-` prefix and `Smart-Router-Version` before.

#### Health path default

1 name.

| Old default | New default |
|---|---|
| `/lava/health` | `/router/health` |

The default applies to every listener whose endpoint sets no `health-check-path`. An endpoint that sets `health-check-path` keeps the path it sets. A GET on `/lava/health` is no longer the health route: the listener handles it like any other request path.

#### gRPC metadata

4 names.

| Old name | New name | Use |
|---|---|---|
| `x-lava-grpc-sub-id` | `x-router-grpc-sub-id` | sent to the client on a gRPC streaming subscription: the router's subscription id |
| `x-lava-grpc-stream-seq` | `x-router-grpc-stream-seq` | sent to the client with each stream message: its sequence number |
| `x-lava-grpc-client-id` | `x-router-grpc-client-id` | the constant is renamed; no code path reads or sends it |
| `lava-lb-unique-id` | `router-lb-unique-id` | outgoing metadata on the router's gRPC `Probe` call to a provider |

#### Websocket limit headers

Request headers a gateway in front of the router sets on a websocket upgrade. 2 names.

| Old name | New name |
|---|---|
| `x-lava-websocket-rate-limit` | `x-router-websocket-rate-limit` |
| `x-lava-websocket-open-connections-limit` | `x-router-websocket-open-connections-limit` |

#### Header sent upstream by the chain fetcher

1 name.

| Old name | New name |
|---|---|
| `X-LAVA-Provider` | `X-Router-Provider` |

#### Internal gRPC trailers

2 names.

| Old name | New name |
|---|---|
| `Lava-Provider-Node-Address-Hash` | `Router-Provider-Node-Address-Hash` |
| `Lava-Provider-Node-Extension` | `Router-Provider-Node-Extension` |

#### Cache-key salt

The bytes the router appends to a cache key when the request names an extension with the extension directive. 1 name.

| Old salt | New salt |
|---|---|
| `\x00lava-extension=` | `\x00router-extension=` |

#### gRPC proxy codec name

1 name.

| Old name | New name |
|---|---|
| `lava/grpc-proxy-codec` | `router/grpc-proxy-codec` |

#### `RelaySession` and `Badge` JSON field

1 JSON field, on both types.

| Old field | New field |
|---|---|
| `lava_chain_id` | `network_id` |

In Go, the field `LavaChainId` is `NetworkId` and the method `GetLavaChainId()` is `GetNetworkId()`, on both types.

#### Text that changes with the names

Not names, but text a log rule, an alert or a script can match on:

- Log lines: `lava-relay-timeout ignored: not a duration`, `lava-relay-timeout ignored: not positive`, `lava-relay-timeout set by the caller` and `a caller's lava-extension names an extension no node offers, serving without it` read `router-relay-timeout ...` and `router-extension ...`. The two `max-caller-relay-timeout ...` startup warnings name `router-relay-timeout`.
- `GET /debug/relay-end` without a guid answers 400 with `guid is required: the Router-Guid of a reply`.
- The description of error `PROTOCOL_RATE_LIMITED` (1020) reads `Router-side rate limit exceeded`.
- The HELP text of `smartrouter_extension_unavailable_total` names `router-extension` and `Router-Extension-Unavailable`. The metric name and labels are unchanged.
- The help text of `--cors-expose-headers`, `--max-caller-relay-timeout` and `--shared-state` names the new headers. `smartrouter --help` opens with `Smart Router — centralized RPC routing engine`, and the gRPC listener's startup banner reads `Router's Grpc Server`.
- The test spec `specs/grpctest.json` (`GRPCTEST`) names its API `routertest.v1.BlockService/GetLatestBlock`, where it was `lavatest.v1.BlockService/GetLatestBlock`.

#### Who has to do what

- **Clients that send directives** rename the 10 directive headers. A request that still carries an old name gets no error and no warning: the pin, the stickiness, the provider block list, the extension request, the timeout, the cache refresh, the debug output or the cross-validation knob does not apply, and the request is served as if the header were absent. The header is not forwarded to the node.
- **Clients that read reply headers** rename the 28 reply headers and `Router-Version`. The old names are absent from every reply. This covers the request id (`Router-Guid`), the serving provider (`Router-Provider-Address`), the retry count (`Router-Retries`), the node-error flag (`router-identified-node-error`) and every `router-cross-validation-*` result header.
- **Monitoring that marks its traffic** sends `router-internal-probe`. Under `smartrouter-internal-probe` its requests count as activity and keep idle chains awake. Log rules and alerts that match the log lines listed above follow the new text.
- **Operators and probes on the health path** move from `/lava/health` to `/router/health`: Kubernetes probes, load-balancer health checks and uptime monitors. An endpoint with its own `health-check-path` keeps that path and needs no change. In a rolling upgrade, pods of the two versions answer different default paths.
- **CORS allow-lists and gateways** allow the new names. A `--cors-headers` or `--cors-expose-headers` value that lists header names lists the new ones. A gateway, proxy or firewall rule that allows, strips, copies or sets these headers by name follows the tables above. A gateway that sets `x-lava-websocket-rate-limit` or `x-lava-websocket-open-connections-limit` sets the `x-router-websocket-*` names: under the old names the router reads no limit from the request, so the request rate limit falls back to `--rate-limit-websocket-requests-per-connection` and the connection limit to `--limit-parallel-websocket-connections-per-ip`. Both flags are unlimited by default, so a router that sets neither enforces no websocket limit until the gateway sends the new names.
- **Caches** take one wave of misses for requests that name an extension with `router-extension`: their cache keys change with the salt. Keys of every other request are unchanged, and the cache format is unchanged. An old and a new router that share one cache during a rollout do not see each other's entries for such requests.
- **Anyone who parses `RelaySession` or `Badge` JSON** reads and writes `network_id`. Go code that imports these types uses `NetworkId` and `GetNetworkId()`.
- **Anything that reads gRPC metadata or trailers** follows the gRPC metadata and trailer tables: stream clients read `x-router-grpc-sub-id` and `x-router-grpc-stream-seq`, and a provider that reads the router's own metadata reads `router-lb-unique-id`. A node or proxy that keys on `X-LAVA-Provider` keys on `X-Router-Provider`.

#### What does not change

- The binary name, `smartrouter`, its subcommands and its arguments.
- The wizard.
- Metric names and labels, including every `smartrouter_*` metric.
- Flag names. Only flag values that list header names change, as above.
- Config keys. `health-check-path` keeps its key; only its default moves.
- The `/debug/*` paths and the JSON fields of their replies.
- Chain ids and the chain specs, apart from the test spec `GRPCTEST`.
- The `Provider-Latest-Block` reply header and the headers a chain spec declares.
- The Lava chain as data: `specs/lava.json`, the `LAVA` and `LAV1` chain ids, and the `lava-specs` repository name.

#### Upgrading from v1.6.8

Version 1.7.0 carries every change of 1.6.9, so an upgrade from 1.6.8 or earlier also takes the 18 breaking changes of 1.6.9. The [v1.6.9 release notes][v1.6.9] have the full notes; they name the headers as 1.6.9 sends them, and the list here uses the 1.7.0 names.

- A rate-limit escalation holds off one provider entry (its name on one chain and api-interface), not the same name on every chain and interface; the `escalated` event of `smartrouter_rate_limit_holdoffs_total` no longer means every chain stopped ([#618]).
- The recovery-probe replay is removed: `RelayProbeMethod` and `RelayProbeAttempts` leave `/debug/endpoint-state`, `EvidenceGatedCount` and the `Replays*` counters leave `/debug/probe-loop`, and the "relay probe ..." log lines are gone ([#687]).
- A provider with no ws(s) url on a chain that subscribes is admitted, serves everything but subscriptions, and is reported on `smartrouter_provider_verification_failed` with `service=websocket`, `check=missing-url`, `severity=PartialFail`; a refused ws(s) url is published as `service=websocket`, `PartialFail` ([#602]).
- A GraphQL request the router cannot read gets HTTP 400 with a GraphQL error document instead of HTTP 500, and every GraphQL refusal carries `Router-Guid` ([#685]).
- Under an enabled cross-validation policy, `router-cross-validation-max-participants` and `router-cross-validation-agreement-threshold` are floored at their defaults (3 and 2) unless the policy writes its own floor ([#711]).
- A GraphQL mutation with two or more root fields other than `__typename` is refused with HTTP 400, and the limit, repeated-key and mixed-document refusals carry `extensions.code` `REQUEST_REFUSED` ([#717]).
- A GraphQL request in any method but POST and OPTIONS gets 405 with `Allow: POST`: a GET, PUT or PATCH gets a GraphQL error document with `Router-Guid`, a HEAD gets the status and the headers only, and a DELETE gets 405 instead of 204 ([#719]).
- A GraphQL request no provider answered gets a GraphQL error document with the code `NO_PROVIDER_ANSWER` ([#721]).
- The default relay retry limit is 3 instead of 2, so `Router-Retries` can read 3; `--set-relay-retry-limit=2` keeps the old limit ([#738]).
- A DELETE to a JSON-RPC or Tendermint RPC listener gets 405 instead of 204, and a JSON-RPC PUT or PATCH answers `Allow: POST` ([#724]).
- A cross-validated request whose quorum needs a blocked provider, or a block height no provider is known to hold, fails with 500 `insufficient-capacity` ([#728]).
- A `router-select-provider` name the router does not have gets HTTP 400 (gRPC `INVALID_ARGUMENT`) instead of 500 ([#725]).
- A GraphQL read whose 200 carries an error is not cached or served as a plain success: the caller's errors carry `router-identified-node-error`, and the others are retried on another provider ([#714]).
- An HTML or text page that every provider sends inside a 2xx on a GraphQL read reaches the client as is with HTTP 200, flagged as a node error and never cached ([#729]).
- `rpc_endpoint_overall_health` is removed; read `smartrouter_csm_provider_blocked`, whose provider label is `provider_address`, not `endpoint_id` ([#625]).
- A GraphQL read's error is filed by GraphQL's own status table: `NODE_URL_REFUSED` (2021) for a 404, 405 or redirect, and `NODE_UNRECOGNIZED_ERROR` (2020) for a 400, 409, 410, 413, 415 or 422 read and for an error with no code or an unknown code ([#735]).
- A binary gRPC request that is not a protobuf message gets `INVALID_ARGUMENT` from the router instead of the node's `INTERNAL` ([#770]).
- On JSON-RPC and Tendermint RPC, `router-identified-node-error` is sent only when the body is the node's JSON-RPC reply ([#752]).

### Changes

#### ⚠ Breaking changes
- refactor!: rename the router's wire surface off the Lava names (MAG-2972) ([#693]) [`276a71e1`]
  - hard cut, no compatibility alias: reply headers `Lava-*` and `Smart-Router-Version` become `Router-*`, directive headers `lava-*` and `smartrouter-internal-probe` become `router-*`, gRPC metadata `x-lava-grpc-*` and the websocket limit headers `x-lava-websocket-*` become `x-router-*`, and the default health path `/lava/health` becomes `/router/health` (`health-check-path` still overrides it). An old directive gets no error and does not apply, an old reply header is absent, and a probe on `/lava/health` no longer reaches the health handler. Every name is listed under "Breaking changes: what to change before you upgrade" above.

#### Bug fixes
- refactor!: rename the router's wire surface off the Lava names (MAG-2972) ([#693]) [`276a71e1`]

[#602]: https://github.com/magma-Devs/smart-router/pull/602
[#618]: https://github.com/magma-Devs/smart-router/pull/618
[#625]: https://github.com/magma-Devs/smart-router/pull/625
[#685]: https://github.com/magma-Devs/smart-router/pull/685
[#687]: https://github.com/magma-Devs/smart-router/pull/687
[#693]: https://github.com/magma-Devs/smart-router/pull/693
[#711]: https://github.com/magma-Devs/smart-router/pull/711
[#714]: https://github.com/magma-Devs/smart-router/pull/714
[#717]: https://github.com/magma-Devs/smart-router/pull/717
[#719]: https://github.com/magma-Devs/smart-router/pull/719
[#721]: https://github.com/magma-Devs/smart-router/pull/721
[#724]: https://github.com/magma-Devs/smart-router/pull/724
[#725]: https://github.com/magma-Devs/smart-router/pull/725
[#728]: https://github.com/magma-Devs/smart-router/pull/728
[#729]: https://github.com/magma-Devs/smart-router/pull/729
[#735]: https://github.com/magma-Devs/smart-router/pull/735
[#738]: https://github.com/magma-Devs/smart-router/pull/738
[#752]: https://github.com/magma-Devs/smart-router/pull/752
[#770]: https://github.com/magma-Devs/smart-router/pull/770
[v1.6.9]: https://github.com/magma-Devs/smart-router/releases/tag/v1.6.9
[`276a71e1`]: https://github.com/magma-Devs/smart-router/commit/276a71e191c60c1b9bd1a3cb52dd89e61467d629

## v1.6.9 — 2026-11-23

### Highlights

Upgrading to version 1.6.9 needs action in five areas. First, a router started without `--set-relay-retry-limit` now tolerates 3 errors per request instead of 2, so `Lava-Retries` can read 3; set `--set-relay-retry-limit=2` to keep the old limit. Second, GraphQL clients must read the router's own replies as GraphQL error documents with `extensions.code` and the `Lava-Guid` header: a request the router cannot read gets HTTP 400 (`GRAPHQL_PARSE_FAILED` or `REQUEST_REFUSED`) instead of HTTP 500, a mutation with two or more root fields is refused with 400, any method but POST and OPTIONS gets 405 with `Allow: POST` where a DELETE got 204, and a request no provider answered keeps its 502 or 504 with the code `NO_PROVIDER_ANSWER`; a read whose 200 carries an error is no longer cached or served as a plain success (the caller's errors carry `lava-identified-node-error`, the others are retried on another provider), an HTML or text page that every provider sends inside a 2xx reaches the client as is with HTTP 200, and alerts keyed on error names need the new `NODE_URL_REFUSED` and `NODE_UNRECOGNIZED_ERROR`. Third, on the other interfaces a DELETE to a JSON-RPC or Tendermint RPC listener gets 405 instead of 204, a `lava-select-provider` name the router does not have gets HTTP 400 (gRPC `INVALID_ARGUMENT`) instead of 500, a binary gRPC request that is not a protobuf message gets `INVALID_ARGUMENT` from the router instead of the node's `INTERNAL`, and JSON-RPC and Tendermint RPC replies carry `lava-identified-node-error` only when the body is the node's JSON-RPC reply, so clients keyed on those statuses or that header need updating. Fourth, under an enabled cross-validation policy `lava-cross-validation-max-participants` and `lava-cross-validation-agreement-threshold` are floored at their defaults (3 and 2) unless the policy writes its own floor, and a request whose quorum needs a blocked provider, or a block height no provider is known to hold, fails with 500 `insufficient-capacity`. Fifth, monitoring must follow: `rpc_endpoint_overall_health` is removed, so alerts and panels move to `smartrouter_csm_provider_blocked` (label `provider_address`, not `endpoint_id`); a provider with no ws(s) url on a chain that subscribes is admitted and reported on `smartrouter_provider_verification_failed` with `service=websocket`, `check=missing-url`, `severity=PartialFail`; the `escalated` event of `smartrouter_rate_limit_holdoffs_total` covers one provider entry on one chain and api-interface; and the recovery-probe replay's fields are gone from `/debug/endpoint-state` and `/debug/probe-loop`. The exact statuses, labels and fields are under "⚠ Breaking changes" below. The release also adds `POST /debug/reset-cache`, `GET /debug/relay-answers` and `GET /debug/relay-end`, the `smartrouter_node_results_total` and `rpc_endpoint_url_out_of_rotation` metrics, and `primary` or `all` for cross-validation max-participants.

### Changes

#### ⚠ Breaking changes
- fix(routersession,holdoff)!: hold a provider off only while every url that can serve the request is held (MAG-4732, MAG-4733, MAG-4734) ([#618]) [`78fecdec`]
  - a rate-limit escalation (two urls of one provider held at once) now holds that provider entry only (its name on one chain and api-interface), not the same name on every chain and interface. The `escalated` event of `smartrouter_rate_limit_holdoffs_total` keeps its plain-name `provider` label, but no longer means every chain stopped. Public docs: Magma-Devs/docs#86.
- refactor(smart-router)!: remove the recovery-probe replay (MAG-5094) ([#687]) [`4fc4cf13`]
  - /debug/endpoint-state no longer reports RelayProbeMethod and RelayProbeAttempts, and /debug/probe-loop no longer reports EvidenceGatedCount and the Replays* counters. The "relay probe ..." log lines are gone.
- feat!: serve a provider with no websocket url over http, and publish the websocket as its own part (MAG-3950) ([#602]) [`b6a92780`]
  - a provider with no ws(s) url on a chain that subscribes is no longer refused. It serves everything but subscriptions and publishes smartrouter_provider_verification_failed with service=websocket, check=missing-url, severity=PartialFail, with or without --skip-websocket-verification. A refused ws(s) url is now published as service=websocket, PartialFail (scope=service when no ws(s) url of the provider is left, scope=url while another still serves), where it was scope=url with no service, Fail. /debug/verification lists the retry of a url that could not be dialed as check connect, where it listed wholePass.
- fix(chainlib)!: refuse a GraphQL request the router cannot read with 400 and a GraphQL error document (MAG-4351) ([#685]) [`381f8d62`]
  - a GraphQL request the router cannot read (a query that does not parse, a body that is not one JSON object, a batch, a member of the wrong type, no query, an operation that cannot be selected, a cyclic or undefined fragment, a subscription) now gets HTTP 400 with a GraphQL error document, {"errors":[{"message":...,"extensions":{"code":..., "guid":...}}]}, instead of HTTP 500 with {"error":"<json text>"}. Every GraphQL refusal also carries the Lava-Guid header.
- fix(rpcsmartrouter)!: floor every cross-validation knob at its default when enabled (MAG-2784) ([#711]) [`5ba2a2e5`]
  - under an enabled cross-validation policy, a caller can no longer send a max-participants or agreement-threshold below the knob's default when the policy writes no floor for it; such a request now resolves to the default (and is refused with insufficient-capacity where the endpoint has fewer providers than that).
- fix(chainlib)!: give every GraphQL refusal a code, refuse a multi-root mutation, and read the request the way the node does (MAG-5120) ([#717]) [`4a6535ac`]
  - a GraphQL mutation with two or more root fields other than __typename is refused with HTTP 400 instead of being sent, and the limit, repeated-key and mixed-document refusals gain extensions.code REQUEST_REFUSED.
- fix(chainlib)!: refuse a GraphQL request in any method but POST with 405 and the router's own reply (MAG-4524) ([#719]) [`0a973031`]
  - a GraphQL DELETE gets 405 instead of 204. A GraphQL GET, PUT or PATCH keeps its 405 and now gets a GraphQL error document with Allow: POST and Lava-Guid instead of {"error": ...}; a HEAD gets the status and the headers only.
- fix(chainlib)!: answer a GraphQL request no provider answered with the router's own GraphQL error, NO_PROVIDER_ANSWER (MAG-5119) ([#721]) [`e832b35e`]
  - a GraphQL request that no provider answered gets a GraphQL error document with the code NO_PROVIDER_ANSWER instead of {"error": "..."}.
- chore(smart-router)!: raise the default relay retry limit from 2 to 3 (MAG-5182) ([#738]) [`6115fbdc`]
  - a deployment that does not set --set-relay-retry-limit now tolerates 3 errors instead of 2. A request whose nodes keep failing makes up to one more upstream call before it gives up, and Lava-Retries on such a reply can read 3. Set --set-relay-retry-limit=2 to keep the old behaviour.
- fix(chainlib)!: refuse an HTTP DELETE on JSON-RPC and Tendermint RPC with 405 instead of answering it done (MAG-4524) ([#724]) [`446039d9`]
  - a DELETE to a JSON-RPC or Tendermint RPC listener gets 405 instead of 204, and a JSON-RPC PUT or PATCH answers Allow: POST instead of Allow: GET, HEAD, POST.
- fix(protocol)!: keep blocked and lagging providers out of a cross-validated request (MAG-2785, MAG-2786) ([#728]) [`948bf897`]
  - a cross-validated request whose quorum needed a blocked provider now fails 500 insufficient-capacity instead of being served. A cross-validated request for a block height that no provider is known to hold, including a block not produced yet, now fails 500 insufficient-capacity instead of returning a validated null.
- fix(routersession,chainlib)!: refuse a lava-select-provider name the router does not have with 400, not 500 (MAG-3800) ([#725]) [`c9fe8430`]
  - a request pinned to a provider name the router does not have gets HTTP 400 (gRPC INVALID_ARGUMENT) with "Selected provider is not configured" instead of a 500 (gRPC Unknown) listing the router's provider names.
- fix(chainlib)!: read every error in a GraphQL reply and retry the ones the router cannot read (MAG-5121) ([#714]) [`aa12ba79`]
  - GraphQL reads that carried a caller's error, a codeless error or an unknown code in a 200 are no longer cached or served as a plain success: the caller's errors carry the node-error header, the others are retried on another provider. FEATURE_UNAVAILABLE is logged as NODE_UNIMPLEMENTED instead of NODE_ACCESS_DENIED; the retried errors (no code, or an unknown code) are logged as NODE_UNRECOGNIZED_ERROR ([#735]).
- fix(rpcsmartrouter)!: keep an HTML or text page a GraphQL provider sends as its reply (MAG-5121) ([#729]) [`e6d50e1e`]
  - when every provider answers a GraphQL read with an HTML or text page inside a 2xx, the client now gets one provider's page as is (HTTP 200, the provider's body and Content-Type, flagged as a node error and never cached) instead of the router's own 502 reply: such a page was a transport failure and its body was dropped.
- refactor(metrics)!: drop rpc_endpoint_overall_health; smartrouter_csm_provider_blocked is the provider's state (MAG-4735) ([#625]) [`14114a0b`]
  - rpc_endpoint_overall_health is removed. Read smartrouter_csm_provider_blocked instead: 1 = the router sends the provider no traffic, 0 = at least one of its urls is in rotation. Its provider label is provider_address, not endpoint_id.
- fix(chainlib,rpcsmartrouter)!: file a GraphQL read's error by GraphQL's own status table (MAG-5121) ([#735]) [`8fdd4ee1`]
  - a GraphQL read's error is filed by GraphQL's own status table and rows, never by the shared REST rows. A 404, 405 or redirect on GraphQL's url is now NODE_URL_REFUSED (2021): retried and blamed, so it counts toward switching the url off. A 400, 409, 410, 413, 415 or 422 read, and an error with no code or an unknown code, is now NODE_UNRECOGNIZED_ERROR (2020): retried on another provider without blame, where it was the caller's or NODE_UNIMPLEMENTED. Error metrics and logs show the new names.
- fix(chainlib)!: refuse a gRPC request that is not a protobuf message as the caller's mistake (MAG-5421) ([#770]) [`a0aaa703`]
  - a binary gRPC request whose bytes are not a protobuf message gets INVALID_ARGUMENT from the router, with "the request message is not a valid protobuf message", instead of the node's INTERNAL. No provider receives it.
- fix(rpcsmartrouter)!: set lava-identified-node-error on JSON-RPC only when the body is a JSON-RPC reply (MAG-5072) ([#752]) [`9fa7b5c7`]
  - on JSON-RPC and Tendermint RPC, lava-identified-node-error is no longer sent when the body is not the node's JSON-RPC reply: a 401, 403 or 404 page, an empty or text body, a null, JSON with neither a result nor an error, or an error member that is not an object. The status and body are unchanged.

#### New Features
- feat!: serve a provider with no websocket url over http, and publish the websocket as its own part (MAG-3950) ([#602]) [`b6a92780`]
- feat(rpcsmartrouter): add POST /debug/reset-cache, a focused cache-only flush alongside reset-all (MAG-2454) ([#708]) [`9c2edaf6`]
- feat(rpcsmartrouter): emit a structured compliance record per cross-validated request (MAG-2787) ([#712]) [`f2d54c93`]
- feat(cross-validation): max-participants accepts primary/all, backed by real backup fan-out (MAG-2783) ([#710]) [`f19215f7`]
- feat(metrics): count the reads a provider answered with a result (MAG-5179) ([#692]) [`fc9f2b4d`]
- feat(rpcsmartrouter): read a gRPC write's reply for its transaction, and log a gRPC node's status (MAG-5128) ([#732]) [`758e8909`]
- feat(rpcsmartrouter): add GET /debug/relay-answers, the answers one request received in the order they reached the router (MAG-4358) ([#741]) [`692cb2b3`]
- feat(endpointstate,rpcsmartrouter): no block tracker for a standalone add-on url that has no head method (MAG-5349) ([#713]) [`824ee063`]
- feat(smart-router): export why a url is out of rotation, per url and reason (MAG-5244) ([#701]) [`b1712ee8`]
- feat(debug): GET /debug/relay-end returns the relay_end record of one request (MAG-4899) ([#745]) [`4bb20e4f`]

#### Bug fixes
- fix(chainlib): leave the data key out of a GraphQL refusal (MAG-4577) ([#680]) [`6c237073`]
- fix(chainlib,rpcsmartrouter,lavasession): verify each generated per-path url on its own path, and let a failed path cost only that path (MAG-4214) ([#659]) [`17dbfff2`]
- refactor: rename the Lava-named Go internals (MAG-2972) ([#695]) [`36b0cd82`]
- fix(routersession,holdoff)!: hold a provider off only while every url that can serve the request is held (MAG-4732, MAG-4733, MAG-4734) ([#618]) [`78fecdec`]
- fix(rpcsmartrouter,lavasession): only let a blocked provider back in when it has a usable url (MAG-4737) ([#700]) [`11878b1f`]
- refactor(smart-router)!: remove the recovery-probe replay (MAG-5094) ([#687]) [`4fc4cf13`]
- fix(rpcsmartrouter): end a write subscription instead of restoring it after an upstream disconnect (MAG-5331) ([#703]) [`5e1ade9a`]
- fix(chainlib,rpcsmartrouter): answer an unclear GraphQL write with HTTP 200 and stop retrying it on a rate limit (MAG-5122) ([#704]) [`9a3c8f09`]
- fix(routersession): CANCELED at the deadline is the router's own timeout too (MAG-4925) ([#706]) [`9324e55d`]
- fix(routersession): reclaim retired sessions instead of letting them cap a recovered provider (MAG-5063) ([#705]) [`1fcb34f6`]
- fix(chainlib)!: refuse a GraphQL request the router cannot read with 400 and a GraphQL error document (MAG-4351) ([#685]) [`381f8d62`]
- fix(cache): leave a Sentinel that stops answering (MAG-5085) ([#686]) [`499039ec`]
- fix(rpcsmartrouter): cache a GraphQL read only as a clean answer (MAG-5123) ([#716]) [`480ce0b6`]
- fix(rpcsmartrouter)!: floor every cross-validation knob at its default when enabled (MAG-2784) ([#711]) [`5ba2a2e5`]
- fix(chainlib,rpcsmartrouter): never cache a request as final when an element of it names no block (MAG-4650, MAG-4381) ([#718]) [`131931b5`]
- fix(chainlib)!: give every GraphQL refusal a code, refuse a multi-root mutation, and read the request the way the node does (MAG-5120) ([#717]) [`4a6535ac`]
- fix(chainlib): stop a listener whose Shutdown runs before it serves (MAG-5357) ([#715]) [`1354935a`]
- fix(chainlib): read a REST request's block from its JSON body (MAG-5307) ([#702]) [`bc4a5228`]
- fix(chainlib)!: refuse a GraphQL request in any method but POST with 405 and the router's own reply (MAG-4524) ([#719]) [`0a973031`]
- fix(chainlib)!: answer a GraphQL request no provider answered with the router's own GraphQL error, NO_PROVIDER_ANSWER (MAG-5119) ([#721]) [`e832b35e`]
- fix(common): read a revert before what its reason says in a JSON-RPC error (MAG-5385) ([#726]) [`10c1db19`]
- fix(endpointstate,rpcsmartrouter): mark a url head-stalled only after its block stood still for 6 block times (MAG-5243) ([#727]) [`5e96d738`]
- fix(rpcsmartrouter): end the relay on the caller's own mistake inside a 5xx instead of asking every provider (MAG-4448) ([#723]) [`87309592`]
- fix(chainlib)!: refuse an HTTP DELETE on JSON-RPC and Tendermint RPC with 405 instead of answering it done (MAG-4524) ([#724]) [`446039d9`]
- fix(protocol)!: keep blocked and lagging providers out of a cross-validated request (MAG-2785, MAG-2786) ([#728]) [`948bf897`]
- fix(common): give every chain the family of the spec it imports, and every lava-specs root a family (MAG-5246) ([#734]) [`7341429d`]
- fix(rpcsmartrouter): write a cross-validation record's REST method without its leading slash (MAG-2788) ([#736]) [`bc2045d0`]
- fix(routersession,chainlib)!: refuse a lava-select-provider name the router does not have with 400, not 500 (MAG-3800) ([#725]) [`c9fe8430`]
- fix(rpcsmartrouter): close a departed URL's pooled connections, and end the WebSocket pending wait with the client (MAG-4924) ([#746]) [`93744347`]
- fix(chainlib)!: read every error in a GraphQL reply and retry the ones the router cannot read (MAG-5121) ([#714]) [`aa12ba79`]
- fix(rpcsmartrouter)!: keep an HTML or text page a GraphQL provider sends as its reply (MAG-5121) ([#729]) [`e6d50e1e`]
- refactor(metrics)!: drop rpc_endpoint_overall_health; smartrouter_csm_provider_blocked is the provider's state (MAG-4735) ([#625]) [`14114a0b`]
- fix(chainlib,rpcsmartrouter)!: file a GraphQL read's error by GraphQL's own status table (MAG-5121) ([#735]) [`8fdd4ee1`]
- fix(chainlib,endpointstate): fail a GraphQL head poll whose reply carries an error (MAG-5124) ([#775]) [`968ada27`]
- fix(rpcsmartrouter,spec): do not cache a reply as final when the reply says it is not final (MAG-5339) ([#774]) [`31434ad0`]
- fix(rpcsmartrouter): place a new subscription on a url the router has in rotation first (MAG-4161) ([#743]) [`fba9b04d`]
- fix: repair the wizard's dashboard command, the no-spec boot error, the Aptos example and --cors-origin lists (MAG-4335) ([#744]) [`3485e115`]
- fix(common): count gRPC INTERNAL, DATA_LOSS and the node's own DEADLINE_EXCEEDED and CANCELED toward --bench-after (MAG-3564) ([#739]) [`be90c0f4`]
- fix(chainlib)!: refuse a gRPC request that is not a protobuf message as the caller's mistake (MAG-5421) ([#770]) [`a0aaa703`]
- fix(common,relaycore): do not blame an endpoint for a gRPC call that ends at its caller's own deadline (MAG-5420) ([#768]) [`eec45a33`]
- fix(rpcsmartrouter)!: set lava-identified-node-error on JSON-RPC only when the body is a JSON-RPC reply (MAG-5072) ([#752]) [`9fa7b5c7`]
- fix(rpcsmartrouter): probe providers at an epoch boundary without the router lock (MAG-5318) ([#750]) [`137b9d3c`]
- fix(rpcsmartrouter): send the request's lava-* headers when the router refuses it before asking any provider (MAG-5076) ([#755]) [`e8eaaed1`]
- fix(rpcsmartrouter): drop the subscription path's ignored-endpoint list, which nothing ever filled (MAG-1691, MAG-3066) ([#760]) [`5245c60c`]
- refactor: finish the de-duplication left after #604 — last dupl groups, per-pair baseline rules, and the five skipped merges (MAG-4878) ([#763]) [`b27a92d9`]
- fix(chainlib): report a gRPC node's refusal of a verification as the node's error, not as a reply the router cannot decode (MAG-5002) ([#761]) [`a19aedfc`]

#### Documentation updates
- docs: repoint the cache-lane commands at scripts/pre_setups/cache/ (MAG-3705) ([#731]) [`01d3b1a7`]

#### Other work
- perf(chainlib,rpcsmartrouter): read a GraphQL reply's verdict without copying its data (MAG-5121) ([#720]) [`53c18e0f`]

[#602]: https://github.com/magma-Devs/smart-router/pull/602
[#618]: https://github.com/magma-Devs/smart-router/pull/618
[#625]: https://github.com/magma-Devs/smart-router/pull/625
[#659]: https://github.com/magma-Devs/smart-router/pull/659
[#680]: https://github.com/magma-Devs/smart-router/pull/680
[#685]: https://github.com/magma-Devs/smart-router/pull/685
[#686]: https://github.com/magma-Devs/smart-router/pull/686
[#687]: https://github.com/magma-Devs/smart-router/pull/687
[#692]: https://github.com/magma-Devs/smart-router/pull/692
[#695]: https://github.com/magma-Devs/smart-router/pull/695
[#700]: https://github.com/magma-Devs/smart-router/pull/700
[#701]: https://github.com/magma-Devs/smart-router/pull/701
[#702]: https://github.com/magma-Devs/smart-router/pull/702
[#703]: https://github.com/magma-Devs/smart-router/pull/703
[#704]: https://github.com/magma-Devs/smart-router/pull/704
[#705]: https://github.com/magma-Devs/smart-router/pull/705
[#706]: https://github.com/magma-Devs/smart-router/pull/706
[#708]: https://github.com/magma-Devs/smart-router/pull/708
[#710]: https://github.com/magma-Devs/smart-router/pull/710
[#711]: https://github.com/magma-Devs/smart-router/pull/711
[#712]: https://github.com/magma-Devs/smart-router/pull/712
[#713]: https://github.com/magma-Devs/smart-router/pull/713
[#714]: https://github.com/magma-Devs/smart-router/pull/714
[#715]: https://github.com/magma-Devs/smart-router/pull/715
[#716]: https://github.com/magma-Devs/smart-router/pull/716
[#717]: https://github.com/magma-Devs/smart-router/pull/717
[#718]: https://github.com/magma-Devs/smart-router/pull/718
[#719]: https://github.com/magma-Devs/smart-router/pull/719
[#720]: https://github.com/magma-Devs/smart-router/pull/720
[#721]: https://github.com/magma-Devs/smart-router/pull/721
[#723]: https://github.com/magma-Devs/smart-router/pull/723
[#724]: https://github.com/magma-Devs/smart-router/pull/724
[#725]: https://github.com/magma-Devs/smart-router/pull/725
[#726]: https://github.com/magma-Devs/smart-router/pull/726
[#727]: https://github.com/magma-Devs/smart-router/pull/727
[#728]: https://github.com/magma-Devs/smart-router/pull/728
[#729]: https://github.com/magma-Devs/smart-router/pull/729
[#731]: https://github.com/magma-Devs/smart-router/pull/731
[#732]: https://github.com/magma-Devs/smart-router/pull/732
[#734]: https://github.com/magma-Devs/smart-router/pull/734
[#735]: https://github.com/magma-Devs/smart-router/pull/735
[#736]: https://github.com/magma-Devs/smart-router/pull/736
[#738]: https://github.com/magma-Devs/smart-router/pull/738
[#739]: https://github.com/magma-Devs/smart-router/pull/739
[#741]: https://github.com/magma-Devs/smart-router/pull/741
[#743]: https://github.com/magma-Devs/smart-router/pull/743
[#744]: https://github.com/magma-Devs/smart-router/pull/744
[#745]: https://github.com/magma-Devs/smart-router/pull/745
[#746]: https://github.com/magma-Devs/smart-router/pull/746
[#750]: https://github.com/magma-Devs/smart-router/pull/750
[#752]: https://github.com/magma-Devs/smart-router/pull/752
[#755]: https://github.com/magma-Devs/smart-router/pull/755
[#760]: https://github.com/magma-Devs/smart-router/pull/760
[#761]: https://github.com/magma-Devs/smart-router/pull/761
[#763]: https://github.com/magma-Devs/smart-router/pull/763
[#768]: https://github.com/magma-Devs/smart-router/pull/768
[#770]: https://github.com/magma-Devs/smart-router/pull/770
[#774]: https://github.com/magma-Devs/smart-router/pull/774
[#775]: https://github.com/magma-Devs/smart-router/pull/775
[`01d3b1a7`]: https://github.com/magma-Devs/smart-router/commit/01d3b1a7ca3c307bab45179c13b6ded43478fc97
[`0a973031`]: https://github.com/magma-Devs/smart-router/commit/0a973031094612933a5ac88ed597b8b96424570c
[`10c1db19`]: https://github.com/magma-Devs/smart-router/commit/10c1db1970becbb4e8659e5540b9c6ad45d8fb64
[`11878b1f`]: https://github.com/magma-Devs/smart-router/commit/11878b1f9052ff4fedcff723b01b51071f9274c4
[`131931b5`]: https://github.com/magma-Devs/smart-router/commit/131931b5dcac5f346336f8758ac6fa5d48a6b2f7
[`1354935a`]: https://github.com/magma-Devs/smart-router/commit/1354935a9d51c9dae5077af7e862b00edac007f6
[`137b9d3c`]: https://github.com/magma-Devs/smart-router/commit/137b9d3c67e2ec4f0c394812bc896711bb6ec7c3
[`14114a0b`]: https://github.com/magma-Devs/smart-router/commit/14114a0b72665e28ab14372446e392e1045a6dba
[`17dbfff2`]: https://github.com/magma-Devs/smart-router/commit/17dbfff2f7af4adce77a9b735a58278f552fd3c6
[`1fcb34f6`]: https://github.com/magma-Devs/smart-router/commit/1fcb34f66c33216c934d58923ab8a975623e7c66
[`31434ad0`]: https://github.com/magma-Devs/smart-router/commit/31434ad07d18a0a3a009266a89ec588b7ce004b5
[`3485e115`]: https://github.com/magma-Devs/smart-router/commit/3485e1154ef8b931f9914218abdefc3b1c70d221
[`36b0cd82`]: https://github.com/magma-Devs/smart-router/commit/36b0cd828cd84565809f7014bf9330ee29cb286d
[`381f8d62`]: https://github.com/magma-Devs/smart-router/commit/381f8d6265f0359d036cde350de308ea6bc51cb7
[`446039d9`]: https://github.com/magma-Devs/smart-router/commit/446039d9f1ae6f5e1e468f473c7091e175ef6ef3
[`480ce0b6`]: https://github.com/magma-Devs/smart-router/commit/480ce0b6228f5d19cee23e95cc168d8606f630e9
[`499039ec`]: https://github.com/magma-Devs/smart-router/commit/499039ec16ae9f5fabd2c38cdd72bae088f03e44
[`4a6535ac`]: https://github.com/magma-Devs/smart-router/commit/4a6535acf146324971671c9b6c6ecfcb76bafc23
[`4bb20e4f`]: https://github.com/magma-Devs/smart-router/commit/4bb20e4f548dac657147820a1d261cb9640cc7b9
[`4fc4cf13`]: https://github.com/magma-Devs/smart-router/commit/4fc4cf1377e9efc3ec3d229f79bb1e39913eeef9
[`5245c60c`]: https://github.com/magma-Devs/smart-router/commit/5245c60cdd7e4f9d310cc53b1c918b34171cdd22
[`53c18e0f`]: https://github.com/magma-Devs/smart-router/commit/53c18e0fd25182737276430540896a8167314225
[`5ba2a2e5`]: https://github.com/magma-Devs/smart-router/commit/5ba2a2e5621e77063650d13c87b107bc1400564e
[`5e1ade9a`]: https://github.com/magma-Devs/smart-router/commit/5e1ade9a7d076045dce975e91fd1707b6eac4770
[`5e96d738`]: https://github.com/magma-Devs/smart-router/commit/5e96d738ba85cc2e2a8b4121ac554c713a86a39f
[`6115fbdc`]: https://github.com/magma-Devs/smart-router/commit/6115fbdc7798da32d37422950f4d4486df65b957
[`692cb2b3`]: https://github.com/magma-Devs/smart-router/commit/692cb2b31c1adf41555735848ccaf343d426c3a2
[`6c237073`]: https://github.com/magma-Devs/smart-router/commit/6c237073fcf31a29e8583c6dd4308f984b101a50
[`7341429d`]: https://github.com/magma-Devs/smart-router/commit/7341429dda2f6eb858a80272bb7eb1783e35eb39
[`758e8909`]: https://github.com/magma-Devs/smart-router/commit/758e8909d97467b9db56c287e13eb06d77364640
[`78fecdec`]: https://github.com/magma-Devs/smart-router/commit/78fecdecfa4b4f100171c1ab7c8460cd2e096421
[`824ee063`]: https://github.com/magma-Devs/smart-router/commit/824ee063031b7b9efafcc23b5fbc2765817c8dd5
[`87309592`]: https://github.com/magma-Devs/smart-router/commit/8730959218a46787d49803950ab994ac1928a01d
[`8fdd4ee1`]: https://github.com/magma-Devs/smart-router/commit/8fdd4ee111feb9687add0f5e89412aabc22fd898
[`9324e55d`]: https://github.com/magma-Devs/smart-router/commit/9324e55d45799d556f865f4b9b85a97b0b4a7c4f
[`93744347`]: https://github.com/magma-Devs/smart-router/commit/93744347cf10d2b4129dd22ddb3fad90c4fbab46
[`948bf897`]: https://github.com/magma-Devs/smart-router/commit/948bf897aa3f7b3ef612a8776d41cde24b6d0f6a
[`968ada27`]: https://github.com/magma-Devs/smart-router/commit/968ada270bbacf3cbdecfc5d84617f1df7a7d95c
[`9a3c8f09`]: https://github.com/magma-Devs/smart-router/commit/9a3c8f09166ae555fab2fff7f3c5c2c71bcbc101
[`9c2edaf6`]: https://github.com/magma-Devs/smart-router/commit/9c2edaf666b1cf8547464809edb429c00fb47f3b
[`9fa7b5c7`]: https://github.com/magma-Devs/smart-router/commit/9fa7b5c7a9b9a1239b59a293f3b469eff944796a
[`a0aaa703`]: https://github.com/magma-Devs/smart-router/commit/a0aaa703ac036cc2bb990164031c3cc34e84bb0a
[`a19aedfc`]: https://github.com/magma-Devs/smart-router/commit/a19aedfc216e9491c388e4ff64f2ff03e6af9629
[`aa12ba79`]: https://github.com/magma-Devs/smart-router/commit/aa12ba79d8c385dc7f086d972ef4c2bd8b6838c7
[`b1712ee8`]: https://github.com/magma-Devs/smart-router/commit/b1712ee8cdf3a61027fcbd254ebe84e910d12a6e
[`b27a92d9`]: https://github.com/magma-Devs/smart-router/commit/b27a92d9693c925230bf99d95cef7b83b3bbd04f
[`b6a92780`]: https://github.com/magma-Devs/smart-router/commit/b6a92780f935c3d81916cc7a16f2f3f7c219e1df
[`bc2045d0`]: https://github.com/magma-Devs/smart-router/commit/bc2045d0f493d3795aa2c03de71670dc468d9e8f
[`bc4a5228`]: https://github.com/magma-Devs/smart-router/commit/bc4a52285e2acef883c42cadd852896d57467e77
[`be90c0f4`]: https://github.com/magma-Devs/smart-router/commit/be90c0f403b01a033b564c05af196a565380587b
[`c9fe8430`]: https://github.com/magma-Devs/smart-router/commit/c9fe843062538039d8090a8012af8a09c5f1d88d
[`e6d50e1e`]: https://github.com/magma-Devs/smart-router/commit/e6d50e1eb2aa5e7d2731f7c31b4b1cc991a461d4
[`e832b35e`]: https://github.com/magma-Devs/smart-router/commit/e832b35ee2a7099fec08139887a4c360ad9f1c36
[`e8eaaed1`]: https://github.com/magma-Devs/smart-router/commit/e8eaaed10fe686df3b3b62be6ffc20df363a0546
[`eec45a33`]: https://github.com/magma-Devs/smart-router/commit/eec45a336c55e9f61b4ed424c14dbab89be6d3b0
[`f19215f7`]: https://github.com/magma-Devs/smart-router/commit/f19215f79ed99cc76ecc4759ff349e1f9a48d790
[`f2d54c93`]: https://github.com/magma-Devs/smart-router/commit/f2d54c93793a8ef61b49cc5179804e7279ea2fb2
[`fba9b04d`]: https://github.com/magma-Devs/smart-router/commit/fba9b04dd06b05d9f6646625fb7b9ea4943b024f
[`fc9f2b4d`]: https://github.com/magma-Devs/smart-router/commit/fc9f2b4d648ba50f0c2204d267223c48b0f74a5d

## v1.6.8 — 2026-11-09

### Highlights

Integrators upgrading to version 1.6.8 must account for several breaking changes across connection limits, caching, GraphQL handling, and health reporting. First, operators routing traffic through external proxies like CDNs must configure the new `--websocket-trusted-proxies` flag with their proxy IP ranges, because `--limit-parallel-websocket-connections-per-ip` now counts strictly by client address rather than a combination of address, `X-Forwarded-For`, and `User-Agent`. Second, requests containing `lava-select-provider`, `lava-stickiness`, or `lava-providers-block` headers now bypass all cache tiers to guarantee node execution, eliminating the need to append `lava-force-cache-refresh`. Third, the router enforces stricter GraphQL validation, returning HTTP 400 with a GraphQL error document instead of HTTP 500 for requests exceeding depth or field limits, and refusing payloads with duplicate fields, mismatched casing, or mixed mutation and query operations. Fourth, provider verification backoffs now retry nodes offline for over 16 minutes every 15 minutes instead of 3—reducing the frequency of `retry: provider verification still failing` log lines—while `smartrouter health` now reports `PartialFail` for failing add-on checks, removes URLs on explicit `Fail` states, and exposes new `scope="none"` and `scope="service"` metric series. Beyond these breaking changes, this release introduces `GET /debug/verification` to expose state transitions alongside `GET /debug/relay-errors` for tracking node and protocol error counts, and refines upstream error handling by correctly parsing Solana JSON-RPC errors during chain tracking, classifying XRP "not found" errors for proper retries, and respecting rate-limit wait times requested via gRPC headers or trailers.

### Changes

#### ⚠ Breaking changes
- fix(chainlib)!: answer a GraphQL request the router refuses by its own limit with a client error and a GraphQL error document (MAG-4577) ([#598]) [`2d99d4b`]
  - a GraphQL request refused by the router's own limits (more than 256 levels of depth, more than 300 root fields, or more than 32 nested fragments) now gets HTTP 400 with a GraphQL error document instead of HTTP 500 with the error inside a JSON string.
- feat!: say what a failed verification costs (Fail, PartialFail, Warning), and publish every failing check (MAG-3950) ([#580]) [`67eeeba`]
  - `smartrouter health` reports `PartialFail` for add-on and archive checks that read `Fail`; a url naming an undefined add-on is admitted with the name in `refusedServices` instead of refused; an explicit `"Fail"` on an add-on check now takes the url out; both verification metrics gain `scope="none"` series and `scope="service"` series keyed by undefined add-on names.
- feat!: retry each failing verification on its own backoff, log its transitions, serve GET /debug/verification (MAG-3950) ([#582]) [`2ab221f`]
  - a provider out for ~16 min or more is retried every 15 min (+jitter) instead of every 3 min; the url grace's second strike comes ~30s after the first instead of at the next epoch, so a blip that outlasts the retry delay demotes the provider; Loki rules counting `retry: provider verification still failing` lines see about one line per 15 min.
- fix(chainlib)!: count the websocket connection limit per client address, read through trusted proxies (MAG-3083) ([#665]) [`104aead`]
  - --limit-parallel-websocket-connections-per-ip counts connections per client address instead of per address, X-Forwarded-For and User-Agent. Behind a proxy whose address is not loopback or private, such as a CDN, add its ranges to the new --websocket-trusted-proxies flag, or every client behind it shares one allowance.
- fix(chainlib)!: refuse a GraphQL request whose wrapper the router and the node would read differently (MAG-4908) ([#655]) [`46f4f4b`]
  - a GraphQL request body that repeats `query`, `operationName`, `variables` or `extensions`, or spells one of them in a different letter case, is refused by the router with HTTP 400 instead of being relayed to a node. A GraphQL document that holds a mutation beside a query or a subscription is refused with HTTP 400 instead of running the operation operationName names.
- fix(cache)!: never answer a pinned, sticky or node-excluding request from the cache (MAG-3520, MAG-3864) ([#663]) [`b9b4af3`]
  - a request carrying lava-select-provider, lava-stickiness or lava-providers-block is no longer answered from the cache, by either tier; it always reaches a node, and the node's answer is still cached for other requests. Sending lava-force-cache-refresh next to a pin is no longer needed for this.

#### Dependency updates
- fix(deps): bump github.com/andybalholm/brotli from 1.1.0 to 1.2.8 (GO-2026-6888) ([#657]) [`1e25c1d`]

#### New Features
- feat!: say what a failed verification costs (Fail, PartialFail, Warning), and publish every failing check (MAG-3950) ([#580]) [`67eeeba`]
- feat!: retry each failing verification on its own backoff, log its transitions, serve GET /debug/verification (MAG-3950) ([#582]) [`2ab221f`]
- feat(debug): GET /debug/relay-errors reports node-error and protocol-error counts (MAG-4718) ([#626]) [`e709626`]

#### Bug fixes
- fix(chainlib)!: answer a GraphQL request the router refuses by its own limit with a client error and a GraphQL error document (MAG-4577) ([#598]) [`2d99d4b`]
- fix(chaintracker): count a Solana latest-block poll answered with a JSON-RPC error as a failed poll (MAG-4613) ([#579]) [`c19b414`]
- fix(provideroptimizer): log one debug record per pick, whatever the number of candidates (MAG-3152) ([#674]) [`7c4f843`]
- fix(chainlib): keep the catch-all node url when two urls share a method list (MAG-3081) ([#673]) [`8116cca`]
- fix(rpcsmartrouter): answer a refused JSON-RPC 429 without lava-identified-node-error (MAG-3030) ([#679]) [`52a648e`]
- fix(rpcsmartrouter): never cache node-local Bitcoin-family or walletd reads (MAG-4207, MAG-4793) ([#672]) [`57dd388`]
- fix(chainlib,common): an XRP error inside result is a node error on every method (MAG-4817) ([#649]) [`d1ad560`]
- fix(common): retry every XRP "not found" and classify the rest of rippled's errors (MAG-4817) ([#649]) [`3603080`]
- fix(common): keep a node that does not serve pending state switched on, and ask a peer (MAG-5021) ([#667]) [`22e12a1`]
- fix(rpcsmartrouter): send the lava-* headers when a request's budget runs out unanswered (MAG-3980) ([#671]) [`6afab23`]
- fix(chainlib): send the request headers a spec declares on JSON-RPC and Tendermint, as on REST and gRPC (MAG-3079) ([#662]) [`c793ca7`]
- fix(chaintracker): resume polling when a hold-off clears and don't probe-score a held-off endpoint (MAG-4387) ([#537]) [`628e1e5`]
- fix(grpc): a DEADLINE_EXCEEDED the node sends at the router's deadline is the router's timeout, not the node's answer (MAG-4925) ([#656]) [`efc90a5`]
- fix(rpcsmartrouter): say why a write's outcome is unclear (MAG-4380) ([#546]) [`e90f7e3`]
- fix(grpc): hold a rate-limited gRPC endpoint off for the wait it asked for, header or trailer (MAG-4914, MAG-4915) ([#678]) [`0e8b9bc`]
- fix(chainlib)!: count the websocket connection limit per client address, read through trusted proxies (MAG-3083) ([#665]) [`104aead`]
- fix(cache): never cache a null for a block at or below the router's tip (MAG-4124) ([#668]) [`5b9f81e`]
- fix(lavasession): release only a pinned request's own provider, and only a live one (MAG-4731) ([#670]) [`4b1cc3c`]
- fix(chainlib)!: refuse a GraphQL request whose wrapper the router and the node would read differently (MAG-4908) ([#655]) [`46f4f4b`]
- fix(chainstate): let a single-endpoint tip follow its endpoint through a block storm (MAG-4964) ([#669]) [`9ec894f`]
- fix(rpcsmartrouter): tell the caller when an archive request degrades to a non-archive node (MAG-4729) ([#675]) [`cc118a2`]
- fix(version): report the toolchain's VCS revision when -ldflags left no commit (MAG-3298) ([#658]) [`f6f3214`]
- fix(cache)!: never answer a pinned, sticky or node-excluding request from the cache (MAG-3520, MAG-3864) ([#663]) [`b9b4af3`]

[#537]: https://github.com/magma-Devs/smart-router/pull/537
[#546]: https://github.com/magma-Devs/smart-router/pull/546
[#579]: https://github.com/magma-Devs/smart-router/pull/579
[#580]: https://github.com/magma-Devs/smart-router/pull/580
[#582]: https://github.com/magma-Devs/smart-router/pull/582
[#598]: https://github.com/magma-Devs/smart-router/pull/598
[#626]: https://github.com/magma-Devs/smart-router/pull/626
[#649]: https://github.com/magma-Devs/smart-router/pull/649
[#655]: https://github.com/magma-Devs/smart-router/pull/655
[#656]: https://github.com/magma-Devs/smart-router/pull/656
[#657]: https://github.com/magma-Devs/smart-router/pull/657
[#658]: https://github.com/magma-Devs/smart-router/pull/658
[#662]: https://github.com/magma-Devs/smart-router/pull/662
[#663]: https://github.com/magma-Devs/smart-router/pull/663
[#665]: https://github.com/magma-Devs/smart-router/pull/665
[#667]: https://github.com/magma-Devs/smart-router/pull/667
[#668]: https://github.com/magma-Devs/smart-router/pull/668
[#669]: https://github.com/magma-Devs/smart-router/pull/669
[#670]: https://github.com/magma-Devs/smart-router/pull/670
[#671]: https://github.com/magma-Devs/smart-router/pull/671
[#672]: https://github.com/magma-Devs/smart-router/pull/672
[#673]: https://github.com/magma-Devs/smart-router/pull/673
[#674]: https://github.com/magma-Devs/smart-router/pull/674
[#675]: https://github.com/magma-Devs/smart-router/pull/675
[#678]: https://github.com/magma-Devs/smart-router/pull/678
[#679]: https://github.com/magma-Devs/smart-router/pull/679
[`0e8b9bc`]: https://github.com/magma-Devs/smart-router/commit/0e8b9bc1e052015f2e7c91523f29cdb67de2dede
[`104aead`]: https://github.com/magma-Devs/smart-router/commit/104aead91742622d3b31bc07257b20db6b6477dd
[`1e25c1d`]: https://github.com/magma-Devs/smart-router/commit/1e25c1d37e786d01e00dc587fd3a46e4614c6465
[`22e12a1`]: https://github.com/magma-Devs/smart-router/commit/22e12a169c993fa6a3ae9c9073796b04d1bf8c40
[`2ab221f`]: https://github.com/magma-Devs/smart-router/commit/2ab221fed2eaeef560739525a8156299f1c183e6
[`2d99d4b`]: https://github.com/magma-Devs/smart-router/commit/2d99d4b7f4781193c2453a50ced99c6258dc5519
[`3603080`]: https://github.com/magma-Devs/smart-router/commit/36030802d8f108e92b33ead8de971f259378b2a3
[`46f4f4b`]: https://github.com/magma-Devs/smart-router/commit/46f4f4b30275efcef94f2e219b5070248b39b5ad
[`4b1cc3c`]: https://github.com/magma-Devs/smart-router/commit/4b1cc3c17d7a5da4b768aafe3ecdb25b85b8ecbd
[`52a648e`]: https://github.com/magma-Devs/smart-router/commit/52a648e732fe26d460d7057d8073dcd06a69cb25
[`57dd388`]: https://github.com/magma-Devs/smart-router/commit/57dd388cbc273bb486d10f622450c80c3809906d
[`5b9f81e`]: https://github.com/magma-Devs/smart-router/commit/5b9f81eabda8310b04457bd8462adfc8c1c82775
[`628e1e5`]: https://github.com/magma-Devs/smart-router/commit/628e1e51af28a3fa6222c4fc2f2c5ea98a719be3
[`67eeeba`]: https://github.com/magma-Devs/smart-router/commit/67eeebad84b584d10b2d48fc47ba55283946411a
[`6afab23`]: https://github.com/magma-Devs/smart-router/commit/6afab23000f39b0495602a6b5882999d16513132
[`7c4f843`]: https://github.com/magma-Devs/smart-router/commit/7c4f843661119bfcc679439eafa0a857b1fcbb4a
[`8116cca`]: https://github.com/magma-Devs/smart-router/commit/8116cca1969f98addeeefbfab5243e8e930cf60d
[`9ec894f`]: https://github.com/magma-Devs/smart-router/commit/9ec894fb61f9d7767bca97934798f24b6e4d556f
[`b9b4af3`]: https://github.com/magma-Devs/smart-router/commit/b9b4af32bf063b2505e3ff63a2acb006762def97
[`c19b414`]: https://github.com/magma-Devs/smart-router/commit/c19b414991cf64f33b23ba770c5f337a9943c00b
[`c793ca7`]: https://github.com/magma-Devs/smart-router/commit/c793ca7368e235caf772f977fa922bff4944de33
[`cc118a2`]: https://github.com/magma-Devs/smart-router/commit/cc118a24479b3746bce496ba1f3ceeaf94403789
[`d1ad560`]: https://github.com/magma-Devs/smart-router/commit/d1ad56034eb2d44827272c86e4262c5651e25fea
[`e709626`]: https://github.com/magma-Devs/smart-router/commit/e7096265305b006d6162826d9d37499c9a4696ba
[`e90f7e3`]: https://github.com/magma-Devs/smart-router/commit/e90f7e30a24ba0ece90a8dc222f5c108e0adb788
[`efc90a5`]: https://github.com/magma-Devs/smart-router/commit/efc90a5f0c93ac17557b6e9b2f471795393972f7
[`f6f3214`]: https://github.com/magma-Devs/smart-router/commit/f6f321400ef050c8119e455a89e82e9d6f4ef8c0

## v1.6.7 — 2026-11-08

### Highlights

Integrators must update client error handling and routing logic to accommodate three breaking changes in version 1.6.7. First, requests using the `lava-stickiness` header or setting `lava-select-provider-strict: true` no longer failover if the pinned provider fails, lags the chain tip, or is busy; clients now receive the direct node error or consistency rejection. Second, the router now returns upstream error responses byte-for-byte on all HTTP interfaces without a router envelope, moving the request GUID exclusively to the `Lava-Guid` HTTP header and shifting router-generated status codes to 502 for unreachable upstreams, 504 for timeouts, and 429 for rate limits. Third, operators must stop clients from calling RPC methods marked `enabled: false` in the `lava-specs` catalog (such as `eth_newFilter` on Etherlink), as the router now explicitly rejects these instead of relaying them. Beyond these breaking API changes, this release adds support for a RESP (Redis/Valkey) backend as a secondary cache tier, managed by a dedicated read breaker tied to the `--cache-timeout` flag. Finally, the WebSocket and gRPC managers now share a unified connection pool to prevent orphaned subscriptions, the router correctly parses EIP-1898 block objects for accurate QoS sync scoring, and configured upstream secrets are strictly redacted from all client replies and logs.

### Changes

#### ⚠ Breaking changes
- fix(protocol)!: a sticky request is answered by its node or fails; lava-select-provider keeps failover unless lava-select-provider-strict (MAG-2280, MAG-4123, MAG-4826) ([#578]) [`760b442`]
  - a request with lava-stickiness, or lava-select-provider with lava-select-provider-strict: true, is no longer served by another node when its node fails, is slow, or lags the chain tip. It gets that node's error with Lava-Retries 0, or "pinned provider is too far behind the chain tip" from the consistency gate. A pod-local sticky session whose node is busy now fails instead of moving to another node. A plain lava-select-provider is unchanged.
- fix(protocol)!: return the node's answer as is on every interface; 502/504 only when no node answered (MAG-4481) ([#587]) [`e44a7d2`]
  - a failed relay that a node answered now returns that node's status and body byte for byte on every HTTP interface, with no router envelope, no added jsonrpc field and no GUID in the body (it stays in the Lava-Guid header). All attempts rate limited is the node's 429 (was 503). No node answered is 502 "no answer from upstream: <cause>", or 504 for a timeout or a hung upstream (was 500). A write that every node answered gets the node's answer like a read: all primaries down is the node's 503 (was 500), all rate limited is 429 (was 503).
- fix(chainlib)!: refuse an api the spec disables instead of relaying it ([#490]) [`8d5ec1b`]
  - a method the spec marks enabled: false is refused with "api is disabled" instead of being relayed as a Default- api. Clients that got a node's answer for such a method before now get an error. The lava-specs catalog disables 412 apis, among them eth_newFilter, eth_getFilterChanges, eth_getProof and eth_syncing on Etherlink and Monad.

#### New Features
- feat(rpcsmartrouter): an internal-probe request does not keep a chain awake (MAG-4797) ([#633]) [`d0866a6`]
- feat(cache): let the secondary cache tier be a RESP (Redis/Valkey) backend (MAG-4778) ([#630]) [`a1b89e2`]

#### Bug fixes
- fix(utils): make the log level and the stderr logger safe to change while others log (MAG-4740) ([#617]) [`aca006b`]
- fix(chainlib,tracing): keep gRPC headers sendable and span strings valid UTF-8 ([#555]) [`f585df3`]
- fix(chainlib): cut request bodies on every listener's log lines, and name the GUID on the error line (MAG-4454) ([#559]) [`0b8a55e`]
- fix(metrics): keep the method label valid UTF-8 (MAG-4430) ([#554]) [`7c1102e`]
- refactor(specfetcher): run the GitHub and GitLab contents listings through one flow (MAG-4244) ([#606]) [`fe4ea6a`]
- fix(lavasession): a wss url no longer keeps an https + wss provider out of the last chance (MAG-4285) ([#620]) [`010667c`]
- fix(lavasession): lend the last chance to every concurrent request when all URLs are off (MAG-4829) ([#637]) [`acc4455`]
- fix(cache): warn at startup when a RESP primary is paired with a secondary cache (MAG-4777) ([#629]) [`d765031`]
- fix(chainlib): a batch mixing a latest read with block 0 asks about latest, not block 0 (MAG-4346) ([#593]) [`b875f86`]
- fix(endpointstate): report every answered poll on the url's series, not only one the tip store kept (MAG-4347) ([#592]) [`1e9c85a`]
- fix(parser): read the height out of an EIP-1898 {"blockNumber": …} block object (MAG-4758) ([#619]) [`d5b80c4`]
- refactor(provideroptimizer): score latency and sync lag through one normalizer (MAG-4244) ([#607]) [`2b9df42`]
- refactor(lavasession): send both direct HTTP requests through one sender (MAG-4279) ([#608]) [`924600c`]
- fix(rpcsmartrouter): a client that joins during the last client's unsubscribe gets its own subscription (MAG-4345) ([#589]) [`322a967`]
- fix(rpcsmartrouter): tell a non-EVM node the unsubscribe its spec declares, and bound a subscription's restores (MAG-4278) ([#590]) [`de08be4`]
- fix(rpcsmartrouter): tell the node to drop the subscription a restore replaced, and keep a redialed connection (MAG-4396) ([#591]) [`04811cf`]
- refactor(rpcsmartrouter): one subscription core for the WebSocket and gRPC managers (MAG-4279) ([#612]) [`9a865bf`]
- fix(rpcsmartrouter): one connection pool behind the WebSocket and gRPC subscriptions (MAG-4279) ([#614]) [`ddf96f8`]
- refactor: mechanical de-duplication from the 2026-10-13 review, and a dupl lint guard (MAG-4280) ([#604]) [`ad8f204`]
- refactor(rpcsmartrouter): one helper per primary/backup tier step instead of a pasted copy per tier (MAG-4279) ([#610]) [`f837232`]
- refactor(chainlib): one handler for every HTTP listener route and one HTTP send for the proxies (MAG-4279) ([#611]) [`278a4a0`]
- fix(common): retry Alchemy's -32600 "Unsupported method" on another provider ([#632]) [`2953bc9`]
- fix(protocol)!: a sticky request is answered by its node or fails; lava-select-provider keeps failover unless lava-select-provider-strict (MAG-2280, MAG-4123, MAG-4826) ([#578]) [`760b442`]
- fix(protocol)!: return the node's answer as is on every interface; 502/504 only when no node answered (MAG-4481) ([#587]) [`e44a7d2`]
- fix(performance): close the RESP secondary's breaker within secondary-cache-timeout (MAG-4778) ([#630]) [`7756ba0`]
- fix(cache): name secondary-resp-cache in its startup errors, and refuse its unused keys first (MAG-4778) ([#630]) [`3caaab1`]
- fix(performance): close the RESP cache's read breaker within --cache-timeout (MAG-4872) ([#645]) [`b7a3bd2`]
- fix(protocol): one error-classification path, and gRPC rate limits held off rather than scored (MAG-4279) ([#613]) [`b791f5b`]
- fix(security): withhold configured upstream secrets from client replies and logs (MAG-4863) ([#648]) [`3a3f24f`]
- fix(chainlib)!: refuse an api the spec disables instead of relaying it ([#490]) [`8d5ec1b`]
- fix(rpcsmartrouter): keep the gRPC pool's reconnect on its last rung past the ladder (MAG-4873) ([#646]) [`2d35f3d`]
- fix(rpcsmartrouter): log a consistency rejection as a warning that names the node ([#459]) [`0cd9f50`]
- fix(chainlib): admit a provider pinned to a path that serves the root, whatever the collection order (MAG-4131) ([#483]) [`6235ce9`]
- fix(chainlib): admit the pinned url in the re-verifier's and health's copy of the guard too (MAG-4131) ([#483]) [`83bc1d0`]
- fix(rpcsmartrouter): a retry after a cached node error asks an upstream (MAG-4416) ([#552]) [`0dc300e`]
- fix(rpcsmartrouter): give a cached node error the retry verdict a live one gets (MAG-4416) ([#552]) [`9f2b91b`]
- fix(rpcsmartrouter): the router's own health check never switches a lent url back on (MAG-4790) ([#631]) [`04c91a4`]

#### Documentation updates
- docs: say Smart Router runs on Kubernetes and whom to contact (MAG-4723) ([#616]) [`869ad4b`]
- docs(metrics): say that outcome="error" also counts a refused cache entry (MAG-3827) ([#623]) [`0bd92d6`]
- docs(relaypolicy): point the by-hash archive note at the MAG-4142 decision ([#642]) [`b85bf5c`]
- docs(secondary-cache): name the ACL a read-only RESP secondary needs (MAG-4778) ([#630]) [`3df63ba`]

#### Build process updates
- ci: run every unit test on each pull request and on main (MAG-4847) ([#635]) [`6c6c704`]
- ci: run the unit tests under the race detector (MAG-4849) ([#640]) [`feb6ea3`]
- ci: run protocol/rpcsmartrouter's tests as four concurrent shards (MAG-4856) ([#643]) [`fed7c22`]
- ci: retire the dev-sim-prtests PR gate (MAG-4870) ([#644]) [`5e049c5`]

#### Other work
- style: fix the three golangci-lint findings on main (MAG-4855) ([#641]) [`e8bea92`]
- perf(grpc): give one descriptor resolver to a whole endpoint, not to each channel (MAG-4397) ([#601]) [`157e1ee`]
- perf(metrics): update the rpc_endpoint_* series positionally, without a label map per call (MAG-4244) ([#609]) [`2d2709e`]

[#459]: https://github.com/magma-Devs/smart-router/pull/459
[#483]: https://github.com/magma-Devs/smart-router/pull/483
[#490]: https://github.com/magma-Devs/smart-router/pull/490
[#552]: https://github.com/magma-Devs/smart-router/pull/552
[#554]: https://github.com/magma-Devs/smart-router/pull/554
[#555]: https://github.com/magma-Devs/smart-router/pull/555
[#559]: https://github.com/magma-Devs/smart-router/pull/559
[#578]: https://github.com/magma-Devs/smart-router/pull/578
[#587]: https://github.com/magma-Devs/smart-router/pull/587
[#589]: https://github.com/magma-Devs/smart-router/pull/589
[#590]: https://github.com/magma-Devs/smart-router/pull/590
[#591]: https://github.com/magma-Devs/smart-router/pull/591
[#592]: https://github.com/magma-Devs/smart-router/pull/592
[#593]: https://github.com/magma-Devs/smart-router/pull/593
[#601]: https://github.com/magma-Devs/smart-router/pull/601
[#604]: https://github.com/magma-Devs/smart-router/pull/604
[#606]: https://github.com/magma-Devs/smart-router/pull/606
[#607]: https://github.com/magma-Devs/smart-router/pull/607
[#608]: https://github.com/magma-Devs/smart-router/pull/608
[#609]: https://github.com/magma-Devs/smart-router/pull/609
[#610]: https://github.com/magma-Devs/smart-router/pull/610
[#611]: https://github.com/magma-Devs/smart-router/pull/611
[#612]: https://github.com/magma-Devs/smart-router/pull/612
[#613]: https://github.com/magma-Devs/smart-router/pull/613
[#614]: https://github.com/magma-Devs/smart-router/pull/614
[#616]: https://github.com/magma-Devs/smart-router/pull/616
[#617]: https://github.com/magma-Devs/smart-router/pull/617
[#619]: https://github.com/magma-Devs/smart-router/pull/619
[#620]: https://github.com/magma-Devs/smart-router/pull/620
[#623]: https://github.com/magma-Devs/smart-router/pull/623
[#629]: https://github.com/magma-Devs/smart-router/pull/629
[#630]: https://github.com/magma-Devs/smart-router/pull/630
[#631]: https://github.com/magma-Devs/smart-router/pull/631
[#632]: https://github.com/magma-Devs/smart-router/pull/632
[#633]: https://github.com/magma-Devs/smart-router/pull/633
[#635]: https://github.com/magma-Devs/smart-router/pull/635
[#637]: https://github.com/magma-Devs/smart-router/pull/637
[#640]: https://github.com/magma-Devs/smart-router/pull/640
[#641]: https://github.com/magma-Devs/smart-router/pull/641
[#642]: https://github.com/magma-Devs/smart-router/pull/642
[#643]: https://github.com/magma-Devs/smart-router/pull/643
[#644]: https://github.com/magma-Devs/smart-router/pull/644
[#645]: https://github.com/magma-Devs/smart-router/pull/645
[#646]: https://github.com/magma-Devs/smart-router/pull/646
[#648]: https://github.com/magma-Devs/smart-router/pull/648
[`010667c`]: https://github.com/magma-Devs/smart-router/commit/010667c307137b0aa95d4b01eab4ae489500479f
[`04811cf`]: https://github.com/magma-Devs/smart-router/commit/04811cff1361ee04ff9132a4248a3c1edb55a58d
[`04c91a4`]: https://github.com/magma-Devs/smart-router/commit/04c91a49ab9dbc6ab1e051d883983ba025c59290
[`0b8a55e`]: https://github.com/magma-Devs/smart-router/commit/0b8a55e5cf58010d9ae4cf341b49fafb18628c7e
[`0bd92d6`]: https://github.com/magma-Devs/smart-router/commit/0bd92d6af4920b6c8f4df38385272414bd62e2a1
[`0cd9f50`]: https://github.com/magma-Devs/smart-router/commit/0cd9f50979b4f3e273635371db686d51084ec565
[`0dc300e`]: https://github.com/magma-Devs/smart-router/commit/0dc300e6c311d6937d5a479a3e974f21919c18c0
[`157e1ee`]: https://github.com/magma-Devs/smart-router/commit/157e1ee21c4653ee5f09aea6ca28bd9563c58e5e
[`1e9c85a`]: https://github.com/magma-Devs/smart-router/commit/1e9c85a41a2e96956a0f4e7b70758616797bf375
[`278a4a0`]: https://github.com/magma-Devs/smart-router/commit/278a4a0e47b21ff464105fac017f8966abb9b87a
[`2953bc9`]: https://github.com/magma-Devs/smart-router/commit/2953bc9261f4779cc343f295b8748a5c7d1ccad8
[`2b9df42`]: https://github.com/magma-Devs/smart-router/commit/2b9df42bdda41542fccc124a22473251a6f93c8c
[`2d2709e`]: https://github.com/magma-Devs/smart-router/commit/2d2709eece019f8a8e457bd4d030a073112ec7b4
[`2d35f3d`]: https://github.com/magma-Devs/smart-router/commit/2d35f3d62685e56070a00815ad15222434f1d3c0
[`322a967`]: https://github.com/magma-Devs/smart-router/commit/322a96799f2d8597d2b3bd965786cb19de99de80
[`3a3f24f`]: https://github.com/magma-Devs/smart-router/commit/3a3f24fd04e646d59887a26db844750daf5d2716
[`3caaab1`]: https://github.com/magma-Devs/smart-router/commit/3caaab14000034526da1c6931805aceafb1543b5
[`3df63ba`]: https://github.com/magma-Devs/smart-router/commit/3df63ba02fd8dc1e8acaa2b8cc062b8d6e2a4f4c
[`5e049c5`]: https://github.com/magma-Devs/smart-router/commit/5e049c53fcad56192106326c687998a93f2c9e0e
[`6235ce9`]: https://github.com/magma-Devs/smart-router/commit/6235ce9d5331b512911495d990fc5a80593470dc
[`6c6c704`]: https://github.com/magma-Devs/smart-router/commit/6c6c704cc6a7d00687011f1fdcaa057e9c224959
[`760b442`]: https://github.com/magma-Devs/smart-router/commit/760b4423a33bcb0d57ce50121a3745c08fdb7028
[`7756ba0`]: https://github.com/magma-Devs/smart-router/commit/7756ba06695b1df35f73b25235631f851d80bc4e
[`7c1102e`]: https://github.com/magma-Devs/smart-router/commit/7c1102e0f51f8665a5e7bf1b16e31ccce328b46c
[`83bc1d0`]: https://github.com/magma-Devs/smart-router/commit/83bc1d04e12f68fd5669aebb398ee40f7e270c05
[`869ad4b`]: https://github.com/magma-Devs/smart-router/commit/869ad4b805cdabbb1be411f2a739ce99515a03b8
[`8d5ec1b`]: https://github.com/magma-Devs/smart-router/commit/8d5ec1bdb035ae8fae69fd78bfdd10053736c928
[`924600c`]: https://github.com/magma-Devs/smart-router/commit/924600c0e8a03107a93de4b095dd3900fc10bffb
[`9a865bf`]: https://github.com/magma-Devs/smart-router/commit/9a865bf53b6998863b53422945d294ba60bce087
[`9f2b91b`]: https://github.com/magma-Devs/smart-router/commit/9f2b91bb6a945683e9ee48fadd9605d4497497a4
[`a1b89e2`]: https://github.com/magma-Devs/smart-router/commit/a1b89e20ef1a9d5e32f849949e1c8d4b97ca2ef5
[`aca006b`]: https://github.com/magma-Devs/smart-router/commit/aca006bb5e2ce1e614e2e9efa008b3b51830c2ff
[`acc4455`]: https://github.com/magma-Devs/smart-router/commit/acc4455a7623732cf215ec79888c4bae5fa4a497
[`ad8f204`]: https://github.com/magma-Devs/smart-router/commit/ad8f2043bcb8182f50e8974486b5152584622725
[`b791f5b`]: https://github.com/magma-Devs/smart-router/commit/b791f5b4a77c2f3f3343d609870451b57c14780b
[`b7a3bd2`]: https://github.com/magma-Devs/smart-router/commit/b7a3bd2fc8f08e4768f8a9af3b42ecd34ceef068
[`b85bf5c`]: https://github.com/magma-Devs/smart-router/commit/b85bf5cefcbd31b068d61a6858ff3961ccae7237
[`b875f86`]: https://github.com/magma-Devs/smart-router/commit/b875f8610e7a04ae425da37d58c8c37d0689dc71
[`d0866a6`]: https://github.com/magma-Devs/smart-router/commit/d0866a6da4301f8c2d429a441f3507cff2711e51
[`d5b80c4`]: https://github.com/magma-Devs/smart-router/commit/d5b80c4da761b208175d9cfff3a905e7f0dde751
[`d765031`]: https://github.com/magma-Devs/smart-router/commit/d7650316c6530d1b10fee387f107922c17d0d797
[`ddf96f8`]: https://github.com/magma-Devs/smart-router/commit/ddf96f898ed71904b3b54ab2a842883225e9ff31
[`de08be4`]: https://github.com/magma-Devs/smart-router/commit/de08be4f2dbe816e15aac287c4a993705e81fcb9
[`e44a7d2`]: https://github.com/magma-Devs/smart-router/commit/e44a7d2ac7e0b8447f5a2be16e86eaeaea270c42
[`e8bea92`]: https://github.com/magma-Devs/smart-router/commit/e8bea92e8cdd62629a78190a5b91ac707ecb74e8
[`f585df3`]: https://github.com/magma-Devs/smart-router/commit/f585df3cc2663b25a3c2fa797cb1e0a1ea243ce3
[`f837232`]: https://github.com/magma-Devs/smart-router/commit/f8372325921fdbd7a28c2f8bc446e3fe36f30935
[`fe4ea6a`]: https://github.com/magma-Devs/smart-router/commit/fe4ea6ac883f204810d95d701df7fd2e9b6439e2
[`feb6ea3`]: https://github.com/magma-Devs/smart-router/commit/feb6ea33700bc44f069e235508543edbe6c23936
[`fed7c22`]: https://github.com/magma-Devs/smart-router/commit/fed7c22051f54b916b384a6e31bc9b535cc21f74

## v1.6.6 — 2026-11-02

### Highlights

Integrators must update incoming requests to pass the `customer-id` HTTP header, as the router no longer reads the `project-id` header for customer identification. Failing to migrate to the new header name will break customer attribution for all routed RPC traffic. Beyond this breaking API change, version 1.6.6 corrects provider blocking telemetry for edge cases during upstream failover. The `smartrouter_csm_provider_blocked` metric now correctly increments for backup providers and providers that have no usable URL. This ensures operators alerting on this metric will catch routing dead-ends even when a primary upstream fails and the configured fallbacks are unreachable.

### Changes

#### ⚠ Breaking changes
- feat(chainlib)!: read the customer id from a customer-id header, renamed from project-id (MAG-4727) ([#621]) [`1fb9fc4`]

#### New Features
- feat(chainlib)!: read the customer id from a customer-id header, renamed from project-id (MAG-4727) ([#621]) [`1fb9fc4`]

#### Bug fixes
- fix(lavasession): smartrouter_csm_provider_blocked covers backups and providers with no usable url (MAG-4735) ([#624]) [`bb19283`]

#### Documentation updates
- docs(changelog): v1.6.5 readiness follows reachability; add MAG-4641 (MAG-4720) ([#615]) [`0a97191`]

[#615]: https://github.com/magma-Devs/smart-router/pull/615
[#621]: https://github.com/magma-Devs/smart-router/pull/621
[#624]: https://github.com/magma-Devs/smart-router/pull/624
[`0a97191`]: https://github.com/magma-Devs/smart-router/commit/0a971917d9048e90a8e27bec0cd6d4fc7c4f487b
[`1fb9fc4`]: https://github.com/magma-Devs/smart-router/commit/1fb9fc4650a25b739a4a64a47051a76b81b0f1af
[`bb19283`]: https://github.com/magma-Devs/smart-router/commit/bb192831a19e948f4141216345f3cca9cdcc7778

## v1.6.5 — 2026-10-29

### Highlights

**Readiness follows reachability.** A router's `/readyz` and `smartrouter_overall_health` now say whether it reaches its upstreams. Each chain+interface's health check ends in one of three verdicts:

- **No upstream answers:** every try timed out, failed to connect, or had no upstream to go to. The chain turns unhealthy. A client relay that no upstream answered brings the check forward to within `--relays-health-unhealthy-interval` (default `15s`). A chain+interface that turns unhealthy brings forward the checks of the router's other interfaces too. A router that loses its egress no longer waits out the 5-minute healthy cadence, and an idle interface no longer holds it Ready.
- **An upstream answers with an error, an error status or a rate limit:** nothing changes. Every replica shares its upstreams and gets the same answer, so it is no reason to take one out of rotation. The answer does not prove the chain serves either, so a chain that is already unhealthy stays unhealthy.
- **An upstream answers with a result:** the chain is healthy. Earlier releases passed the check on any reply, including a gRPC call that hit the router's own deadline, which kept a router without egress Ready indefinitely.

**Who notices:** operators. An upstream outage that every replica shares no longer empties a router's Service, and `smartrouter_overall_health` stays `1` through it, so alert on the error share for that, not on readiness. The `Health Check Interval Check` log line gains `verdict` (`healthy`, `inconclusive` or `unreachable`), and its `health result` is now the chain's health after the check. `docs/METRICS.md` ("When they change") states the rule. This is MAG-4617, MAG-4639 and MAG-4641. MAG-4641 landed inside #584's commit, so its line below was added by hand.

Release v1.6.5 also refines upstream health verification and router readiness by ensuring each node URL is verified over its own isolated connection and each health-check attempt uses a dedicated relay processor. Operators can also track exactly which configured providers failed verification—and which specific check triggered the failure—through newly published metrics. Finally, for gRPC traffic, this release corrects how connection failures and timeouts are classified during upstream routing. A call that hits the router's internal deadline is now properly recorded as a timeout, and a refused connection is marked as unreachable, preventing the router from misreporting either event as a valid answer from the upstream node.

### Changes

#### New Features
- feat(metrics): publish which configured providers failed verification, and which check (MAG-4594) ([#572]) [`316fad1`]
- feat(readiness): readiness follows reachability, three-valued probe (MAG-4641) ([#586]) [`bb43ae9`]
  - added by hand: #586 merged into #584's branch and reached `main` inside #584's squash commit, so the generator listed no line for it. This is the readiness rule in the Highlights.

#### Bug fixes
- fix: verify every node url over its own connection (MAG-4231) ([#463]) [`dc512c7`]
- fix(readiness): turn NotReady when a router's relays all fail (MAG-4617) ([#581]) [`b6d951c`]
  - its rule, that any reply but a result fails the check, was replaced before this release by MAG-4641: see the Highlights.
- fix(grpc): a call that hits the router's own deadline is a timeout, not the node's answer (MAG-4625) ([#583]) [`ec999d5`]
- fix(grpc): a refused connection is unreachable, not the node's answer (MAG-4355) ([#585]) [`f4dd073`]
- fix(readiness): give each health-check try its own relay processor (MAG-4639) ([#584]) [`bb43ae9`]
  - this commit also carries MAG-4641 ([#586]).

#### Documentation updates
- docs(changelog): say v1.6.4 drops the two distrusted roots, and correct v1.6.2 (MAG-4596) ([#575]) [`ec7a319`]

[#463]: https://github.com/magma-Devs/smart-router/pull/463
[#572]: https://github.com/magma-Devs/smart-router/pull/572
[#575]: https://github.com/magma-Devs/smart-router/pull/575
[#581]: https://github.com/magma-Devs/smart-router/pull/581
[#583]: https://github.com/magma-Devs/smart-router/pull/583
[#584]: https://github.com/magma-Devs/smart-router/pull/584
[#585]: https://github.com/magma-Devs/smart-router/pull/585
[#586]: https://github.com/magma-Devs/smart-router/pull/586
[`316fad1`]: https://github.com/magma-Devs/smart-router/commit/316fad1e8e9e4af246a97ebf5ca71393de8d6fe6
[`b6d951c`]: https://github.com/magma-Devs/smart-router/commit/b6d951caf1c28c3e632b915b54cda1ea3d39af0f
[`bb43ae9`]: https://github.com/magma-Devs/smart-router/commit/bb43ae96b4671a2d13bba2c22f948e486082e495
[`dc512c7`]: https://github.com/magma-Devs/smart-router/commit/dc512c7aaf617bc07570ba3c246fb4a08277f511
[`ec7a319`]: https://github.com/magma-Devs/smart-router/commit/ec7a319f20b48915ec28d3c6fea618e5e3f0b725
[`ec999d5`]: https://github.com/magma-Devs/smart-router/commit/ec999d5045e8525cf2e161c5c6ee7a13244ef564
[`f4dd073`]: https://github.com/magma-Devs/smart-router/commit/f4dd0733f32a17aaa5334d4bebb981f9df725cd9

## v1.6.4 — 2026-10-23

### Highlights

**Security: the image no longer trusts the two roots removed over the eMudhra compromise.** v1.6.4 builds on `gcr.io/distroless/static-debian13:debug`, whose trust store (`ca-certificates 20250419+deb13u1`) no longer contains *emSign ECC Root CA - G3* or *AAA Certificate Services*, the two roots Debian and Mozilla removed over the eMudhra intermediate compromise. The previous base, `static-debian12`, is no longer updated by distroless, so v1.6.3 and every earlier image still trust both. **Correction to the v1.6.2 notes:** they say the fix is a rebuild "not a change to the image's CA bundle". The root removals had already been published, and this release carries them. The Go 1.26.10 check from v1.6.2 still rejects any chain through the eight compromised intermediates; the trust store now refuses chains through those two roots as well, including chains through eMudhra CAs outside Go's list. A host whose certificate chain ends only at one of the two roots now fails TLS verification, as it already does in Mozilla, Chrome and Debian. The same fix for the v1.5 line is v1.5.10.

The release also introduces a breaking change to error handling and event logging that requires operators to update their telemetry pipelines to `relay_end` schema 2. The `status` field for a failed relay no longer writes `0`; it now records the upstream's actual HTTP status code, or `502` when all transport attempts fail. Additionally, the router no longer intercepts errors to return a generic HTTP 500 text response, meaning client applications will now receive the upstream node's exact status code and response body. Integrators must consult `docs/RELAY-END-EVENT.md` to verify the schema 2 contract and update clients to parse upstream-native error payloads. Beyond these protocol corrections, this release adjusts the failover routing logic to include a `lastChanceBorrow` condition, which permits the router to lend a head-stalled upstream URL when no other healthy nodes are available to serve the request.

### Changes

#### ⚠ Breaking changes
- fix(protocol)!: return the upstream's own error to the client instead of the router's text (MAG-4218) ([#551]) [`8645963`]
  - relay_end is schema 2. status on a failed relay is the status the client gets: the upstream's own status when an upstream answered, 502 when every attempt failed in transport, where schema 1 wrote 0. docs/RELAY-END-EVENT.md is the contract for schema 2 and lists the versions. The reply the client reads on this path changes too: the node's status and body instead of HTTP 500 with the router's text.

#### Bug fixes
- fix(protocol)!: return the upstream's own error to the client instead of the router's text (MAG-4218) ([#551]) [`8645963`]
- fix(lavasession): the last chance lends a head-stalled URL when nothing else can serve (MAG-4589) ([#570]) [`9eda1ae`]
- refactor(lavasession): name the last-chance condition lastChanceBorrow (MAG-4589) ([#570]) [`926b0c1`]
- fix(docker): move the runtime base to distroless static-debian13 (MAG-4596) ([#573]) [`1a74447`]
  - this is the security fix above: the image's trust store no longer contains emSign ECC Root CA - G3 or AAA Certificate Services.

[#551]: https://github.com/magma-Devs/smart-router/pull/551
[#570]: https://github.com/magma-Devs/smart-router/pull/570
[#573]: https://github.com/magma-Devs/smart-router/pull/573
[`1a74447`]: https://github.com/magma-Devs/smart-router/commit/1a744477d55b53922d49a5a44ef10c0c350d494e
[`8645963`]: https://github.com/magma-Devs/smart-router/commit/8645963eaa9d3c21ceb1d8d7033526434879de96
[`926b0c1`]: https://github.com/magma-Devs/smart-router/commit/926b0c1be737cf4bbfaaeefdbbb13d59d85b3d1d
[`9eda1ae`]: https://github.com/magma-Devs/smart-router/commit/9eda1ae4b974a1632ec9a5771f4e25d47ca851b1

## v1.6.3 — 2026-10-22

### Highlights

Smart Router v1.6.3 expands the `relay-end` event payload with deeper transaction and caller telemetry for production observability. Integrators can now track submitted transactions directly via the new `tx_hash`, `tx_status`, and `tx_error` fields, while identity fields like `customer`, `request_id`, `task_id`, and `tx_id` map upstream requests back to the originating client. The event payload also introduces request and reply sizes, block heights, and the upstream `node_code`, complemented by two new narrative log lines written per relay when the router operates at the `Debug` log level. Finally, this release resolves REST routing bugs by ensuring REST health checks correctly send their GET template as the URL without a body, and by applying a unified body-method rule for REST relays that preserves the original API name when given an empty template.

### Changes

#### New Features
- feat(relay-end): name the transaction a submit sends (MAG-4455) ([#556]) [`07bf136`]
- feat(relay-end): name the customer and the caller's ids (MAG-4456) ([#556]) [`2d42393`]
- feat(relay-end): add request and reply sizes, blocks and node codes (MAG-4457) ([#556]) [`10f1ae0`]
- feat(logs): write two per-relay narrative lines at Debug (MAG-4054) ([#569]) [`5144af3`]

#### Bug fixes
- fix(rpcsmartrouter): a REST health check sends its GET template as the URL, with no body (MAG-4516) ([#561]) [`d44e0f6`]
- fix(rpcsmartrouter): one body-method rule for REST relays, and an empty template keeps the api name (MAG-4516) ([#561]) [`7373514`]

#### Documentation updates
- docs(changelog): say v1.6.2 distrusts the compromised eMudhra intermediates (MAG-4522) ([#564]) [`c3a120f`]
- docs(relay-end): document tx_hash, tx_status and tx_error by chain (MAG-4455) ([#556]) [`8095142`]
- docs(relay-end): document customer, request_id, task_id and tx_id (MAG-4456) ([#556]) [`f8b606f`]
- docs(relay-end): document sizes, blocks and node_code (MAG-4457) ([#556]) [`4d7d9bf`]

[#556]: https://github.com/magma-Devs/smart-router/pull/556
[#561]: https://github.com/magma-Devs/smart-router/pull/561
[#564]: https://github.com/magma-Devs/smart-router/pull/564
[#569]: https://github.com/magma-Devs/smart-router/pull/569
[`07bf136`]: https://github.com/magma-Devs/smart-router/commit/07bf136ef06e9e192a56a2f1739ce93440e04e2a
[`10f1ae0`]: https://github.com/magma-Devs/smart-router/commit/10f1ae0d18c70b7ee5f45a755aef5b13414bc05c
[`2d42393`]: https://github.com/magma-Devs/smart-router/commit/2d4239333b9b28833da99c79a28132d216b8f787
[`4d7d9bf`]: https://github.com/magma-Devs/smart-router/commit/4d7d9bf8b41ff30ac468945969bb175d1b3d677e
[`5144af3`]: https://github.com/magma-Devs/smart-router/commit/5144af32b829d145338f635e1765f7a09df104ca
[`7373514`]: https://github.com/magma-Devs/smart-router/commit/7373514c19f6e9c9057fc116ef44375aa09a753a
[`8095142`]: https://github.com/magma-Devs/smart-router/commit/8095142a85bca67e3e95d250667f1639c2de5a14
[`c3a120f`]: https://github.com/magma-Devs/smart-router/commit/c3a120f0d6b79e991cb2cf8a954a774221fc6616
[`d44e0f6`]: https://github.com/magma-Devs/smart-router/commit/d44e0f69e18abbd10c81cf9101d09d79f5361c43
[`f8b606f`]: https://github.com/magma-Devs/smart-router/commit/f8b606f2c63cd77a3a508596e86cd6029547b1d0

## v1.6.2 — 2026-10-21

### Highlights

**Security: v1.6.2 distrusts the compromised eMudhra intermediate CAs.** It is built on Go 1.26.10, which makes `crypto/x509` reject any certificate chain that contains one of eight eMudhra intermediate CA certificates whose private keys were compromised ([GO-2026-6809](https://pkg.go.dev/vuln/GO-2026-6809), CVE-2026-111943). With one of those keys, anyone who can intercept the router's TLS connection to an upstream node or a TLS cache can present a certificate for that host that every earlier release accepts, then read or alter the relayed traffic, including upstream API keys carried in URLs or headers. v1.6.2 refuses such a certificate whichever trust store it verifies against. The check is compiled into the binary, so the fix is this rebuild, not a change to the image's CA bundle. Connections pinned to a private CA (an endpoint's `cacert-pem`, or the RESP cache's `tls.ca-file`) were never exposed. Every earlier release is affected: move to v1.6.2, or to v1.5.9 on the 1.5 line.

The release also introduces three breaking changes affecting GraphQL request validation and write broadcasting during rate limits. First, the router now outright refuses GraphQL requests that expand to more than 300 root fields or nest fragments deeper than 32 levels at the root, rather than relaying them to upstream nodes. Second, when a GraphQL request combines a root under an enabled cross-validation policy with one under a `forbid-caller-cv` policy, the router now enforces cross-validation under the enabled policy without the caller's headers, rather than routing the request to a single provider. Third, write broadcasting behavior during rate-limit hold-offs has changed: writes are now broadcast to all enabled providers regardless of their hold-off status, meaning `lava-fast-tx-participants` will list every provider, recovered providers may serve the winning reply indicated by the `Lava-Provider-Address` header, and still-limited vendors will receive the write and return a 429. Beyond these breaking changes, this release fixes an issue where a single block-less element would prevent the router from caching batch or multi-root GraphQL requests.

### Changes

#### ⚠ Breaking changes
- fix(chainlib)!: bound the root fields a GraphQL request expands to (MAG-4360) ([#549]) [`d3b38e6`]
  - a GraphQL request that expands to more than 300 root fields, or nests fragments more than 32 deep at its root, is refused by the router instead of being relayed to a node.
- fix(rpcsmartrouter)!: an enabled cross-validation policy applies beside a forbidden GraphQL root (MAG-4361) ([#550]) [`0d38f68`]
  - a GraphQL request that selects a root under an enabled cross-validation policy together with a root under a forbid-caller-cv policy is cross-validated under the enabled policy, without the caller's headers, instead of being served by a single provider.
- fix(lavasession)!: broadcast a write to every provider during a rate-limit hold-off (MAG-4388) ([#538]) [`52c429c`]
  - during a rate-limit hold-off a write is broadcast to every enabled provider, held off or not, instead of only to the providers that are not held off (or, with every provider held off, to the soonest to expire). lava-fast-tx-participants lists every provider again, a held-off provider that has recovered can be the one whose reply is returned (Lava-Provider-Address), and a vendor that is still rate-limiting receives the write and answers it with a 429.

#### Bug fixes
- fix(chainlib)!: bound the root fields a GraphQL request expands to (MAG-4360) ([#549]) [`d3b38e6`]
- fix(rpcsmartrouter)!: an enabled cross-validation policy applies beside a forbidden GraphQL root (MAG-4361) ([#550]) [`0d38f68`]
- fix(chainlib): a block-less element no longer makes a batch or multi-root GraphQL request uncacheable (MAG-4381) ([#547]) [`871d770`]
- fix(lavasession)!: broadcast a write to every provider during a rate-limit hold-off (MAG-4388) ([#538]) [`52c429c`]

#### Build process updates
- build(deps): move to Go 1.26.10 so govulncheck passes ([#560]) [`2639009`]
  - this is the security fix above: Go 1.26.10 rejects any certificate chain through the eight compromised eMudhra intermediate CAs (GO-2026-6809).

[#538]: https://github.com/magma-Devs/smart-router/pull/538
[#547]: https://github.com/magma-Devs/smart-router/pull/547
[#549]: https://github.com/magma-Devs/smart-router/pull/549
[#550]: https://github.com/magma-Devs/smart-router/pull/550
[#560]: https://github.com/magma-Devs/smart-router/pull/560
[`0d38f68`]: https://github.com/magma-Devs/smart-router/commit/0d38f68b0b54d6e1448408f581d15d99f5a59158
[`2639009`]: https://github.com/magma-Devs/smart-router/commit/263900903c76671f52cdc54278c92fcedca8b743
[`52c429c`]: https://github.com/magma-Devs/smart-router/commit/52c429c2cdc5c6b58e27bee3b2c57cfc968b8dc0
[`871d770`]: https://github.com/magma-Devs/smart-router/commit/871d770fa0796ca584e89c5b3dd206d9f95aa2f9
[`d3b38e6`]: https://github.com/magma-Devs/smart-router/commit/d3b38e672e0486d9c38dcfdac6105e3da8802594

## v1.6.1 — 2026-10-20

### Highlights

Smart Router v1.6.1 introduces four breaking changes to gRPC TLS validation and GraphQL error handling that operators must address before upgrading. First, gRPC TLS settings are now strictly enforced across all dialers: a `cacert-pem` that is unreadable or fails to verify the dialed host will now refuse the connection instead of falling back to system roots, requiring operators to provide valid certificates or explicitly set the `allow-insecure` flag for self-signed nodes. Second, GraphQL routing changes three behaviors: queries nested deeper than 256 levels are outright refused, 2xx responses lacking both `data` and `errors` objects are scored as node failures rather than valid answers, and 4xx responses containing JSON-RPC error envelopes trigger a retry on a new provider while filing as `NODE_METHOD_NOT_ALLOWED` in `smartrouter_errors_total` instead of returning immediately to the client. Beyond these breaking changes, this release consolidates request telemetry into a single `relay_end` log event that records the chain name, skipped upstreams, stale fallbacks, and a detailed history of every retry attempt with its send time and retryable verdict. Finally, the router optimizes upstream connection management by honoring hold-offs from JSON-RPC 429 rate limit bodies, sharing a single gRPC stream per subscription, and actively dropping dead WebSocket connections and slow subscription clients.

### Changes

#### ⚠ Breaking changes
- fix(common)!: one TLS config and dial builder for every gRPC dialer, one reply-header filter for every tier (MAG-4279) ([#524]) [`16a42b9`]
  - the gRPC TLS settings (cacert-pem, cert-pem/key-pem, allow-insecure) now mean the same thing on every dialer, and cacert-pem is enforced. The unary connector verifies the server against cacert-pem: it used to skip verification once a CA was loaded, so a cacert-pem that did not sign the server, or whose certificate does not name the dialled host or IP, now refuses the dial (set allow-insecure for a self-signed development node). Subscription streams now verify against cacert-pem and present cert-pem/key-pem; they used to read allow-insecure alone. cert-pem/key-pem is presented even when cacert-pem is set. A cacert-pem that cannot be loaded (unreadable, or holding no PEM certificate) now fails every dial instead of falling back to the system roots.
- fix(chainlib)!: a JSON-RPC error envelope under a caller's status on a GraphQL endpoint is the gateway refusing the route (MAG-4379) ([#545]) [`5eff4a0`]
  - on the graphql interface, a 4xx reply carrying a JSON-RPC error envelope under a status the registry files as the caller's (400, 406, 411, 412, 414-417, 422, 428, 431) is no longer returned to the client as the answer. It is retried on another provider, so the body, Lava-Retries and Lava-Provider-Address the client gets change, and it is filed as NODE_METHOD_NOT_ALLOWED instead of USER_INVALID_REQUEST in smartrouter_errors_total.
- fix(chainlib)!: a GraphQL 2xx with neither data nor errors is a node error, not the answer (MAG-4369) ([#534]) [`f14fdac`]
  - a GraphQL reply under a 2xx that carries neither a data object nor errors is no longer the answer. A read is retried on another provider, so the body, Lava-Retries and Lava-Provider-Address the client gets change; a write waits for another provider's answer instead of returning the gateway's body at once; and the endpoint that sent it is scored as failing instead of having its failure count reset.
- fix(chainlib)!: bound how deeply a GraphQL document may nest (MAG-4359) ([#548]) [`150d616`]
  - a GraphQL request nested more than 256 levels deep is refused by the router as a request it cannot parse, instead of being relayed to a node.

#### New Features
- feat(utils): a GUID carries the second it was minted (MAG-4399) ([#539]) [`f017c87`]
- feat(utils): counter, not random bits, below the GUID second (MAG-4399) ([#539]) [`16a167f`]
- feat(logs): one relay_end event per relay, at every log level (MAG-4400) ([#543]) [`9fc7505`]
- feat(logs): name the chain on relay_end (MAG-4400) ([#543]) [`9e23602`]
- feat(logs): list relay_end attempts whenever a relay took more than one (MAG-4400) ([#543]) [`4a7f9ae`]
- feat(logs): give each relay_end attempt its batch and send time (MAG-4400) ([#543]) [`4d9a48c`]
- feat(logs): write each failed attempt's retryable verdict on relay_end (MAG-4400) ([#543]) [`f5a7f0a`]
- feat(logs): give each WebSocket frame its own GUID (MAG-4400) ([#543]) [`552fd47`]
- feat(logs): name skipped upstreams and stale fallbacks on relay_end (MAG-4400) ([#543]) [`ec71d3a`]
- feat(logs): read a Cosmos transaction's code into relay_end (MAG-4400) ([#543]) [`af0da11`]
- feat(logs): write relay_end for subscription requests (MAG-4400) ([#543]) [`7058ea7`]

#### Bug fixes
- fix: JSON-RPC 429 bodies are rate limits; tracker honours hold-offs (MAG-4165) ([#488]) [`8ad0ff6`]
- fix(rpcsmartrouter): retire dead WebSocket connections, drop slow subscription clients, and share one gRPC stream per subscribe (MAG-4242) ([#519]) [`9d1c7fc`]
- fix(lavasession): leave the endpoint alone on a plain session acquisition (MAG-4242) ([#520]) [`027cc1c`]
- fix: eleven behaviour drifts between duplicated code paths (MAG-4278) ([#523]) [`f4ebf95`]
- fix(common)!: one TLS config and dial builder for every gRPC dialer, one reply-header filter for every tier (MAG-4279) ([#524]) [`16a42b9`]
- fix(lavasession): one descriptor resolver for the unary connection and the subscription stream pool (MAG-4279) ([#525]) [`409e5cd`]
- fix(rpcsmartrouter): read no tip out of a GraphQL user relay's reply (MAG-4373) ([#535]) [`e7c6e4c`]
- fix(holdoff): count a 429 burst as one strike (MAG-4386) ([#536]) [`d3413bb`]
- fix(chainlib): type a GraphQL RESOURCE_EXHAUSTED head-poll answer as a rate limit (MAG-4378) ([#544]) [`fc5d729`]
- fix(chainlib)!: a JSON-RPC error envelope under a caller's status on a GraphQL endpoint is the gateway refusing the route (MAG-4379) ([#545]) [`5eff4a0`]
- fix(metrics): keep the customer label valid UTF-8, and count an empty project-id as no customer ([#553]) [`64cb8f1`]
- refactor(logs): name the event writer utils.LogEvent; lint fixes (MAG-4400) ([#543]) [`dbb6ff1`]
- fix(logs): write relay_end stateful as a JSON boolean (MAG-4400) ([#543]) [`9d03a90`]
- fix(logs): withhold an unlisted method only when the URL named it (MAG-4400) ([#543]) [`dfdc63f`]
- fix(logs): write a lone slash for relay_end's root-path method (MAG-4400) ([#543]) [`e17bde7`]
- fix(logs): write no failed-processing line beside relay_end (MAG-4400) ([#543]) [`8a7b3a9`]
- fix(relaycore): classify a GraphQL node fault by its error code, not by the 200 it arrived in (MAG-4375) ([#541]) [`2ecb74f`]
- fix(chainlib)!: a GraphQL 2xx with neither data nor errors is a node error, not the answer (MAG-4369) ([#534]) [`f14fdac`]
- fix(chainlib)!: bound how deeply a GraphQL document may nest (MAG-4359) ([#548]) [`150d616`]

#### Documentation updates
- docs(changelog): rewrite the v1.6.0 highlights and breaking changes ([#527]) [`a70ce1c`]
- docs(logs): relay_end error is prose; match on outcome and error_code (MAG-4400) ([#543]) [`154be71`]
- docs(logs): select relay_end writes without the json label clash (MAG-4400) ([#543]) [`ddb149f`]

[#488]: https://github.com/magma-Devs/smart-router/pull/488
[#519]: https://github.com/magma-Devs/smart-router/pull/519
[#520]: https://github.com/magma-Devs/smart-router/pull/520
[#523]: https://github.com/magma-Devs/smart-router/pull/523
[#524]: https://github.com/magma-Devs/smart-router/pull/524
[#525]: https://github.com/magma-Devs/smart-router/pull/525
[#527]: https://github.com/magma-Devs/smart-router/pull/527
[#534]: https://github.com/magma-Devs/smart-router/pull/534
[#535]: https://github.com/magma-Devs/smart-router/pull/535
[#536]: https://github.com/magma-Devs/smart-router/pull/536
[#539]: https://github.com/magma-Devs/smart-router/pull/539
[#541]: https://github.com/magma-Devs/smart-router/pull/541
[#543]: https://github.com/magma-Devs/smart-router/pull/543
[#544]: https://github.com/magma-Devs/smart-router/pull/544
[#545]: https://github.com/magma-Devs/smart-router/pull/545
[#548]: https://github.com/magma-Devs/smart-router/pull/548
[#553]: https://github.com/magma-Devs/smart-router/pull/553
[`027cc1c`]: https://github.com/magma-Devs/smart-router/commit/027cc1c66cf30eff4c3780cd1e28610aba65e59f
[`150d616`]: https://github.com/magma-Devs/smart-router/commit/150d61648b01b7d882c65a03e4ffbb9d38761c60
[`154be71`]: https://github.com/magma-Devs/smart-router/commit/154be718da8bcce1d3454282ee1100afe650f1be
[`16a167f`]: https://github.com/magma-Devs/smart-router/commit/16a167fead7e67a8b6fbad9ceefb509b3ed58262
[`16a42b9`]: https://github.com/magma-Devs/smart-router/commit/16a42b9305c2f05eb49326a4d3962ad5b236229f
[`2ecb74f`]: https://github.com/magma-Devs/smart-router/commit/2ecb74f137b9d8850755d14a66467106b51c73fb
[`409e5cd`]: https://github.com/magma-Devs/smart-router/commit/409e5cd8acdb759153666956c2b99ecbfde81f5f
[`4a7f9ae`]: https://github.com/magma-Devs/smart-router/commit/4a7f9ae282a83fcdacd5471f657aecaeea2ea08e
[`4d9a48c`]: https://github.com/magma-Devs/smart-router/commit/4d9a48c97c39dfc4ed2973262a6498300059cd1c
[`552fd47`]: https://github.com/magma-Devs/smart-router/commit/552fd473625a4b5e750bbb9ccb70de2d491899e8
[`5eff4a0`]: https://github.com/magma-Devs/smart-router/commit/5eff4a0e24e4ae8c5365fe13e94d9c991ea5e3e6
[`64cb8f1`]: https://github.com/magma-Devs/smart-router/commit/64cb8f1c17a26a1b03abe0174f24f3c7e9ce08b3
[`7058ea7`]: https://github.com/magma-Devs/smart-router/commit/7058ea7554ee48e1328dbad4653c297b836a388e
[`8a7b3a9`]: https://github.com/magma-Devs/smart-router/commit/8a7b3a934f946ddba8e56c833191a0ac808844e4
[`8ad0ff6`]: https://github.com/magma-Devs/smart-router/commit/8ad0ff6f0529e50c653358ee8bf5471abe99484b
[`9d03a90`]: https://github.com/magma-Devs/smart-router/commit/9d03a90562626db933a62841a99d5e167ddd40c5
[`9d1c7fc`]: https://github.com/magma-Devs/smart-router/commit/9d1c7fcb71448a08da53e6c4fc2839a15899a02f
[`9e23602`]: https://github.com/magma-Devs/smart-router/commit/9e23602f473db036fd58533b9799ce2c5be0b05d
[`9fc7505`]: https://github.com/magma-Devs/smart-router/commit/9fc75050d1cab4031bfccaa67ab8111a7fd1aa77
[`a70ce1c`]: https://github.com/magma-Devs/smart-router/commit/a70ce1cbd2dd5daba263d119559d43fb426a15c1
[`af0da11`]: https://github.com/magma-Devs/smart-router/commit/af0da115c1a9802e7ebe40413918f8918e828ead
[`d3413bb`]: https://github.com/magma-Devs/smart-router/commit/d3413bb9bf31af7c44c17d02f3d57d72eae7c8d5
[`dbb6ff1`]: https://github.com/magma-Devs/smart-router/commit/dbb6ff162e31be47638915c0e38735d45f7fe63e
[`ddb149f`]: https://github.com/magma-Devs/smart-router/commit/ddb149fe21cff9b28aff20e5676a1bfd9c153f75
[`dfdc63f`]: https://github.com/magma-Devs/smart-router/commit/dfdc63feaf4e6d7cf6004d21a28f3a319f32cbca
[`e17bde7`]: https://github.com/magma-Devs/smart-router/commit/e17bde7cf83f26222b7e4faa0cd0307391c06b8e
[`e7c6e4c`]: https://github.com/magma-Devs/smart-router/commit/e7c6e4c11b99314e13e9d7424b85e096bb7c5fc6
[`ec71d3a`]: https://github.com/magma-Devs/smart-router/commit/ec71d3aea026e40cabc08d89af12c250526c6f04
[`f017c87`]: https://github.com/magma-Devs/smart-router/commit/f017c87a470b32eb24f951a403890b4685f8dc07
[`f14fdac`]: https://github.com/magma-Devs/smart-router/commit/f14fdac5177bdb4a22aba0c768182d33ca45da08
[`f4ebf95`]: https://github.com/magma-Devs/smart-router/commit/f4ebf950d0d007643f49d744febc766ec4eb9037
[`f5a7f0a`]: https://github.com/magma-Devs/smart-router/commit/f5a7f0a909cb9e322282291d2853da4d9611f4ce
[`fc5d729`]: https://github.com/magma-Devs/smart-router/commit/fc5d7293a97825800688aada46e1c7090c8aac9e

## v1.6.0 — 2026-10-14

### Highlights

v1.6.0 changes seven behaviours a client or an operator may depend on. They are listed under **⚠ Breaking changes** below, each with the surface it touches and what to do: four change what a client sees on a reply (upstream response headers, `lava-relay-timeout`, retries after a node refusal, hedge accounting), one can stop the router at boot (cross-validation policy validation), one makes a transaction submission ignore the caller's cross-validation headers, and one changes which requests reach an archive node.

#### Archive routing is decided once, before the first attempt

The router decides whether a request needs an archive node from the request itself, before it picks an endpoint. A request is historical, and goes only to the endpoints that declare the `archive` extension, when any of these holds:

- it names a block deeper than the chain's archive depth, the `rule.block` of the `archive` extension in the chain's spec (127 blocks behind the head on Ethereum);
- it names the `earliest` block;
- it carries `lava-extension: archive`.

Endpoints without the extension are skipped whichever tier they are in: on a fleet where only a backup declares `archive`, a historical request goes straight to that backup, and a request for a recent block stays on the primaries. An archive-routed request counts CU at the extension's `cu_multiplier`. A retry re-sends the same request to another endpoint of the same pool; it no longer adds `archive` on the second attempt ([#389]), which used to pull a plain `latest` read into the backup tier, at archive cost, after one failure. The router also reads more of the request than before ([#514]): a JSON-RPC batch is judged on its deepest element, and a range method such as `trace_filter` on its `fromBlock`.

Requests whose block the router cannot read are not routed to archive on their own: methods that name a block or transaction by hash (`eth_getTransactionReceipt`, `eth_getBlockByHash`, `debug_traceTransaction`, `trace_transaction`, Tendermint `block_by_hash`, and the like) and EIP-1898 block objects (`{"blockHash": …}` or `{"blockNumber": …}`) on `eth_call`, `eth_getBalance`, `eth_getStorageAt`, `eth_getTransactionCount`, `eth_getCode` and `eth_getProof`. They stay on the primaries unless the caller sends `lava-extension: archive`. When a caller asks for an extension no node on the router offers, the request is still served and the reply says so in the new `Lava-Extension-Unavailable` header, counted in `smartrouter_extension_unavailable_total` ([#450]).

#### Also new since v1.4.0, the last graduated release

v1.5.0 through v1.5.8 were pre-releases, so an upgrade from v1.4.0 brings everything in their sections below as well. Three of those changes are large enough to repeat here.

- **REST errors are classified the way JSON-RPC errors are.** Until v1.5.5 a REST reply counted as the node's answer unless its status was 5xx or 429, so a Horizon `transaction_failed`, an Aptos `resource_not_found` or a Cosmos tx-not-found was filed as a success, never classified, and on a write the first of them ended the broadcast while a sibling node was still executing the transaction. Every status outside 2xx is now a node error with its own retry and fault verdict ([#448], v1.5.8): a 404 is data the node does not hold, retried on another node and never scored; 401, 402, 403, 407, 426 and 451 are the endpoint refusing the router, retried elsewhere without blaming the node; 409 is a transaction already known, so in a broadcast the accepting node's reply wins over the duplicates; a 400 "block beyond head" is a missing block; malformed-request statuses (400, 406, 411, 412, 414 to 417, 422, 428, 431) are the caller's error. A 5xx that carries the node's own JSON body reaches the caller as-is instead of a router-made 500, an empty 404 or 405 from a gateway in front of the node is a route refusal rather than the node's answer ([#435], v1.5.5), and a node answer the endpoint is not at fault for logs at DEBUG rather than ERROR. The rule was probed live against twelve REST API families; the full status map is section 9 of `docs/ERROR-REGISTRY-DESIGN.md`. v1.6.0 continues it: five `NODE_*` refusal codes are retried on another provider (breaking change 2), a "data not held" answer scores on sync only ([#460]), and an upstream EOF, DNS failure or http-as-https counts against the endpoint ([#518]).
- **Solana replies are read by path, not decoded.** Every served reply on a Solana router used to be decoded whole to find `result.context.slot`; a 5.9 MB `getBlock` reply cost a full copy and 2.8 ms for a member that `getBlock` never carries. Since v1.5.4 ([#428]) the slot is read by path, `getBlock` replies are skipped outright (8 ns, no allocation), a reply whose result is a list is answered from its first byte, and a truncated reply yields no slot instead of a wrong one. The cache write snapshots the reply instead of deep-copying it through JSON, which took 33 ms and 15 to 20 MB per block and now takes about 100 ns ([#431]), and block-height extraction no longer decodes a whole block to run a block-hash rule that could only return 0 ([#430]). In v1.6.0 the frozen-head detector counts a url's highest slot, so a Solana node whose `context.slot` and finalized slot disagree while both stand still is still taken out of rotation ([#494]).
- **Heavy responses cost less memory and CPU.** A node url can ask its upstream for gzip with `accept-encoding: gzip` ([#432], v1.5.4); the reply is inflated while it is read, with pooled readers, and a block shrinks four to six times on the wire. An upstream body whose length is announced is read into one buffer of that size instead of a chain of growing buffers ([#429]; for 5.9 MB, 5.6 MiB and 3 allocations instead of 13.9 MiB and 31). JSON-RPC block-height extraction stops at 1 MiB, since a larger JSON-RPC reply is a log filter, a full block or a trace, never the tip ([#430]). Since v1.5.6, `--cache-max-entry-bytes` (default 1 MiB, `0` for no cap) serves a reply above the cap without writing it to the cache, which protects the hit rate of ordinary entries and the cache server's CPU; `smartrouter_cache_write_skipped_total{reason="size"}` and `smartrouter_cache_entry_bytes` show what it skips ([#434]). v1.6.0 adds the audit's efficiency fixes ([#511]): regexps compiled once instead of per error, metric increments counted inline instead of on a goroutine each, and the node-errors header built in one buffer.

#### What's new

- **Chain tracker idle mode** ([#505]), off by default. `--chain-tracker-idle-after <duration>` pauses a chain's dedicated upstream polls once it has served no client relay for that long; `--chain-tracker-idle-poll-interval` keeps a slow heartbeat instead (`0` polls nothing while idle). The next client relay wakes the chain with one poll of every endpoint before it is routed. `smartrouter_chain_idle` reports the state; the operator guide is `docs/CHAIN-TRACKER-IDLE-MODE.md`.
- **A url stuck on a frozen head leaves rotation** ([#494]). A node that keeps answering with the same latest block while another url of the chain has moved past it is taken out of rotation after 10 × `--chain-tracker-poll-divisor` tracker cycles (at least 3), and returns once it answers above the block it was stuck on. A provider with every url out is blocked, so traffic moves to the next primary or to the backup tier.
- **One latest-block series per url** ([#501]). `rpc_endpoint_url_latest_block{spec, apiInterface, endpoint_id, url, internal_path}` carries each url's own head (the `url` label is scheme and host plus an 8-hex fingerprint, never the api key), so an alert can tell a frozen url from one that trails. `rpc_endpoint_latest_block` now reports a provider's lowest url head. A removed url's series is deleted, not left standing.
- **Per-customer metrics from the `project-id` header** ([#513]). `smartrouter_customer_requests_total` and `smartrouter_customer_requests_failed_total` (`spec`, `apiInterface`, `customer`, `method`), `smartrouter_customer_end_to_end_latency_milliseconds` (`spec`, `apiInterface`, `customer`) and `smartrouter_customer_overflow_total` (`spec`). A request without the header counts as `DefaultDappID`; each spec admits 512 distinct customers and later values collapse to `other`. The header never reaches an upstream or the cache key.
- **Native GraphQL API interface** ([#480]), first used for Sui. Each root field is its own API, so cross-validation policies, the stateful-write guard, compute units and tip parsing apply per operation instead of collapsing onto one `/graphql` path.
- **Cross-validation names the plurality on failure** ([#491]). `lava-cross-validation-plurality-size` and `lava-cross-validation-plurality-providers` carry the largest set of providers that returned the same response when the quorum is not reached; the providers list is empty on a tie.
- **Chain tip regressions are counted** ([#506]). `smartrouter_latest_block_regressions_total{spec, apiInterface, reason}` (`reason` is `consensus` or `stale_tip`) with an ERROR log, and `smartrouter_latest_block` follows the tip down.
- **`GET /debug/sticky-claims`** ([#442]) reports the sticky-session claim outcomes per endpoint, cumulative since the pod started.
- **Endpoint observations travel on the RESP cache backend** ([#390]), so the fleet tracker gate works there too and replicas that share a cache stop each polling every upstream.

#### Notable fixes

- **Failover and sessions.** A blocked provider's disabled endpoint is lent once per request as a real last chance instead of "No pairings available" ([#504]). An upstream connection that answers only 5xx is retired after two in a row, at most once per 5 s, so a load balancer pinned to a dead backend no longer holds the router on 503s until a restart ([#507]). A relay is never handed a WebSocket endpoint ([#487]); a direct RPC session is tied to the endpoint selection chose ([#493]); every provider in `lava-providers-block` is honoured, not just the first two ([#451]); a "data not held" answer scores on sync only ([#460]).
- **Cross-validation.** The sessions gathered for a request whose quorum is out of reach are released ([#423]); a round stops at the attempt window when only a quiet group is missing ([#454]); startup warns on every min-groups and max-participants shortfall, measured against the configured providers rather than the ones up at boot ([#439]); the health check takes one provider's latest block, not a quorum ([#438]); cross-validation outranks a caller pin at any min-groups ([#393]).
- **REST.** PUT and PATCH bodies are relayed ([#455]); a JSON body under a generic Content-Type is sent as JSON ([#456]); a non-default Content-Type is part of the cache key ([#457]); a request path can never change the upstream host ([#479]).
- **gRPC.** A binary call is forwarded as raw bytes ([#446]); idle pooled upstream channels are closed and live streams pinged ([#447]); the chain parser's proto registry is locked against concurrent relays ([#445]); requests parse from reflection snapshots, not relays ([#503]); the descriptor cache is keyed by service, so same-named methods across Cosmos services no longer share one descriptor ([#514]); subscription restores are bounded and classified, and a given-up client stream ends with an error ([#489]); gRPC ABORTED is classified as `NODE_ABORTED`, a non-retryable transaction outcome that is not the endpoint's fault ([#458]).
- **WebSocket.** A shutdown panic in upstream subscriptions is gone ([#477]); `unsubscribe_all` gets a reply ([#478]); a subscription that became active between two checks is joined ([#508]); a teardown wins over a restore in flight ([#509]); `relay_usage` events carry the client's Origin ([#474]).
- **Tracing and request headers.** The caller's tracing ids are read on every interface and copied before they outlive the request ([#416]); every request header is owned past the listener, and a pinned provider resolves to the router's own string ([#443]).
- **Cache and classification.** The chain tip is bounded by what the router believed, and a stale tip yields ([#421]); a dead RESP cache reads as an outage on reads, not a slow one ([#436]); a relay's cache key is computed once, on a copy of the request ([#515]); an upstream EOF, DNS failure or http-as-https is the endpoint's fault ([#518]); batch retries follow the flag, not a hash a batch never has ([#517]); a tagged directive resolves from the url's own internal-path collection ([#482]).

#### Reverted before the tag

The backup-reserve hedge ([#449]) was reverted by [#516] before v1.6.0 was cut. The budget only ends a request, attempts go out one window apart, and the backup tier is reached once the primary pool is exhausted, as in v1.5.8. The [#449] commits still appear under Bug fixes below because that list is generated from history.

#### Removed

The legacy relay-metrics reporter and the New Relic agent are gone ([#472], [#471]); no deployment configured either. Prometheus metrics and the OTel relay-usage sink are unchanged.

#### Build

Go 1.26.9 and golang.org/x/net v0.60.0 ([#502]).

### Changes

#### ⚠ Breaking changes

Each entry says what changed, who notices, and what to do. The commits are also listed under their own group below.

1. **Upstream response headers are filtered** ([#420], MAG-3104, [`efbe226`], [`ce4dfd8`])

   An upstream's response headers reach the client only if they are transport headers (`Content-Type`, `Content-Encoding`, `Retry-After`, `Date`) or headers the chain spec declares in the reply direction (`pass_reply`, `pass_both` or `pass_ignore`) for the API interface, taken as the union across the interface's collections. Vendor, CDN, cookie and quota headers that passed through before are dropped. The router's own `Lava-*` headers are unchanged, and a cache hit written by an older router replays the same reduced set.

   *Who notices:* a client that reads an upstream's own headers off a reply, such as a quota, a request id or a cookie.

   *What to do:* declare the header in the chain spec's `headers` with a reply-direction kind. Nothing else makes it pass.

2. **A node's refusal is retried on another provider** ([#492], MAG-2771, [`fb11aec`])

   `NODE_METHOD_NOT_FOUND` (2001), `NODE_UNIMPLEMENTED` (2008), `NODE_ENDPOINT_NOT_FOUND` (2009), `NODE_METHOD_NOT_ALLOWED` (2010) and `NODE_UNAUTHORIZED` (2016) are a node's claim about itself, not a fact about the chain, so the router now asks another provider instead of returning the refusal at once; the refusing endpoint is neither blamed nor scored. `NODE_LIMIT_EXCEEDED` (2011) stays non-retryable, and the refusal of a method the spec does not list (relayed as a `Default-` API) stays final. When the retry gets a different answer, the caller receives the answer that ended the request, not the first refusal.

   *Who notices:* a client that reads `Lava-Retries` and `Lava-Provider-Address`; on these replies the values change. A refusal every provider shares now costs up to the retry limit in upstream calls. The public error-codes page lags this release and still lists the five codes as non-retryable.

   *What to do:* nothing for most clients. Treat a refusal on these codes as the fleet's answer rather than one node's.

3. **`lava-relay-timeout` is bounded** ([#452], MAG-3988 and MAG-3600, [`5c2809f`])

   The header is no longer used verbatim. A value that is not a positive duration is ignored, a value under 300ms is raised to 300ms, and a value above the request's own budget is held to that budget unless the operator sets `--max-caller-relay-timeout` (default `0`: no extension). The reply carries `Lava-Relay-Timeout-Applied` with the window actually used. Before this release a zero or negative value crashed the router, and a large one held a request well past its budget.

   *Who notices:* a caller that raised the header per request for heavy methods beyond the method's own budget, as the public docs used to recommend; it now gets the method's own budget.

   *What to do:* to let callers extend budgets, run with `--max-caller-relay-timeout`, for example `5m`, the outbound client's per-attempt limit. The public docs (`api/directives.md`, `configuration/failover/timeout.md`, `reference/cli.md`) describe the bounded behaviour.

4. **A hedge's losing attempt is counted and named again** ([#440], MAG-3762, [`62bd7ee`])

   For a request where a hedge fires, `Lava-Retries` is at least 1 and the losing provider is named in `Lava-Provider-Address` before the one that answered. This is the behaviour of v1.5.1 and earlier; v1.5.2 and v1.5.3 dropped the losing attempt. The retry metrics (`smartrouter_retries_total`, `smartrouter_retries_success_total`, `smartrouter_retries_failed_total`, `smartrouter_retry_attempts`) count hedged requests again, so the retry and hedging families overlap.

   *Who notices:* dashboards and alerts built on the retry metrics or on `Lava-Retries` against v1.5.2 or v1.5.3.

   *What to do:* expect the v1.5.1 numbers.

5. **A cross-validation policy that can never apply stops the router at startup** ([#441], MAG-3604, [`d7e638b`])

   A policy whose `chain-id` and `api-interface` match no configured endpoint, or whose method the endpoint's spec does not serve (a REST policy names the path template, not a gRPC method name), is refused before anything binds or dials. The error names the policy by its position in `cross-validation.policies` and the endpoints that do exist. Such a policy used to load and never apply, while the startup line counted it as loaded. A policy with neither `enabled` nor `forbid-caller-cv` is a no-op and is left alone; the "policies loaded" line now reports each endpoint's own count and methods.

   *Who notices:* an operator with a stale or misspelled policy; the router does not boot.

   *What to do:* delete or correct the policy the error names before rolling out.

6. **A write routes as a write, whatever headers the caller sends** ([#437], MAG-3603, [`5215861`])

   A method in the spec's stateful category no longer takes the caller's `lava-cross-validation-*` headers. It routes by its category and the headers have no effect: HTTP 200, one answer, no `lava-cross-validation-*` response headers. A cross-validated write used to broadcast the transaction to every stateful node and then report HTTP 500, because only the first node can accept it. A malformed header pair on such a method (an unparseable value, one header without its companion, an agreement threshold above max-participants) used to be refused before dispatch and is now ignored; it is still rejected on a read. A `forbid-caller-cv: true` policy written on a write is redundant and harmless.

   *Who notices:* a client library that sends the cross-validation headers on every request, transaction submissions included.

   *What to do:* nothing, except stop expecting cross-validation response headers on a write.

7. **A retry no longer promotes a request to `archive`** ([#389], MAG-2734, [`c7c605a`])

   Archive routing is decided once, before the first attempt, from the block the request names (see Highlights); a retry re-sends the same request. Requests whose block the router cannot read, by-hash methods and EIP-1898 block objects, lose the automatic archive route they had through the retry.

   *Who notices:* a caller that relied on `eth_getTransactionReceipt`, `debug_traceTransaction`, `trace_transaction`, an `eth_call` with `{"blockHash": …}` or `{"blockNumber": …}`, and the like reaching an archive node on the second attempt. Those requests stay on the primaries.

   *What to do:* send `lava-extension: archive` on requests that need archive state. A chain whose historical requests are misjudged by height is fixed in its spec's `rule.block`.

#### New Features
- feat(rpcsmartrouter): report the sticky-session claim outcomes on GET /debug/sticky-claims (MAG-3860) ([#442]) [`9a9bf07`]
- feat(chainlib): add a native graphql api interface for Sui (MAG-2863) ([#480]) [`edc9b10`]
- feat(cache): carry endpoint observations on the KV seam so the fleet tracker gate works on the RESP backend ([#390]) [`fbe2856`]
- feat(rpcsmartrouter): name the plurality when cross-validation fails (MAG-2192) ([#491]) [`20dfe05`]
- feat(rpcsmartrouter): count and log the chain's latest block going backwards (MAG-4153) ([#506]) [`043f0fd`]
- feat(metrics): one rpc_endpoint_url_latest_block series per url of a provider, for the stuck alerts (MAG-4204) ([#501]) [`0bbe3b6`]
- feat(rpcsmartrouter): take a url that keeps answering a frozen block out of rotation (MAG-3986) ([#494]) [`55bb865`]
- feat(metrics): count requests, failures and latency per customer from the project-id header (MAG-4081) ([#513]) [`baa9078`]
- feat(chain-tracker): idle mode, pause tracker polls on a quiet chain and wake on the next client request (MAG-3829) ([#505]) [`a2d8148`]

#### Bug fixes
- fix(common): classify gRPC ABORTED and DATA_LOSS as node errors (MAG-3995) ([#458]) [`54591e5`]
- fix(common): NODE_ABORTED is a transaction outcome, and DATA_LOSS stays unregistered (MAG-3995) ([#458]) [`62da26b`]
- fix(common): say what Sui's ABORTED is, and is not, in the NODE_ABORTED rationale (MAG-3995) ([#458]) [`36542ee`]
- fix(rpcsmartrouter): forward only the upstream headers the transport or the spec needs (MAG-3104) ([#420]) [`ce4dfd8`]
- fix(rpcsmartrouter)!: keep the reply headers a chain's whole API interface declares, pass_ignore included (MAG-3104) ([#420]) [`efbe226`]
- fix(lavasession): a pin no other provider can satisfy must not release the block ([#393]) [`3cd14f0`]
- fix(rpcsmartrouter): cross-validation outranks a caller pin, at any minGroups ([#393]) [`97d5ed9`]
- fix(lavasession): resolve the pin before a release is judged able to serve it (MAG-3106) ([#393]) [`906a2d8`]
- fix(lavasession): hand out a copy of the errored providers, not the live map (MAG-3103) ([#418]) [`44d75c6`]
- fix(resp-cache): a dead cache reads as an outage on reads, not as a slow one ([#436]) [`f5e9b21`]
- fix(resp-cache): record reachability only where one endpoint stands behind it ([#436]) [`9ac667e`]
- fix(resp-cache): record a dial fault on what answered, not on whose clock ran out (MAG-3653) ([#436]) [`0e1b9ee`]
- fix(rpcsmartrouter): a health check takes one provider's latest block, not a quorum ([#438]) [`e9dc693`]
- fix(rpcsmartrouter): seal the internal relay against cross-validation, not merely unwire it ([#438]) [`e3655f5`]
- fix(relaycore): name the real reason when an internal relay ignores cross-validation headers (MAG-3746) ([#438]) [`dcc8ad3`]
- fix(chainlib): carry the client's Origin on websocket relay_usage events ([#474]) [`a7918e8`]
- fix(rpcsmartrouter): check min-groups against the configured providers, not the ones up at boot (MAG-3751) ([#439]) [`49fa95d`]
- fix(rpcsmartrouter): warn at startup for a max-participants shortfall too, and pin the boot path in a test (MAG-3751) ([#439]) [`c017377`]
- fix(rpcsmartrouter): warn on every cross-validation shortfall at startup, and keep the layout line's keys (MAG-3751) ([#439]) [`d3042be`]
- fix(rpcsmartrouter): name the answering pod on /debug/sticky-claims, and say what adopted does not prove (MAG-3860) ([#442]) [`6cb23ea`]
- fix(rpcsmartrouter): say what a reset does to the sticky claim counts, and why SharedSticky is false (MAG-3860) ([#442]) [`c4e2a59`]
- fix(chainlib): honour every provider in lava-providers-block, not just the first two (MAG-3080) ([#451]) [`283ff53`]
- fix(relaycore): hedge to the backup tier before the budget ends when primaries go quiet (MAG-3923) ([#449]) [`2d18323`]
- fix(relaycore): count a hedge asked for in the same instant as the reserve hedge (MAG-3923) ([#449]) [`334fda5`]
- fix(lavasession): log the reserve hedge's backup selection as a hedge, not a fallback (MAG-3923) ([#449]) [`ea5ad0a`]
- fix(relaycore): keep counting a hedge in flight when a node error drives a retry (MAG-3923) ([#449]) [`a90ef62`]
- refactor(lavasession): keep the name of every dispatched session, not only the count (MAG-3762) ([#440]) [`aa005c3`]
- fix(rpcsmartrouter)!: count and name a hedge's losing attempt again (MAG-3762) ([#440]) [`62bd7ee`]
- fix(rpcsmartrouter): release a rejected session under the key it was taken with (MAG-3762) ([#440]) [`9178c5b`]
- fix(rpcsmartrouter): list Lava-Provider-Address in the order the attempts went out (MAG-3762) ([#440]) [`531ea7a`]
- fix(cache): bound the chain tip by what the router believed, and let a stale tip yield (MAG-3755) ([#421]) [`1df3854`]
- fix(cache): keep a no-tip pod's own claim, never publish a zero tip, and correct the prose around the guard (MAG-3755) ([#421]) [`b1ec6c6`]
- fix(rpcsmartrouter): release the sessions a cross-validation request gathered when the quorum is out of reach ([#423]) [`0c51f7a`]
- fix(rpcsmartrouter): match AddUsed when releasing an entry that has no session (MAG-3286) ([#423]) [`85e9f2d`]
- fix(rpcsmartrouter): release undispatched sessions through one helper, under each session's own key (MAG-3286) ([#423]) [`d8f2d2b`]
- fix(chainlib): read the caller's tracing headers on every interface (MAG-3798) ([#416]) [`5d1e294`]
- fix(chainlib): copy the caller's tracing ids before they outlive the request (MAG-3798) ([#416]) [`8c2610e`]
- refactor(chainlib): stamp Tendermint's tracing ids after the header-map reads (MAG-3798) ([#416]) [`996f0a7`]
- fix(chainlib): log the caller's tracing ids at info on Tendermint RPC and gRPC (MAG-3798) ([#416]) [`5b7fe36`]
- fix(lavasession): resolve a pinned provider to the router's own string, and own every request header past the listener (MAG-3881) ([#443]) [`bf7abc5`]
- fix(chainlib): prove the header copy through the listeners, and keep /metrics up when one metric fails (MAG-3881) ([#443]) [`e6b1a8a`]
- fix(chainlib): settle where a gRPC metadata value lives, and prove it against a real server (MAG-3881) ([#443]) [`18e581a`]
- fix(chainlib): own the limiter's User-Agent, and let the detached-header test fail for a dropped header (MAG-3881) ([#443]) [`920f46c`]
- fix(rpcclient): stop a shutdown panic in upstream subscriptions ([#477]) [`b3feebe`]
- fix(chainlib): reply to a websocket unsubscribe_all ([#478]) [`56dba11`]
- fix(grpc): lock the chain parser's proto registry against concurrent relays ([#445]) [`c9713ed`]
- fix(chainlib): relay PUT and PATCH request bodies on REST (MAG-4008) ([#455]) [`d007d91`]
- fix(chainlib): tell the caller when a requested extension no node offers is dropped (MAG-3935) ([#450]) [`91065f6`]
- fix(rpcsmartrouter)!: refuse a cross-validation policy that could never apply, and log each endpoint's own (MAG-3604) ([#441]) [`d7e638b`]
- fix(relaycore): stop cross-validation at the attempt window when only a quiet group is missing (MAG-3993) ([#454]) [`6675c4f`]
- fix(relaycore)!: a write routes as a write, whatever headers the caller sends ([#437]) [`5215861`]
- fix(rpcsmartrouter): ignore a non-positive lava-relay-timeout instead of crashing (MAG-3988) ([#452]) [`5c2809f`]
- fix(chainlib): send JSON bodies under a generic Content-Type as JSON (MAG-4006) ([#456]) [`058d8e1`]
- fix(chainlib): keep non-default Content-Types in the cache key (MAG-4007) ([#457]) [`0a6b18b`]
- fix(rpcsmartrouter): score a "data not held" answer on sync only, not as a success ([#460]) [`4b87c8f`]
- fix(grpc): close idle pooled upstream channels and ping live streams ([#447]) [`3b7cdfc`]
- fix(grpc): forward a binary gRPC call to the node as raw bytes ([#446]) [`f27b719`]
- fix(redisstore): let a value the observation read rejects stop fencing the publish (MAG-3732) ([#390]) [`0eaa47a`]
- fix(performance): put the RESP endpoint-observation calls behind the breaker (MAG-3732) ([#390]) [`a362acf`]
- fix(cache): share RESP endpoint observations across key prefixes, as cache-be does (MAG-3732) ([#390]) [`7efa7b3`]
- fix(cache): keep RESP endpoint observations under key-prefix (MAG-3732) ([#390]) [`1949100`]
- fix(common): a REST request path can never change the upstream host ([#479]) [`d13051c`]
- fix(specs): bring the mirror's cosmos REST and Aptos stateful marks in line with lava-specs (MAG-4155) ([#486]) [`c4485a7`]
- fix(lavasession): never hand a relay a websocket endpoint (MAG-3477) ([#487]) [`1eee645`]
- fix(rpcsmartrouter): --epoch-duration help says epochs always run, defaulting to 15m (MAG-4154) ([#484]) [`2fe412c`]
- fix(grpc): bound and classify gRPC subscription restores, and end given-up client streams with an error (MAG-4177) ([#489]) [`14b3034`]
- fix(grpc): bound restores by uptime, and keep a subscription's own end out of the reconnect (MAG-4177) ([#489]) [`ed8e917`]
- fix(grpc): hold off a stream's rate-limited endpoint, strand no end status, and stop polling reconnects (MAG-4177) ([#489]) [`a2d90c4`]
- fix(lavasession): tie a direct RPC session to the endpoint selection chose (MAG-4025) ([#493]) [`12ff203`]
- fix(lavasession): retire an upstream connection that answers only 5xx (MAG-4211) ([#507]) [`1a7e4e1`]
- fix(common)!: ask another provider when a node refuses on its own account (MAG-2771) ([#492]) [`fb11aec`]
- fix(metrics): report a provider's lowest url head so one stuck url still fires the stuck-provider alerts (MAG-4204) ([#501]) [`33093ee`]
- fix(metrics): count a stuck url on every answered poll, and drop a url only after 3 failed polls (MAG-4204) ([#501]) [`165c923`]
- fix(metrics): keep a failing url's head, leave ws urls out, and undo a head written after its url was removed (MAG-4204) ([#501]) [`9332503`]
- fix(metrics): label a url's series by its fingerprint alone (MAG-4204) ([#501]) [`0ca8efd`]
- fix(metrics): drop a url's own series once it has given no answer for 2 minutes (MAG-4204) ([#501]) [`5e90850`]
- refactor(metrics): MAG-4204 option B as written: keep the provider series, and add per-url series that tell stuck from down ([#501]) [`63af99e`]
- fix(metrics): drop a removed url's relay counter, and compare answered_until with timestamp() (MAG-4204) ([#501]) [`5a17276`]
- fix(chainlib): resolve a tagged directive from the url's own internal-path collection (MAG-4105) ([#482]) [`d8532fc`]
- refactor(chainlib): one keyed read for the add-on and base steps of the per-url lookup (MAG-4105) ([#482]) [`feb43f9`]
- fix(chainlib): parse gRPC requests from reflection snapshots, not relays (MAG-4217) ([#503]) [`435fcf0`]
- fix(lavasession): give a blocked provider a real last chance instead of "No pairings available" (MAG-4232) ([#504]) [`b33b7fc`]
- fix(chainlib): compute a relay's cache key once, on a copy of the request (MAG-4242) ([#515]) [`bc6dfec`]
- fix(common): classify an upstream EOF, DNS failure and http-as-https as the endpoint's fault (MAG-4242) ([#518]) [`bcf9d7d`]
- fix(chainlib): key the gRPC descriptor cache by service, keep a batch's deepest block, and read a range's lower bound (MAG-4242) ([#514]) [`803d485`]
- fix(rpcsmartrouter): join a WebSocket subscription that became active between the two checks (MAG-2546) ([#508]) [`d966dbe`]
- fix(rpcsmartrouter): let a WebSocket teardown win over a restore in flight (MAG-2547) ([#509]) [`30c7545`]
- fix(metrics): size each url's answered-until time from the poll interval the tracker runs and the traffic gate (MAG-4249) ([#510]) [`2fd1c1e`]
- fix(relaypolicy): decide batch retries by the flag, not by a hash a batch never has (MAG-4242) ([#517]) [`8e325e8`]

#### Documentation updates
- docs(common): say what MayHaveReachedNode does and does not do for NODE_ABORTED (MAG-3995) ([#458]) [`1b94175`]
- docs: correct what a pinned cross-validation request did before the override (MAG-4143) ([#393]) [`536e39f`]
- docs(resp-cache): scope the kind="error" read reading to standalone (MAG-3653) ([#436]) [`f10367e`]
- docs(cross-validation): index the readiness symptom where an operator will look ([#438]) [`c56ca12`]
- docs(metrics): say what the health readings do and do not attest (MAG-3746) ([#438]) [`573bb7a`]
- docs(cross-validation): the three ATTENTION cases, the layout line's keys, and the backup-only exception (MAG-3751) ([#439]) [`5abd0cb`]
- docs(cache): say the router writes no block-hash to height mappings (MAG-3807) ([#444]) [`b778757`]
- docs(rpcsmartrouter): say in the code that no block-hash→height mapping is ever learned (MAG-3807) ([#444]) [`9537e50`]
- docs(cache): pin the block-hash rule to getblockstats, and name the route #389 removes (MAG-3807) ([#444]) [`63f1b56`]
- docs(redisstore): name the upstream go-redis issue for the re-auth race ([#413]) [`a3ec336`]
- docs(redisstore): name the go-redis release path that loses the re-auth wake-up ([#413]) [`77c4eda`]
- docs(cache): say the chain-tip fence rests on writer clocks, and what a hit's Provider-Latest-Block carries (MAG-3755) ([#421]) [`783ae7a`]
- docs(cache): stop the KVStore type comment saying a stale tip still fences lower writes (MAG-3755) ([#421]) [`8ab1762`]
- docs(utils): state the tracing-id ownership rule, not which listener meets it (MAG-3798) ([#416]) [`fb88150`]
- docs(rpcsmartrouter): say why gRPC streams carry tracing ids and WebSocket does not (MAG-3798) ([#416]) [`ad25ad6`]
- docs(rpcsmartrouter): say which log lines carry the tracing ids and where they stop (MAG-3798) ([#416]) [`9c4679f`]
- docs(utils): state the tracing-id ownership rule, not which listener meets it (MAG-3881) ([#443]) [`4369814`]
- docs(cache): say which servers' clocks an observation's age spans (MAG-3732) ([#390]) [`72be694`]
- docs(chainlib): an undeclared graphql root field is served, not refused (MAG-4270) ([#521]) [`149d2f5`]

#### Build process updates
- build(deps): move to Go 1.26.9 and golang.org/x/net v0.60.0 so govulncheck passes (MAG-4230) ([#502]) [`4a0bc8a`]

#### Other work
- MAG-2734 fix(relaypolicy): stop rewriting the request on retry ([#389]) [`c7c605a`]
- MAG-2734 fix(relaycore): make the retry guard reach the attempt it guards ([#389]) [`9568adf`]
- MAG-2734 test(relaycore): drop the retries manager from tests that landed on main after the removal ([#389]) [`40dc024`]
- MAG-2734 style(rpcsmartrouter): gofmt the XRPL test server literal ([#389]) [`c977835`]
- MAG-2734 docs: stop describing the removed archive upgrade and retry bans as live ([#389]) [`543b871`]
- MAG-2734 docs(relaypolicy): name the requests the archive rule cannot judge ([#389]) [`f4d15f2`]
- perf(utils): look up the gRPC spelling of the tracing headers without allocating (MAG-3798) ([#416]) [`175fda1`]
- revert: drop the backup-reserve hedge of #449 (MAG-3923) ([#516]) [`5d514dd`]
- perf(protocol): enable six linters and act on the audit's lint-derived efficiency signals (MAG-4244) ([#511]) [`1979be8`]

[#389]: https://github.com/magma-Devs/smart-router/pull/389
[#390]: https://github.com/magma-Devs/smart-router/pull/390
[#393]: https://github.com/magma-Devs/smart-router/pull/393
[#413]: https://github.com/magma-Devs/smart-router/pull/413
[#416]: https://github.com/magma-Devs/smart-router/pull/416
[#418]: https://github.com/magma-Devs/smart-router/pull/418
[#420]: https://github.com/magma-Devs/smart-router/pull/420
[#421]: https://github.com/magma-Devs/smart-router/pull/421
[#423]: https://github.com/magma-Devs/smart-router/pull/423
[#428]: https://github.com/magma-Devs/smart-router/pull/428
[#429]: https://github.com/magma-Devs/smart-router/pull/429
[#430]: https://github.com/magma-Devs/smart-router/pull/430
[#431]: https://github.com/magma-Devs/smart-router/pull/431
[#432]: https://github.com/magma-Devs/smart-router/pull/432
[#434]: https://github.com/magma-Devs/smart-router/pull/434
[#435]: https://github.com/magma-Devs/smart-router/pull/435
[#436]: https://github.com/magma-Devs/smart-router/pull/436
[#437]: https://github.com/magma-Devs/smart-router/pull/437
[#438]: https://github.com/magma-Devs/smart-router/pull/438
[#439]: https://github.com/magma-Devs/smart-router/pull/439
[#440]: https://github.com/magma-Devs/smart-router/pull/440
[#441]: https://github.com/magma-Devs/smart-router/pull/441
[#442]: https://github.com/magma-Devs/smart-router/pull/442
[#443]: https://github.com/magma-Devs/smart-router/pull/443
[#444]: https://github.com/magma-Devs/smart-router/pull/444
[#445]: https://github.com/magma-Devs/smart-router/pull/445
[#446]: https://github.com/magma-Devs/smart-router/pull/446
[#447]: https://github.com/magma-Devs/smart-router/pull/447
[#448]: https://github.com/magma-Devs/smart-router/pull/448
[#449]: https://github.com/magma-Devs/smart-router/pull/449
[#450]: https://github.com/magma-Devs/smart-router/pull/450
[#451]: https://github.com/magma-Devs/smart-router/pull/451
[#452]: https://github.com/magma-Devs/smart-router/pull/452
[#454]: https://github.com/magma-Devs/smart-router/pull/454
[#455]: https://github.com/magma-Devs/smart-router/pull/455
[#456]: https://github.com/magma-Devs/smart-router/pull/456
[#457]: https://github.com/magma-Devs/smart-router/pull/457
[#458]: https://github.com/magma-Devs/smart-router/pull/458
[#460]: https://github.com/magma-Devs/smart-router/pull/460
[#471]: https://github.com/magma-Devs/smart-router/pull/471
[#472]: https://github.com/magma-Devs/smart-router/pull/472
[#474]: https://github.com/magma-Devs/smart-router/pull/474
[#477]: https://github.com/magma-Devs/smart-router/pull/477
[#478]: https://github.com/magma-Devs/smart-router/pull/478
[#479]: https://github.com/magma-Devs/smart-router/pull/479
[#480]: https://github.com/magma-Devs/smart-router/pull/480
[#482]: https://github.com/magma-Devs/smart-router/pull/482
[#484]: https://github.com/magma-Devs/smart-router/pull/484
[#486]: https://github.com/magma-Devs/smart-router/pull/486
[#487]: https://github.com/magma-Devs/smart-router/pull/487
[#489]: https://github.com/magma-Devs/smart-router/pull/489
[#491]: https://github.com/magma-Devs/smart-router/pull/491
[#492]: https://github.com/magma-Devs/smart-router/pull/492
[#493]: https://github.com/magma-Devs/smart-router/pull/493
[#494]: https://github.com/magma-Devs/smart-router/pull/494
[#501]: https://github.com/magma-Devs/smart-router/pull/501
[#502]: https://github.com/magma-Devs/smart-router/pull/502
[#503]: https://github.com/magma-Devs/smart-router/pull/503
[#504]: https://github.com/magma-Devs/smart-router/pull/504
[#505]: https://github.com/magma-Devs/smart-router/pull/505
[#506]: https://github.com/magma-Devs/smart-router/pull/506
[#507]: https://github.com/magma-Devs/smart-router/pull/507
[#508]: https://github.com/magma-Devs/smart-router/pull/508
[#509]: https://github.com/magma-Devs/smart-router/pull/509
[#510]: https://github.com/magma-Devs/smart-router/pull/510
[#511]: https://github.com/magma-Devs/smart-router/pull/511
[#513]: https://github.com/magma-Devs/smart-router/pull/513
[#514]: https://github.com/magma-Devs/smart-router/pull/514
[#515]: https://github.com/magma-Devs/smart-router/pull/515
[#516]: https://github.com/magma-Devs/smart-router/pull/516
[#517]: https://github.com/magma-Devs/smart-router/pull/517
[#518]: https://github.com/magma-Devs/smart-router/pull/518
[#521]: https://github.com/magma-Devs/smart-router/pull/521
[`043f0fd`]: https://github.com/magma-Devs/smart-router/commit/043f0fd4e68a96b0fbdb54c8a89dd216d599b044
[`058d8e1`]: https://github.com/magma-Devs/smart-router/commit/058d8e10d5decd1b1791ad394828b85aac34467a
[`0a6b18b`]: https://github.com/magma-Devs/smart-router/commit/0a6b18b44f7b0ff1888e4f7f8d4b2adbfbf9772d
[`0bbe3b6`]: https://github.com/magma-Devs/smart-router/commit/0bbe3b697249a099559043dbd61d4c87beb71cd6
[`0c51f7a`]: https://github.com/magma-Devs/smart-router/commit/0c51f7a0f8c515370d19b29a63530424f130307a
[`0ca8efd`]: https://github.com/magma-Devs/smart-router/commit/0ca8efdcba4a0477f70e5b849b9db310eb0465bf
[`0e1b9ee`]: https://github.com/magma-Devs/smart-router/commit/0e1b9eec3bfb79e1ae3c5bbf857b9d472449b32d
[`0eaa47a`]: https://github.com/magma-Devs/smart-router/commit/0eaa47a3084c99ea3368b260d6ccf8a827491442
[`12ff203`]: https://github.com/magma-Devs/smart-router/commit/12ff2037f1716f3992af0e3d9bf7ca873c0598f1
[`149d2f5`]: https://github.com/magma-Devs/smart-router/commit/149d2f5d28935b74f1ee5326498698fcf9fd9af6
[`14b3034`]: https://github.com/magma-Devs/smart-router/commit/14b303425a9a54db50c20d52183100b1df6d03d5
[`165c923`]: https://github.com/magma-Devs/smart-router/commit/165c9232fa496c489f5154028e6d7ff6eb583269
[`175fda1`]: https://github.com/magma-Devs/smart-router/commit/175fda13ad0f618aafc349cd1d9a64570370b35c
[`18e581a`]: https://github.com/magma-Devs/smart-router/commit/18e581a2c9ef2abd20414cf9c22c00e890a4947e
[`1949100`]: https://github.com/magma-Devs/smart-router/commit/1949100f15fbfac6be5be48777ac6dd1a22c40d2
[`1979be8`]: https://github.com/magma-Devs/smart-router/commit/1979be87701c02da9d28afa2064af1a64707127c
[`1a7e4e1`]: https://github.com/magma-Devs/smart-router/commit/1a7e4e1911f76e70e7be076000f67d6e12e7378b
[`1b94175`]: https://github.com/magma-Devs/smart-router/commit/1b94175ad5545823a56a5b167d87d067b0cd5c68
[`1df3854`]: https://github.com/magma-Devs/smart-router/commit/1df3854455bbd1c732169b61fe624c914c9a3d1c
[`1eee645`]: https://github.com/magma-Devs/smart-router/commit/1eee645819b52661fffa7026a7da0eaed5393cfe
[`20dfe05`]: https://github.com/magma-Devs/smart-router/commit/20dfe05b1a8b74a66ee66d44d081127745384686
[`283ff53`]: https://github.com/magma-Devs/smart-router/commit/283ff533a27541feae959658eb9339801d9232b5
[`2d18323`]: https://github.com/magma-Devs/smart-router/commit/2d18323c03a9610f8f56b7a167fb4fad7945dcbc
[`2fd1c1e`]: https://github.com/magma-Devs/smart-router/commit/2fd1c1ed18a6f7bb8eb5c3cb9b7e7141184e49c8
[`2fe412c`]: https://github.com/magma-Devs/smart-router/commit/2fe412c9d594bee8121e676ee360f94155f03c95
[`30c7545`]: https://github.com/magma-Devs/smart-router/commit/30c754570edfae5322d9227a19f33491da967bdb
[`33093ee`]: https://github.com/magma-Devs/smart-router/commit/33093eed0bc78b48faeb64d99d7e27a614fbc852
[`334fda5`]: https://github.com/magma-Devs/smart-router/commit/334fda5f29e184b186f466c01fa5bc97f86dc2c6
[`36542ee`]: https://github.com/magma-Devs/smart-router/commit/36542eea89a9277fcea4b41d3612ef9d2f7827f7
[`3b7cdfc`]: https://github.com/magma-Devs/smart-router/commit/3b7cdfc12edb53e8d0f80514b8f6a95628a9e8c1
[`3cd14f0`]: https://github.com/magma-Devs/smart-router/commit/3cd14f072b08324a028b83ca0d290907282df04c
[`40dc024`]: https://github.com/magma-Devs/smart-router/commit/40dc024117f99918bc94ff759afe29db878d9ce5
[`435fcf0`]: https://github.com/magma-Devs/smart-router/commit/435fcf011f23c391090710575ac2a64977635295
[`4369814`]: https://github.com/magma-Devs/smart-router/commit/43698148b0e93c2b2f6aebd42e2b9cc09db779ae
[`44d75c6`]: https://github.com/magma-Devs/smart-router/commit/44d75c66b94dc1cc5602c5b5b07aa40e674c77fa
[`49fa95d`]: https://github.com/magma-Devs/smart-router/commit/49fa95d62f37cb446b62dbc525ad5f4599ae340a
[`4a0bc8a`]: https://github.com/magma-Devs/smart-router/commit/4a0bc8af72a81be70058bc3fc9368758fbf0cc54
[`4b87c8f`]: https://github.com/magma-Devs/smart-router/commit/4b87c8fa5ed7a36d62ecf87f38bbfd4236ed6b47
[`5215861`]: https://github.com/magma-Devs/smart-router/commit/521586179efc8cea09d6e81e778a49703f890466
[`531ea7a`]: https://github.com/magma-Devs/smart-router/commit/531ea7a47b32132deb686809b807690c1bccd842
[`536e39f`]: https://github.com/magma-Devs/smart-router/commit/536e39fc7baad214d660470ebec21575a0e73380
[`543b871`]: https://github.com/magma-Devs/smart-router/commit/543b87167d0be5af97e1d2d3ae84deb742c3bd6d
[`54591e5`]: https://github.com/magma-Devs/smart-router/commit/54591e57e18b17f8861a20a3a3feb7c1d9588f59
[`55bb865`]: https://github.com/magma-Devs/smart-router/commit/55bb8650f3f4bb951d0ce49943e4875cc604d8ba
[`56dba11`]: https://github.com/magma-Devs/smart-router/commit/56dba11aad03c51dd5b6f9be6a7a5a06d38bb78e
[`573bb7a`]: https://github.com/magma-Devs/smart-router/commit/573bb7a858c0bc9e582e7a6b743bdcdec53f7b71
[`5a17276`]: https://github.com/magma-Devs/smart-router/commit/5a17276d54c3981503b519fde0cb312918961f05
[`5abd0cb`]: https://github.com/magma-Devs/smart-router/commit/5abd0cb4cf09f9e58f137819638c8900bd3751ff
[`5b7fe36`]: https://github.com/magma-Devs/smart-router/commit/5b7fe362abdb5662d747dd8fc885627faac617dc
[`5c2809f`]: https://github.com/magma-Devs/smart-router/commit/5c2809f4c16c97df760b5a33c18012e4f45f4c75
[`5d1e294`]: https://github.com/magma-Devs/smart-router/commit/5d1e2942c0dbad4650b73a5bca022a8a8cbbbb5d
[`5d514dd`]: https://github.com/magma-Devs/smart-router/commit/5d514dd7d13dd43a46537daa9976eb097d831fe0
[`5e90850`]: https://github.com/magma-Devs/smart-router/commit/5e90850f9a0b6f6068ebb7c60f9088f1dfc17fad
[`62bd7ee`]: https://github.com/magma-Devs/smart-router/commit/62bd7ee85c7234e22f5fc487f8449b16095f95a0
[`62da26b`]: https://github.com/magma-Devs/smart-router/commit/62da26b0dee7f6f9706197f79d71a9229757fd21
[`63af99e`]: https://github.com/magma-Devs/smart-router/commit/63af99e24b8fa18d0f905de7b805f65d7a192fcf
[`63f1b56`]: https://github.com/magma-Devs/smart-router/commit/63f1b56aabd04c4184c4179ea2eb620391f1bf5f
[`6675c4f`]: https://github.com/magma-Devs/smart-router/commit/6675c4fe5fcfd45a0240dafbc6176a84f113e402
[`6cb23ea`]: https://github.com/magma-Devs/smart-router/commit/6cb23ea1c3c1159da396bd94f51adf9a8594b069
[`72be694`]: https://github.com/magma-Devs/smart-router/commit/72be69468d7c7bc90a2a8ab103b423ee0b77a304
[`77c4eda`]: https://github.com/magma-Devs/smart-router/commit/77c4edacdf50615d0db80c8338fe19e48d6f72f7
[`783ae7a`]: https://github.com/magma-Devs/smart-router/commit/783ae7a9e25879312139a53ee8af4cd6847dc6ae
[`7efa7b3`]: https://github.com/magma-Devs/smart-router/commit/7efa7b3908f52d1acf299df886ee8215606cf298
[`803d485`]: https://github.com/magma-Devs/smart-router/commit/803d4852ab9e6868b86454dba2aa7092986b330b
[`85e9f2d`]: https://github.com/magma-Devs/smart-router/commit/85e9f2da85fde8cb61748bacfdea8fe83e6f4278
[`8ab1762`]: https://github.com/magma-Devs/smart-router/commit/8ab1762943424a59f1d553e7dc51a09ce4195249
[`8c2610e`]: https://github.com/magma-Devs/smart-router/commit/8c2610e566450ba8cbcd4bbf84cc9842c1861b38
[`8e325e8`]: https://github.com/magma-Devs/smart-router/commit/8e325e87a53483fdce9b290407ffdbdb3160a77b
[`906a2d8`]: https://github.com/magma-Devs/smart-router/commit/906a2d820bf19f778e96174137e8cbe5e49cd2e1
[`91065f6`]: https://github.com/magma-Devs/smart-router/commit/91065f6ed53e01e3d9f31382c2b2284d99849dc9
[`9178c5b`]: https://github.com/magma-Devs/smart-router/commit/9178c5b7f1234a7b8b80a6e9c82ab9e07b70c1c8
[`920f46c`]: https://github.com/magma-Devs/smart-router/commit/920f46c923ce5bc15c208b3f37f9a3aafc17484c
[`9332503`]: https://github.com/magma-Devs/smart-router/commit/9332503c778b38014300111fadae0849dcb8834b
[`9537e50`]: https://github.com/magma-Devs/smart-router/commit/9537e5083b6775207af753c0094954f6609005dd
[`9568adf`]: https://github.com/magma-Devs/smart-router/commit/9568adf75541f864e192c37071943baf88803d86
[`97d5ed9`]: https://github.com/magma-Devs/smart-router/commit/97d5ed9d8693fe73d8ebfd533fbaead16e4f99fd
[`996f0a7`]: https://github.com/magma-Devs/smart-router/commit/996f0a79fbbbbfa6bc8ae29c94bfeb4d37d45327
[`9a9bf07`]: https://github.com/magma-Devs/smart-router/commit/9a9bf07e2b60e9f4cbfa28cf817ab753b3906392
[`9ac667e`]: https://github.com/magma-Devs/smart-router/commit/9ac667ee6532e60fd1ea6e9d6595e1fe6d2ce1e8
[`9c4679f`]: https://github.com/magma-Devs/smart-router/commit/9c4679fab45b7f95c0801a05952bf5794dcfcb5e
[`a2d8148`]: https://github.com/magma-Devs/smart-router/commit/a2d8148bddd63e03afa0a14858333741f770c8e1
[`a2d90c4`]: https://github.com/magma-Devs/smart-router/commit/a2d90c470170acec1a468d066a685b9d14b83a60
[`a362acf`]: https://github.com/magma-Devs/smart-router/commit/a362acf5001d9de8505b7fa215a1f018d06ce38b
[`a3ec336`]: https://github.com/magma-Devs/smart-router/commit/a3ec336cec7cc63ad0498788166173c0c5659da2
[`a7918e8`]: https://github.com/magma-Devs/smart-router/commit/a7918e8aa5b892f3ca9f6c32950b649d4619d774
[`a90ef62`]: https://github.com/magma-Devs/smart-router/commit/a90ef6298d7396532b1d76ee92df6d0a33890b84
[`aa005c3`]: https://github.com/magma-Devs/smart-router/commit/aa005c393f761acaf09407a0f7d3c037c4087942
[`ad25ad6`]: https://github.com/magma-Devs/smart-router/commit/ad25ad6d02af3e8b0372d8372dac07a1bfd0d96a
[`b1ec6c6`]: https://github.com/magma-Devs/smart-router/commit/b1ec6c677019962c8c7414943286920987d1265b
[`b33b7fc`]: https://github.com/magma-Devs/smart-router/commit/b33b7fcdcd4e829eec1dfbd489ce60e354d0f3bd
[`b3feebe`]: https://github.com/magma-Devs/smart-router/commit/b3feebe05cc6feceeb4a3b5b8c2a62f6af2a8969
[`b778757`]: https://github.com/magma-Devs/smart-router/commit/b7787577b49386edf3043e9bebdd7dd083035c35
[`baa9078`]: https://github.com/magma-Devs/smart-router/commit/baa90780922f5736edb7053a7fe0d92c051df8f2
[`bc6dfec`]: https://github.com/magma-Devs/smart-router/commit/bc6dfec2c1636a9aa11c1bdfac6f72259c04667a
[`bcf9d7d`]: https://github.com/magma-Devs/smart-router/commit/bcf9d7dbf9d0f5fbd7077bde1b51b482e50cd7ab
[`bf7abc5`]: https://github.com/magma-Devs/smart-router/commit/bf7abc5088573f4a4530703517d1f98052e8887b
[`c017377`]: https://github.com/magma-Devs/smart-router/commit/c017377d4105cbef4b07c283164b30d09478b142
[`c4485a7`]: https://github.com/magma-Devs/smart-router/commit/c4485a7b63d22888c263aff7e312723e3610ba04
[`c4e2a59`]: https://github.com/magma-Devs/smart-router/commit/c4e2a594e6cd0ec2804486e204c11f088faeacf9
[`c56ca12`]: https://github.com/magma-Devs/smart-router/commit/c56ca123fa9a89d7c8a429b59f0dea97ee80f1b4
[`c7c605a`]: https://github.com/magma-Devs/smart-router/commit/c7c605aaa8d177c7260c6b8c855c95a5729a5a08
[`c9713ed`]: https://github.com/magma-Devs/smart-router/commit/c9713ed66f4c0a2c7c9a0e2ee65cea2b2a826add
[`c977835`]: https://github.com/magma-Devs/smart-router/commit/c97783537a162937ffe0238a0dce01c3e7617197
[`ce4dfd8`]: https://github.com/magma-Devs/smart-router/commit/ce4dfd89fe7613ddf858aedf377e86d629ca7fb6
[`d007d91`]: https://github.com/magma-Devs/smart-router/commit/d007d913d418da6ad673f40946862f7126a3f534
[`d13051c`]: https://github.com/magma-Devs/smart-router/commit/d13051cfd337dd5ddaff3c907067155563f49c86
[`d3042be`]: https://github.com/magma-Devs/smart-router/commit/d3042be9e49c80fe845cc5bdf167549ba10380c9
[`d7e638b`]: https://github.com/magma-Devs/smart-router/commit/d7e638b7d6e6fc6c6bc4a197a4907f6002910ae8
[`d8532fc`]: https://github.com/magma-Devs/smart-router/commit/d8532fc947faf497674e7405e3cf42c65e9d9893
[`d8f2d2b`]: https://github.com/magma-Devs/smart-router/commit/d8f2d2b7a232505976c147016a2c71dcb628cd1d
[`d966dbe`]: https://github.com/magma-Devs/smart-router/commit/d966dbe599d19d013170f1dc9e99353f8d40170f
[`dcc8ad3`]: https://github.com/magma-Devs/smart-router/commit/dcc8ad3e210e3bed6f158c93071e9f5645607f0b
[`e3655f5`]: https://github.com/magma-Devs/smart-router/commit/e3655f5cadb24c3868071ef3d2622d9570289678
[`e6b1a8a`]: https://github.com/magma-Devs/smart-router/commit/e6b1a8a535af45bf6a49b985cbd7a272e461636f
[`e9dc693`]: https://github.com/magma-Devs/smart-router/commit/e9dc693dc32f6e13373586a93b9ff26670af20e0
[`ea5ad0a`]: https://github.com/magma-Devs/smart-router/commit/ea5ad0a931af3d26ba67be01e331d9b3f5e8b2b3
[`ed8e917`]: https://github.com/magma-Devs/smart-router/commit/ed8e917ff05d07e14513cff48c4fbff400e10ed9
[`edc9b10`]: https://github.com/magma-Devs/smart-router/commit/edc9b10d50597897022af035d54f30077a2c98a3
[`efbe226`]: https://github.com/magma-Devs/smart-router/commit/efbe2261ae1bb268fbd946bd2bf16cafc53b31b0
[`f10367e`]: https://github.com/magma-Devs/smart-router/commit/f10367e9f2ab9fadeee9e9831ede8b547e4d8ec7
[`f27b719`]: https://github.com/magma-Devs/smart-router/commit/f27b719d7bb9927db79b3b138d30f07852c71aeb
[`f4d15f2`]: https://github.com/magma-Devs/smart-router/commit/f4d15f2352a66a32bc0b3ce66c0ecf8a46fcbf42
[`f5e9b21`]: https://github.com/magma-Devs/smart-router/commit/f5e9b21530b54d39b963e5d77f0aa5766c50becc
[`fb11aec`]: https://github.com/magma-Devs/smart-router/commit/fb11aec93d4f2c6c3592a6d87664d82ff0ce3556
[`fb88150`]: https://github.com/magma-Devs/smart-router/commit/fb88150fbb86eca861a12ffd2605bb8a0487bbce
[`fbe2856`]: https://github.com/magma-Devs/smart-router/commit/fbe2856075ab581a1943323c64a2ac897e230393
[`feb43f9`]: https://github.com/magma-Devs/smart-router/commit/feb43f9c239cb40f83b27a1ecbee7340c1040ea1

## v1.5.8 — 2026-10-03

### Highlights

This release introduces a breaking change to upstream QoS scoring and routing behavior; operators must update their monitoring thresholds and routing configurations because the router no longer scores late write deliveries against an upstream, and routing pins are now evaluated as a preference rather than a strict constraint. For transaction broadcasts, writes now run to completion instead of cancelling slower upstreams, and subsequent nonce reads or hash lookups are explicitly routed to the specific upstream that accepted the initial write. REST payload handling has been updated to assign deliberate retry and fault verdicts to every HTTP status code, treating all non-2xx responses as node errors while ensuring that 5xx errors return the upstream's original JSON payload instead of a generic router-generated 500 status. Error classification has also been corrected across protocols to identify REST 409 codes and Besu's "Known transaction" messages as duplicate submissions. Finally, rejected XRPL submissions are now correctly categorized as node errors rather than valid client answers, and websocket connections now return the exact same batch refusal messages as their HTTP counterparts.

### Changes

#### ⚠ Breaking changes
- fix(rpcsmartrouter)!: cap and stop scoring a write's late deliveries, and send pins as a preference (MAG-4032) ([#476]) [`19894e3`]

#### New Features
- feat(rpcsmartrouter): send a write's nonce read and hash lookups to the upstream that accepted it (MAG-4032) ([#476]) [`00b33c4`]
- feat(chainlib): treat every REST status outside 2xx as a node error ([#448]) [`3be46ec`]
- feat(common): classify a REST 409 as "transaction already known" ([#448]) [`5edb3f4`]
- feat(common): give every REST status a deliberate retry and fault verdict ([#448]) [`bb1e708`]

#### Bug fixes
- fix(chainlib): treat a rejected XRPL submit as a node error, not the answer (MAG-4033) ([#462]) [`6c32999`]
- fix(chainlib): address #462 review: XRPL API errors, batched submits, one rule shape (MAG-4033) ([#462]) [`a24c811`]
- fix(chainlib): close three of the #462 review blockers (MAG-4033) ([#462]) [`3b5d84e`]
- fix(chainlib): tell a websocket caller the same batch refusal as HTTP (MAG-4033) ([#462]) [`b34b6f9`]
- fix(rpcsmartrouter): let a write's broadcast finish instead of cancelling the slower upstreams (MAG-4032) ([#476]) [`d109e6d`]
- fix(common): read Besu's "Known transaction" as a duplicate submission (MAG-4032) ([#476]) [`a27d724`]
- fix(rpcsmartrouter)!: cap and stop scoring a write's late deliveries, and send pins as a preference (MAG-4032) ([#476]) [`19894e3`]
- fix(common): keep the new REST status rows out of the JSON-RPC and gRPC tables ([#448]) [`d41f422`]
- fix(rpcsmartrouter): return a REST 5xx's own JSON reply instead of a router-made 500 ([#448]) [`839a842`]
- fix(common): stop blaming the endpoint for a REST reply that is the caller's answer ([#448]) [`4394a0c`]
- fix(relaycore): a node error the endpoint is not at fault for is not an ERROR ([#448]) [`314d498`]

#### Documentation updates
- docs(error-registry): make section 9 describe this branch, not its first commit ([#448]) [`2f83948`]
- docs(error-registry): record the verdicts and the two rules behind them ([#448]) [`e017423`]
- docs(error-registry): make the prose match the verdicts the review settled ([#448]) [`9b80ad8`]
- docs(error-registry): record decision 7, the broadcast fix and the status map ship together ([#448]) [`e541b11`]

[#448]: https://github.com/magma-Devs/smart-router/pull/448
[#462]: https://github.com/magma-Devs/smart-router/pull/462
[#476]: https://github.com/magma-Devs/smart-router/pull/476
[`00b33c4`]: https://github.com/magma-Devs/smart-router/commit/00b33c48154b5498f695d2cf1becea031f65da49
[`19894e3`]: https://github.com/magma-Devs/smart-router/commit/19894e3b2f5061b9e9d7cd109a5f293595e72ab8
[`2f83948`]: https://github.com/magma-Devs/smart-router/commit/2f83948aca2175cee700d6e7ae9eac6b32c93eb6
[`314d498`]: https://github.com/magma-Devs/smart-router/commit/314d498568dbfdcc430948291c5eeec207f83c91
[`3b5d84e`]: https://github.com/magma-Devs/smart-router/commit/3b5d84eb58b2800f13d4cd266c9147eab5a8b220
[`3be46ec`]: https://github.com/magma-Devs/smart-router/commit/3be46ec794efeaded922a82dbfa06455f0759e74
[`4394a0c`]: https://github.com/magma-Devs/smart-router/commit/4394a0ce8beccb71ff91fc2b5cce5c19960fbd87
[`5edb3f4`]: https://github.com/magma-Devs/smart-router/commit/5edb3f4c63d78d8c706358503153f9969da2d519
[`6c32999`]: https://github.com/magma-Devs/smart-router/commit/6c32999d2d56c36e2c0761792fed808f3f78c77d
[`839a842`]: https://github.com/magma-Devs/smart-router/commit/839a84223e3e3442e8ffffb2e3b30a2ba2c34eae
[`9b80ad8`]: https://github.com/magma-Devs/smart-router/commit/9b80ad888ebf6f310556ab1c608a729e990fa4ec
[`a24c811`]: https://github.com/magma-Devs/smart-router/commit/a24c811cd6301a9815eb232a9c108d55f4a3353f
[`a27d724`]: https://github.com/magma-Devs/smart-router/commit/a27d7241bc5f45b4c2170a5c0d1392746d15903d
[`b34b6f9`]: https://github.com/magma-Devs/smart-router/commit/b34b6f99641f95379699b3ab6a0f31115b7a6ae7
[`bb1e708`]: https://github.com/magma-Devs/smart-router/commit/bb1e708da1a60dcaa21a7fb6959c041ef806f40d
[`d109e6d`]: https://github.com/magma-Devs/smart-router/commit/d109e6d3b17e246efbc80fb1d242926c3fdccb76
[`d41f422`]: https://github.com/magma-Devs/smart-router/commit/d41f4224285b4f245debc3cfd9d7ac21d3722271
[`e017423`]: https://github.com/magma-Devs/smart-router/commit/e01742397b039f64d1fa51117f3c604fe394055a
[`e541b11`]: https://github.com/magma-Devs/smart-router/commit/e541b1130e1ff51cb783e236812d3c42c0339a51

## v1.5.7 — 2026-09-30

### Highlights

This release focuses on improving protocol compliance and error handling across the gateway's supported interfaces. For REST payloads, the router now correctly forwards the client's original `Content-Type` header to upstream providers. JSON-RPC routing behavior has also been corrected so that an error response containing an empty message string is treated as a node failure rather than a valid client answer, ensuring these responses correctly trigger provider failover. Additionally, websocket connections can now successfully match asynchronous replies to requests that were originally dispatched with a `null` ID. Finally, for operators verifying release artifacts in their deployment pipelines, the release checksum file is now signed and distributed as a cosign v3 bundle.

### Changes

#### Bug fixes
- fix(chainlib): forward the client's Content-Type on REST bodies (MAG-2745) ([#385]) [`ea59ca8`]
- fix(chainlib): treat a JSON-RPC error with an empty message as a node error, not the answer ([#453]) [`50aef72`]
- fix(rpcclient): match a websocket reply to a request sent with a null id ([#461]) [`105da39`]
- fix(release): sign the checksum file as a cosign v3 bundle ([#465]) [`1e9b620`]

[#385]: https://github.com/magma-Devs/smart-router/pull/385
[#453]: https://github.com/magma-Devs/smart-router/pull/453
[#461]: https://github.com/magma-Devs/smart-router/pull/461
[#465]: https://github.com/magma-Devs/smart-router/pull/465
[`105da39`]: https://github.com/magma-Devs/smart-router/commit/105da39f4a24f2cd73a228cd274ae1211b63f66c
[`1e9b620`]: https://github.com/magma-Devs/smart-router/commit/1e9b620cb7b946752d6836e2455e6eb7ab036907
[`50aef72`]: https://github.com/magma-Devs/smart-router/commit/50aef7251a3f451cc5cb84526a9a5fc5f7d8e5b1
[`ea59ca8`]: https://github.com/magma-Devs/smart-router/commit/ea59ca8d4fbde6c0afc2a8b8e9dc0c2a4598acd2

## v1.5.6 — 2026-09-28

### Highlights

This release introduces an opt-in size limit for payloads written to the finalization-aware cache, providing operators with tighter control over memory and storage consumption. Previously, unusually large RPC responses—such as extensive log filters or bulk block fetches—could consume disproportionate cache space and trigger premature eviction of frequently accessed data. By configuring a maximum byte size for cacheable entries, the router will now evaluate the payload size before committing it to the cache backend. If a response exceeds the configured threshold, the gateway bypasses the storage layer entirely and returns the data directly to the client. This selective caching strategy protects the cache hit rate for standard-sized, high-volume queries while still successfully fulfilling massive requests via the upstream provider.

### Changes

#### New Features
- feat(cache): opt-in cap on the size of entries the router writes ([#434]) [`a613e7b`]

[#434]: https://github.com/magma-Devs/smart-router/pull/434
[`a613e7b`]: https://github.com/magma-Devs/smart-router/commit/a613e7bd498801403c596ff012566ce4b7f7ea90

## v1.5.5 — 2026-09-27

### Highlights

This release refines upstream error handling by changing how the router interprets empty HTTP 404 and 405 status codes from provider gateways. Previously, an empty 404 or 405 was treated as a valid canonical answer from the underlying blockchain node, which could result in returning false empty responses to clients. The router now correctly classifies these specific gateway responses as node-level errors rather than valid payload data. By recognizing these as infrastructure failures, the router immediately triggers provider failover and correctly penalizes the failing upstream in the QoS scoring matrix. This classification also prevents the finalization-aware cache from being poisoned with incorrect missing-data states, ensuring accurate RPC results even when individual upstream gateways misbehave.

### Changes

#### Bug fixes
- fix(chainlib): treat a gateway's empty 404/405 as a node error, not the node's answer ([#435]) [`8804058`]

[#435]: https://github.com/magma-Devs/smart-router/pull/435
[`8804058`]: https://github.com/magma-Devs/smart-router/commit/880405853d1ea5a7885175aa68245423ddd01df2

## v1.5.4 — 2026-09-27

### Highlights

This release optimizes upstream networking and response processing, starting with the ability for node URLs to explicitly request `gzip` compression from their upstreams. To further reduce allocation overhead, upstream response bodies are now read into a single buffer when the content length is announced, and cache writes now snapshot the reply instead of performing a deep copy. Solana RPC processing is notably faster; the router now extracts tip slots directly by path, skips `getBlock` replies, evaluates list-based results from the first byte, and safely handles truncated replies. Finally, JSON-RPC block extraction is now strictly capped at 1 MiB and skips block-hash rules to prevent excessive memory consumption on oversized payloads.

### Changes

#### New Features
- feat(lavasession): let a node url ask its upstream for gzip (MAG-3844) ([#432]) [`887e2bc`]

#### Bug fixes
- fix(rpcsmartrouter): skip block-hash rules and cap JSON-RPC block extraction at 1 MiB ([#430]) [`a81a695`]
- fix(rpcsmartrouter): a cut Solana reply yields no tip slot, and say what the harvest reads (MAG-3843) ([#428]) [`2cbe875`]
- fix(rpcsmartrouter): snapshot the reply for the cache write instead of deep-copying it ([#431]) [`7f92995`]

#### Documentation updates
- docs(rpcsmartrouter): drop stale deep-copy wording, pin the snapshot's Metadata clone end to end ([#431]) [`17d4414`]

#### Other work
- perf(rpcsmartrouter): read the Solana tip slot by path, and skip getBlock replies (MAG-3843) ([#428]) [`686dc92`]
- perf(rpcsmartrouter): answer a Solana reply whose result is a list from its first byte (MAG-3843) ([#428]) [`cfb21b3`]
- perf(lavasession): read an upstream body into one buffer when its length is announced (MAG-3845) ([#429]) [`8d2ad1d`]

[#428]: https://github.com/magma-Devs/smart-router/pull/428
[#429]: https://github.com/magma-Devs/smart-router/pull/429
[#430]: https://github.com/magma-Devs/smart-router/pull/430
[#431]: https://github.com/magma-Devs/smart-router/pull/431
[#432]: https://github.com/magma-Devs/smart-router/pull/432
[`17d4414`]: https://github.com/magma-Devs/smart-router/commit/17d4414f53a5cef987e989a34039f7ec4112edfb
[`2cbe875`]: https://github.com/magma-Devs/smart-router/commit/2cbe875222049f33727a7d16062bbabaf69fd834
[`686dc92`]: https://github.com/magma-Devs/smart-router/commit/686dc92223296cce759ff02085eab723b0e767f7
[`7f92995`]: https://github.com/magma-Devs/smart-router/commit/7f929956a6ba3545583ea79842a513bf19f9ac02
[`887e2bc`]: https://github.com/magma-Devs/smart-router/commit/887e2bcf09538a936adb5ebda9b25c74f76cd650
[`8d2ad1d`]: https://github.com/magma-Devs/smart-router/commit/8d2ad1d075bd5e47ad8e4e87118e4f2e9c44752e
[`a81a695`]: https://github.com/magma-Devs/smart-router/commit/a81a6954fd1094962bb2acdc880bceabb73d120a
[`cfb21b3`]: https://github.com/magma-Devs/smart-router/commit/cfb21b33c28c1bf9fc92f3a58b7b7f4a9e4fcfc5

## v1.5.3 — 2026-09-23

### Highlights

Release v1.5.3 introduces four breaking changes, starting with strict decoding for the `resp-cache:` configuration block where unknown or misspelled keys now cause startup failures instead of falling back to defaults, requiring operators to remove or correct invalid keys in their charts before upgrading. Within that block, `resp-cache.tls` settings like `ca-file` or `cert-file` will fail startup if configured without `enabled: true`; operators must explicitly set `enabled: true` to use TLS, or remove the keys entirely to run in plaintext. Additionally, standalone cache topologies will refuse to start if more than one endpoint is defined in `addresses` or `read-addresses`, requiring operators to either reduce the list to a single address or explicitly set `topology: sentinel` or `topology: cluster`. For websocket clients, streamed subscription notifications like `eth_subscription` pushes no longer carry an injected `id`, meaning integrators must match pushes using `params.subscription` instead. Beyond these breaking changes, this release improves cache correctness by preventing node-bound methods from being cached and applying finalized lifetimes to hash-fetched answers once their block is final, while also serving gRPC reflection directly from internal snapshots rather than forwarding it. Finally, to improve backend resilience, unreachable RESP caches now trip a circuit breaker that is split by endpoint, and a socket leak caused by keeping failed setup connections alive indefinitely has been resolved.

### Changes

#### ⚠ Breaking changes
- fix(redisstore)!: refuse a tls block that was written without its switch (MAG-3683) ([#396]) [`71b5e52`]
  - a `resp-cache.tls` block that carries `ca-file`, `cert-file`, `key-file`, `server-name` or `insecure-skip-verify` without `enabled: true` now fails startup with "tls.* options are set but tls.enabled is not true — dangling configuration". This includes a block that writes `enabled: false` beside those keys, which v1.5.x accepted and ran as a plaintext connection. To run without TLS, remove the other tls.* keys or the whole block; `tls: {enabled: false}` on its own and `tls: {}` are still accepted. To run with TLS, set `enabled: true`, after which the files are read and verified at startup.
- fix(cache)!: give every router its own keyspace on a shared cache (MAG-3521) ([#397]) [`047a743`]
  - the `resp-cache:` configuration block is decoded strictly. A key the block does not define, including a misspelled one that v1.5.x ignored while the router ran on the default it was meant to override, now fails startup with "invalid resp-cache block (unknown keys are rejected so a misspelled setting cannot fall back to a default unnoticed)" naming the key; nested blocks such as `tls:` are held to the same rule. Correct or remove the key. A chart or template that renders an extra key under `resp-cache:` must be fixed before the router is upgraded.
- fix(rpcsmartrouter)!: judge a secondary cache entry by its contents before serving it (MAG-3597) ([#412]) [`3314109`]
  - streamed websocket subscription notifications (messages with no top-level `result` or `error`, such as `eth_subscription` pushes) no longer carry the `id` the router used to inject from the subscribe request. JSON-RPC 2.0 notifications have no id. A client that matched pushes on that injected id must key on `params.subscription` instead. Replies (the subscribe and unsubscribe acknowledgements, cached answers) still get the caller's id back.
- fix(redisstore)!: refuse a standalone address list longer than one (MAG-3672) ([#401]) [`018f821`]
  - a standalone `resp-cache` block (the default topology) with more than one entry under `addresses` or `read-addresses` now fails startup with "addresses are configured but topology is standalone, which dials exactly one". On v1.5.x such a block started and served every request from its first address, silently ignoring the rest. Keep a single address per list, or set `topology: sentinel` or `topology: cluster` if the list was meant for one of those.

#### Bug fixes
- fix(scripts): re-depth the moved cache lanes and keep the ownership harness ([#384]) [`970ab87`]
- fix(redisstore)!: refuse a tls block that was written without its switch (MAG-3683) ([#396]) [`71b5e52`]
- fix(redisstore): warn when credentials are configured without tls ([#396]) [`d5713cd`]
- fix(redisstore): compare the whole tls block instead of naming its keys ([#396]) [`0879471`]
- fix(cache)!: give every router its own keyspace on a shared cache (MAG-3521) ([#397]) [`047a743`]
- fix(cache): echo the keyspace a cache server scoped by, and say when it did not ([#397]) [`ecbaae1`]
- fix(cache): hold the key grammar at the server too, and name a gRPC prefix the RESP backend outranks ([#397]) [`236dbda`]
- fix(redisstore): trim both sides of the credential file, not only the right (MAG-3685) ([#398]) [`7086919`]
- fix(redisstore): read a credential file by one rule on both sides, both halves and both paths ([#398]) [`6ce9cda`]
- fix(redisstore): report an unreadable credential file once per outage, not per tick (MAG-3690) ([#399]) [`5267043`]
- fix(redisstore): make Close wait for the credential watcher to return ([#399]) [`0b10772`]
- fix(redisstore): hand a connection opened during a credential outage the last credentials read ([#399]) [`3ac5f29`]
- fix(redisstore): refuse a master-name whose topology line was forgotten (MAG-3671) ([#400]) [`8dd9c76`]
- fix(redisstore): name the resolved topology and master set on the debug endpoint too ([#400]) [`10b3a28`]
- fix(redisstore): purge the read endpoint too when reads are split (MAG-3673) ([#403]) [`94803cc`]
- fix(redisstore): ask the read endpoint its role before purging it, and skip the scan of a replica ([#403]) [`10b0e71`]
- fix(redisstore): make the cache lifetimes reachable on a RESP backend (MAG-3631) ([#405]) [`fc58a0c`]
- fix(redisstore): refuse an expiration lifetime that its multiplier rounds away ([#405]) [`f2c6f3e`]
- fix(redisstore): hold every cache lifetime to the millisecond a RESP expiry can express ([#405]) [`72ecaa9`]
- fix(cacheformat): return a caller's text request id byte for byte on a cache hit (MAG-3611) ([#408]) [`9ca4861`]
- fix(rpcsmartrouter): never cache an answer the spec says is not reproducible across nodes (MAG-3461) ([#409]) [`deeeb19`]
- fix(rpcsmartrouter): gate the cache on a node-bound method list, not the spec's deterministic flag ([#409]) [`2d7c2ac`]
- fix(rpcsmartrouter): file a latest-tagged answer under the key its lookup computes (MAG-3460) ([#410]) [`4cd9660`]
- fix(rpcsmartrouter): never file a lagging node's answer under the tip it would be served as ([#410]) [`4b6c95a`]
- fix(rpcsmartrouter): keep an answer fetched by hash for the finalized lifetime once its block is final (MAG-3462) ([#411]) [`97ad8e8`]
- fix(rpcsmartrouter)!: judge a secondary cache entry by its contents before serving it (MAG-3597) ([#412]) [`3314109`]
- fix(cacheformat): refuse a JSON-RPC envelope that answers nothing before the cache hit is accepted ([#412]) [`0b00d20`]
- fix(rpcsmartrouter): judge a primary cache entry by its contents too, so the tier makes no difference ([#412]) [`276d19a`]
- fix(redisstore)!: refuse a standalone address list longer than one (MAG-3672) ([#401]) [`018f821`]
- fix(redisstore): say out loud when certificate verification is off (MAG-3684) ([#402]) [`7566236`]
- fix(redisstore): warn about skipped certificate verification from the store, and show the marker in the docs example ([#402]) [`b8bdaac`]
- fix(performance): name which half of a split cache failed its probe (MAG-3674) ([#404]) [`41cb10f`]
- fix(redisstore): probe every endpoint within the same deadline, not one after the other ([#404]) [`2a7aef5`]
- fix(performance): classify a failed probe from every endpoint, not the first one met ([#404]) [`691b068`]
- fix(performance): trip a breaker when the RESP cache is unreachable (MAG-3676) ([#406]) [`6077548`]
- fix(performance): count symbolic-block tip failures and guard the sticky calls with the breaker ([#406]) [`fa45fb9`]
- fix(performance): split the breaker by endpoint, and keep it open on a backend slower than its budget ([#406]) [`bf642ed`]
- fix(redisstore): stop keeping connections that failed setup alive for the life of the process (MAG-3728) ([#407]) [`5883ac0`]
- fix(redisstore): prune collected subscriptions on every refresh and subscribe, and anchor the rotation tests ([#407]) [`9f66d86`]
- fix(grpc): serve reflection from snapshots instead of forwarding it ([#419]) [`7b4402a`]

#### Documentation updates
- docs(resp-cache): say what the dangling-tls refusal covers and the off-shape it accepts ([#396]) [`3cf9bcf`]
- docs(resp-cache): say how a router learns its prefix was dropped, and what a prefix is not ([#397]) [`2570da8`]
- docs(skill): can-i-merge gains the size question and the adversary review round ([#414]) [`40c2755`]
- docs(resp-cache): say what bounds the open sockets during an outage, and why the prune sits on the hot path ([#407]) [`5547aeb`]
- docs(secondary-cache): dangling timeout/mode warns, it does not abort startup (MAG-3538) ([#417]) [`4c52acc`]

[#384]: https://github.com/magma-Devs/smart-router/pull/384
[#396]: https://github.com/magma-Devs/smart-router/pull/396
[#397]: https://github.com/magma-Devs/smart-router/pull/397
[#398]: https://github.com/magma-Devs/smart-router/pull/398
[#399]: https://github.com/magma-Devs/smart-router/pull/399
[#400]: https://github.com/magma-Devs/smart-router/pull/400
[#401]: https://github.com/magma-Devs/smart-router/pull/401
[#402]: https://github.com/magma-Devs/smart-router/pull/402
[#403]: https://github.com/magma-Devs/smart-router/pull/403
[#404]: https://github.com/magma-Devs/smart-router/pull/404
[#405]: https://github.com/magma-Devs/smart-router/pull/405
[#406]: https://github.com/magma-Devs/smart-router/pull/406
[#407]: https://github.com/magma-Devs/smart-router/pull/407
[#408]: https://github.com/magma-Devs/smart-router/pull/408
[#409]: https://github.com/magma-Devs/smart-router/pull/409
[#410]: https://github.com/magma-Devs/smart-router/pull/410
[#411]: https://github.com/magma-Devs/smart-router/pull/411
[#412]: https://github.com/magma-Devs/smart-router/pull/412
[#414]: https://github.com/magma-Devs/smart-router/pull/414
[#417]: https://github.com/magma-Devs/smart-router/pull/417
[#419]: https://github.com/magma-Devs/smart-router/pull/419
[`018f821`]: https://github.com/magma-Devs/smart-router/commit/018f8219119f562e2c5d5f8bbe9413e0c476a1cc
[`047a743`]: https://github.com/magma-Devs/smart-router/commit/047a7438f8a1f5cd7e6af3698f794032a6524ac2
[`0879471`]: https://github.com/magma-Devs/smart-router/commit/087947188aa4bf3c177ca4fefc71a241549cb3d5
[`0b00d20`]: https://github.com/magma-Devs/smart-router/commit/0b00d2032266b134233ef1ddf3271dc50d3a2976
[`0b10772`]: https://github.com/magma-Devs/smart-router/commit/0b10772cd6d5e89b5f0190f492474768e9edfd1a
[`10b0e71`]: https://github.com/magma-Devs/smart-router/commit/10b0e71a4d90bd9aa2a85b34aceb57068da2f68a
[`10b3a28`]: https://github.com/magma-Devs/smart-router/commit/10b3a2870effc494416fe7061632d9d09bc5c805
[`236dbda`]: https://github.com/magma-Devs/smart-router/commit/236dbdab108a34dd69d9c566c2fcf858cd7a6165
[`2570da8`]: https://github.com/magma-Devs/smart-router/commit/2570da84a33a4128c7391ff49e2105831f4a6e98
[`276d19a`]: https://github.com/magma-Devs/smart-router/commit/276d19a6f82525779fcef0f6c318b798a7feee1a
[`2a7aef5`]: https://github.com/magma-Devs/smart-router/commit/2a7aef5057d9d3a7c050259fb03f2fc9b5515d8d
[`2d7c2ac`]: https://github.com/magma-Devs/smart-router/commit/2d7c2ac3becc8021c876811bc2ebd14e763d2bcf
[`3314109`]: https://github.com/magma-Devs/smart-router/commit/3314109ec0b7f47ce89d6042d46c4f743d4e5fb9
[`3ac5f29`]: https://github.com/magma-Devs/smart-router/commit/3ac5f293b9f5a2407094766c6b2c4cfce2c2e610
[`3cf9bcf`]: https://github.com/magma-Devs/smart-router/commit/3cf9bcf1d5b5679c229c209f2f219771da57fe27
[`40c2755`]: https://github.com/magma-Devs/smart-router/commit/40c2755a29a2f7cba31fa79812773168580005de
[`41cb10f`]: https://github.com/magma-Devs/smart-router/commit/41cb10f139af5ba0f073868f164efa62e1f27b3a
[`4b6c95a`]: https://github.com/magma-Devs/smart-router/commit/4b6c95afb4dcd46cd5dc440a40104d6f75edf4be
[`4c52acc`]: https://github.com/magma-Devs/smart-router/commit/4c52acca6614c9c8bb49be3740c0be709fea2f36
[`4cd9660`]: https://github.com/magma-Devs/smart-router/commit/4cd9660d0b330f909cc6a93aa43035270cba70e5
[`5267043`]: https://github.com/magma-Devs/smart-router/commit/52670430fac2e75da9bd196e9e1bed37f000e1bf
[`5547aeb`]: https://github.com/magma-Devs/smart-router/commit/5547aebcc3a25a681a98d872c24823c855b8c9ee
[`5883ac0`]: https://github.com/magma-Devs/smart-router/commit/5883ac0390661db35b25f121dc586deb5f0e7911
[`6077548`]: https://github.com/magma-Devs/smart-router/commit/60775480fc89c2023bee1347465e790e1b00e551
[`691b068`]: https://github.com/magma-Devs/smart-router/commit/691b06824f5e6344d11e3fc558938b27c43049ab
[`6ce9cda`]: https://github.com/magma-Devs/smart-router/commit/6ce9cda3754706f4bae766288bf50e8575db33ef
[`7086919`]: https://github.com/magma-Devs/smart-router/commit/70869190666947a0d32c511e9445e6f51b602168
[`71b5e52`]: https://github.com/magma-Devs/smart-router/commit/71b5e52e1d523347b4e81d943c21698bec86b272
[`72ecaa9`]: https://github.com/magma-Devs/smart-router/commit/72ecaa92d3bda33b185737eeff07983d95c8a896
[`7566236`]: https://github.com/magma-Devs/smart-router/commit/7566236147051ba48bca50f0f28c15d4c7261eab
[`7b4402a`]: https://github.com/magma-Devs/smart-router/commit/7b4402a05fb211787db4d8ef9f0f6545446081b6
[`8dd9c76`]: https://github.com/magma-Devs/smart-router/commit/8dd9c7657191a49d098e787323b1527a160cae1a
[`94803cc`]: https://github.com/magma-Devs/smart-router/commit/94803cc760224d2c64fabced07ab78df942a0e7e
[`970ab87`]: https://github.com/magma-Devs/smart-router/commit/970ab87196adb583e01d2c8427e7884b781fd100
[`97ad8e8`]: https://github.com/magma-Devs/smart-router/commit/97ad8e8212172787049ccbdcf807340fcedb0b97
[`9ca4861`]: https://github.com/magma-Devs/smart-router/commit/9ca486115cda27b3b7123cd5e977c374963692fc
[`9f66d86`]: https://github.com/magma-Devs/smart-router/commit/9f66d8618c76a0fe415e30571f7f6fb29643e4c8
[`b8bdaac`]: https://github.com/magma-Devs/smart-router/commit/b8bdaac40f086b03a4868c10ae640215612ae360
[`bf642ed`]: https://github.com/magma-Devs/smart-router/commit/bf642ed24c4ca16c04595ab9bbcd18c2fffda7e9
[`d5713cd`]: https://github.com/magma-Devs/smart-router/commit/d5713cdceeb50191f874c8d4794c99ba1bebd98e
[`deeeb19`]: https://github.com/magma-Devs/smart-router/commit/deeeb19bcf3dcd1fb9f5db0dab41482bb70be9b2
[`ecbaae1`]: https://github.com/magma-Devs/smart-router/commit/ecbaae12dff025681ad4b54becef4c6007a4e7e1
[`f2c6f3e`]: https://github.com/magma-Devs/smart-router/commit/f2c6f3eed4a26c136ed2f7a49e13396833f4e302
[`fa45fb9`]: https://github.com/magma-Devs/smart-router/commit/fa45fb9ba056ff32140d01ff7fa0398da5ad4013
[`fc58a0c`]: https://github.com/magma-Devs/smart-router/commit/fc58a0c1c2cab070ff97fdcb94ca38ec0327dd9a

## v1.5.2 — 2026-09-17

### Highlights

Release v1.5.2 introduces a fleet-wide claim registry to resolve sticky sessions across distributed router deployments, ensuring consistent provider routing for pinned requests. For finer control over upstream health, operators can now configure the endpoint disable threshold using the new `--bench-after` flag, while the router explicitly records the exact reason an endpoint is taken out of rotation to aid fault isolation. Cache observability is also expanded; a new debug endpoint exposes internal cache state, and integrators can now read which cache tier served a request directly off the reply. On the networking side, stateful relays can now broadcast to the backup tier, and websocket connections are upgraded on any path and kept alive to maintain persistent client sessions. Finally, this release resolves a memory leak that caused the router heap to grow indefinitely, and corrects per-attempt relay timeouts to trigger subsequent retry attempts rather than terminating the request entirely.

### Changes

#### New Features
- feat(lavasession): let stateful relays broadcast to the backup tier (MAG-3338) ([#353]) [`9297d7b`]
- feat(cache): make the tier that served a request readable off the reply (MAG-3540) ([#377]) [`5b84ef8`]
- feat(debug): add cache state endpoint ([#376]) [`27510de`]
- feat(cache): fleet-wide sticky-session claim registry ([#372]) [`ac6011c`]
- feat(session): resolve sticky sessions through the fleet claim registry ([#372]) [`5ed8a7e`]
- feat(observability): record WHY an endpoint was taken out of rotation ([#349]) [`9acdf92`]
- feat(common): record whether the endpoint was at fault, separately from retryability ([#340]) [`aa08042`]
- feat(smartrouter): add --bench-after, the endpoint disable threshold ([#340]) [`c33fdf6`]

#### Bug fixes
- fix(cv-lanes): address the 15 review findings on the two lanes ([#375]) [`0cc8789`]
- fix(lavasession): broadcast to a provider configured in both tiers once ([#353]) [`0848dd9`]
- fix(debug): address the cache-state review ([#376]) [`6b8e529`]
- fix(session): scope sticky claims per service, restore pin precedence, stop wedging ([#372]) [`c857382`]
- fix(session): carry the pin into the provider refill ([#372]) [`a808d41`]
- fix(session): stop the sticky refill spinning on a provider it already set aside ([#372]) [`d73625d`]
- fix(session): serve unpinned rather than failing when no primary can be claimed ([#372]) [`d6aa2d1`]
- fix(observability): one fault, one disable reason — address review ([#349]) [`f4d69ce`]
- fix(relay): make the per-attempt timeout trigger the next attempt, not kill this one ([#374]) [`9730cf5`]
- fix(relay): report an unconfirmed write as unclear, not failed ([#374]) [`4630899`]
- fix(relay): blame a hung endpoint on budget exhaustion, not on its window ([#374]) [`569ae3c`]
- fix(relay): close the three defects the second review found ([#374]) [`875c97b`]
- fix(relay): treat a connection that died mid-delivery as an unknown write outcome ([#374]) [`d6479d4`]
- fix(relay): an unclassified failure must not claim the write was never sent ([#374]) [`976631c`]
- fix(rpcsmartrouter): bound the router's own relays, not just the customer's ([#374]) [`8469439`]
- fix(relaycore): count a hedge when it fires, and warn once per request ([#374]) [`919888f`]
- fix(relaycore): stop leaking a goroutine per request when attempts outlive it ([#374]) [`165d292`]
- fix(relaycore): do not call a caller's disconnect our own timeout ([#374]) [`c80c327`]
- fix(rpcsmartrouter): let a hang reach the per-URL health machinery again ([#374]) [`cbc2003`]
- fix(relay): tell the client a write outcome is unclear whenever it is ([#374]) [`c1db76b`]
- fix(relaycore): deliver a straggler response the watcher is about to read ([#374]) [`077d152`]
- fix(relaycore): do not let a dispatcher's reason shadow the timeout ([#374]) [`79392c4`]
- fix(rpcsmartrouter): count the write's endpoints across every batch ([#374]) [`468d076`]
- fix(rpcsmartrouter): preserve timeouts for undispatched writes ([#374]) [`304beff`]
- fix: stop the router heap growing for the life of the process ([#386]) [`cc92100`]
- fix(chainlib): upgrade websockets on any path and keep them alive ([#355]) [`8d0a03a`]
- fix(release): pin GoReleaser so a tag push cannot break on an upstream patch ([#392]) [`199fc7d`]
- refactor(lavasession): drop the two legacy provider-block triggers ([#340]) [`dfa6182`]
- fix(rpcsmartrouter): count the node errors the endpoint counter was blind to ([#340]) [`0f701e6`]
- fix(lavasession): adapt the rebased-in epoch tests to the dropped block trigger ([#340]) [`90e3e9b`]
- fix(rpcsmartrouter): chain the health arms, quiet the session-cap log ([#340]) [`b8047ad`]
- fix(lavasession): drop the retired-session ceiling, not just the block it fed ([#340]) [`553b9e8`]
- fix(rpcsmartrouter): name the disable reason on the node-error arm ([#340]) [`451799f`]

#### Documentation updates
- docs(cross-validation): add a walkthrough and a demo lane per use case ([#375]) [`d014099`]
- docs(lavasession): record the primary-block decision where the next reader looks ([#353]) [`b3e3ade`]
- docs(cache): tell operators to read the tier off the reply, not the counter ([#377]) [`a632efd`]
- docs(test): name the real ticket for the known-wrong classifier rows ([#349]) [`e46a667`]
- docs: correct the operator-facing text the section 2 deletions invalidated ([#340]) [`8a5e605`]

#### Build process updates
- ci: stop PR test routers between validation runs ([#373]) [`d3cec95`]
- ci(pr-gate): skip the pruning verification on PublicNode so the fresh install comes up ([#382]) [`fc977c7`]
- ci: pin every workflow's actions to commit SHAs ([#395]) [`9ea206f`]
- build(release): stage the image binary through extra_files and move to GoReleaser v2.18.2 ([#394]) [`e5aa4f7`]

#### Other work
- style(relaycore): keep the RelayProcessor struct's alignment block intact ([#374]) [`1dfb1a3`]

[#340]: https://github.com/magma-Devs/smart-router/pull/340
[#349]: https://github.com/magma-Devs/smart-router/pull/349
[#353]: https://github.com/magma-Devs/smart-router/pull/353
[#355]: https://github.com/magma-Devs/smart-router/pull/355
[#372]: https://github.com/magma-Devs/smart-router/pull/372
[#373]: https://github.com/magma-Devs/smart-router/pull/373
[#374]: https://github.com/magma-Devs/smart-router/pull/374
[#375]: https://github.com/magma-Devs/smart-router/pull/375
[#376]: https://github.com/magma-Devs/smart-router/pull/376
[#377]: https://github.com/magma-Devs/smart-router/pull/377
[#382]: https://github.com/magma-Devs/smart-router/pull/382
[#386]: https://github.com/magma-Devs/smart-router/pull/386
[#392]: https://github.com/magma-Devs/smart-router/pull/392
[#394]: https://github.com/magma-Devs/smart-router/pull/394
[#395]: https://github.com/magma-Devs/smart-router/pull/395
[`077d152`]: https://github.com/magma-Devs/smart-router/commit/077d15267fa7057ddab50715cce7028382f5c822
[`0848dd9`]: https://github.com/magma-Devs/smart-router/commit/0848dd92445ba010f470692701c22306e71740a1
[`0cc8789`]: https://github.com/magma-Devs/smart-router/commit/0cc8789c9da98153246f3ca8e55ef1855d772721
[`0f701e6`]: https://github.com/magma-Devs/smart-router/commit/0f701e6b6af0d20cb65bd14e61fe083828f4528d
[`165d292`]: https://github.com/magma-Devs/smart-router/commit/165d29232364ae1c7a5922dff59c2aec1c918ba1
[`199fc7d`]: https://github.com/magma-Devs/smart-router/commit/199fc7de225794e52bbbb05dffbc26eafe492544
[`1dfb1a3`]: https://github.com/magma-Devs/smart-router/commit/1dfb1a3f174db4050022c19a1048bc7d48597c9b
[`27510de`]: https://github.com/magma-Devs/smart-router/commit/27510de445d843776cf61f827476e01f8c80b06b
[`304beff`]: https://github.com/magma-Devs/smart-router/commit/304beffb1281d3f4879f4366d85eba3b504f0552
[`451799f`]: https://github.com/magma-Devs/smart-router/commit/451799f61516af92bbef2fed85836d88750f2490
[`4630899`]: https://github.com/magma-Devs/smart-router/commit/46308991169f7e6b5330b7739e4550afbd9b9664
[`468d076`]: https://github.com/magma-Devs/smart-router/commit/468d076bd3b874731ad17428a76a2a8b379e9464
[`553b9e8`]: https://github.com/magma-Devs/smart-router/commit/553b9e8cbc19cfac79fbf81544142944372cfbd3
[`569ae3c`]: https://github.com/magma-Devs/smart-router/commit/569ae3ce3260eb1df6d90cdeeaba889d5c403ad7
[`5b84ef8`]: https://github.com/magma-Devs/smart-router/commit/5b84ef8c1a963b370b5ef8a659263aaba4c00e98
[`5ed8a7e`]: https://github.com/magma-Devs/smart-router/commit/5ed8a7efaf950dba7b5a366be1b056ebdd635a17
[`6b8e529`]: https://github.com/magma-Devs/smart-router/commit/6b8e529caa8dab663e7164b114efed8e9976596f
[`79392c4`]: https://github.com/magma-Devs/smart-router/commit/79392c4b79448a1ca43b8d6c34fe6f9482b75c9c
[`8469439`]: https://github.com/magma-Devs/smart-router/commit/8469439d904e83c6e08d57babc10bffe3fdc9e71
[`875c97b`]: https://github.com/magma-Devs/smart-router/commit/875c97b69750a7bf4e28423c402e96cb9cc744f0
[`8a5e605`]: https://github.com/magma-Devs/smart-router/commit/8a5e605439ba324d25a609b064038a4d3932d70c
[`8d0a03a`]: https://github.com/magma-Devs/smart-router/commit/8d0a03a78708dc5259ff736cd2515c88303c4d16
[`90e3e9b`]: https://github.com/magma-Devs/smart-router/commit/90e3e9b6336bdc46f5c215bfe576cf4d15c159ee
[`919888f`]: https://github.com/magma-Devs/smart-router/commit/919888f9d019a9abccb01233564e6f4130ccd3cd
[`9297d7b`]: https://github.com/magma-Devs/smart-router/commit/9297d7b6e5dc469a5a552d085a8b32874fa11af7
[`9730cf5`]: https://github.com/magma-Devs/smart-router/commit/9730cf519bbd370a8745ba2bb012ff80dd7251c1
[`976631c`]: https://github.com/magma-Devs/smart-router/commit/976631c81f26829bd719e6fc5b3c7620a85617e3
[`9acdf92`]: https://github.com/magma-Devs/smart-router/commit/9acdf922c435cca2fd0a1570d6082a581db5a85c
[`9ea206f`]: https://github.com/magma-Devs/smart-router/commit/9ea206fd78b25333da9ed230b2b67c7286a528f9
[`a632efd`]: https://github.com/magma-Devs/smart-router/commit/a632efd78354b375b953a4b16d965de861553d85
[`a808d41`]: https://github.com/magma-Devs/smart-router/commit/a808d418c7d0446336689f9153f7f18db5959827
[`aa08042`]: https://github.com/magma-Devs/smart-router/commit/aa080423520e153f479c7a16ea6cfc271924204e
[`ac6011c`]: https://github.com/magma-Devs/smart-router/commit/ac6011c933de71054d3c159556abde38dfe4ed57
[`b3e3ade`]: https://github.com/magma-Devs/smart-router/commit/b3e3ade95fef4d3088a053c9c5edd00ca565b2cb
[`b8047ad`]: https://github.com/magma-Devs/smart-router/commit/b8047adda88e1fb4196532cadd8d3c7abeec11df
[`c1db76b`]: https://github.com/magma-Devs/smart-router/commit/c1db76bf79a62af876d9aa8714d13d7def5dd22e
[`c33fdf6`]: https://github.com/magma-Devs/smart-router/commit/c33fdf604ada80ef1c842abd8aefa2960d0c55e7
[`c80c327`]: https://github.com/magma-Devs/smart-router/commit/c80c3278b8423cfe9a5b213782b9a802ccf1e01d
[`c857382`]: https://github.com/magma-Devs/smart-router/commit/c8573825b570bc08f2ba55a0ea490cfe28d883eb
[`cbc2003`]: https://github.com/magma-Devs/smart-router/commit/cbc2003d05413828fad03e567f985c143eab042d
[`cc92100`]: https://github.com/magma-Devs/smart-router/commit/cc92100a635c6498172595a1bbed77dc196bb63f
[`d014099`]: https://github.com/magma-Devs/smart-router/commit/d0140997209b96c5f5e85cff275c2993dff6eddf
[`d3cec95`]: https://github.com/magma-Devs/smart-router/commit/d3cec959f5809094a7512c7837729719532896b0
[`d6479d4`]: https://github.com/magma-Devs/smart-router/commit/d6479d449df1b067d1ccf5f33448c3c1f63e8583
[`d6aa2d1`]: https://github.com/magma-Devs/smart-router/commit/d6aa2d1a4b17f18e34640ddd8e45ed0cbb3d4e0f
[`d73625d`]: https://github.com/magma-Devs/smart-router/commit/d73625d8e05b4522e2b5065d0b9aacef14eb8827
[`dfa6182`]: https://github.com/magma-Devs/smart-router/commit/dfa6182ee2b9055f4224be6876db8631e1c212b6
[`e46a667`]: https://github.com/magma-Devs/smart-router/commit/e46a667690d5558ce20bb6905f17dee7fb2ae870
[`e5aa4f7`]: https://github.com/magma-Devs/smart-router/commit/e5aa4f778369db98bc84158c5bc13452f9271fcc
[`f4d69ce`]: https://github.com/magma-Devs/smart-router/commit/f4d69cef63f48edb2f5e3735610f3f5bf273c3c4
[`fc977c7`]: https://github.com/magma-Devs/smart-router/commit/fc977c7eb7024c76b03b1d413947e90a1c2a2a4d

## v1.5.1 — 2026-09-06

### Highlights

Release v1.5.1 introduces a configurable lookup budget for the RESP cache backend to help operators strictly bound remote cache latency. By setting the new `--cache-timeout` flag, integrators can prevent slow external cache queries from degrading overall RPC response times. On the orchestration side, this release corrects the behavior of the `/readyz` endpoint so that it is observable immediately upon boot. The readiness probe now registers internal health transitions faster, ensuring orchestrators and load balancers can accurately route traffic without artificial delays during startup or failover events.

### Changes

#### New Features
- feat(resp-cache): configurable cache lookup budget (--cache-timeout) + remote lab test lanes ([#371]) [`e4331c4`]

#### Bug fixes
- fix(metrics): make /readyz observed from boot and fast on health transitions ([#354]) [`ee1e437`]

[#354]: https://github.com/magma-Devs/smart-router/pull/354
[#371]: https://github.com/magma-Devs/smart-router/pull/371
[`e4331c4`]: https://github.com/magma-Devs/smart-router/commit/e4331c4a50d00ef64ea3c6cc924d9b3cda293260
[`ee1e437`]: https://github.com/magma-Devs/smart-router/commit/ee1e437e663fca716da7abe7860dd138b007bb76

## v1.5.0 — 2026-09-03

### Highlights

Release v1.5.0 introduces a two-tier caching architecture, allowing operators to configure a read-only secondary cache with exact-key backfill alongside the primary tier. To support distributed deployments, this release adds a RESP-compatible cache backend for Redis or Valkey, accompanied by outcome-aware metrics to monitor hit rates across both cache tiers. Secondary cache reads are strictly isolated by a foreign-reply sanitizer that allowlists transport headers and drops foreign chain state, such as `LatestBlock` data, preventing external state from leaking into the local router. The cache protocol now persists entry kinds like `IsNodeError` to accurately return upstream faults, and the router will issue a warning rather than aborting if it detects a dangling secondary cache configuration. Finally, WebSocket subscription tracking is corrected to key active subscriptions by their specific RPC method rather than just their parameters, preventing state collisions across identical parameter sets.

### Changes

#### New Features
- feat(cache): persist and return entry kind (IsNodeError) through the cache protocol ([#248]) [`e6a9aa1`]
- feat(performance): add read-only CacheReader seam and foreign-reply sanitizer ([#248]) [`e5315ed`]
- feat(rpcsmartrouter): two-tier cache lookup — read-only secondary with exact-key backfill ([#248]) [`55668a7`]
- feat(metrics): outcome-aware per-tier cache observability ([#248]) [`768882a`]
- feat(cache): RESP-compatible (Redis/Valkey) cache backend ([#261]) [`443fef5`]

#### Bug fixes
- fix(rpcsmartrouter): key a subscription by its method, not only its params (MAG-3378) ([#366]) [`bd64f59`]
- fix(secondary-cache): review corrections — exact-key validity, drop-all sanitize, populator-owned eligibility ([#248]) [`9483ed8`]
- refactor(cache): consolidate test helpers and improve secondary cache handling ([#248]) [`934237e`]
- fix(cache): commit the test helpers the cache suite is built against ([#248]) [`0cc19cd`]
- fix(secondary-cache): drop the foreign LatestBlock in the sanitizer ([#248]) [`6898b06`]
- fix(secondary-cache): record the tier outcome after the reply copy ([#248]) [`eefcced`]
- fix(secondary-cache): warn instead of aborting on dangling secondary config ([#248]) [`7bb4923`]
- fix(secondary-cache): allowlist transport headers instead of dropping all metadata ([#248]) [`d8f50a9`]
- fix(secondary-cache): stop foreign chain state reaching the router past the sanitizer ([#248]) [`6ee7cde`]
- fix(secondary-cache): clamp the backfill validity-floor lift to the local gated tip ([#248]) [`b694e9f`]

#### Documentation updates
- docs: add secondary cache backend design (PRD: Secondary Cache Backend) ([#248]) [`68021e8`]
- docs(cache): customer-facing secondary cache overview ([#248]) [`35030b1`]
- docs(secondary-cache): retire references to the deleted design doc ([#248]) [`5e81083`]
- docs(secondary-cache): enhance manual demo walkthrough and clarify flow steps ([#248]) [`0d6468d`]
- docs(secondary-cache): update demo instructions for block serving and cache recovery ([#248]) [`ffae317`]
- docs(secondary-cache): align the overview with the review corrections ([#248]) [`a0aaddb`]
- docs(secondary-cache): correct the tier-symmetry and scope claims ([#248]) [`69df6b4`]

#### Other work
- removed design doc ([#248]) [`f599345`]

[#248]: https://github.com/magma-Devs/smart-router/pull/248
[#261]: https://github.com/magma-Devs/smart-router/pull/261
[#366]: https://github.com/magma-Devs/smart-router/pull/366
[`0cc19cd`]: https://github.com/magma-Devs/smart-router/commit/0cc19cd403b2ef8edaec8602d93e665aa1c2c240
[`0d6468d`]: https://github.com/magma-Devs/smart-router/commit/0d6468dd4ae0ee67be8ca90109dc1321bd58934b
[`35030b1`]: https://github.com/magma-Devs/smart-router/commit/35030b130e4e718080f45393114dd380004d5181
[`443fef5`]: https://github.com/magma-Devs/smart-router/commit/443fef5bf9d30c918acf1de2a526ebf6955ea5b6
[`55668a7`]: https://github.com/magma-Devs/smart-router/commit/55668a72438deeba6f102f175df0e4a3992cb03f
[`5e81083`]: https://github.com/magma-Devs/smart-router/commit/5e81083766f5e3809262c3cd89155bd9fba0fabd
[`68021e8`]: https://github.com/magma-Devs/smart-router/commit/68021e81a55c3a3c8bc4d0993aad090ff3889b70
[`6898b06`]: https://github.com/magma-Devs/smart-router/commit/6898b0617e1338819fa898af608ec382f707fcca
[`69df6b4`]: https://github.com/magma-Devs/smart-router/commit/69df6b461c1592e6dab6e31be2bfcac607eed76d
[`6ee7cde`]: https://github.com/magma-Devs/smart-router/commit/6ee7cde0ffab0d65447b3e4044002b47063ba6a1
[`768882a`]: https://github.com/magma-Devs/smart-router/commit/768882a25579a7197c35ca18796991d662204617
[`7bb4923`]: https://github.com/magma-Devs/smart-router/commit/7bb492376b976dc1c46282796a942bc0a0524839
[`934237e`]: https://github.com/magma-Devs/smart-router/commit/934237e3c4d587cf6ef98a90f74d9f024a937ed2
[`9483ed8`]: https://github.com/magma-Devs/smart-router/commit/9483ed8d0d6220adf5fc425d92443111847ada76
[`a0aaddb`]: https://github.com/magma-Devs/smart-router/commit/a0aaddbeae10b1ed74b3a5eddc599a4e390cbe68
[`b694e9f`]: https://github.com/magma-Devs/smart-router/commit/b694e9f93d41dd3e5f6c4f82f802a666a9e4648c
[`bd64f59`]: https://github.com/magma-Devs/smart-router/commit/bd64f59b504fbf97833cd2763ab4757b0bfe2e00
[`d8f50a9`]: https://github.com/magma-Devs/smart-router/commit/d8f50a9e5fe1c99055bf5eeedd4f10b8cf7a1bf9
[`e5315ed`]: https://github.com/magma-Devs/smart-router/commit/e5315ed97c3f7a10fc065f8c2793515ed7669734
[`e6a9aa1`]: https://github.com/magma-Devs/smart-router/commit/e6a9aa1475b5764c74fda68bacee91ff892626f5
[`eefcced`]: https://github.com/magma-Devs/smart-router/commit/eefccede6d190a141986cf6f5231aee9c22e3631
[`f599345`]: https://github.com/magma-Devs/smart-router/commit/f59934531c5face2c4a98bee902c18354b735c89
[`ffae317`]: https://github.com/magma-Devs/smart-router/commit/ffae3173cf1bb9db16a960a5127b5351fc0031e2

## v1.4.1 — 2026-09-02

### Highlights

Release v1.4.1 introduces new upstream routing controls, adding a best-score provider selection mode and `--qos-selection-priority` weight presets to tune how traffic is distributed. Observability is expanded to diagnose routing decisions; `INFO` logs now explicitly report why specific providers are blocked or excluded, which node served a given relay, and why a pairing pool is empty. For complex deployments, node URLs can now declare standalone add-ons, ensuring base-collection traffic is kept off specialized endpoints while allowing the router to admit a provider per collection at boot. WebSocket subscription lifecycles are now strictly managed; the router unsubscribes using the exact method the client called, correctly names subscription pushes after their payload, and actively tells the upstream node to stop pushing data when a client disconnects. Finally, this release secures operational outputs by redacting node-url credentials and header values from all logs, bounds gRPC reflection with `reflection-timeout`, and prevents whole-body null replies from crashing the router process.

### Changes

#### New Features
- feat(skills): add the can-i-merge ship-check skill (MAG-3110) ([#334]) [`ab640f5`]
- feat(observability): surface routing exclusion reasons at INFO ([#335]) [`0be8ce8`]
- feat(provideroptimizer): add best-score provider selection mode ([#262]) [`2f36ffe`]
- feat(provideroptimizer): add --qos-selection-priority weight presets ([#262]) [`4c3a5a6`]
- feat(observability): record and surface why a provider is blocked (MAG-2599) ([#336]) [`563161d`]
- feat(config): let a node url declare that its add-ons stand alone (MAG-3296) ([#345]) [`610cd1f`]
- feat(chainlib): admit a provider per collection at boot (MAG-3326) ([#358]) [`477859f`]
- feat(observability): say who served the relay and why it stopped (MAG-3331) ([#362]) [`1563c01`]
- feat(observability): report the pairing inventory and why the pool is empty (MAG-3331) ([#351]) [`3975c5a`]

#### Bug fixes
- fix(skills): restore the HEAD-prefix strip in the gate 5 caller scan (MAG-3110) ([#334]) [`980af8a`]
- fix(skills): escape the table pipe, note that the gate 5 helper needs re-pasting (MAG-3110) ([#334]) [`0b60f8b`]
- fix(observability): make the promoted lines carry their answer ([#335]) [`2a01cd8`]
- fix(metrics): report the providers that are actually blocked ([#332]) [`d395ec2`]
- refactor(provideroptimizer): rename WeightedSelector to ProviderSelector ([#262]) [`38543be`]
- refactor(provideroptimizer): rename the selector to UpstreamSelector ([#262]) [`35b39f1`]
- fix(rpcsmartrouter): finish the ChooseUpstream rename in the MAG-2156 test ([#262]) [`d5fe0b1`]
- fix(provideroptimizer): make the Best-mode tie-break deterministic ([#262]) [`e054e91`]
- fix(provideroptimizer): keep Best deterministic when every score is zero ([#262]) [`4fe83e1`]
- fix(rpcsmartrouter): normalize the selection weights before the selector sees them ([#262]) [`91fa76f`]
- fix(observability): Reported must mean actually reported, not requested (MAG-2599) ([#336]) [`9c42bf9`]
- fix(lavasession): keep the block record in step with both blocked stores (MAG-2599) ([#336]) [`6ce74b2`]
- fix(lavasession): announce every block that ends, not only the last one ([#336]) [`9068e1c`]
- fix(lavasession): keep the record true on repeat blocks, backups and carry-over ([#336]) [`53b0938`]
- refactor: the binary's home directory is ~/.smart-router, not ~/.lava ([#342]) [`bf61811`]
- fix(chainlib): probe the head with the collection a node serves (MAG-3296) ([#345]) [`fadbefd`]
- fix(chainlib): let a verification borrow from its own collection (MAG-3296) ([#345]) [`681c472`]
- fix(lavasession): keep base-collection traffic off a standalone-addons endpoint (MAG-3296) ([#345]) [`445e184`]
- fix(rpcsmartrouter): stop standalone-addons making an endpoint serve nothing ([#345]) [`263facb`]
- fix(security): redact node-url credentials before they leave the process ([#352]) [`bdaaf8d`]
- fix(security): withhold credential header values from logs ([#352]) [`b9fb24b`]
- fix(security): redact scheme-less node URLs ([#352]) [`4aecfc6`]
- fix(ci): restore PR gate until chart 6 migration ([#356]) [`a34d51d`]
- fix(rpcsmartrouter): unsubscribe with the method the client called (MAG-3297) ([#344]) [`7ae1f10`]
- fix(rpcsmartrouter): guard the synthesised api name, and test what goes upstream ([#344]) [`b7943bd`]
- fix(chainlib): bound gRPC reflection with the configured reflection-timeout ([#363]) [`9029c01`]
- fix(rpcsmartrouter): relay subscription pushes named after their payload (MAG-3345) ([#360]) [`f431d4f`]
- fix(ci): complete chart 6 PR gate migration ([#364]) [`74469a7`]
- fix(lavasession): make the epoch's probe branch reachable again (MAG-3190) ([#348]) [`3619691`]
- fix(ws): tell the node to stop pushing when a client disconnects ([#365]) [`46b0d78`]
- fix(chainlib): stop a whole-body null reply from ending the router process (MAG-3077) ([#333]) [`28a838d`]

#### Documentation updates
- docs(changelog): rewrite the v1.4.0 highlights ([#329]) [`a37ce92`]
- docs(cross-validation): state that a cap bounds caller strictness (MAG-3035) ([#331]) [`0659251`]
- docs(rpcsmartrouter): reattach the routerConfigOptimizerWeights doc comment ([#262]) [`3031370`]

#### Build process updates
- ci: the PR-gate DEV_MODE selector resolves the router pod label at runtime ([#347]) [`eb1c4ed`]
- ci: select router pods by app.smart-router-id, no old-key fallback ([#347]) [`8068928`]
- ci: the PR-gate targets the smart-router namespace, not lava-infra ([#347]) [`2b252df`]

[#262]: https://github.com/magma-Devs/smart-router/pull/262
[#329]: https://github.com/magma-Devs/smart-router/pull/329
[#331]: https://github.com/magma-Devs/smart-router/pull/331
[#332]: https://github.com/magma-Devs/smart-router/pull/332
[#333]: https://github.com/magma-Devs/smart-router/pull/333
[#334]: https://github.com/magma-Devs/smart-router/pull/334
[#335]: https://github.com/magma-Devs/smart-router/pull/335
[#336]: https://github.com/magma-Devs/smart-router/pull/336
[#342]: https://github.com/magma-Devs/smart-router/pull/342
[#344]: https://github.com/magma-Devs/smart-router/pull/344
[#345]: https://github.com/magma-Devs/smart-router/pull/345
[#347]: https://github.com/magma-Devs/smart-router/pull/347
[#348]: https://github.com/magma-Devs/smart-router/pull/348
[#351]: https://github.com/magma-Devs/smart-router/pull/351
[#352]: https://github.com/magma-Devs/smart-router/pull/352
[#356]: https://github.com/magma-Devs/smart-router/pull/356
[#358]: https://github.com/magma-Devs/smart-router/pull/358
[#360]: https://github.com/magma-Devs/smart-router/pull/360
[#362]: https://github.com/magma-Devs/smart-router/pull/362
[#363]: https://github.com/magma-Devs/smart-router/pull/363
[#364]: https://github.com/magma-Devs/smart-router/pull/364
[#365]: https://github.com/magma-Devs/smart-router/pull/365
[`0659251`]: https://github.com/magma-Devs/smart-router/commit/0659251cf5da1fec546e2f8bb18f1882f44c21ab
[`0b60f8b`]: https://github.com/magma-Devs/smart-router/commit/0b60f8bf472e6c9b14f41c5454f51080c08c5d71
[`0be8ce8`]: https://github.com/magma-Devs/smart-router/commit/0be8ce86dca698825088159baa302cd7b91939e7
[`1563c01`]: https://github.com/magma-Devs/smart-router/commit/1563c01aa7e4ea57d569af0ebe4a10c57d823a73
[`263facb`]: https://github.com/magma-Devs/smart-router/commit/263facbb74043ece89c990efbe3c2afdab9c9557
[`28a838d`]: https://github.com/magma-Devs/smart-router/commit/28a838dc7955c7be8dbdf8540e2b8fe282f1a504
[`2a01cd8`]: https://github.com/magma-Devs/smart-router/commit/2a01cd8d3e02678f6f44a04c6c0545240a98ef51
[`2b252df`]: https://github.com/magma-Devs/smart-router/commit/2b252dfc34748a51830c2a07220a8ab141d4481b
[`2f36ffe`]: https://github.com/magma-Devs/smart-router/commit/2f36ffe66de2627ef9b6a2031cfb7f65a1ebb8c0
[`3031370`]: https://github.com/magma-Devs/smart-router/commit/303137013beb401f9734b03684c2ebc4730bafb0
[`35b39f1`]: https://github.com/magma-Devs/smart-router/commit/35b39f13d6b6af2c5ba46489a3905cee3fd73659
[`3619691`]: https://github.com/magma-Devs/smart-router/commit/36196910aae9ae92c50631c67a4a25900f0f7b96
[`38543be`]: https://github.com/magma-Devs/smart-router/commit/38543bef05ab42d372721e13e504d3613106b5ac
[`3975c5a`]: https://github.com/magma-Devs/smart-router/commit/3975c5a220ce0f0b4c0f8d065126fda5d83a99c7
[`445e184`]: https://github.com/magma-Devs/smart-router/commit/445e184ef3d57d0ee57b4a99157cf9943110e6f2
[`46b0d78`]: https://github.com/magma-Devs/smart-router/commit/46b0d786139a8ff293ea5af356c04777bbb9079c
[`477859f`]: https://github.com/magma-Devs/smart-router/commit/477859fbffc47b0c10e419f9f0fecf55b7368396
[`4aecfc6`]: https://github.com/magma-Devs/smart-router/commit/4aecfc6bc85ddd4db9715625802872ba3173f539
[`4c3a5a6`]: https://github.com/magma-Devs/smart-router/commit/4c3a5a6428cfb92c677ea9b6f11ff40e4f93b60e
[`4fe83e1`]: https://github.com/magma-Devs/smart-router/commit/4fe83e1ef2a4b911fc59306acf514cabed4f91ee
[`53b0938`]: https://github.com/magma-Devs/smart-router/commit/53b0938d03a6b97e78d7b159db95db3ad9b5ea45
[`563161d`]: https://github.com/magma-Devs/smart-router/commit/563161db677b8e30ed9075d7cdcfa9b4cf2af6de
[`610cd1f`]: https://github.com/magma-Devs/smart-router/commit/610cd1f20ca6083bd58f2b7fa91c3a16fcd4f776
[`681c472`]: https://github.com/magma-Devs/smart-router/commit/681c472ddf809d87eeeaefcea77270aa6bc530b4
[`6ce74b2`]: https://github.com/magma-Devs/smart-router/commit/6ce74b28e7842636bf243881ff832c9a06dcc6d3
[`74469a7`]: https://github.com/magma-Devs/smart-router/commit/74469a717289624672a6a822dc75e7d27993d918
[`7ae1f10`]: https://github.com/magma-Devs/smart-router/commit/7ae1f100d05bebb8cc0d09ef801a1752d07363fd
[`8068928`]: https://github.com/magma-Devs/smart-router/commit/806892826d0bb0564694629211d41df6c16510a1
[`9029c01`]: https://github.com/magma-Devs/smart-router/commit/9029c0189da90dc32fee87a94cf1516069783e6e
[`9068e1c`]: https://github.com/magma-Devs/smart-router/commit/9068e1cd45eb55df64783a5a441d1a84ac8f1bc8
[`91fa76f`]: https://github.com/magma-Devs/smart-router/commit/91fa76fa12512ce1dfb3295d546a038c8384c20f
[`980af8a`]: https://github.com/magma-Devs/smart-router/commit/980af8aa4d75765b796a7ce5b8098a599c4f0387
[`9c42bf9`]: https://github.com/magma-Devs/smart-router/commit/9c42bf9670c4c09246d60cd1a855e271fcf61e2c
[`a34d51d`]: https://github.com/magma-Devs/smart-router/commit/a34d51da42e0068ed6a7740fddceef8a4de0243e
[`a37ce92`]: https://github.com/magma-Devs/smart-router/commit/a37ce925cd74598165e3892152152c80faa2c43e
[`ab640f5`]: https://github.com/magma-Devs/smart-router/commit/ab640f5e71ee6099d15ebc60a1a668c1179bc637
[`b7943bd`]: https://github.com/magma-Devs/smart-router/commit/b7943bd4550d3f90436344ca99a144b8cbf29e36
[`b9fb24b`]: https://github.com/magma-Devs/smart-router/commit/b9fb24bd25384e512be477d8ed6c8927016d8ab7
[`bdaaf8d`]: https://github.com/magma-Devs/smart-router/commit/bdaaf8d7cf15ea572b49c250426915bf01afaf29
[`bf61811`]: https://github.com/magma-Devs/smart-router/commit/bf618114905da76362be9e7e2657dccb2b2526bf
[`d395ec2`]: https://github.com/magma-Devs/smart-router/commit/d395ec2df9cfcd5c78ad2292580a8d31e39a1f00
[`d5fe0b1`]: https://github.com/magma-Devs/smart-router/commit/d5fe0b1f8ddd5c852ef2de60f35a96bce09b7cab
[`e054e91`]: https://github.com/magma-Devs/smart-router/commit/e054e9130708d8dc5c7f6176237db48f6248951c
[`eb1c4ed`]: https://github.com/magma-Devs/smart-router/commit/eb1c4ed94a0d54a802d78b4186d5588328b595e5
[`f431d4f`]: https://github.com/magma-Devs/smart-router/commit/f431d4f9b30ac231e3381ae86f137dfda6c56379
[`fadbefd`]: https://github.com/magma-Devs/smart-router/commit/fadbefd8c3c263de4d3975ae3a4bf9b06236eb33

## v1.4.0 — 2026-08-24

### Highlights

v1.4.0 is a stability and upstream-load release. The router now acts on what a rate-limited upstream tells it, polls customer nodes a fraction as often, serves gRPC server-streaming end to end, and survives several boot and config conditions that used to take a pod down. 103 commits across 45 pull requests.

**Upgrade notes — read before rolling out**

- **`--chain-tracker-polling-multiplier` is removed** ([#309]). It has been a no-op since the global chain tracker went away; the router now rejects it at startup with `unknown flag`. Remove it from hand-rolled launch args (systemd units, compose files, scripts). Helm users are covered by chart 5.19.0 or later, which no longer renders it. The live replacements are `--chain-tracker-poll-divisor` and `--enable-fork-detection`.
- **Two providers sharing one name refuse to boot** ([#275]). A provider's `name` is its routing identity, so two nodes sharing one on the same chain and api-interface collapsed into a single entry and served at half capacity. The router now exits with a message naming every collision; `smartrouter health` still loads such a config and warns. Reusing a name across chains stays legal.
- **Block-hash polling (fork detection) is off by default** ([#307]). It was the tracker's largest source of upstream requests, and nothing in the router consumed its result. `--enable-fork-detection` turns it back on. `/debug/endpoint-state` reports the live state as `HashPolling`, distinguishing `off-operator-choice` from `off-spec-no-block-by-num`.
- **Internal-path routing** ([#297]). On chains whose spec declares `internal-path` collections (AVAX / AVALANCHE C, P and X chains, MONERO, TON v2/v3, STRK versioned RPC), a relay now dials the node-url that serves the api's path instead of whichever endpoint selection picked. A url that already ends in the path is that path's endpoint. Chains with no internal paths are untouched.
- **`lava-select-provider` error sentinels split** ([#286]). `SelectedProviderUnavailableError` now reads "…is not a valid provider for this request"; the already-failed case is `SelectedProviderAlreadyFailedError`. Anything matching the old sentinel text needs updating. The client-facing descriptions are unchanged.
- **A per-node-url `timeout:` on a gRPC node is now honoured** ([#293]); it previously read as zero on the gRPC provider path.

**Rate limits: the router backs off when told to** ([#313], [#314], [#316], [#317], [#318], [#319], [#320], [#321], [#325])

Until now the router parsed `Retry-After` and then discarded it: a 429 counted as an availability failure, demoted providers that were merely busy, and was re-asked at the same cadence — often by every pod at once. This release adds a shared, tiered hold-off registry (`protocol/holdoff`, documented in `docs/RATE-LIMIT-HOLDOFF.md`) and wires every upstream-facing path into it.

- A 429 holds off the URL that returned it, with the upstream's `Retry-After` as the floor (otherwise 30s doubling per strike, capped at 30m, plus up to 20% jitter, never more than 1h). Two held-off URLs of one provider escalate to a provider-wide hold-off, because vendor caps are account-wide. Any answered request clears it.
- Rate limits are recognised on every transport: HTTP status, rate-limit texts inside a 2xx body, WebSocket upgrade rejections, and gRPC (`RESOURCE_EXHAUSTED` backed by a pushback delay, or the known rate-limit texts a vendor's HTTP edge leaves inside `Unavailable`).
- A rate-limited relay is neither a failure nor a success: no QoS sample, no health verdict, and selection prefers providers that are not held off. Spec re-verification treats a 429 as inconclusive instead of a demotion, and `Validate` ends its three-attempt retry burst on the first 429.
- Stateful relays and batches retry on a rate limit — the upstream refused before executing anything — and a chain whose every attempt was refused answers 503 instead of 500. `Retry-After` is never surfaced to the client.
- The chain tracker floors its poll backoff with `Retry-After`; WebSocket subscription reconnects and gRPC streaming selection skip held-off endpoints.
- New metrics: `smartrouter_rate_limit_holdoffs_total{provider, event="recorded|escalated|cleared"}` and `smartrouter_rate_limit_holdoff_seconds{provider}`.

**Tracker load on customer nodes**

- `--enable-fork-detection` (default off) removes the block-hash request from every tracker tick: 87.6 → 7.3 requests/min per endpoint measured on a 15s chain, 65–82% fewer on EVM chains ([#307]).
- `--chain-tracker-poll-divisor` makes the per-endpoint poll cadence configurable as a ratio of block time, `avgBlockTime/divisor`, range `[0.25, 8]`, default `2` (unchanged). At `0.25` the tracker polls once per four block times. The router warns once per chain at startup when the chosen cadence combined with the traffic gate's skip budget could outrun the staleness window ([#308], [#323]).
- Fleet tracker gate: with `--shared-state` and `--cache-be`, every successful poll is published to the cache backend, and a pod skips its own poll when a peer polled the endpoint within the freshness window, adopting the peer's block as a `peer` tip source. Fleet-wide this converges to about one real poll per interval; each pod still polls locally every fifth tick, so pod-local faults stay detectable. `rpc_endpoint_tracker_gate_skips_total{source="relay"|"peer"}` shows it working ([#322]).
- `rpc_endpoint_tracker_requests_total{kind="latest_block"|"block_hash"}` counts what the tracker actually sends ([#307]).

**gRPC**

- Server-streaming methods are served end to end. Streaming is decided from the spec's `SUBSCRIBE` directive rather than a reflection lookup, a shared upstream stream survives the first client's disconnect, and a joining client gets its own subscription id ([#292]).
- The gRPC connector has a coherent lifecycle: no nil-connector panic after `Close`, no per-relay teardown, a failed initialisation is retried instead of poisoning the endpoint, and pool capacity is per instance rather than a racy process-wide global ([#289], [#294]).
- gRPC status errors carry their real code, so `INVALID_ARGUMENT` and `NOT_FOUND` replies are no longer recorded (and cached) as successes, and a relay the router itself cancelled is no longer booked against endpoint health with a latency sample that was never taken ([#288]).
- A reconnect no longer tears down its own subscription and double-decrements the subscription count ([#290]).
- Descriptor lookups run on grpc-config's `reflection-timeout`, rooted at the connection's lifetime, and connections are prewarmed before the endpoint is published — cross-validation over gRPC can reach quorum against a slow-reflection endpoint ([#300]). `descriptor-source: file|hybrid` with `descriptor-set-path` is consulted on every request path, so chains whose nodes serve no reflection can boot ([#293]).
- `grpcs://` dial addresses are normalised on the pool-refill path, which previously never grew the pool ([#295]). Block extraction is capped at 32 MB on both transports, above any legal block ([#303]).

**Boot and configuration**

- The router boots on any usable provider instead of exiting when every primary fails verification: healthy backups serve (degraded), and an all-dark chain boots, returns 5xx, and retries from about 2s. The new gauge `smartrouter_endpoint_serving_tier` (2 = primaries, 1 = backups only, 0 = dark) replaces the crash as the signal to alert on ([#265]).
- `smartrouter /abs/path/config.yml` works: an argument that names a path is resolved as a path, and a bare name still searches `.`, `./config` and `~/.lava` ([#298]).
- A self-contradictory cross-validation policy is rejected before any provider is dialed rather than one line after `RPCSmartRouter Listening` ([#327]), and a `lava-cross-validation-max-participants` header above 50 no longer ends the process — it is refused against the live endpoint count ([#326]).
- `skip-verifications` actually skips: it still fired the latest-block probe on a skipped verification's behalf, which demoted providers on a 429. `skip-verifications: ["*"]` skips everything for one node-url, and `--skip-all-verifications` does so process-wide — the flag is for getting a router up now, the wildcard for anything ongoing ([#296]).
- The blocked-provider list is released only after primary and backup are both exhausted, so "every primary is blocked" serves the backup tier instead of a just-blocked primary ([#328]). `lava-select-provider` matches case-insensitively and returns the canonical name ([#285]).

**REST routing and metric cardinality**

- REST api matching ignores a trailing slash on either side and picks the most specific api when several match a path. 43% of live TEZOS traffic was falling through to a synthetic `Default-*` api at a flat 20 CU with block parsing pinned to latest ([#312], [#315]).
- Unmatched `Default-*` method labels fold concrete ids to a shape (`/blocks/{}/header`) and are capped at 32 per spec, with `smartrouter_default_method_overflow_total{spec}` when the cap binds. The `method` label that had grown to 46k values is bounded ([#269]).

**Operator visibility**

- `GET /debug/cross-validation-events` is a per-request record of cross-validation dissent — reply-time outliers and straggler resolutions — with the `lava-guid`, provider, both hashes, and whether the row is the one that moved `smartrouter_cross_validation_mismatch_total`. Debug mode only (`--debug-address`), bounded ring of 4096 ([#284]).
- The cache write for `earliest`, `pending`, `safe` and `finalized` block tags is skipped instead of failing with a warning on every relay ([#291]).
- Go 1.26.6 clears six stdlib advisories; dependabot is exempt from the Jira gate and OpenTelemetry bumps move as one group ([#276], [#277]).

### Changes

#### ⚠ Breaking changes
- refactor!: remove the dead --chain-tracker-polling-multiplier flag ([#309]) [`e1d71b9`]

#### New Features
- feat(smart-router/debug): add GET /debug/cross-validation-events (MAG-2772) ([#284]) [`290555e`]
- feat(chaintracker): make fork detection opt-in behind a flag (MAG-2920) ([#307]) [`04a8139`]
- feat(smart-router): make the per-endpoint poll cadence configurable ([#308]) [`55f3294`]
- feat(smart-router): capture Retry-After from a rate-limited upstream ([#306]) [`1c2db0a`]
- feat(smart-router): add --skip-all-verifications, mirroring --skip-websocket-verification ([#296]) [`8261326`]
- feat(smart-router): shared tiered rate-limit hold-off registry ([#316]) [`9edd4a6`]
- feat(holdoff): add NewRegistryWithClock for deterministic consumer tests ([#316]) [`069ea42`]
- feat(holdoff): expose the process-wide Shared registry ([#316]) [`b84f30e`]
- feat(holdoff): provider-level ProviderReadyAt query for selection ([#316]) [`534962d`]
- feat(smart-router): recognize 429s on ws + gRPC, floor the tracker poll with Retry-After ([#318]) [`9e12e26`]
- feat(smart-router): expose rate-limit hold-off events as metrics ([#321]) [`50d3360`]
- feat(smart-router): allow a poll cadence slower than the chain's block time (MAG-2985) ([#323]) [`5d60293`]
- feat(smart-router): log the resolved poll cadence unconditionally (MAG-2985) ([#323]) [`5e3bb1e`]
- feat(smart-router): fleet tracker gate — share per-endpoint poll observations across pods (MAG-2981) ([#322]) [`95d26e5`]
- feat(smart-router): publish every first-hand endpoint observation to the fleet store (MAG-2981) ([#322]) [`8a0b6be`]
- feat(smart-router): serve gRPC server-streaming methods (MAG-2643) ([#292]) [`df08017`]

#### Bug fixes
- fix(metrics): move the otel log sink onto attribute.KeyValue ([#277]) [`433293e`]
- fix(smart-router): boot on any usable provider instead of exiting (MAG-2525) ([#265]) [`b16fd25`]
- fix(smart-router): keep subscription tiers in step with the live pairing (MAG-2525) ([#265]) [`6c6a0f5`]
- fix(smart-router): refuse to start when two providers share a name (MAG-2724) ([#275]) [`58be84d`]
- fix(lavasession): match lava-select-provider case-insensitively ([#285]) [`b63f66b`]
- fix(lavasession): resolve the pinned provider before consulting the ignored set ([#285]) [`7f0aede`]
- fix(rpcsmartrouter): score retryable node errors against availability (MAG-2156) ([#283]) [`341897e`]
- fix(rpcsmartrouter): carve rate limits out of availability scoring, test the gate (MAG-2156) ([#283]) [`0adbc7c`]
- fix(smart-router): stop gRPC reconnect from tearing down its own subscription ([#290]) [`c7f58ec`]
- fix(smart-router): make gRPC subscription cleanup idempotent and single-sited ([#290]) [`4910d8e`]
- fix(smart-router): make gRPC cleanup release resources, not just bookkeeping ([#290]) [`ec7c0a1`]
- fix(smart-router): classify gRPC status errors and cancellations correctly ([#288]) [`94c760c`]
- fix(smart-router): tighten gRPC cancellation guard and pin cross-transport reach ([#288]) [`92af4b0`]
- fix(smart-router): keep the rpc-error guard broad, classify gRPC InvalidArgument (MAG-2549) ([#288]) [`df0e8e3`]
- fix(smart-router): keep gRPC data-scope codes out of endpoint scoring (MAG-2549) ([#288]) [`eeddfc1`]
- fix(smart-router): guard gRPC connector against use after Close ([#289]) [`f5348da`]
- fix(smart-router): make gRPC connector teardown a lifetime, not a flag ([#289]) [`3db6209`]
- fix(smart-router): own the gRPC connector's context, not the first relay's ([#289]) [`04896aa`]
- fix(smart-router): retry a failed gRPC initialization instead of latching it ([#289]) [`083605d`]
- fix(smart-router): split the gRPC connector's lifetime from its dial deadline ([#289]) [`4127703`]
- fix(smart-router): skip the cache write for unresolved block tags (MAG-2842) ([#291]) [`b043ad1`]
- fix(smart-router): consult grpc-config's descriptor-source on every request path ([#293]) [`1f6c93e`]
- fix(smart-router): close the three gaps review found in descriptor-source wiring ([#293]) [`e9f7c66`]
- fix(smart-router): scope gRPC connector pool capacity per instance, and pin MAG-2538 parser isolation ([#294]) [`d03d1a4`]
- fix(smart-router): scope the health probe's ws gate to the endpoint (MAG-2333) ([#295]) [`54e828a`]
- fix(smart-router): normalize the dial address on every gRPC connection path (MAG-2333) ([#295]) [`54bcd90`]
- fix(smart-router): report a real latest block on passing health legs (MAG-2333) ([#295]) [`af87fcd`]
- fix(smart-router): stop backfilling a height onto failed health legs (MAG-2333) ([#295]) [`24e4606`]
- fix(smart-router): harden the Retry-After capture and cover its call sites ([#306]) [`117d8e9`]
- fix(smart-router): stop the relay timeout from bounding gRPC descriptor lookups ([#300]) [`2804602`]
- fix(smart-router): prewarm gRPC descriptors before an endpoint is published ([#300]) [`3dfabba`]
- refactor(lavasession): drop the unreachable gRPC compression parameter ([#311]) [`a2fc17e`]
- fix(chainlib): make skip-verifications actually skip, and add a skip-all wildcard ([#296]) [`ddb8052`]
- refactor!: remove the dead --chain-tracker-polling-multiplier flag ([#309]) [`e1d71b9`]
- fix(smart-router): dial the upstream that serves the api's internal path ([#297]) [`a7c7811`]
- fix(smart-router): match the internal path exactly, and give probes their own sentinel ([#297]) [`444be5e`]
- fix(smart-router): don't append a collection LABEL to a url, and don't emit a url twice ([#297]) [`e3bb5f2`]
- fix(smart-router): a url that already ends in the path is that path's endpoint ([#297]) [`dbe4066`]
- fix(smart-router): generate a path only on the transport that serves it ([#297]) [`ca7f24e`]
- fix(lavasession): split the two lava-select-provider failures apart ([#286]) [`2debe75`]
- fix(lavasession): keep the unavailable-provider message true for every cause ([#286]) [`de5cec0`]
- fix(chainlib): treat a trailing slash as optional when matching REST apis ([#312]) [`1d26b2c`]
- fix(chainlib): pick the most specific api when several match a REST path ([#312]) [`0d822a0`]
- refactor(chainlib): require a precompiled REST matcher, and correct the tie-break note ([#312]) [`74e0007`]
- fix(smart-router): cap response size on the gRPC block-extraction path (MAG-2557) ([#303]) [`8b078a8`]
- fix(smart-router): raise the gRPC block-extraction cap above the block ceiling ([#303]) [`c5605b8`]
- fix(smart-router): one block-extraction cap, sized above every legal block ([#303]) [`f5fc1b0`]
- fix(smart-router): keep typed 429 errors readable through every wrap ([#313]) [`55754d7`]
- fix(smart-router): resolve a config argument that is a path as a path ([#298]) [`2932340`]
- fix(smart-router): restore the fmt import and split path intent from name lookup ([#298]) [`077f9bf`]
- fix(smart-router): keep the search paths for relative config paths ([#298]) [`64e32fe`]
- fix(smart-router): mirror viper's suffix order and report the search that ran ([#298]) [`6e3360b`]
- fix(metrics): bound the method label for unmatched (Default-*) apis ([#269]) [`52f3f18`]
- fix(metrics): collapse concrete ids in unmatched paths to a shape ([#269]) [`e44526f`]
- fix(metrics): route the straggler metric through the method-label funnel ([#269]) [`5509480`]
- fix(metrics): raise minOpaqueIDLen to 43 so route segments never collapse ([#269]) [`8f0f762`]
- fix(smart-router): a rate-limited re-verify is inconclusive, and held off ([#316]) [`737454f`]
- fix(smart-router): a rate-limited relay is neither failure nor success, and holds off ([#317]) [`49f3fdd`]
- fix(holdoff): enforce expiry and retry-after bounds ([#314]) [`ddd0245`]
- fix(smart-router): a rate-limited Validate attempt ends the retry burst ([#319]) [`fa3304d`]
- fix(smart-router): ws subscriptions hold off a rate-limited endpoint instead of scoring it ([#320]) [`21cc863`]
- fix(smart-router): validate the cross-validation config before the router boots (MAG-3022) ([#327]) [`153072c`]
- fix(smart-router): a cross-validation header can no longer stop the router ([#326]) [`62889e4`]
- fix(smart-router): borrow a peer poll observation only while the local poll is healthy (MAG-2981) ([#322]) [`3f128a0`]
- fix(smart-router): bound the fleet gate's cache read to its own cadence, and report its failures (MAG-2981) ([#322]) [`5a5e2b6`]
- fix(smart-router): surface an out-of-date cache backend in the gate error counter (MAG-2981) ([#322]) [`90d16e1`]
- fix(smart-router): retry stateful and batch relays on a rate limit, answer 503 when fully capped ([#325]) [`cfb7ec1`]
- fix(smart-router): keep the rate-limit retry carve-out off the ticker hedge, stamp 503 on a copy ([#325]) [`3d7b79f`]
- refactor(chainlib): drop the provider-relay subscription plumbing (MAG-2643) ([#292]) [`45b4694`]
- fix(smart-router): send the initial request on an empty gRPC subscribe (MAG-2643) ([#292]) [`e7befa7`]
- fix(smart-router): read the SUBSCRIBE directive, not category.subscription (MAG-2643) ([#292]) [`c663849`]
- fix(scripts): make the Sui pre-setup actually boot the router ([#292]) [`fea7af2`]
- fix(smart-router): make the gRPC rate limiter goroutine-safe (MAG-2643) ([#292]) [`d3c6695`]
- fix(smart-router): close three teardown races in the gRPC manager (MAG-2643) ([#292]) [`9ffd186`]
- fix(smart-router): keep transport-owned headers off gRPC streams (MAG-2643) ([#292]) [`226ec20`]
- fix(lavasession): release the blocked provider list only after backup fails ([#328]) [`5f38402`]
- fix(lavasession): do not release the blocked list a second time in one relay ([#328]) [`dd857f8`]

#### Documentation updates
- docs(smart-router): fix stale and orphaned comments from the MAG-2525 diff ([#265]) [`4ad6411`]
- docs(metrics): catalog the rate-limit hold-off pair in METRICS.md ([#321]) [`d614bc4`]
- docs(holdoff): mark the tracker and ws/gRPC consumer rows live ([#324]) [`d612cdc`]
- docs(metrics): correct the gate-errors attribution table (MAG-2981) ([#322]) [`498c298`]
- docs(scripts): correct the Sui cross-validation section ([#292]) [`b8197dc`]

#### Build process updates
- ci: exempt dependabot from the Jira gate and group the otel bumps ([#276]) [`4b94712`]
- build: move the go directive to 1.26.6 to clear six stdlib advisories ([#276]) [`5515103`]
- ci: strip retired periodic-probe args in PR gate ([#266]) [`be5548d`]
- ci(pr-gate): strip --chain-tracker-polling-multiplier from live router args ([#309]) [`93f3156`]

#### Other work
- perf(chainlib): skip the slash-insensitive match when neither side has a slash ([#315]) [`09fa4d6`]

[#265]: https://github.com/magma-Devs/smart-router/pull/265
[#266]: https://github.com/magma-Devs/smart-router/pull/266
[#269]: https://github.com/magma-Devs/smart-router/pull/269
[#275]: https://github.com/magma-Devs/smart-router/pull/275
[#276]: https://github.com/magma-Devs/smart-router/pull/276
[#277]: https://github.com/magma-Devs/smart-router/pull/277
[#283]: https://github.com/magma-Devs/smart-router/pull/283
[#284]: https://github.com/magma-Devs/smart-router/pull/284
[#285]: https://github.com/magma-Devs/smart-router/pull/285
[#286]: https://github.com/magma-Devs/smart-router/pull/286
[#288]: https://github.com/magma-Devs/smart-router/pull/288
[#289]: https://github.com/magma-Devs/smart-router/pull/289
[#290]: https://github.com/magma-Devs/smart-router/pull/290
[#291]: https://github.com/magma-Devs/smart-router/pull/291
[#292]: https://github.com/magma-Devs/smart-router/pull/292
[#293]: https://github.com/magma-Devs/smart-router/pull/293
[#294]: https://github.com/magma-Devs/smart-router/pull/294
[#295]: https://github.com/magma-Devs/smart-router/pull/295
[#296]: https://github.com/magma-Devs/smart-router/pull/296
[#297]: https://github.com/magma-Devs/smart-router/pull/297
[#298]: https://github.com/magma-Devs/smart-router/pull/298
[#300]: https://github.com/magma-Devs/smart-router/pull/300
[#303]: https://github.com/magma-Devs/smart-router/pull/303
[#306]: https://github.com/magma-Devs/smart-router/pull/306
[#307]: https://github.com/magma-Devs/smart-router/pull/307
[#308]: https://github.com/magma-Devs/smart-router/pull/308
[#309]: https://github.com/magma-Devs/smart-router/pull/309
[#311]: https://github.com/magma-Devs/smart-router/pull/311
[#312]: https://github.com/magma-Devs/smart-router/pull/312
[#313]: https://github.com/magma-Devs/smart-router/pull/313
[#314]: https://github.com/magma-Devs/smart-router/pull/314
[#315]: https://github.com/magma-Devs/smart-router/pull/315
[#316]: https://github.com/magma-Devs/smart-router/pull/316
[#317]: https://github.com/magma-Devs/smart-router/pull/317
[#318]: https://github.com/magma-Devs/smart-router/pull/318
[#319]: https://github.com/magma-Devs/smart-router/pull/319
[#320]: https://github.com/magma-Devs/smart-router/pull/320
[#321]: https://github.com/magma-Devs/smart-router/pull/321
[#322]: https://github.com/magma-Devs/smart-router/pull/322
[#323]: https://github.com/magma-Devs/smart-router/pull/323
[#324]: https://github.com/magma-Devs/smart-router/pull/324
[#325]: https://github.com/magma-Devs/smart-router/pull/325
[#326]: https://github.com/magma-Devs/smart-router/pull/326
[#327]: https://github.com/magma-Devs/smart-router/pull/327
[#328]: https://github.com/magma-Devs/smart-router/pull/328
[`04896aa`]: https://github.com/magma-Devs/smart-router/commit/04896aa091f0d7c656fd6fe85f97c36af3ccba7e
[`04a8139`]: https://github.com/magma-Devs/smart-router/commit/04a8139b7d970e1e626fdbbccf273425866b8ae6
[`069ea42`]: https://github.com/magma-Devs/smart-router/commit/069ea42293c3388ea61706b0541dfe2398e7b1a2
[`077f9bf`]: https://github.com/magma-Devs/smart-router/commit/077f9bf25ad2263416a4df5eff0cf7c8b3554847
[`083605d`]: https://github.com/magma-Devs/smart-router/commit/083605d9125413c1cf11985073d913339046a4e7
[`09fa4d6`]: https://github.com/magma-Devs/smart-router/commit/09fa4d639a4961163138fcb47de58c16f6a6833a
[`0adbc7c`]: https://github.com/magma-Devs/smart-router/commit/0adbc7c8e38d50455541f7609e1db614ab10abc3
[`0d822a0`]: https://github.com/magma-Devs/smart-router/commit/0d822a0fa4553cf1e5be9a056bfe5a63bad42745
[`117d8e9`]: https://github.com/magma-Devs/smart-router/commit/117d8e9fe39c3a8f9fa18b5a0830f87e9e729c78
[`153072c`]: https://github.com/magma-Devs/smart-router/commit/153072c0131372c42a4d16b902a0a90d8b7477e6
[`1c2db0a`]: https://github.com/magma-Devs/smart-router/commit/1c2db0a6a1e3e6c9004359e0217ba85f68bed2be
[`1d26b2c`]: https://github.com/magma-Devs/smart-router/commit/1d26b2c1814cc4ea87c68b02c46a7ecaff080b85
[`1f6c93e`]: https://github.com/magma-Devs/smart-router/commit/1f6c93e723226a530c57fffd7f1afa4206d1705f
[`21cc863`]: https://github.com/magma-Devs/smart-router/commit/21cc8636be2385d46a65b074733667f3b0755da2
[`226ec20`]: https://github.com/magma-Devs/smart-router/commit/226ec20ceec16e9f8b239612859b202ad7f8aa28
[`24e4606`]: https://github.com/magma-Devs/smart-router/commit/24e4606754825403791c4d812da2abb89bf843d5
[`2804602`]: https://github.com/magma-Devs/smart-router/commit/28046026ecd2fa9ffbfec28ca40004d9faf8c46e
[`290555e`]: https://github.com/magma-Devs/smart-router/commit/290555e3b74838acc1324534aca2ac23b381a840
[`2932340`]: https://github.com/magma-Devs/smart-router/commit/2932340c06ddf337569bfe344b006e3e7688317a
[`2debe75`]: https://github.com/magma-Devs/smart-router/commit/2debe7533fd586b1da8ebf2a94e97edf68cdb3d5
[`341897e`]: https://github.com/magma-Devs/smart-router/commit/341897e2c3a0c1986059696c58a425f16ea90852
[`3d7b79f`]: https://github.com/magma-Devs/smart-router/commit/3d7b79f159f3dd287976a5f1277f7e5cf3ea004e
[`3db6209`]: https://github.com/magma-Devs/smart-router/commit/3db6209af77eece18fcbce820808a88699be022e
[`3dfabba`]: https://github.com/magma-Devs/smart-router/commit/3dfabba93fa7684f172619ed4514ade34d0f4bbf
[`3f128a0`]: https://github.com/magma-Devs/smart-router/commit/3f128a0f3a5b36fdcfad3325b17db12077568c31
[`4127703`]: https://github.com/magma-Devs/smart-router/commit/412770355ed27b36bcf19e9d783a52731aea3e12
[`433293e`]: https://github.com/magma-Devs/smart-router/commit/433293e963dd3be671a4bd871468e24e39ff7300
[`444be5e`]: https://github.com/magma-Devs/smart-router/commit/444be5e2d27a2b43c5907d76180e9f76af010711
[`45b4694`]: https://github.com/magma-Devs/smart-router/commit/45b46948bad134af4c54e79fedaac4a819c7b501
[`4910d8e`]: https://github.com/magma-Devs/smart-router/commit/4910d8e255dc1e575784653f413f2d2a94b17fff
[`498c298`]: https://github.com/magma-Devs/smart-router/commit/498c298cef25fa22a4a6e6dc5d361ea343f3bd84
[`49f3fdd`]: https://github.com/magma-Devs/smart-router/commit/49f3fddd7072e6e3cda1c3aa03d53d25242f7217
[`4ad6411`]: https://github.com/magma-Devs/smart-router/commit/4ad64114ba00454727c0b04ed99a815472ce5c3c
[`4b94712`]: https://github.com/magma-Devs/smart-router/commit/4b94712f586d6b0fde2ab92c5021110ef7f7d080
[`50d3360`]: https://github.com/magma-Devs/smart-router/commit/50d33601fde5eeeaa05a46b0079ee105489de92c
[`52f3f18`]: https://github.com/magma-Devs/smart-router/commit/52f3f1872f758d87077d8ad541a1258d3db29189
[`534962d`]: https://github.com/magma-Devs/smart-router/commit/534962d45294b83673fe9f2be6876a9dd84ffb64
[`54bcd90`]: https://github.com/magma-Devs/smart-router/commit/54bcd90059f75efe7ca409f379c71c675edee0f9
[`54e828a`]: https://github.com/magma-Devs/smart-router/commit/54e828ada5f8f35bcd4c9bceed143bfae3b5a04d
[`5509480`]: https://github.com/magma-Devs/smart-router/commit/5509480e2f22f31ea709b944040023f02bf3f808
[`5515103`]: https://github.com/magma-Devs/smart-router/commit/5515103c4192cb9f77249b3fb52b73f86588a2bc
[`55754d7`]: https://github.com/magma-Devs/smart-router/commit/55754d7ae1073aa116cc56d11470ad06b1ed3f2e
[`55f3294`]: https://github.com/magma-Devs/smart-router/commit/55f3294025688020b0acc40da96750824afbcaae
[`58be84d`]: https://github.com/magma-Devs/smart-router/commit/58be84d64d09f49193d81ba78cbcd057e0061150
[`5a5e2b6`]: https://github.com/magma-Devs/smart-router/commit/5a5e2b6d17d53bee92e31887338b74c09340072c
[`5d60293`]: https://github.com/magma-Devs/smart-router/commit/5d602938e6e2a098703976ed06649544c85573d9
[`5e3bb1e`]: https://github.com/magma-Devs/smart-router/commit/5e3bb1e3baba3df80f6d2eb47c433d657872bd1c
[`5f38402`]: https://github.com/magma-Devs/smart-router/commit/5f38402fce82ae50fe7767c19a1774eaeb707ad5
[`62889e4`]: https://github.com/magma-Devs/smart-router/commit/62889e467f59c95213bb98421d3a7673ab1a831e
[`64e32fe`]: https://github.com/magma-Devs/smart-router/commit/64e32fe241fe7545bb532b3f5b600ed44d1cf9a5
[`6c6a0f5`]: https://github.com/magma-Devs/smart-router/commit/6c6a0f5b5b87d7b4df5c67a696309e1d1d3dbc0e
[`6e3360b`]: https://github.com/magma-Devs/smart-router/commit/6e3360ba78fecaa74035e920875a1475bbc30113
[`737454f`]: https://github.com/magma-Devs/smart-router/commit/737454f6110de2a7fb6c6ed9b2d10dfa859a0050
[`74e0007`]: https://github.com/magma-Devs/smart-router/commit/74e00071af3b3b19bce69641c5b694417472490b
[`7f0aede`]: https://github.com/magma-Devs/smart-router/commit/7f0aedea612d0acd8b90dd0ac9ab343f10c7ae9b
[`8261326`]: https://github.com/magma-Devs/smart-router/commit/826132650bf81492dd39216fd988af0aa7d11b8f
[`8a0b6be`]: https://github.com/magma-Devs/smart-router/commit/8a0b6bee36ec54fd82a0c78ff67e6589a9255287
[`8b078a8`]: https://github.com/magma-Devs/smart-router/commit/8b078a8784e584ce48e5e297de06faf0a932cad0
[`8f0f762`]: https://github.com/magma-Devs/smart-router/commit/8f0f762f9a061632b4db1dfd069852116cfd594b
[`90d16e1`]: https://github.com/magma-Devs/smart-router/commit/90d16e18ee0951c07375748d630777a8dd7b1d00
[`92af4b0`]: https://github.com/magma-Devs/smart-router/commit/92af4b0204e97b19d916fd502b3ebb1f07fb6e8c
[`93f3156`]: https://github.com/magma-Devs/smart-router/commit/93f3156b1287285fef225657750c06a0982c46db
[`94c760c`]: https://github.com/magma-Devs/smart-router/commit/94c760cd0418bc24b067bfd97c1f464170c43d68
[`95d26e5`]: https://github.com/magma-Devs/smart-router/commit/95d26e54793fbe67141e43fbd71a0227efa34bfa
[`9e12e26`]: https://github.com/magma-Devs/smart-router/commit/9e12e26c2055e432b4aa957430d6975e8cba3168
[`9edd4a6`]: https://github.com/magma-Devs/smart-router/commit/9edd4a656c9ad6b12496e7d2df51a4827b47abe8
[`9ffd186`]: https://github.com/magma-Devs/smart-router/commit/9ffd1868b82cbbf31855dc83a1557f185cb6aa04
[`a2fc17e`]: https://github.com/magma-Devs/smart-router/commit/a2fc17ecd3fa7093a1aaa9c8800a488476a8e5cd
[`a7c7811`]: https://github.com/magma-Devs/smart-router/commit/a7c781195042213a0e767d1acb6cd599488c640b
[`af87fcd`]: https://github.com/magma-Devs/smart-router/commit/af87fcd9a93bd9f31944945830898a281c95d343
[`b043ad1`]: https://github.com/magma-Devs/smart-router/commit/b043ad1bd632c1f446b2410f6ef408667b513f3b
[`b16fd25`]: https://github.com/magma-Devs/smart-router/commit/b16fd251a07b57ee2c176cecbbb2baf5dee7bace
[`b63f66b`]: https://github.com/magma-Devs/smart-router/commit/b63f66bdef408ea48c25f6094d5654b937929f3b
[`b8197dc`]: https://github.com/magma-Devs/smart-router/commit/b8197dc800bfa8e422be52e4b8ecfb2b436c656a
[`b84f30e`]: https://github.com/magma-Devs/smart-router/commit/b84f30e93a24888242862708b92c9544c7d8754e
[`be5548d`]: https://github.com/magma-Devs/smart-router/commit/be5548d6fd18b0f652c36a4dbeda1668023c78c1
[`c5605b8`]: https://github.com/magma-Devs/smart-router/commit/c5605b877da597b9d080e2adea1cad314eb546ae
[`c663849`]: https://github.com/magma-Devs/smart-router/commit/c663849086377cc8ff1d41112475e9b630865e90
[`c7f58ec`]: https://github.com/magma-Devs/smart-router/commit/c7f58ec5f07018a4976093671fc2bb0cbf9f407d
[`ca7f24e`]: https://github.com/magma-Devs/smart-router/commit/ca7f24e0c5a4ae130653d7ae45256c2fe62642cb
[`cfb7ec1`]: https://github.com/magma-Devs/smart-router/commit/cfb7ec13533eca5e98d023548e5a555d4b13f117
[`d03d1a4`]: https://github.com/magma-Devs/smart-router/commit/d03d1a4859e948ff4890dffb55e77510b7344825
[`d3c6695`]: https://github.com/magma-Devs/smart-router/commit/d3c66952b80e67ac2cc8c86b8cec83cce4960016
[`d612cdc`]: https://github.com/magma-Devs/smart-router/commit/d612cdc6048c488cefb4b5e1fa35cedf82538e91
[`d614bc4`]: https://github.com/magma-Devs/smart-router/commit/d614bc4a95403d2ed12bdd33d1ad4c086e86fa86
[`dbe4066`]: https://github.com/magma-Devs/smart-router/commit/dbe40669e9ca4dd55ff53027bcd18ddb78468ae2
[`dd857f8`]: https://github.com/magma-Devs/smart-router/commit/dd857f8a1a0bbff8698b3c09aa8739ce083d9451
[`ddb8052`]: https://github.com/magma-Devs/smart-router/commit/ddb80521cf1023fb7808e3b543000f37e5feca6f
[`ddd0245`]: https://github.com/magma-Devs/smart-router/commit/ddd0245fff5ac493a2f7357a7116012a6119a7d2
[`de5cec0`]: https://github.com/magma-Devs/smart-router/commit/de5cec03f5b477ee1fbb6ec22828fe152e79b988
[`df08017`]: https://github.com/magma-Devs/smart-router/commit/df080170137018634a38a809bd4bcefeb77094a9
[`df0e8e3`]: https://github.com/magma-Devs/smart-router/commit/df0e8e3f914d7aa09398e851ac65b7147298ef1b
[`e1d71b9`]: https://github.com/magma-Devs/smart-router/commit/e1d71b9d514cd3da8303de2796be5372ff5c17d4
[`e3bb5f2`]: https://github.com/magma-Devs/smart-router/commit/e3bb5f242754eda56452e7775d92a921b89ba8ec
[`e44526f`]: https://github.com/magma-Devs/smart-router/commit/e44526f5d48f9101434494133c2d2caec9fdef82
[`e7befa7`]: https://github.com/magma-Devs/smart-router/commit/e7befa7d68e91ae4f49703dec0bb0355ea48be5e
[`e9f7c66`]: https://github.com/magma-Devs/smart-router/commit/e9f7c66d8e6c867811e011479808930949bea783
[`ec7c0a1`]: https://github.com/magma-Devs/smart-router/commit/ec7c0a155e2cb80a363f7bbffde2c76c7e6a4486
[`eeddfc1`]: https://github.com/magma-Devs/smart-router/commit/eeddfc1d8cbc4b71100513b119ca8c73bc5f1b80
[`f5348da`]: https://github.com/magma-Devs/smart-router/commit/f5348da2abdbaae03a19df12a691752e732488b9
[`f5fc1b0`]: https://github.com/magma-Devs/smart-router/commit/f5fc1b0aa881e57f6f2e6bfc7c4ac31504024310
[`fa3304d`]: https://github.com/magma-Devs/smart-router/commit/fa3304d0d51c5835bcb6b96f2bb95fe9be108d00
[`fea7af2`]: https://github.com/magma-Devs/smart-router/commit/fea7af2ca827c5e9309501f8c0de89c7479cb76f

## v1.3.2 — 2026-08-12

### Highlights

Smart Router v1.3.2 expands operator visibility by introducing two new endpoints to the debug HTTP server. To assist in diagnosing upstream routing decisions, SREs can query `GET /debug/provider-scores` to inspect current QoS metrics, which explicitly identifies any chains that have not yet generated scoring data. Operators can also manually trigger immediate state updates using `POST /debug/poll-now`, an endpoint designed with strict 504 timeout semantics that guarantees unwitnessed polls are never reported as completed. Finally, protocol routing behavior is corrected in the session layer by allowing a specification's `Content-Type` to override the direct-RPC default, ensuring payloads are formatted correctly for strict upstream nodes.

### Changes

#### New Features
- feat(smart-router/debug): add POST /debug/poll-now (MAG-2649) ([#258]) [`acbeb1d`]
- feat(smart-router/debug): add GET /debug/provider-scores (MAG-2707) ([#259]) [`6b45d72`]

#### Bug fixes
- fix(smart-router/debug): never report an unwitnessed poll as a completed one (MAG-2649 review) ([#258]) [`2161fd2`]
- fix(smart-router/debug): name the chains that produced no scores (MAG-2707 review) ([#259]) [`0d0c32a`]
- fix(lavasession): let a spec content-type override the direct-RPC default (MAG-2744) ([#268]) [`0a0d287`]

#### Documentation updates
- docs(smart-router/debug): correct /debug/poll-now's 504 semantics (MAG-2649 review) ([#258]) [`dcb916d`]

[#258]: https://github.com/magma-Devs/smart-router/pull/258
[#259]: https://github.com/magma-Devs/smart-router/pull/259
[#268]: https://github.com/magma-Devs/smart-router/pull/268
[`0a0d287`]: https://github.com/magma-Devs/smart-router/commit/0a0d28787d9b169e08aa419a3876afb5e0205e14
[`0d0c32a`]: https://github.com/magma-Devs/smart-router/commit/0d0c32a1a5c7f171e8cb14f04f0961b2b1064881
[`2161fd2`]: https://github.com/magma-Devs/smart-router/commit/2161fd2f2c1cf858ccabd4d34b6ea1169fbb6847
[`6b45d72`]: https://github.com/magma-Devs/smart-router/commit/6b45d72c0496ae570642f8c67352dde1ed784cc2
[`acbeb1d`]: https://github.com/magma-Devs/smart-router/commit/acbeb1d88579010227f92e41677ec20419641f2e
[`dcb916d`]: https://github.com/magma-Devs/smart-router/commit/dcb916d74f311f58209b1fa985065a61625be4f9

## v1.3.1 — 2026-08-06

### Highlights

Smart Router v1.3.1 introduces a head-only mode for the chain tracker, enabling support for chains that do not expose block-by-number queries while correctly handling absent parse directives. To improve failover accuracy and QoS scoring, the router now gates probe re-enables by replaying the specific failing relay and drops the finality distance calculation from the `EndpointLagThreshold`. Protocol routing receives targeted stability updates, ensuring that authentication headers are correctly forwarded during gRPC dials and that `nil` upstream subscriptions are safely rejected instead of triggering a panic. Finally, internal error handling is stabilized by nil-guarding all `LavaWrappedError` methods, alongside observability updates that add tracking for relay cancellations and remove unused write-only `EndpointMetrics` state to reduce overhead.

### Changes

#### New Features
- feat(chaintracker): head-only mode for chains with no block-by-number (MAG-2218) ([#245]) [`5eccf8e`]

#### Bug fixes
- fix(grpc): forward auth-headers on gRPC dials (MAG-2218) ([#244]) [`b834713`]
- fix(chaintracker): treat a nil parse directive as absent when selecting head-only ([#245]) [`265f0b5`]
- fix(relaycore): drop the finality distance from EndpointLagThreshold ([#246]) [`a48ea47`]
- fix(smart-router): gate probe re-enable on replaying the failing relay (MAG-2550) ([#247]) [`7d42b19`]
- fix(smart-router): bound the relay-probe gate and judge honestly (MAG-2550 review) ([#247]) [`e77029b`]
- fix(common): nil-guard every LavaWrappedError method that reads LavaErr ([#252]) [`ba45a3b`]
- fix(rpcsmartrouter): reject a nil upstream subscription instead of panicking (MAG-2685) ([#253]) [`cfb3254`]
- refactor(smart-router): remove dead code unreachable from all entry points (MAG-2690) ([#254]) [`79a5ce8`]
- refactor(smart-router): remove test-only-reachable dead code (MAG-2691) ([#254]) [`84bbbd2`]
- refactor(metrics): remove write-only EndpointMetrics tracking state (MAG-2691) ([#254]) [`0aa7e86`]
- refactor(smart-router): clean up leftovers from the dead-code sweep (MAG-2690) ([#257]) [`dcbd11a`]

#### Other work
- MAG-2667 require valid Jira ticket for pull requests ([#249]) [`864f6e3`]
- Enhance metrics and error handling for relay cancellations ([#252]) [`5982011`]

[#244]: https://github.com/magma-Devs/smart-router/pull/244
[#245]: https://github.com/magma-Devs/smart-router/pull/245
[#246]: https://github.com/magma-Devs/smart-router/pull/246
[#247]: https://github.com/magma-Devs/smart-router/pull/247
[#249]: https://github.com/magma-Devs/smart-router/pull/249
[#252]: https://github.com/magma-Devs/smart-router/pull/252
[#253]: https://github.com/magma-Devs/smart-router/pull/253
[#254]: https://github.com/magma-Devs/smart-router/pull/254
[#257]: https://github.com/magma-Devs/smart-router/pull/257
[`0aa7e86`]: https://github.com/magma-Devs/smart-router/commit/0aa7e864b8e3885a6d2bf4266174d4b2e199054a
[`265f0b5`]: https://github.com/magma-Devs/smart-router/commit/265f0b59a1c43861aa3fea17fb02129a3bad67cb
[`5982011`]: https://github.com/magma-Devs/smart-router/commit/59820119b1bc6a1e52708a3a4538e6000b704f01
[`5eccf8e`]: https://github.com/magma-Devs/smart-router/commit/5eccf8eba875cc7700fafdbb85b27e8446c5a6da
[`79a5ce8`]: https://github.com/magma-Devs/smart-router/commit/79a5ce8d3dda60dc5e87f1f544135ea41572cb56
[`7d42b19`]: https://github.com/magma-Devs/smart-router/commit/7d42b19b43c104ce2c3ce70e3bbdbfe31ca1a92b
[`84bbbd2`]: https://github.com/magma-Devs/smart-router/commit/84bbbd2f98674ee781c2902e374ecba3f79f2208
[`864f6e3`]: https://github.com/magma-Devs/smart-router/commit/864f6e3b2d87ea39ffa9ffd7d5f71440f87bebd6
[`a48ea47`]: https://github.com/magma-Devs/smart-router/commit/a48ea473bbace391c1bb44297e5ae2684da64adf
[`b834713`]: https://github.com/magma-Devs/smart-router/commit/b8347134f2ac7695e14372c5ffb216c47c78957f
[`ba45a3b`]: https://github.com/magma-Devs/smart-router/commit/ba45a3b67f2dd84c8397be48f7e68c8cf5dc2c4a
[`cfb3254`]: https://github.com/magma-Devs/smart-router/commit/cfb3254e03b425b57d4e0ed3e77b7e13de5cd882
[`dcbd11a`]: https://github.com/magma-Devs/smart-router/commit/dcbd11aeea8b786fc1b1e60fb56092d6a09fa732
[`e77029b`]: https://github.com/magma-Devs/smart-router/commit/e77029bcd324db3dd10d1cccaf14efbc73e347b2

## v1.3.0 — 2026-07-30

### Highlights

Smart Router v1.3.0 overhauls chain state consistency by replacing per-user block tracking with a block-monotonic, guarded chain tip that maintains cross-pod synchronization. This self-healing tip architecture is supported by routing adjustments that prevent providers from being demoted after a single failed cycle, alongside fixes that correctly route REST POST block polls to their specific method paths. For observability, the router now mirrors this guarded tip directly into the `smartrouter_latest_block` metric and prevents cardinality explosion by collapsing batch method labels into bounded signatures. Operators managing active deployments gain new administrative controls through the `/debug/reset-probe-backoff` and `/debug/reset-chaintracker-rows` endpoints to manually clear internal routing state. Additionally, a dedicated `/debug/time-warp` endpoint allows operators to manipulate ChainState TTL staleness, while asynchronous comparisons now correctly report cross-validation stragglers as pending rather than prematurely failing the request.

### Changes

#### New Features
- feat(smart-router/debug): add /debug/reset-probe-backoff + /debug/reset-chaintracker-rows (MAG-2395) ([#223]) [`210f5ad`]
- feat(metrics): collapse batch method labels into bounded signatures ([#242]) [`6fef8e0`]

#### Bug fixes
- fix(relaycore): single provider address on all-transport-errors failure result (MAG-2351) ([#213]) [`91aecab`]
- fix(relaycore): address review — minimize to header fix, drop over-reach (MAG-2351) ([#213]) [`e2c6902`]
- refactor(spec): remove 15 unused spec fields and their dead code ([#218]) [`e19a913`]
- fix(rpcsmartrouter): report CV stragglers as pending + compare late responses async (MAG-2187) ([#212]) [`816efce`]
- fix(smart-router/debug): review feedback on reset-chaintracker-rows (MAG-2395) ([#223]) [`499c728`]
- fix(rpcsmartrouter): wire /debug/time-warp into ChainState TTL/staleness (MAG-2307) ([#222]) [`c011a80`]
- fix(lavasession): give each router key its own unwanted set (MAG-2442) ([#221]) [`b73bd69`]
- fix(rpcsmartrouter): dedicated ChainState time-warp endpoint + real-clock timestamps (MAG-2307 review) ([#224]) [`b75d68b`]
- fix(rpcsmartrouter): address PR #224 review — distinct response field, reset-all test, doc note (MAG-2307) ([#224]) [`bf1edab`]
- fix(consistency): measure endpoints against the guarded chain tip; retire per-user seenBlock ([#225]) [`969c076`]
- fix(chainstate): address PR #225 review — reset-all clears the tip; docs + tests ([#225]) [`548c5fa`]
- refactor(endpointtip): block-monotonic per-endpoint tip with a staleness backstop ([#235]) [`ee734d5`]
- refactor(endpointtip): anchor freshness stamp forward; fix staleness-window docs ([#235]) [`aea96f5`]
- refactor(probing): derive liveness horizon via chainstate.StalenessWindow ([#235]) [`18dec04`]
- fix(shared-state): rebuild cross-pod consistency on the guarded chain tip (T10) ([#235]) [`901ac07`]
- refactor(shared-state): log adopt outcome so a rejected peer tip is visible ([#235]) [`d13f601`]
- fix(cache): floor the shared-state tip TTL at a hard minimum ([#235]) [`44e04e8`]
- refactor(chainstate): delete the bootstrap atomic; readers take the self-healing tip (T3) ([#233]) [`364a269`]
- fix(chainstate): clarify tip advancement logic in SetLatestBlock documentation ([#233]) [`ea05611`]
- fix(endpointstate): send REST POST block polls to the method path (MAG-2597) ([#236]) [`6bb6c73`]
- fix(endpointstate): honor CustomMessage path on REST non-GET, pin poll routing (MAG-2597) ([#236]) [`885af1c`]
- fix(rpcsmartrouter): keep ChainTrackers reconciled; don't demote on one bad cycle ([#237]) [`e10961f`]
- fix(metrics): mirror the guarded tip into smartrouter_latest_block on every poll observation ([#239]) [`075baef`]

#### Documentation updates
- docs(endpointtip): correct stale time-monotonic comments to block-monotonic (T4) ([#235]) [`f228207`]
- docs(rpcsmartrouter): fix the T4 doc the sweep missed; separate adopt outcomes ([#235]) [`5c8f443`]
- docs(endpointtip): document the one write that stores a hybrid tip triple ([#235]) [`16fc4d3`]
- docs(chainstate): retire stale bootstrap-atomic references after T3 (review follow-up) ([#233]) [`629f647`]

#### Build process updates
- ci: make public readiness smoke non-blocking in PR gate ([#227]) [`0c9f441`]

#### Other work
- fix MAG-2392 stale provider fallback ([#214]) [`c7e1022`]
- unit test ([#233]) [`a161ba5`]

[#212]: https://github.com/magma-Devs/smart-router/pull/212
[#213]: https://github.com/magma-Devs/smart-router/pull/213
[#214]: https://github.com/magma-Devs/smart-router/pull/214
[#218]: https://github.com/magma-Devs/smart-router/pull/218
[#221]: https://github.com/magma-Devs/smart-router/pull/221
[#222]: https://github.com/magma-Devs/smart-router/pull/222
[#223]: https://github.com/magma-Devs/smart-router/pull/223
[#224]: https://github.com/magma-Devs/smart-router/pull/224
[#225]: https://github.com/magma-Devs/smart-router/pull/225
[#227]: https://github.com/magma-Devs/smart-router/pull/227
[#233]: https://github.com/magma-Devs/smart-router/pull/233
[#235]: https://github.com/magma-Devs/smart-router/pull/235
[#236]: https://github.com/magma-Devs/smart-router/pull/236
[#237]: https://github.com/magma-Devs/smart-router/pull/237
[#239]: https://github.com/magma-Devs/smart-router/pull/239
[#242]: https://github.com/magma-Devs/smart-router/pull/242
[`075baef`]: https://github.com/magma-Devs/smart-router/commit/075baefce5c2f8465dc92b27c5aae92c059e6125
[`0c9f441`]: https://github.com/magma-Devs/smart-router/commit/0c9f441d45755aa5938a56d6ba03e6452b9b72ff
[`16fc4d3`]: https://github.com/magma-Devs/smart-router/commit/16fc4d31b909171ec37737037b9fd0901fcc9db8
[`18dec04`]: https://github.com/magma-Devs/smart-router/commit/18dec0449a17abb53c1c3a0668886bf37dea7f30
[`210f5ad`]: https://github.com/magma-Devs/smart-router/commit/210f5ad7d018a98e5bf3d0e750a3e3c615a57d03
[`364a269`]: https://github.com/magma-Devs/smart-router/commit/364a269e29b6469e2ce25098f3ee3b51311c4f2f
[`44e04e8`]: https://github.com/magma-Devs/smart-router/commit/44e04e819cb892423cac9f2e50ac14d1e13e7c97
[`499c728`]: https://github.com/magma-Devs/smart-router/commit/499c728f06e09886368ba05f636bf4fb6b9dca3b
[`548c5fa`]: https://github.com/magma-Devs/smart-router/commit/548c5fa6e432a11aec9fc2a1f8f91428bfe7a226
[`5c8f443`]: https://github.com/magma-Devs/smart-router/commit/5c8f44300f8b5bb94c48a5cbd646ba273ab743da
[`629f647`]: https://github.com/magma-Devs/smart-router/commit/629f647b7595e5bd1c54662b29dbbca44a279d79
[`6bb6c73`]: https://github.com/magma-Devs/smart-router/commit/6bb6c73bd217f0d13095ad9e3af83f5aa3dc9eec
[`6fef8e0`]: https://github.com/magma-Devs/smart-router/commit/6fef8e0bfa7211b01811be23e61eea78673c424b
[`816efce`]: https://github.com/magma-Devs/smart-router/commit/816efced02b365fef4abe5dfd618e04f9e477d15
[`885af1c`]: https://github.com/magma-Devs/smart-router/commit/885af1c6e26c881ab6f85e2ddbbce4220009b2e6
[`901ac07`]: https://github.com/magma-Devs/smart-router/commit/901ac078292766cc03a8e6b132738c4e5430b9fa
[`91aecab`]: https://github.com/magma-Devs/smart-router/commit/91aecab8a037991016c95c3d64ef252021617d39
[`969c076`]: https://github.com/magma-Devs/smart-router/commit/969c076fd876ce80cd0fb5040b523708083aa0b4
[`a161ba5`]: https://github.com/magma-Devs/smart-router/commit/a161ba501b6f5b5136b136cd577410f9b0ed8b8c
[`aea96f5`]: https://github.com/magma-Devs/smart-router/commit/aea96f55ec6417d5676b96e9adf0333b7379f8c4
[`b73bd69`]: https://github.com/magma-Devs/smart-router/commit/b73bd69d42a65d81b06696cb81e822cd2c2c8575
[`b75d68b`]: https://github.com/magma-Devs/smart-router/commit/b75d68b6801891d753e72b68ac840a726e68a348
[`bf1edab`]: https://github.com/magma-Devs/smart-router/commit/bf1edab363127e5f96ba65e92effd12bfe11fe7c
[`c011a80`]: https://github.com/magma-Devs/smart-router/commit/c011a8049aecefdc0b5acb1bd7b1f6eed0162632
[`c7e1022`]: https://github.com/magma-Devs/smart-router/commit/c7e10222a6c1540281643ac7940f097920bd9a89
[`d13f601`]: https://github.com/magma-Devs/smart-router/commit/d13f601ed6842a4e86ae37a84ae6f1cb9e9d8643
[`e10961f`]: https://github.com/magma-Devs/smart-router/commit/e10961f82c12ab746d3d1667d75e4bac7825ff42
[`e19a913`]: https://github.com/magma-Devs/smart-router/commit/e19a913387ff3d4a6c278480213c12e85dcd2468
[`e2c6902`]: https://github.com/magma-Devs/smart-router/commit/e2c690243fa8d31e2d9c0a0b31dffa33ec9c2265
[`ea05611`]: https://github.com/magma-Devs/smart-router/commit/ea05611f4a67373ef22a2eaaf63476bd66e773b7
[`ee734d5`]: https://github.com/magma-Devs/smart-router/commit/ee734d5da59e56e1e7c96fcc9a18d8f8aca28e73
[`f228207`]: https://github.com/magma-Devs/smart-router/commit/f2282072bd827af9b9b29e2d1d410709a42a116d

## v1.2.0 — 2026-07-14

### Highlights

Smart Router v1.2.0 introduces a major redesign to its ChainTracker and probing subsystems, shifting from isolated per-endpoint observations to a ChainState consensus model driven by a proactive prober. This architectural update is paired with routing fixes that actively starve dead providers from organic selection and ensure the endpoint tip store is properly cleared during state resets. For configuration management, the spec fetcher now downloads API specifications as a single compressed tarball, eliminating the requirement for operators to supply a GitHub token when accessing public repositories. Integrators serving browser-based clients can now use the newly added `--cors-expose-headers` flag to explicitly expose specific HTTP response headers through the gateway. Finally, the interactive setup wizard has been updated to perform OS-adaptive prerequisite checks before initiating the configuration flow.

### Changes

#### New Features
- feat(wizard): add OS-adaptive prerequisite check before the flow ([#194]) [`7f845c3`]
- feat(cors): add --cors-expose-headers to expose response headers to browsers ([#199]) [`cbbed33`]
- feat: ChainTracker & Probing redesign (MAG-2157): per-endpoint observations → ChainState consensus → proactive prober ([#143]) [`6a8ec51`]
- feat(specfetcher): fetch specs as one tarball, no GitHub token needed for public repos ([#211]) [`a60806f`]

#### Bug fixes
- fix(chaintracker-redesign): address code-review findings ([#209]) [`6c870c2`]
- fix(endpointstate): clear the endpointtip store on reset (10th review finding) ([#209]) [`d4018ab`]
- fix(rpcsmartrouter): close bootstrap-atomic bypass + prefer store over stale poll atomic ([#209]) [`a4816ac`]
- fix(provideroptimizer): starve dead providers from organic selection (MAG-2237) ([#210]) [`75e01c3`]

#### Documentation updates
- docs: dashboard v2 promoted to repo root (drop cd v2) ([#201]) [`2fbe813`]

#### Build process updates
- ci: add Helm compatibility validation to PR gate ([#202]) [`447ead6`]

[#143]: https://github.com/magma-Devs/smart-router/pull/143
[#194]: https://github.com/magma-Devs/smart-router/pull/194
[#199]: https://github.com/magma-Devs/smart-router/pull/199
[#201]: https://github.com/magma-Devs/smart-router/pull/201
[#202]: https://github.com/magma-Devs/smart-router/pull/202
[#209]: https://github.com/magma-Devs/smart-router/pull/209
[#210]: https://github.com/magma-Devs/smart-router/pull/210
[#211]: https://github.com/magma-Devs/smart-router/pull/211
[`2fbe813`]: https://github.com/magma-Devs/smart-router/commit/2fbe813c518cc0f8ae77a39ffe4d0f5d46fc25f0
[`447ead6`]: https://github.com/magma-Devs/smart-router/commit/447ead67cc4aea5a5229266150abacf2428f2ff7
[`6a8ec51`]: https://github.com/magma-Devs/smart-router/commit/6a8ec5197c571287319e02dc826cfa9f20073bdb
[`6c870c2`]: https://github.com/magma-Devs/smart-router/commit/6c870c223ac3a30ec5128c3bfe293dbb95814ac4
[`75e01c3`]: https://github.com/magma-Devs/smart-router/commit/75e01c3aef2be1b0b5c61586698bb2a163483e5a
[`7f845c3`]: https://github.com/magma-Devs/smart-router/commit/7f845c3187442ff7642d75c5d4c09c94182f3ef9
[`a4816ac`]: https://github.com/magma-Devs/smart-router/commit/a4816ac2d82028e641335ab1b8f357166b90a1e7
[`a60806f`]: https://github.com/magma-Devs/smart-router/commit/a60806f3821033e6acc0f308674e9b3f2902c892
[`cbbed33`]: https://github.com/magma-Devs/smart-router/commit/cbbed33952fb81abc8a13f95d3216b97e0117474
[`d4018ab`]: https://github.com/magma-Devs/smart-router/commit/d4018ab1f6342a9b76b861e63551f2538105db84

## v1.1.0 — 2026-07-02

### Highlights

Smart Router v1.1.0 introduces a breaking change to its wire contract by renaming all gRPC service names and telemetry prefixes to `smartrouter`, requiring operators to upgrade any unmodified Lava peers to maintain interoperability. For production orchestration, this release adds standard Kubernetes `/livez` and `/readyz` health probes alongside new diagnostic endpoints, such as `GET /debug/runtime-config`, to inspect the active configuration state. Operators can now manually clear error states and recover upstream connections using the newly introduced `/debug/reset-all` and `/debug/reset-endpoint-health` routes. Routing behavior receives critical fixes, ensuring the gateway correctly fails over from a pinned provider during retries and accepts WebSocket subscriptions even when parameters are omitted. Finally, the release artifacts now include signed SBOMs for supply chain verification, and the bundled configuration examples have been rewritten to demonstrate multi-source cross-validation across networks like Ethereum, Solana, and Bitcoin.

### Changes

#### ⚠ Breaking changes
- refactor: rebrand gRPC service names + telemetry to smartrouter ([#182]) [`711679f`]
  - the gRPC service name is a wire contract with upstream providers/cache; a renamed router no longer interops with unmodified Lava peers.

#### New Features
- feat(smart-router/debug): recover endpoint health in /debug/reset-all + add /debug/reset-endpoint-health ([#144]) [`e01b492`]
- feat(examples): multi-source CV examples + cross-validation doc ([#171]) [`69d3f44`]
- feat(examples): retarget example chains to ETH/SOL/BTC/Hyperliquid/Cosmos/Aptos, drop Lava endpoints ([#173]) [`5f72982`]
- feat(smart-router/debug): add GET /debug/runtime-config ([#139]) [`177b408`]
- feat(release): two-stage release flow — born prerelease, graduate to move :latest ([#180]) [`523b4ec`]
- feat(metrics): add /livez + /readyz k8s health probes ([#184]) [`249f35d`]
- feat(release): allow forcing changelog regen for a recreated tag ([#186]) [`1207705`]

#### Bug fixes
- fix(smart-router): fail over from a pinned provider on retry (MAG-2228) ([#170]) [`2f5a784`]
- fix(examples): allow plaintext gRPC for Polkachu Cosmos upstream ([#173]) [`cb5e7d8`]
- fix(examples): drop Polkachu's non-existent tendermint websocket leg ([#173]) [`9a0930b`]
- fix(chaintracker): guard nil oldBlockCallback in notUpdated (MAG-2219) ([#177]) [`ab65426`]
- fix(smart-router): accept WS subscriptions with omitted params (MAG-2246) ([#176]) [`7b7fe87`]
- fix(ci): pin govulncheck to repo-checkout: false ([#181]) [`2968fa5`]
- fix(ci): run govulncheck directly instead of via wrapper action ([#181]) [`f26c3be`]
- refactor: rebrand gRPC service names + telemetry to smartrouter ([#182]) [`711679f`]
- fix(release): ship SBOMs by scoping to binary artifacts + sign them ([#185]) [`2b7ccba`]

#### Documentation updates
- docs(license): fix inverted defined term for Enterprise uses ([#174]) [`c08200d`]
- docs(contributing): grant commercial relicensing rights on contributions ([#174]) [`86b2d82`]
- docs: fill empty contact placeholders ([#174]) [`5ceb840`]
- docs(contributing): drop empty "Join The Project Team" stub ([#174]) [`7bb078e`]
- docs(license): add SPDX LicenseRef identifier ([#174]) [`4b98860`]
- docs(license): split commercial terms into LICENSING.md so GitHub detects PolyForm ([#175]) [`bdc4864`]
- docs(readme): align messaging with docs site ([#178]) [`3725826`]
- docs(readme): add license note + update banner alt text ([#178]) [`374e4a3`]
- docs(readme): remove license note from top (keep alt text update) ([#178]) [`74d0ed7`]
- docs: add AI agent setup instructions ([#179]) [`c3456d8`]

#### Build process updates
- ci: move internal cluster host to a repo variable ([#174]) [`7b559d7`]

#### Other work
- Update README.md ([#183]) [`435614e`]

[#139]: https://github.com/magma-Devs/smart-router/pull/139
[#144]: https://github.com/magma-Devs/smart-router/pull/144
[#170]: https://github.com/magma-Devs/smart-router/pull/170
[#171]: https://github.com/magma-Devs/smart-router/pull/171
[#173]: https://github.com/magma-Devs/smart-router/pull/173
[#174]: https://github.com/magma-Devs/smart-router/pull/174
[#175]: https://github.com/magma-Devs/smart-router/pull/175
[#176]: https://github.com/magma-Devs/smart-router/pull/176
[#177]: https://github.com/magma-Devs/smart-router/pull/177
[#178]: https://github.com/magma-Devs/smart-router/pull/178
[#179]: https://github.com/magma-Devs/smart-router/pull/179
[#180]: https://github.com/magma-Devs/smart-router/pull/180
[#181]: https://github.com/magma-Devs/smart-router/pull/181
[#182]: https://github.com/magma-Devs/smart-router/pull/182
[#183]: https://github.com/magma-Devs/smart-router/pull/183
[#184]: https://github.com/magma-Devs/smart-router/pull/184
[#185]: https://github.com/magma-Devs/smart-router/pull/185
[#186]: https://github.com/magma-Devs/smart-router/pull/186
[`1207705`]: https://github.com/magma-Devs/smart-router/commit/1207705aa741cda9dc58d71e871f7630ac069bbb
[`177b408`]: https://github.com/magma-Devs/smart-router/commit/177b4084b7061deae6f079cee6dacdd7e872115d
[`249f35d`]: https://github.com/magma-Devs/smart-router/commit/249f35d18e115c04a4450ffae359998b83637da7
[`2968fa5`]: https://github.com/magma-Devs/smart-router/commit/2968fa517f727213066550195c2d439025850f1c
[`2b7ccba`]: https://github.com/magma-Devs/smart-router/commit/2b7ccba4f837bf8678b226a8afde1cc25e0061bc
[`2f5a784`]: https://github.com/magma-Devs/smart-router/commit/2f5a784451913a1e81a3901f9ff67178ba1bd8e9
[`3725826`]: https://github.com/magma-Devs/smart-router/commit/37258266959c17a267cb2f77aa3c359ac1f447c7
[`374e4a3`]: https://github.com/magma-Devs/smart-router/commit/374e4a329b52e197b61603d7bf723406d853fbb3
[`435614e`]: https://github.com/magma-Devs/smart-router/commit/435614e5f6a400850aa3b2792fd594e4400701b3
[`4b98860`]: https://github.com/magma-Devs/smart-router/commit/4b988603d247a528de983da9441db7fcf3d86190
[`523b4ec`]: https://github.com/magma-Devs/smart-router/commit/523b4ecdf5617ee3a7c6c00dc0a2568ffffa9bdc
[`5ceb840`]: https://github.com/magma-Devs/smart-router/commit/5ceb84053b48aea33b68992595ea9506d6cf695b
[`5f72982`]: https://github.com/magma-Devs/smart-router/commit/5f729827a5cb79c904f8d617023c8cc591d0f96b
[`69d3f44`]: https://github.com/magma-Devs/smart-router/commit/69d3f44c3b012997f6cc8bb5e0d97af5536e4d4c
[`711679f`]: https://github.com/magma-Devs/smart-router/commit/711679f7e78b0a0e90344247fe9b4e5da967151b
[`74d0ed7`]: https://github.com/magma-Devs/smart-router/commit/74d0ed7f11857ca56b61ede2752ae11aa6e2d605
[`7b559d7`]: https://github.com/magma-Devs/smart-router/commit/7b559d7317aaf57f1912ec1d3bd20c247563a2cb
[`7b7fe87`]: https://github.com/magma-Devs/smart-router/commit/7b7fe8778666508e93f444e6302913a18444bc7c
[`7bb078e`]: https://github.com/magma-Devs/smart-router/commit/7bb078e843b6f4c68bc7742fe72f35247d01f1a4
[`86b2d82`]: https://github.com/magma-Devs/smart-router/commit/86b2d82695fca23bffe1ce7c3693885c1ac45afc
[`9a0930b`]: https://github.com/magma-Devs/smart-router/commit/9a0930b5eddb4271a23b8c00d4da8156a63b917c
[`ab65426`]: https://github.com/magma-Devs/smart-router/commit/ab654266498e2b18e321f6babca2042bfd3418f9
[`bdc4864`]: https://github.com/magma-Devs/smart-router/commit/bdc4864b77548738e07e3cb0cac72434963366eb
[`c08200d`]: https://github.com/magma-Devs/smart-router/commit/c08200d94b80d02878aae0d4cceff6ae281614dd
[`c3456d8`]: https://github.com/magma-Devs/smart-router/commit/c3456d8a7cebda4dda4c3e29257e81ade952f50b
[`cb5e7d8`]: https://github.com/magma-Devs/smart-router/commit/cb5e7d8d09cecc391ce2b0d82d05791cad3e54af
[`e01b492`]: https://github.com/magma-Devs/smart-router/commit/e01b492b6d1bb5ec1f8d3d7e8d7f4b0b8132a2eb
[`f26c3be`]: https://github.com/magma-Devs/smart-router/commit/f26c3be7516751882b350789620f3fba9134b76a

## v1.0.5 — 2026-06-28

### Highlights

Smart Router v1.0.5 introduces an interactive configuration wizard to assist operators in generating upstream routing definitions and gateway settings. To support this setup process, the release now bundles a complete set of example configuration files for all supported chains. Once configured, integrators can validate their deployments using the new `smartrouter health` CLI command, which executes spec-driven diagnostic checks against the running instance. Finally, this release resolves a cross-origin request bug by ensuring the gateway correctly emits the `Access-Control-Allow-Headers: *` response header whenever the `cors-headers` configuration field is empty.

### Changes

#### New Features
- feat(health): add spec-driven `smartrouter health` CLI command ([#140]) [`5b5679b`]
- feat(wizard): interactive Go/Charm config wizard for smart-router ([#142]) [`7b71b38`]
- feat: add example configs for all bundled chains ([#160]) [`89cf8ff`]

#### Bug fixes
- fix(cors): emit Access-Control-Allow-Headers "*" when cors-headers is empty ([#145]) [`215c8f4`]
- fix: correct license typo ([#148]) [`1453612`]

#### Documentation updates
- docs(provider-optimizer): correct stale availability-cliff comments (0.90 -> 0.80) ([#141]) [`9774263`]
- docs(readme): align docker pull docs with public release ([#148]) [`e776280`]

#### Build process updates
- ci: trigger PR gate after approval ([#156]) [`ea5763d`]
- ci: run PR gate directly after approval ([#161]) [`4be0d2f`]
- ci: fix PR gate YAML indentation ([#162]) [`c8f0998`]
- ci: restore PR gate approval dispatcher ([#164]) [`21ecc36`]
- ci: strip legacy concurrent-providers arg in PR gate ([#166]) [`de80bed`]
- ci: fix concurrent-providers YAML indentation ([#167]) [`1f24ae4`]
- ci: strip legacy provider optimizer args in PR gate ([#168]) [`3875aab`]
- ci: fix legacy arg stripping in PR gate ([#169]) [`4eff13d`]

[#140]: https://github.com/magma-Devs/smart-router/pull/140
[#141]: https://github.com/magma-Devs/smart-router/pull/141
[#142]: https://github.com/magma-Devs/smart-router/pull/142
[#145]: https://github.com/magma-Devs/smart-router/pull/145
[#148]: https://github.com/magma-Devs/smart-router/pull/148
[#156]: https://github.com/magma-Devs/smart-router/pull/156
[#160]: https://github.com/magma-Devs/smart-router/pull/160
[#161]: https://github.com/magma-Devs/smart-router/pull/161
[#162]: https://github.com/magma-Devs/smart-router/pull/162
[#164]: https://github.com/magma-Devs/smart-router/pull/164
[#166]: https://github.com/magma-Devs/smart-router/pull/166
[#167]: https://github.com/magma-Devs/smart-router/pull/167
[#168]: https://github.com/magma-Devs/smart-router/pull/168
[#169]: https://github.com/magma-Devs/smart-router/pull/169
[`1453612`]: https://github.com/magma-Devs/smart-router/commit/1453612c7968ae3f4d38af82eb4b1f56bd0cc1c7
[`1f24ae4`]: https://github.com/magma-Devs/smart-router/commit/1f24ae46a7815d586d8c74330b54e9b6e7402a51
[`215c8f4`]: https://github.com/magma-Devs/smart-router/commit/215c8f4562da9e94b4fc9b1b65aa676e374c492f
[`21ecc36`]: https://github.com/magma-Devs/smart-router/commit/21ecc36d375752577b48af9d748126485672b688
[`3875aab`]: https://github.com/magma-Devs/smart-router/commit/3875aab79cf33072cc88eea6c93e2d9f338f039f
[`4be0d2f`]: https://github.com/magma-Devs/smart-router/commit/4be0d2f57e611923476f1c566b7e4fae42170b0d
[`4eff13d`]: https://github.com/magma-Devs/smart-router/commit/4eff13dfda00cc9082c29ebef3b58bce28f9fdcd
[`5b5679b`]: https://github.com/magma-Devs/smart-router/commit/5b5679b47b1fcd573aa300b7c6df53a97ed91d9e
[`7b71b38`]: https://github.com/magma-Devs/smart-router/commit/7b71b380c4f0a25d141166d1b87485d470bc7ba3
[`89cf8ff`]: https://github.com/magma-Devs/smart-router/commit/89cf8ff915b2ad2ea48dff78c19bc8169f61cc88
[`9774263`]: https://github.com/magma-Devs/smart-router/commit/97742634189805403c9afb8d20d2b617d7c35452
[`c8f0998`]: https://github.com/magma-Devs/smart-router/commit/c8f09986fba943f42afd7ec7e1a3d3648c4f2dab
[`de80bed`]: https://github.com/magma-Devs/smart-router/commit/de80beda8d537dd298103705323f4dc07b278332
[`e776280`]: https://github.com/magma-Devs/smart-router/commit/e7762808462fc549fd24d2942cdeaefe9d96614c
[`ea5763d`]: https://github.com/magma-Devs/smart-router/commit/ea5763d1bd06265a00fc33d9234c4e5bb97b0346

## v1.0.4 — 2026-06-22

### Highlights

Smart Router v1.0.4 introduces critical breaking changes to observability and configuration, requiring operators to update dashboards, alerts, and startup scripts before upgrading. All Prometheus metrics have been stripped of the legacy `lava` prefix, meaning any monitoring infrastructure referencing `lava_rpc*` or the specific `lava_errors_total` counter must be migrated to the new `smartrouter_*` and `rpc_*` namespaces, with errors now tracked under `smartrouter_errors_total`. Additionally, the default OpenTelemetry `service.name` has been changed from `lava-rpcsmartrouter` to `smartrouter`, which will break existing trace filtering and aggregation if not adjusted in collector configurations. Finally, the CLI flags used to tune upstream routing weights have been renamed; operators must replace all instances of `provider-optimizer-*` weight flags with their new `qos-*` equivalents to prevent unrecognized flag errors during startup.

### Changes

#### ⚠ Breaking changes
- refactor!: drop the lava prefix from smart-router metric names ([#138]) [`4e21206`]
  - All Prometheus metric names emitted by the smart router are renamed. Any dashboard, alerting rule, recording rule, or scrape relabeling that references the old `lava_rpc*` names must be updated to the new `smartrouter_*` / `rpc_*` names. The default OTel service.name also changes from "lava-rpcsmartrouter" to "smartrouter".
- refactor!: rename lava_errors_total -> smartrouter_errors_total ([#138]) [`bce3a24`]
  - The lava_errors_total Prometheus counter is renamed to smartrouter_errors_total. Dashboards/alerts referencing the old name must be updated.
- refactor(flags)!: rename provider-optimizer-* weight flags to qos-* ([#137]) [`abe524c`]

#### Bug fixes
- fix(ci): align dev-sim-prtests naming ([#130]) [`f60a314`]
- refactor!: drop the lava prefix from smart-router metric names ([#138]) [`4e21206`]
- refactor!: rename lava_errors_total -> smartrouter_errors_total ([#138]) [`bce3a24`]
- refactor(flags)!: rename provider-optimizer-* weight flags to qos-* ([#137]) [`abe524c`]

#### Documentation updates
- docs: fix stale lava_errors_* section header in METRICS.md ([#138]) [`028f9dc`]

[#130]: https://github.com/magma-Devs/smart-router/pull/130
[#137]: https://github.com/magma-Devs/smart-router/pull/137
[#138]: https://github.com/magma-Devs/smart-router/pull/138
[`028f9dc`]: https://github.com/magma-Devs/smart-router/commit/028f9dcc98de680e221808f47bcb8551823b1cbf
[`4e21206`]: https://github.com/magma-Devs/smart-router/commit/4e21206602b59004c675b776481038dea1295ce0
[`abe524c`]: https://github.com/magma-Devs/smart-router/commit/abe524c8ca9a2d75eb0e4a7b07272001fb4692c6
[`bce3a24`]: https://github.com/magma-Devs/smart-router/commit/bce3a249c195c9951172b32d098e3ffc4d26c6cf
[`f60a314`]: https://github.com/magma-Devs/smart-router/commit/f60a3143f278d42e8e3842f22419a52533574207

## v1.0.3 — 2026-06-21

### Highlights

Smart Router v1.0.3 introduces two breaking changes that require immediate operator action: the `--geolocation` CLI flag has been removed entirely, and the deprecated `static-providers:` and `backup-providers:` YAML configuration keys are no longer read. Invocations passing `--geolocation` will now fail with an "unknown flag" error, and operators must rename the legacy configuration keys to `direct-rpc:` and `backup-direct-rpc:` to prevent startup failures, while also updating any dashboards that rely on the dropped `geo_location` attribute in optimizer-QoS metrics. Beyond these breaking changes, this release implements a group-aware cross-validation engine that evaluates responses across diverse provider sets using per-method policies, exposing validation failures through a new `disagreeing-providers` header and dedicated mismatch metrics. WebSocket connections now support JSON-formatted requests and assign unique wire IDs to safely multiplex concurrent calls without re-dialing closed sockets. Connection resilience is adjusted by increasing the maximum consecutive connection attempts from 5 to 50 and removing the dead per-socket `isHealthy` selection gate, while the provider optimizer now calculates sync scores using per-endpoint blocks. Finally, the `/debug/pprof` endpoint is no longer exposed on the cache metrics port to prevent unintended profiling access.

### Changes

#### ⚠ Breaking changes
- chore!: remove geolocation entirely from smart-router ([#134]) [`afe1805`]
  - the --geolocation CLI flag is removed. Invocations that pass --geolocation will now fail with "unknown flag". The emitted optimizer-QoS metric also drops its geo_location attribute. Update any scripts, deployments, or dashboards that reference them.
- chore!: drop deprecated static-providers/backup-providers config keys ([#135]) [`1735bdc`]
  - smart-router no longer reads "static-providers:" or "backup-providers:" YAML keys. Configs still using them must rename to "direct-rpc:" / "backup-direct-rpc:" or the router fails to start with "requires direct-rpc endpoints configuration".

#### New Features
- feat(cross-validation): add provider group-label spine (Phase 0.1) ([#102]) [`47a337a`]
- feat(cross-validation): per-method policy resolver (Phase 1.1 core) ([#102]) [`d8f6808`]
- feat(cross-validation): wire per-method policy resolver into selection (Phase 1.1) ([#102]) [`080d114`]
- feat(cross-validation): group-aware quorum termination + gate (Phase 1.2b/1.2c) ([#102]) [`2388b8c`]
- feat(cross-validation): group-aware provider selection (Phase 1.2a) ([#102]) [`8f7beab`]
- feat(cross-validation): group + finality mismatch metrics (Phase 1.3) ([#102]) [`9ed936d`]
- feat(cross-validation): disagreeing-providers header + validation-set scope guard ([#102]) [`0b2a3ac`]
- feat(cross-validation): per-group quorum (Phase 2.3) ([#102]) [`ff0b56a`]
- feat(cross-validation): close PRD-contract gaps + restore golangci-lint ([#102]) [`e3ae66e`]
- feat(rpcsmartrouter): warn when CV group-diversity rests on small groups ([#102]) [`f9cd04c`]
- feat(changelog): flag breaking changes in Highlights and Changes ([#136]) [`eed776e`]

#### Bug fixes
- fix(smart-router/health): stop gating selection on the per-socket isHealthy bit ([#100]) [`e868552`]
- refactor(smart-router/health): rip out the dead per-socket healthy bit & its debug reset ([#100]) [`4f5f208`]
- fix(smart-router/health): guard against a nil direct-connection element ([#100]) [`39bbe65`]
- fix(protocol/lavasession): increase max consecutive connection attempts from 5 to 50 ([#100]) [`1c67b2f`]
- fix(cross-validation): address Phase 0/1.1 review findings ([#102]) [`5d2cff8`]
- fix(cross-validation): tighten min-groups capacity, float parsing, guard fail-closed ([#102]) [`6bab82c`]
- fix(cross-validation): diverse-quorum selection, post-filter capacity, failure reason ([#102]) [`ae4c7ba`]
- fix(cross-validation): preserve response hashes + scope mismatch metric to outliers (Section 1.3) ([#102]) [`513409a`]
- fix(cross-validation): surface failure-reason header on request-time fail-fast ([#102]) [`cd4f5ad`]
- fix(cross-validation): set fail-fast reason on all-sessions-failed-consistency path ([#102]) [`e675c83`]
- fix(cross-validation): per-group selection prefers groups that can reach threshold ([#102]) [`6940865`]
- fix(cross-validation): per-group nil-reply early-exit + runtime capacity guards ([#102]) [`d8bafac`]
- fix(cross-validation): count request-time fail-fast in CV metrics; doc accuracy ([#102]) [`b6f7244`]
- fix(scripts): correct make target and config path in setup scripts ([#102]) [`584925f`]
- fix(scripts): point UC-1 test at reachable Lava mainnet endpoint; keep router up ([#102]) [`e2aea61`]
- fix(cross-validation): close 4 review findings (caller policy weakening, dropped pin, failure-reason + outlier mislabels) ([#102]) [`8e05be4`]
- fix(cross-validation): close review findings 5-7 (header MinGroups default, nil early-exit, fail-fast reason precedence) ([#102]) [`ffa38d6`]
- fix(relaycore): canonicalize response before cross-validation hashing ([#102]) [`b154d8b`]
- refactor(cross-validation): drop intPtr helper for Go 1.26 new(expr) ([#102]) [`22e51f9`]
- refactor(cross-validation): extract default group label into a constant ([#102]) [`8daa448`]
- refactor(lavasession): name the group-blind selection sentinels ([#102]) [`f030eca`]
- refactor(relaycore): name the no-cross-validation default knob value ([#102]) [`c81a8b5`]
- refactor(relaycore): extract selectQuorumWinner with unit tests ([#102]) [`1b929b0`]
- refactor(rpcsmartrouter): require integer cross-validation knobs ([#102]) [`5984395`]
- refactor(rpcsmartrouter): extract policyKeySeparator constant ([#102]) [`3687599`]
- refactor(rpcsmartrouter): filter policies by key prefix, not split-compare ([#102]) [`e33eac9`]
- fix(cross-validation): reconcile main's CV-mode hashing gate + test signatures after rebase ([#102]) [`f925ac0`]
- fix(cache): stop exposing /debug/pprof on the cache metrics endpoint ([#128]) [`10d8464`]
- fix(provider-optimizer): use per-endpoint block for sync-score (MAG-1748) ([#132]) [`d329b9c`]

#### Documentation updates
- docs(smart-router/health): note the nil-connection guard is defensive ([#100]) [`e57a7b2`]
- docs(smart-router/health): spell out the 5→50 backoff leniency tradeoff in the relay-path comment ([#100]) [`3a79c18`]
- docs(cross-validation): document CV config, headers, outlier behavior (Phase 2.4) ([#102]) [`61f94fa`]
- docs(cross-validation): tighten outlier-behavior accuracy ([#102]) [`6aaef2e`]
- docs(metrics): note structural fail-fasts in CV requests/failed totals ([#102]) [`e1a994f`]
- docs(relaycore): name common.DefaultProviderGroup in group-folding comments ([#102]) [`df053f3`]
- docs(lavasession,rpcsmartrouter): name common.DefaultProviderGroup in group comments ([#102]) [`ba03abc`]

#### Build process updates
- ci: validate PR artifact on dev-sim-prtests ([#123]) [`fe45489`]
- ci: rename dev-sim PR validation workflow ([#124]) [`171cfca`]
- ci: add dev-sim runtime PR validation ([#125]) [`9264e2a`]
- ci: add dev-prtests Kubernetes rollout validation ([#126]) [`a15654c`]
- ci: run automation readiness in PR gate ([#127]) [`58d64d5`]

#### Other work
- add support for send request as json format to websocket ([#68]) [`92c4013`]
- Enhance WebSocketDirectRPCConnection to support unique wire IDs for concurrent requests and ensure closed connections do not re-dial. Added tests for concurrent requests with the same caller ID and verified behavior after connection closure. ([#68]) [`7688977`]
- solana init enviroment scripts ([#100]) [`14c3dd9`]
- docs+test(cross-validation): correct mismatch metric text + glue test (Section 1.3 P3) ([#102]) [`4ffb1fa`]
- style(relaycore): gofmt import ordering in two files ([#102]) [`77c70f6`]
- chore!: remove geolocation entirely from smart-router ([#134]) [`afe1805`]
- chore!: drop deprecated static-providers/backup-providers config keys ([#135]) [`1735bdc`]

[#100]: https://github.com/magma-Devs/smart-router/pull/100
[#102]: https://github.com/magma-Devs/smart-router/pull/102
[#123]: https://github.com/magma-Devs/smart-router/pull/123
[#124]: https://github.com/magma-Devs/smart-router/pull/124
[#125]: https://github.com/magma-Devs/smart-router/pull/125
[#126]: https://github.com/magma-Devs/smart-router/pull/126
[#127]: https://github.com/magma-Devs/smart-router/pull/127
[#128]: https://github.com/magma-Devs/smart-router/pull/128
[#132]: https://github.com/magma-Devs/smart-router/pull/132
[#134]: https://github.com/magma-Devs/smart-router/pull/134
[#135]: https://github.com/magma-Devs/smart-router/pull/135
[#136]: https://github.com/magma-Devs/smart-router/pull/136
[#68]: https://github.com/magma-Devs/smart-router/pull/68
[`080d114`]: https://github.com/magma-Devs/smart-router/commit/080d1145122b549215697e67d4aec95efbdb1932
[`0b2a3ac`]: https://github.com/magma-Devs/smart-router/commit/0b2a3acc2adc417e6c38d4d8e1cc02577c88f861
[`10d8464`]: https://github.com/magma-Devs/smart-router/commit/10d84646ec374ad9b44b903fa350fa0fb2234ed2
[`14c3dd9`]: https://github.com/magma-Devs/smart-router/commit/14c3dd9066506ae80fdaf3fe17979a76e4dfa9f9
[`171cfca`]: https://github.com/magma-Devs/smart-router/commit/171cfca85fdd2f69e04bd75ca6fb11f1d3ba6b67
[`1735bdc`]: https://github.com/magma-Devs/smart-router/commit/1735bdc3f5b2f0c863361fe91308fdc848d687b8
[`1b929b0`]: https://github.com/magma-Devs/smart-router/commit/1b929b0b33529583aa59d2ee082bf19f307148bb
[`1c67b2f`]: https://github.com/magma-Devs/smart-router/commit/1c67b2f84ac632b9a61cbdd81d2985102461dc3e
[`22e51f9`]: https://github.com/magma-Devs/smart-router/commit/22e51f996206b2f8b3b9c8780d2a422083c7dda9
[`2388b8c`]: https://github.com/magma-Devs/smart-router/commit/2388b8c4e5903f14f11212e82e1fa33260cb5bf9
[`3687599`]: https://github.com/magma-Devs/smart-router/commit/3687599ad59a51109f8e60a69318d67ae2780712
[`39bbe65`]: https://github.com/magma-Devs/smart-router/commit/39bbe65a31899f3430506dd0e6e941306f1a4e0b
[`3a79c18`]: https://github.com/magma-Devs/smart-router/commit/3a79c189d413e4294ee4a2ac1101d5c1bb5805d6
[`47a337a`]: https://github.com/magma-Devs/smart-router/commit/47a337a696ae31f16f371ac8e587518b4fb143f8
[`4f5f208`]: https://github.com/magma-Devs/smart-router/commit/4f5f2080b4bc6446d18adf178ae72c21b83423c2
[`4ffb1fa`]: https://github.com/magma-Devs/smart-router/commit/4ffb1fa5a90a2780453b595bcb94b09265d9747c
[`513409a`]: https://github.com/magma-Devs/smart-router/commit/513409a13b102ea880800e0e1f90f5c0bb28936a
[`584925f`]: https://github.com/magma-Devs/smart-router/commit/584925f7124b941d3c8a62c1330fca5236dfb0e5
[`58d64d5`]: https://github.com/magma-Devs/smart-router/commit/58d64d5a4a412842b281f1282cf410c752383544
[`5984395`]: https://github.com/magma-Devs/smart-router/commit/598439515635b97978624c694ff3c861c33601fd
[`5d2cff8`]: https://github.com/magma-Devs/smart-router/commit/5d2cff8d022879758f6ffbb0f2ee5d368ca32490
[`61f94fa`]: https://github.com/magma-Devs/smart-router/commit/61f94fa6c4f480b065eb40310713bfa81d70a127
[`6940865`]: https://github.com/magma-Devs/smart-router/commit/6940865d83349824ead96e8a756eb9dfbd789035
[`6aaef2e`]: https://github.com/magma-Devs/smart-router/commit/6aaef2eef5443f2b6182c5808ee6d02cc5af1f97
[`6bab82c`]: https://github.com/magma-Devs/smart-router/commit/6bab82c9466327d2c480e03f1a0774f82623aa5d
[`7688977`]: https://github.com/magma-Devs/smart-router/commit/76889773f2f27fb50b928c6b91835111e9df26fd
[`77c70f6`]: https://github.com/magma-Devs/smart-router/commit/77c70f6f3e05dcd8df10b72479132824e35f9a0f
[`8daa448`]: https://github.com/magma-Devs/smart-router/commit/8daa4481cad35640ba887624445fb79a50d7d6bc
[`8e05be4`]: https://github.com/magma-Devs/smart-router/commit/8e05be4868b2f930d18638613d93a44d3fc31a62
[`8f7beab`]: https://github.com/magma-Devs/smart-router/commit/8f7beab7db905502c0708c5a4cf44fd59bf1e592
[`9264e2a`]: https://github.com/magma-Devs/smart-router/commit/9264e2a0439256863e8b32d6d45996d89fc7e819
[`92c4013`]: https://github.com/magma-Devs/smart-router/commit/92c4013e4ecd309e884401c4141c4ba8e30210db
[`9ed936d`]: https://github.com/magma-Devs/smart-router/commit/9ed936dc6161568ff140a86a3f3ae95425f7ff81
[`a15654c`]: https://github.com/magma-Devs/smart-router/commit/a15654c408a9fe2a184bf81bb4702f54d673d5bd
[`ae4c7ba`]: https://github.com/magma-Devs/smart-router/commit/ae4c7ba59bba0c1efa17b0ef4f11adf1765c3cc5
[`afe1805`]: https://github.com/magma-Devs/smart-router/commit/afe1805c9cd84166439ba12ee88720b6a11fc630
[`b154d8b`]: https://github.com/magma-Devs/smart-router/commit/b154d8bb1c7fc8c7a5d88887237609f4388355a7
[`b6f7244`]: https://github.com/magma-Devs/smart-router/commit/b6f7244c1b8f562dce807deec2349c2789b17b63
[`ba03abc`]: https://github.com/magma-Devs/smart-router/commit/ba03abc25e46d309be117df5dc75080abd5e8059
[`c81a8b5`]: https://github.com/magma-Devs/smart-router/commit/c81a8b537a6e380c5f7328aa449cf54380f21592
[`cd4f5ad`]: https://github.com/magma-Devs/smart-router/commit/cd4f5ad5c41bae3fffb909b524cd864b7d9aa0bb
[`d329b9c`]: https://github.com/magma-Devs/smart-router/commit/d329b9c87e090292caa6989c1c3f6f5ce759c363
[`d8bafac`]: https://github.com/magma-Devs/smart-router/commit/d8bafac0a30563e99449ade6e7488778e720d9de
[`d8f6808`]: https://github.com/magma-Devs/smart-router/commit/d8f6808a95066be7768dbd545b200cb84f017b29
[`df053f3`]: https://github.com/magma-Devs/smart-router/commit/df053f3ceb548bfca0dadd4a91d71a96b29ba540
[`e1a994f`]: https://github.com/magma-Devs/smart-router/commit/e1a994f3444179d6e0171c0220ec82cdac3e97c7
[`e2aea61`]: https://github.com/magma-Devs/smart-router/commit/e2aea612148bec489d6c93e95dcfb3171084a501
[`e33eac9`]: https://github.com/magma-Devs/smart-router/commit/e33eac95dd43f36dee7a2ecf86307c36c31d094a
[`e3ae66e`]: https://github.com/magma-Devs/smart-router/commit/e3ae66eb6710ca093cb3497e63336c43e3acbc07
[`e57a7b2`]: https://github.com/magma-Devs/smart-router/commit/e57a7b272da2994e43ad69962819ee785372387c
[`e675c83`]: https://github.com/magma-Devs/smart-router/commit/e675c831cc1fc0b5a2e1ec3c2a52991812755132
[`e868552`]: https://github.com/magma-Devs/smart-router/commit/e8685529a09a1dc6ac5848a7fd71b8c834046907
[`eed776e`]: https://github.com/magma-Devs/smart-router/commit/eed776ee3ee3191ac920067cf037f4ddeb6ecd08
[`f030eca`]: https://github.com/magma-Devs/smart-router/commit/f030eca0d8b241a07bf06b03dcdc8b486a3ccea1
[`f925ac0`]: https://github.com/magma-Devs/smart-router/commit/f925ac0d6fb8cfc50296f0dedb84ba875fde9c65
[`f9cd04c`]: https://github.com/magma-Devs/smart-router/commit/f9cd04c76a453b7dfd6b574ac9cffb7a4ecc456e
[`fe45489`]: https://github.com/magma-Devs/smart-router/commit/fe45489b54bbf04ac8a6b360aa3598f9c2bd68d5
[`ff0b56a`]: https://github.com/magma-Devs/smart-router/commit/ff0b56a4c88b50bf9b1dfcbec0ad78ac836a59f4
[`ffa38d6`]: https://github.com/magma-Devs/smart-router/commit/ffa38d678bd89df8f38c0099d3e4a024a3fe8e6d

## v1.0.2 — 2026-06-18

### Highlights

Smart Router v1.0.2 transitions telemetry to an OpenTelemetry usage pipeline, retiring legacy metrics flags like `--show-provider-address-in-metrics` and `--optimizer-qos-listen` while exposing optimizer scores by default. For live operations, the release introduces a debug-mode `/debug/logs` ring-buffer endpoint and `/debug/reset-pairing`, enabling SREs to rebuild provider pairings from configuration without restarting the gateway. Upstream routing behavior now correctly categorizes REST 501 responses as non-retryable `NodeError`s, and new polling-relief flags allow operators to slow chain-tracker polling and widen the consistency gate to reduce node load. Caching and validation mechanics have been adjusted to isolate explicit `lava-extension` directives into dedicated cache lanes and canonicalize payloads prior to cross-validation hashing. Finally, integrators can evaluate the gateway using a new self-contained Docker Compose stack that mounts the live `SR_CONFIG` directly into the local dashboard.

### Changes

#### New Features
- feat(docker): local compose stack + consolidate Dockerfiles under docker/ [`ebf77bd`]
- feat(config): EVM example configs (eth, multi-chain, cached) + specs [`0294fb4`]
- feat(smart-router/debug): add /debug/reset-pairing to rebuild pairing from config [`ec51de4`]
- feat: add debug-mode-only /debug/logs ring-buffer endpoint [`ffcc2aa`]
- feat(docker): self-contained router + dashboard compose stack [`d4be733`]
- feat(docker): mount live SR_CONFIG into the dashboard, drop static topology [`e767abf`]
- feat(docker): enable dashboard local mode (localhost:<port> URLs) [`2cee8ea`]
- feat(chaintracker): polling-relief flags to slow polling + widen consistency gate [`1a8a4a9`]
- feat: OTel usage pipeline + project-id rename + reporter-flow removal [`a9efff8`]

#### Bug fixes
- fix(rpcsmartrouter): read cache-be from config file too (via viper) [`c23ad57`]
- fix(rpcsmartrouter): treat REST 501 as a non-retryable NodeError (MAG-1576) [`a85ad21`]
- refactor(metrics): remove dead consumer & provider metrics managers [`e5e4c9d`]
- refactor(metrics): retire dead --show-provider-address-in-metrics flag [`aca7ec5`]
- refactor(metrics): always expose optimizer scores, drop --optimizer-qos-listen [`7cced3b`]
- refactor(metrics): remove dead lava_health_* metrics server [`717f8b5`]
- refactor(metrics): fold StartHTTPServer into NetworkAddress, gofmt fixup [`9d58730`]
- fix(cache): give explicit lava-extension directives their own cache lane [`793c0f8`]
- refactor(statetracker): drop dead ConsumerStateQuery stub [`f7d9a20`]
- refactor(statetracker): remove dead SpecUpdater + always-nil updater param [`363d232`]
- fix: guard debug-buffer sink logger with atomic.Pointer [`459ed13`]
- fix(rpcclient): adapt metrics.Timer to go-ethereum v1.17.0 [`efad27b`]
- refactor: remove standalone dead code (unreachable funcs) [`a8cca59`]
- refactor(common): remove zero-reference dead helpers [`29c0890`]
- fix(chaintracker): read polling-relief flags after config-file load [`3a811bc`]
- fix(lavasession): renew provider second chance after proven recovery [`69491ec`]
- fix(relaycore): canonicalize response before cross-validation hashing [`60826c1`]

#### Documentation updates
- docs(metrics): add metrics reference, link from README [`1dbdb20`]
- docs(metrics): drop the Removed families section [`5d7b609`]
- docs(metrics): fix stale source anchors and version comment [`03e62fe`]
- docs(compose): add LOCAL-COMPOSE.md + link it from the README [`36051f0`]
- docs(readme): document dashboard default credentials and overrides [`c079b6e`]
- docs(common): drop deleted LogCodedWarning from EmitErrorMetric doc [`fc436a8`]
- docs: document removed Kafka/reports/QoS-push flags as breaking [`cc15e8c`]
- docs: revert README OTel/Kafka migration table [`13d9718`]
- docs: update source-available license and README notes [`50ce5ab`]
- docs: move RELEASING and error-registry design into docs/ [`8aa0347`]

#### Build process updates
- ci: add manual PR gate artifact build workflow ([#109]) [`13f0333`]
- ci: add dev-sim-prtests preflight to PR gate workflow ([#111]) [`df90b81`]
- ci: add dev-sim-prtests preflight to PR gate workflow ([#112]) [`e207742`]
- ci: diagnose ssh key loading in preflight [`11722a3`]
- ci: remove stale binary preflight check [`830d443`]
- ci: validate PR artifact on dev-sim-prtests ([#122]) [`312dbd6`]

#### Other work
- Add Dependabot configuration [`3bd3380`]
- perf(relaycore): gate CV hashing on CrossValidation mode + guard trailing data [`3bbd313`]

[#109]: https://github.com/magma-Devs/smart-router/pull/109
[#111]: https://github.com/magma-Devs/smart-router/pull/111
[#112]: https://github.com/magma-Devs/smart-router/pull/112
[#122]: https://github.com/magma-Devs/smart-router/pull/122
[`0294fb4`]: https://github.com/magma-Devs/smart-router/commit/0294fb4d55448ca6c71febfb44bdc04957f9d030
[`03e62fe`]: https://github.com/magma-Devs/smart-router/commit/03e62fec43a3a4deedfc46d2df2918d563af8429
[`11722a3`]: https://github.com/magma-Devs/smart-router/commit/11722a308027ec77cbcdbf0a73cc47cb4b8a3a48
[`13d9718`]: https://github.com/magma-Devs/smart-router/commit/13d9718ea962e0bcd381b3f9ff1c15a40897036f
[`13f0333`]: https://github.com/magma-Devs/smart-router/commit/13f033344d14784697274b1707523645e81e92b6
[`1a8a4a9`]: https://github.com/magma-Devs/smart-router/commit/1a8a4a92c0ddcdaeaacf3233bf70d1c3beeef6bf
[`1dbdb20`]: https://github.com/magma-Devs/smart-router/commit/1dbdb209d3a1db4d75b6a72ee76194f6285b1270
[`29c0890`]: https://github.com/magma-Devs/smart-router/commit/29c089088cc0b5b5d9685a02c11e6b0c54c5d566
[`2cee8ea`]: https://github.com/magma-Devs/smart-router/commit/2cee8ea18c378afb5eb83f10000a98fa53848814
[`312dbd6`]: https://github.com/magma-Devs/smart-router/commit/312dbd63362f72d586f106b436ad96bad2cc4e5a
[`36051f0`]: https://github.com/magma-Devs/smart-router/commit/36051f0f1170e4d78fc254b37623d291bc69cac3
[`363d232`]: https://github.com/magma-Devs/smart-router/commit/363d232d6ba9cf782706a068dc2c1476177bec6a
[`3a811bc`]: https://github.com/magma-Devs/smart-router/commit/3a811bce94f73a46e7255007a4a094676fc9646b
[`3bbd313`]: https://github.com/magma-Devs/smart-router/commit/3bbd313bc4a1210631fc36a9d14efaf6b344888a
[`3bd3380`]: https://github.com/magma-Devs/smart-router/commit/3bd3380cd32a2f9e518b301d822eed4ac4a9f904
[`459ed13`]: https://github.com/magma-Devs/smart-router/commit/459ed132e8d476653040037c4f5947dc0030f2a2
[`50ce5ab`]: https://github.com/magma-Devs/smart-router/commit/50ce5aba4aac2ed0152fb0025c834c4a381579e6
[`5d7b609`]: https://github.com/magma-Devs/smart-router/commit/5d7b6090527e02dc5efdb028688b367a47579836
[`60826c1`]: https://github.com/magma-Devs/smart-router/commit/60826c1c8e299608b8b5db0ff612daf7e349b6ac
[`69491ec`]: https://github.com/magma-Devs/smart-router/commit/69491ecb153f830c26715b53fafa58fe45b33b09
[`717f8b5`]: https://github.com/magma-Devs/smart-router/commit/717f8b59f6d68e8e168dce8ae3ed1720574a95ba
[`793c0f8`]: https://github.com/magma-Devs/smart-router/commit/793c0f8b6105564ee1a084a65eced2538c6035f5
[`7cced3b`]: https://github.com/magma-Devs/smart-router/commit/7cced3b45fc7676d49001bf4db13ce07952bd97c
[`830d443`]: https://github.com/magma-Devs/smart-router/commit/830d4431f78f236780c736d5fc12e4b926be15fd
[`8aa0347`]: https://github.com/magma-Devs/smart-router/commit/8aa034754eb0467aa8a4946ebd9d6e77a4921a36
[`9d58730`]: https://github.com/magma-Devs/smart-router/commit/9d5873008ef43bdd2b77786fb1e433ccd21df214
[`a85ad21`]: https://github.com/magma-Devs/smart-router/commit/a85ad2197805630c41ebd7319d57c343a8f8f7c0
[`a8cca59`]: https://github.com/magma-Devs/smart-router/commit/a8cca59de915844589ec15e431cca09833a16015
[`a9efff8`]: https://github.com/magma-Devs/smart-router/commit/a9efff8849b7aecf956a3f447dbe6111a6ed43cc
[`aca7ec5`]: https://github.com/magma-Devs/smart-router/commit/aca7ec5138ec09178b322464935e64c4fa1b70af
[`c079b6e`]: https://github.com/magma-Devs/smart-router/commit/c079b6efaa10ed06401e79f195a429e10a91fe91
[`c23ad57`]: https://github.com/magma-Devs/smart-router/commit/c23ad5755c8e79417a1f4ebbe26333c6e94b58c2
[`cc15e8c`]: https://github.com/magma-Devs/smart-router/commit/cc15e8c3f03716aaf6734bb809a59515031f4196
[`d4be733`]: https://github.com/magma-Devs/smart-router/commit/d4be73327b3e732769e684ebe6b5df3e90efceba
[`df90b81`]: https://github.com/magma-Devs/smart-router/commit/df90b811450276767c941bfb20593bcdfb7b8500
[`e207742`]: https://github.com/magma-Devs/smart-router/commit/e2077428f54aa60e1de3d5d391e55184ebe439ae
[`e5e4c9d`]: https://github.com/magma-Devs/smart-router/commit/e5e4c9dffc550a33d2e3c1cd92e62166388aad2f
[`e767abf`]: https://github.com/magma-Devs/smart-router/commit/e767abf788a9f8a4b74ccef208b2a8a23ccba71b
[`ebf77bd`]: https://github.com/magma-Devs/smart-router/commit/ebf77bdba09dcc24d933f891f4906b7e907889de
[`ec51de4`]: https://github.com/magma-Devs/smart-router/commit/ec51de4ebf5cb437f7cbd60aa749555c7d49cf3a
[`efad27b`]: https://github.com/magma-Devs/smart-router/commit/efad27bb8789d1f668beecd4d337954857ab99f1
[`f7d9a20`]: https://github.com/magma-Devs/smart-router/commit/f7d9a20d53d81fd4a7564cb4d5ba7680bb81fa0c
[`fc436a8`]: https://github.com/magma-Devs/smart-router/commit/fc436a8a5a5ceb92b2240ffc3386463eb33266db
[`ffcc2aa`]: https://github.com/magma-Devs/smart-router/commit/ffcc2aa6e1c30fa4cf67f6793ec52a5ddc9b0f48

## v1.0.1 — 2026-06-02

### Highlights

Smart Router v1.0.1 introduces the `/debug/reset-scores` endpoint, allowing operators to manually clear chain-tracker and connection-health state without restarting the gateway. This release resolves multiple WebSocket lifecycle bugs, ensuring the router correctly echoes subscription IDs and explicitly replies to `eth_unsubscribe` requests instead of hanging the client connection. Upstream routing behavior now properly preserves native Tendermint response fields and prevents gRPC connection pools from tearing down prematurely during probe context cancellations. To support larger payloads and complex queries, the underlying `fasthttp` `ReadBufferSize` has been increased to 128 KiB, and the Lava-Retries mechanism now safely absorbs parallel-batch failures. Finally, skipping the synchronous boot epoch tick removes a blocking operation during initialization, allowing the router to accept traffic faster upon startup.

### Changes

#### New Features
- feat(rpcsmartrouter): clear chain-tracker and connection-health state on /debug/reset-scores ([#58]) [`50d969c`]

#### Bug fixes
- fix(rpcsmartrouter): echo WS subscribe id + fix unsubscribe race (MAG-1824) ([#43]) [`38c0635`]
- fix(rpcsmartrouter): preserve upstream Tendermint fields + clarify cleanup ownership ([#43]) [`35fd886`]
- fix(grpc-connector): don't tear down pool on probe ctx cancellation (MAG-1926) ([#54]) [`fa3aabe`]
- fix(rpcsmartrouter): skip the synchronous boot epoch tick (MAG-1926) ([#54]) [`d316750`]
- fix(rpcsmartrouter): absorb parallel-batch failures in Lava-Retries ([#55]) [`9d3f9fc`]
- fix(chainlib): reply to eth_unsubscribe instead of hanging the client ([#56]) [`f041230`]
- fix(chainlib): raise fasthttp ReadBufferSize to 128 KiB ([#59]) [`ebfbbab`]

#### Documentation updates
- docs(readme): make release badge auto-bump per release; switch to static URL ([#53]) [`554cfb1`]

[#43]: https://github.com/magma-Devs/smart-router/pull/43
[#53]: https://github.com/magma-Devs/smart-router/pull/53
[#54]: https://github.com/magma-Devs/smart-router/pull/54
[#55]: https://github.com/magma-Devs/smart-router/pull/55
[#56]: https://github.com/magma-Devs/smart-router/pull/56
[#58]: https://github.com/magma-Devs/smart-router/pull/58
[#59]: https://github.com/magma-Devs/smart-router/pull/59
[`35fd886`]: https://github.com/magma-Devs/smart-router/commit/35fd88625d2b64a7e3538b4871b58c8e068206ce
[`38c0635`]: https://github.com/magma-Devs/smart-router/commit/38c0635229057d0c1666aa9372e13967eef70e8d
[`50d969c`]: https://github.com/magma-Devs/smart-router/commit/50d969c67e96eed1bd3be8e149e0f782cc741a0c
[`554cfb1`]: https://github.com/magma-Devs/smart-router/commit/554cfb15879fbc7fd832c398d11c4619fc7537d4
[`9d3f9fc`]: https://github.com/magma-Devs/smart-router/commit/9d3f9fc15d6eb0c98c3b8da38871b1689dbec1e1
[`d316750`]: https://github.com/magma-Devs/smart-router/commit/d316750f4388958b58d81dc88a55f81ae92f8c71
[`ebfbbab`]: https://github.com/magma-Devs/smart-router/commit/ebfbbab8707da91e2aa0048592c334ffd3734176
[`f041230`]: https://github.com/magma-Devs/smart-router/commit/f041230612820b3a5c5d175a050a3bfa943daad8
[`fa3aabe`]: https://github.com/magma-Devs/smart-router/commit/fa3aabe901c8465f71c865d5e42048ddde8472df

## v1.0.0 — 2026-05-19

### Highlights

Smart Router v1.0.0 is the first stable release of Magma's multi-protocol RPC gateway: a single static binary (or multi-arch Docker image) that proxies JSON-RPC, REST, gRPC, and Tendermint RPC traffic against pools of QoS-scored upstream providers. Unlike generic L4/L7 load balancers, the router speaks each chain's wire format and applies RPC-aware semantics — caching by method and parameters, distinguishing transient timeouts from "block not yet produced", retrying against alternate providers on retryable failures, and backing off providers silently serving stale block data while still returning `200 OK`.

Release artifacts ship with a verifiable supply chain: the SHA-256 checksum file is cosign-keyless-signed via GitHub Actions OIDC and Sigstore (no keys to manage; verification recipe in `RELEASING.md`), the multi-arch Docker image lives at `ghcr.io/magma-devs/smart-router:v1.0.0`, and native binaries target `GOAMD64=v3` (Haswell+) and `GOARM64=v8.2` (ARMv8.2+) for modern hardware.
