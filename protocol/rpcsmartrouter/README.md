# RPC Smart Router

The RPC Smart Router is a centralised RPC gateway that routes requests to pre-configured provider endpoints with QoS-based selection, caching, and automatic failover.

## Key Features

### Provider Configuration
- **Static Providers**: Define trusted RPC endpoints in YAML config
- **Backup Providers**: Automatic failover to backup tier when primaries fail
- **Multi-provider Support**: Mix Alchemy, Infura, self-hosted, and other providers

### Intelligent Routing
- **QoS-based Selection**: Routes to best-performing providers
- **Automatic Failover**: Seamlessly switches to backups on provider failure
- **Health Monitoring**: Continuous provider health checks
- **Strategy Options**: Balanced, latency, sync-freshness

### Features
- **Smart Caching**: Two-layer caching reduces provider load
- **Transaction Broadcasting**: Sends transactions to all providers for faster propagation
- **WebSocket Support**: Full support for subscription-based APIs
- **Metrics & Monitoring**: Prometheus metrics and health endpoints

## Configuration

Create a YAML config file (see `config/smartrouter_examples/smartrouter_eth.yml` for a full example):

```yaml
endpoints:
  - chain-id: ETH1
    api-interface: jsonrpc
    network-address: 0.0.0.0:3333

direct-rpc:
  - name: alchemy-primary
    chain-id: ETH1
    api-interface: jsonrpc
    node-urls:
      - url: https://eth-mainnet.g.alchemy.com/v2/YOUR_KEY

  - name: infura-primary
    chain-id: ETH1
    api-interface: jsonrpc
    node-urls:
      - url: https://mainnet.infura.io/v3/YOUR_KEY

backup-providers:
  - name: backup-alchemy
    chain-id: ETH1
    api-interface: jsonrpc
    node-urls:
      - url: https://eth-mainnet.g.alchemy.com/v2/BACKUP_KEY
```

## Cross-Validation

Cross-validation fans a single request out to **N providers in parallel**, hashes each
successful response (`SHA256(reply.data)`), and only returns an answer once a **quorum** of
providers agree on the same hash. It defends against a single compromised or buggy provider
returning a wrong-but-well-formed answer. It is intended for **read** methods. When no hash
reaches the quorum, a reply that enough providers contain in full still forms one — see
[Replies that differ in shape](#replies-that-differ-in-shape).

Cross-validation can be turned on two ways, which compose via `clamp(caller, floor, cap)`:

- **Per-request headers** (the caller opts in per call):
  - `router-cross-validation-max-participants: N` — fan out to N providers.
  - `router-cross-validation-agreement-threshold: M` — require M identical responses.
  - `router-cross-validation-groups: a,b` — optional. Ask only the providers whose `group-label`
    is one of the named groups (see [Naming the groups a request may ask](../../docs/CROSS-VALIDATION.md#naming-the-groups-a-request-may-ask)).
  - `router-cross-validation-compare-field: result.hash` — optional. Compare that one field of the
    reply in place of the whole reply. Ignored on a method whose policy is `enabled: true`
    (see [Comparing one field of the reply](../../docs/CROSS-VALIDATION.md#comparing-one-field-of-the-reply)).
- **Per-method operator policy** (config-driven, below). An operator policy can *mandate*
  cross-validation even with no caller headers (`enabled: true`), set a **floor** the caller
  may exceed, a **cap** that overrides a stricter caller, or *forbid* caller-driven
  cross-validation entirely for a method (`forbid-caller-cv: true`). A floor or cap takes
  effect only under `enabled: true` today: a policy that sets a bound without enabling
  cross-validation clamps nothing (a caller with no headers still gets pure caller-driven
  behavior), though such a policy is still checked at startup for naming a served target.

> **The router's own health check is exempt.** A mandate applies to client requests. The readiness
> health check crafts a latest-block request (`eth_blockNumber`,
> `/cosmos/base/tendermint/v1beta1/blocks/latest`, whatever the spec tags
> `FUNCTION_TAG_GET_BLOCKNUM`) and takes one provider's answer, so a policy on that method does not
> apply to it: the check asks whether a provider can answer, and one answer can never meet an
> agreement threshold above 1, nor a `min-groups` floor above 1. Before MAG-3746 it did apply, and
> every health check failed for as long as the policy stood — `/readyz` 503, and under a readiness
> probe on that path the pod never
> became Ready, while client requests under the same policy were succeeding. Readiness therefore
> does **not** attest that a policied method currently has quorum capacity; it answers whether the
> chain can serve relays at all.

> **Write / stateful methods.** Both paths are guarded. An **operator policy** that enables
> cross-validation on a stateful (write) method is **rejected at startup**. The
> **caller-header** path is ignored on such a method: the request routes by its stateful
> category and the `router-cross-validation-*` headers have no effect, whatever they contain
> (MAG-3603 — cross-validating a broadcast only one node can accept cannot reach any agreement
> threshold, so the router used to answer HTTP 500 after submitting the transaction). No policy
> is needed for this; `forbid-caller-cv: true` is what an operator reaches for on a **stateless**
> method they want protected from caller-driven cross-validation.
>
> Three consequences worth knowing. The rule keys on the spec's stateful category, so it is only
> as right as the spec: a read the spec marks stateful loses caller cross-validation, and a submit
> it does not mark stateful is not covered. The shipped lava-specs mark the cosmos `tx` REST
> encode, encode/amino, decode and simulate endpoints `stateful: 0` (MAG-4034) and Aptos
> `POST /transactions` and `/transactions/batch` `stateful: 1` (MAG-4035); the in-repo `specs/`
> mirror predates both fixes. A malformed header pair on a stateful method (a value that does not
> parse, one header without its companion, a threshold above `max-participants`) used to refuse
> the request before anything was dispatched; it is now ignored like a well-formed pair, and the
> request goes out as a write. A `forbid-caller-cv: true` policy written on a stateful method
> under the earlier advice is now redundant; it still loads and is harmless.

### Provider group labels

Tag each provider with an optional `group-label` (vendor/operator/region). Providers with no
label fold into the implicit `"default"` group. Group labels are what the **diversity** and
**per-group quorum** policies below reason about — a quorum drawn entirely from one vendor is
not the independent confirmation cross-validation is meant to give.

```yaml
direct-rpc:
  - name: drpc-eth
    chain-id: ETH1
    api-interface: jsonrpc
    group-label: "drpc"          # <-- this provider's cross-validation group
    node-urls:
      - url: https://eth.drpc.org
  - name: publicnode-eth
    chain-id: ETH1
    api-interface: jsonrpc
    group-label: "publicnode"
    node-urls:
      - url: https://ethereum-rpc.publicnode.com
```

### Per-method policies

An optional top-level `cross-validation:` block sets policy per `(chain-id, api-interface,
method)`. Omitting it entirely keeps the header-driven behavior above, fully backwards
compatible. `chain-id`/`api-interface` match case-insensitively; `method` matches exactly, as the
spec names it: the JSON-RPC method, the REST path template (`/cosmos/bank/v1beta1/balances/{address}`),
or the gRPC service/method. A policy that could never apply is a startup error: an `enabled` or
`forbid-caller-cv` policy whose `chain-id`/`api-interface` no configured endpoint serves, or whose
method that endpoint's spec does not serve. A policy with neither intent is a no-op and is not checked.
Each numeric knob is either a bare number `N` (meaning `{floor: N}`) or an object
`{floor: F, cap: C}`.

```yaml
cross-validation:
  policies:
    - chain-id: ETH1
      api-interface: jsonrpc
      method: eth_getBalance
      enabled: true                 # mandate CV here even without caller headers
      agreement-threshold: 2        # at least 2 identical responses
      max-participants: 3           # fan out to 3 providers
      min-groups: 2                 # the agreeing responses must span >= 2 distinct groups

    - chain-id: ETH1
      api-interface: jsonrpc
      method: eth_call
      enabled: true
      agreement-threshold: 2        # quorum size WITHIN each group
      min-groups: 2                 # number of groups that must each reach their own quorum
      max-participants: 4           # must be >= min-groups * agreement-threshold
      per-group-quorum: true        # see "Per-group quorum" below

    - chain-id: ETH1
      api-interface: jsonrpc
      method: eth_sendRawTransaction
      forbid-caller-cv: true        # disable CV for this method even if the caller sends CV headers
```

| Knob | Meaning |
| --- | --- |
| `enabled` | `true` mandates CV for this method even with no caller headers. |
| `forbid-caller-cv` | `true` disables CV for this method: the caller's CV headers are ignored and the method routes by its normal category. Mutually exclusive with `enabled` (rejected at startup if both set); the other knobs are ignored when set. Redundant on a stateful method, which ignores the headers on its own (MAG-3603); such an entry still loads and is harmless. |
| `max-participants` | How many providers to fan out to — a number, or `primary` (every configured `direct-rpc` upstream) / `all` (also `backup-direct-rpc`); see [CROSS-VALIDATION.md](../../docs/CROSS-VALIDATION.md#max-participants-every-configured-upstream). |
| `agreement-threshold` | How many identical responses form a quorum (in per-group mode, *within each group*). |
| `min-groups` | Distinct provider groups the quorum must span (`1` = no diversity requirement). |
| `per-group-quorum` | Upgrade `min-groups` to per-group quorum (operator-only; requires `min-groups > 1`). |

There are three mutually exclusive intents for a method's policy: **mandate** CV (`enabled: true`),
**forbid** caller-driven CV (`forbid-caller-cv: true`), or neither (omit both / `enabled: false`) —
which leaves the method caller-driven (the caller's CV headers still work). A policy that sets both
`enabled` and `forbid-caller-cv` is a startup error.

**Group diversity (`min-groups`)** requires the single agreeing quorum to be returned by
providers from at least `min-groups` distinct groups. **Per-group quorum** (`per-group-quorum:
true`) is stronger: each of `min-groups` groups must *independently* reach `agreement-threshold`
matching responses, and the per-group winners must agree. This is the trusted-reference +
corroborator model — one group is the reference, others must independently corroborate it.
It requires `max-participants >= min-groups * agreement-threshold` (rejected at config-load
otherwise), and the router front-loads `agreement-threshold` providers per group during
selection so a QoS-dominant group cannot starve the others.

A policy that cannot be satisfied by the configured fleet (too few groups, or too few providers
per group for per-group quorum) is **rejected at startup**, and the resolved
provider→group layout is logged. A provider that fails its startup verification does not count
against that check, and the endpoint starts. If the providers left cannot meet a policy (fewer
groups than its `min-groups`, or fewer providers than its `max-participants`), it logs an
`ATTENTION` line naming the missing providers and refuses only the requests that policy governs
until the background retry re-admits them. Two shortfalls are warned about rather than refused:
a `max-participants` larger than the configured primaries, and an endpoint configured with
backup providers only. Cross-validation never draws on backups for a numeric or `primary`
`max-participants` — only `max-participants: all` does, topping up a primary-only shortfall
from the backup tier (MAG-2783); a backup-only endpoint still cannot meet a `primary`-valued
or numeric policy. The startup line counts every
verified primary; a request that needs an addon or extension draws only on the primaries serving
it and can be refused with fewer.

### Response headers

A cross-validated response that **reached the relay stage** (a quorum was attempted — whether it
succeeded or failed on disagreement) carries the full header set so a client can see what happened
without debug mode:

| Header | Value |
| --- | --- |
| `router-cross-validation-status` | `success` or `failed`. |
| `router-cross-validation-compared-field` | The path of the one field that was compared, when the caller named one. Only that field is proven. Absent when the whole reply was compared. |
| `router-cross-validation-all-providers` | All providers queried (comma-separated). |
| `router-cross-validation-agreeing-providers` | Providers whose response agrees with the delivered reply: the same hash, or the same values wherever both carry one (see [Replies that differ in shape](#replies-that-differ-in-shape)). |
| `router-cross-validation-disagreeing-providers` | Providers whose **received** response dissented (node/protocol errors, and responses that conflict with the delivered reply or are a hollow version of it; on a quorum failure, every successful provider, since there is no consensus to agree with). Empty means "everyone we heard from agreed" — a provider the router did not hear from is listed as *pending*, never silently dropped (MAG-2187). |
| `router-cross-validation-pending-providers` | Providers queried but whose response had not arrived when the reply was built (the quorum early-exit does not wait for stragglers). Their late responses are still compared against the consensus asynchronously — see [Straggler behavior](#straggler-behavior). |
| `router-cross-validation-failure-reason` | On failure only — a stable enum (below). |
| `router-cross-validation-plurality-size` | On failure only — how many providers returned the most common response (`0` when no non-empty response arrived). Nil/empty replies never count. Says who came closest, not who was right: a plurality below the agreement threshold is not a consensus, which is why `disagreeing-providers` still lists every successful provider (MAG-2192). |
| `router-cross-validation-plurality-providers` | On failure only — those providers (comma-separated, sorted). Empty on a tie, since a tie has no plurality. Drawn only from received responses, so a pending provider never appears. |

A **request-time structural fail-fast** (a capacity/diversity check that aborts *before any
upstream relay runs* — the `insufficient-capacity` / `insufficient-groups` reasons below) carries
**only** `router-cross-validation-status: failed` and `router-cross-validation-failure-reason`. The
provider-list headers are omitted because no providers were queried; `failure-reason` is the
discriminator the client needs. A refusal the fleet causes still increments
`cross_validation_requests_total` / `cross_validation_failed_total`. A refusal only the caller's own
cross-validation headers cause is answered `400` `REQUEST_REFUSED` (`INVALID_ARGUMENT` on gRPC)
instead of `503` `NO_PROVIDERS`, and moves no cross-validation counter: lower the headers, a retry
does not help ([CROSS-VALIDATION.md](../../docs/CROSS-VALIDATION.md), MAG-6223).

The router does **not** automatically retry with a different provider set on a quorum failure;
the structured signal lets the client decide its next action. The failure headers reach clients on
all interfaces: as HTTP response headers on JSON-RPC, REST, and Tendermint, and as gRPC **trailers**
on the gRPC interface (an errored gRPC call returns a trailers-only response, so read them with the
`grpc.Trailer(&md)` call option rather than as headers).

### Failure reasons

`router-cross-validation-failure-reason` is one of a small closed enum. **Quorum-time** reasons
mean responses came back but didn't agree — a retry against a different set *may* help:

- `no-agreement` — enough responses, but none agreed up to the threshold.
- `insufficient-responses` — fewer successful responses than the threshold.
- `diversity-unmet` — a quorum agreed but did not span `min-groups` groups.
- `group-quorum-unmet` — (per-group mode) too few groups reached their own internal quorum, or the per-group winners disagreed.
- `compare-field-missing` — the request compares one field and no reply carries it. Check the path in `router-cross-validation-compare-field` first: a retry does not help a mistyped one.

**Request-time (structural)** reasons mean the candidate set could not even be assembled, so the
client should fall back. A retry against the same router helps only once the set can be assembled:
a blocked provider is re-admitted, or a provider reaches the block the request names:

- `insufficient-capacity` — too few candidate providers/sessions for `max-participants` or the threshold. A blocked provider is never a candidate, and for a request that names a block height, neither is a provider known to be below that block (MAG-2785, MAG-2786).
- `insufficient-groups` — too few candidate groups (or, for per-group, too few groups with enough providers) for `min-groups`.

### Outlier behavior

There is **no separate "outlier detection" step** for responses — an outlier is simply *a
successful response that disagrees with the delivered reply*: it holds a different value where
both carry one, or it is a hollow version of it (see
[Replies that differ in shape](#replies-that-differ-in-shape)). The
quorum computation buckets every response by hash and the largest qualifying bucket wins; an
outlier forms its own bucket-of-one and **loses the vote**. The outlier never becomes the
returned answer, and it is **not removed by a detect-then-filter pass** — it is minority-loses,
not a pre-filter.

Whether an outlier blocks the request depends on the policy: it is excluded from the result
**as long as the agreeing providers still meet `agreement-threshold`**. Under a strict policy
like 3-of-3 (`agreement-threshold == max-participants`), a single divergent provider drops the
agreeing count below the threshold, so the request correctly **fails** with a quorum-failure
reason rather than returning a quorum that excludes the outlier.

An outlier provider is **not penalized, blocked, or deprioritized** by cross-validation (QoS
scoring is separate). It is recorded for observability only, and *only* when a quorum was
actually reached on a deterministic method:

- `smartrouter_cross_validation_mismatch_total{spec, apiInterface, method, group, finality}`
  is incremented **once per distinct outlier group** for a successful deterministic quorum — not
  once per provider. (Non-deterministic methods legitimately differ and are not counted; a quorum
  *failure* emits a `router-cross-validation-failure-reason` instead, never this metric.) The
  `finality` label (`finalized` / `not_finalized` / `unknown`) lets alerting prioritize
  post-finality divergence over benign pre-finality propagation lag.
- Provider-level detail is available separately: each dissenting provider is emitted in an info
  log (`cross-validation outlier detected`, with provider/group/finality/hashes) and listed in the
  `router-cross-validation-disagreeing-providers` response header.

So a single divergent provider is observed and outvoted **when enough providers still agree**;
under a strict (unanimous) policy it instead causes a quorum failure.

### Replies that differ in shape

Providers of one chain do not always send the same fields. Some add a field to a standard
reply (a `blockTimestamp` on every transaction of a full block) that others leave out. The data
is the same and the hashes are not.

The router compares in two steps:

1. **By hash.** A hash that reaches the quorum wins, and nothing below applies.
2. **By containment**, only when no hash reaches the quorum. **A reply wins when enough
   providers sent everything in it**: each of them carries every value of that reply, at the
   same path, with the same literal, and may carry more. The providers that contain the reply
   are its votes, held to `agreement-threshold`, `min-groups` and `per-group-quorum` exactly
   like a hash's votes.

The delivered reply is one provider's bytes, unchanged, and every value in it was sent by each
provider counted. A field only some providers send is delivered only when enough of them send it
to reach the quorum, whether or not their replies hash alike.

| Two replies | Outcome |
| --- | --- |
| One adds a field the other does not send | The reply without it wins |
| A value both carry differs (numbers compare by literal, as in the hash) | No agreement |
| Arrays of different lengths, or a value of another type (`null` is a value) | No agreement |
| Each adds a field of its own | No agreement: neither contains the other |
| One is under 75% of the other, counted in values (an empty or header-only result) | No agreement |
| Two replies that each reach the quorum contradict each other, or tie on size and votes | No agreement |
| Either is over 8 MiB, or not a single JSON value | Compared by hash only |

Among the replies that reach the quorum this way, the one with the most values wins. It ranks
below a hash quorum and above the empty-reply fallback.

**Who agrees.** `agreeing-providers`, `disagreeing-providers`, the mismatch counter, the
compliance record and the straggler outcomes share one rule: a provider agrees when its reply
has the same hash as the delivered one, or holds no conflicting value and neither reply is under
75% of the other. So a provider that adds a field, or leaves one out, is not an outlier. Only
providers that contain the whole delivered reply count toward the quorum.

**What it leaves behind.**

- `smartrouter_cross_validation_contained_agreement_total{spec, apiInterface, method}` counts
  the requests decided this way.
- The log line `cross-validation agreed on a contained reply` names up to five field paths the
  fuller replies carry (`result.transactions[*].blockTimestamp`), with array indices collapsed
  and no values.
- On a `no-agreement` failure, `cross-validation replies differ` names the first conflicting
  path of the two most common replies, in key order, and the fields only one of them carries
  up to that path: the comparison stops at the first conflict.

### Straggler behavior

The quorum **early-exits** as soon as the agreement threshold (and any diversity requirement) is
met — it does not wait for the remaining in-flight providers. A provider that loses that race is a
**straggler**: it appears in `router-cross-validation-pending-providers` (never silently dropped, and
never *accused* in `disagreeing-providers`, which lists only dissent the router actually received —
MAG-2187).

The straggler's relay is **not cancelled** at reply time. It runs to completion (bounded by the
relay timeout) and an async watcher compares its late response against the reached consensus:

- `smartrouter_cross_validation_straggler_total{spec, apiInterface, method, outcome}` counts each
  resolution, with `outcome` one of `agreed` / `disagreed` / `node-error` / `protocol-error` /
  `not-received` (nothing arrived before the watcher deadline).
- A late **confirmed content dissent** on a deterministic method also increments
  `smartrouter_cross_validation_mismatch_total` for the straggler's group — so a dissenter that
  answered *after* the quorum closed still reaches the alerting surface instead of vanishing.
  Deduped per group across the request: a group already counted at reply time (or by an earlier
  straggler) is not counted again, preserving the metric's once-per-distinct-group contract.
- Each resolution is logged (`cross-validation straggler resolved`, with provider/outcome/delay).

The watcher only runs when a consensus was reached; on a failed cross-validation there is nothing
to compare a late response against.

A detached straggler holds its provider session until its relay resolves (bounded by the reflection
pre-check plus the relay timeout + the endpoint's `timeout` override), rather than freeing it at
quorum exit. There is no separate CV-specific cap on this: the session manager already bounds
outstanding sessions per provider (`MaxSessionsAllowedPerProvider`), so a dead provider self-limits —
it stops being granted new sessions and is excluded from selection — without a second cap to keep in
sync. The watcher's deadline is anchored at batch launch and sized generously (it dominates the sum
of the individually-bounded relay phases), so a `not-received` outcome means the goroutine genuinely
leaked; in the normal case the watcher exits as soon as the last straggler pushes its response.

### Reading recorded dissent

`GET /debug/cross-validation-events` returns the dissent the router actually recorded, as a flat JSON
array of self-describing rows (MAG-2772). Read-only, and registered only in debug mode
(`--debug-address`), like the rest of `/debug/*`.

It exists because the two surfaces above cannot be asserted on from an automated run: logs are
diagnostic evidence only, and `smartrouter_cross_validation_mismatch_total` lives on the unpublished
metrics port, where a down tunnel reads as empty and a test passes having measured nothing. It is
**event-shaped** rather than counter-shaped because the questions are per-request — *which* provider
dissented on *this* request — and the counter's labels carry neither a provider nor a request id.
Counts are derivable from these rows; the rows are not derivable from the counter.

One row per recorded comparison outcome, oldest first:

| Field | Meaning |
| --- | --- |
| `Seq`, `RecordedAt` | monotonic id and timestamp; `Seq` is the unambiguous ordering key |
| `Source` | `reply-time` (seen before the reply → in `disagreeing-providers`) or `straggler` (resolved after it → was in `pending-providers`) |
| `ChainID`, `ApiInterface` | the row's own chain identity, as on every other `/debug` row |
| `RequestID` | the `Router-Guid` response header value — **not** `/debug/logs`' `request_id`, which is the caller's `X-Request-Id` |
| `Method`, `ProviderAddress`, `ProviderGroup`, `Finality` | who dissented, on what, in which group, at which finality. `Method` is named as `relay_end` names it: without its leading slash, capped at 256 characters, and `Default-REDACTED` for an unlisted api the request named by URL |
| `Outcome` | `disagreed` at reply time; any straggler outcome on the async path |
| `ConsensusHash`, `OutlierHash` | full 32-byte hex; the log's short form is a prefix. `OutlierHash` is the provider's own hash — on an agreed straggler it equals `ConsensusHash`, or differs from it when the reply agrees by content (see [Replies that differ in shape](#replies-that-differ-in-shape)), and `""` when nothing was hashed (`node-error` / `protocol-error` / `not-received`) |
| `MismatchCounted` | whether **this** row is the one that incremented `smartrouter_cross_validation_mismatch_total`, making the counter's once-per-distinct-group dedup visible rather than implicit |

Every straggler resolution is recorded, not only dissent: an `agreed` row is the positive control a
test asserting "no dissent happened" anchors on. A cross-validated request where **everyone agreed at
reply time** records nothing — that request is proven to have run by its own
`router-cross-validation-status` / `-agreeing-providers` headers.

Filters (optional, ANDed): `request_id`, `chain_id`, `outcome`, `limit` (keeps the most recent N).
`POST /debug/cross-validation-events/clear` empties the ring for test isolation.

Both answer **503**, never an empty 200, when the recorder is not installed — "nothing was being
recorded" and "nothing dissented" are opposite answers. The ring is bounded (4096 events); the
`X-Cross-Validation-Events-Dropped` response header reports evictions so truncation cannot pass for
absence.

### Compliance record (always on, not debug-gated)

Unrelated to the debug ring above: every cross-validated request — success or failure, agreement or
dissent — emits exactly one structured JSON log line, `"cross-validation record"`, into the router's
normal log output (MAG-2787, part of MAG-2782's Kraken compliance work — RTS (EU) 2024/1774
Art. 14(1)(a)/23(2)(b), DORA Art. 12(7)). Unlike the debug ring, this is **always on**, independent of
`--debug-address`, and independent of `--log-level` — it is written through a dedicated fixed-level
logger specifically so turning the router's verbosity down can never silence compliance evidence. The
router holds nothing and serves no read API for these records; a separate ticket (MAG-2788) covers
reading them back from the log pipeline (Loki on S3).

The record carries digests and metadata only, **never** a request or response body. Key fields:

| Field | Meaning |
| --- | --- |
| `seq` | process-wide monotonic counter, assigned before the record is queued for writing — a gap in the sequence as seen in the log stream is how a dropped record becomes visible, rather than silent. A request whose stragglers were still in flight is written when they resolve, up to the straggler deadline after its reply, so records are not in `seq` order: a missing `seq` is a drop only once that deadline has passed. It starts again at 1 when the process restarts |
| `requestId` | the same value returned in the `Router-Guid` response header |
| `tenant` | the caller's customer-id/dapp-id header as sent: up to 128 bytes of valid UTF-8, else `other`; `DefaultDappID` when absent. Unlike the `customer` Prometheus label it is not capped in count, so keep it in the line body and never promote it to a Loki label |
| `method` | the spec's api name, written as `relay_end` writes it: a REST path without its leading slash (`cosmos/bank/v1beta1/balances/{address}`), because the fleet's log collector rewrites a value that starts with `/` as `/REDACTED`. An unlisted api named by URL is the caller's own path, so it is withheld as `Default-REDACTED` |
| `agreementThreshold`, `maxParticipants`, `minGroups` | the policy **as resolved for this request**, not whatever the config says when the record is later read |
| `compareField` | the path of the one reply field the request compared (`router-cross-validation-compare-field`); every digest in the record is then that field's. Absent when whole replies were compared |
| `status`, `failureReason` | `success` or `failed`; the closed failure-reason enum on failure |
| `servedDigest` | which answer was served — empty on failure, where there was no winner |
| `contained` | `true` when no response hash reached the quorum and the served reply is one that enough providers contain in full (see [Replies that differ in shape](#replies-that-differ-in-shape)); absent otherwise |
| `pluralitySize`, `pluralityProviders` | on a failed quorum, the largest agreeing group's composition |
| `endpoints` | every provider queried, each with its outcome (`agreed`/`disagreed`/`node-error`/`protocol-error`/`not-received`) and digest — a digest is only ever meaningful alongside its outcome, since an empty digest means both "answered with empty content" and "never answered". An `agreed` endpoint whose reply agrees by content, not by hash, keeps its own digest, which then differs from `servedDigest`. |
| `lateResolutions` | stragglers that resolved after the reply, with how long that took — empty when nothing was still pending at reply time |
| `digestAlgorithmVersion` | which canonicalization every digest in the record used |

Writing is asynchronous through a bounded queue: a full queue drops the record rather than blocking
the relay, and increments `smartrouter_cross_validation_record_dropped_total{spec, apiInterface}` — the
same drop a reader with no metrics access can still see as a hole in `seq`.

## Usage

```bash
smartrouter config.yml --use-static-spec specs/
```

### Common Flags

```bash
--cache-be "127.0.0.1:7778"          # Enable caching
--cache-max-entry-bytes 1048576      # Largest reply written to the cache (off by default)
--cache-latest-block-share 0.5       # Keep an answer about the newest block for half a block (off by default)
--additional-cache-metrics           # Record what the cache decided per request (off by default)
--inflight-merge pod                 # One provider call for identical reads in flight together: pod, or store across router processes (off by default)
--inflight-merge-wait 1s             # Longest a read waits for another request's answer
--strategy balanced                   # Provider selection strategy
--metrics-listen-address ":7779"     # Prometheus metrics
--log_level debug                    # Log verbosity
```

The cap is off unless the flag carries a value. With one set, a reply larger than it is served
but not written to the cache, on either backend: encoding a multi-MB entry costs the router and
the cache more than its rare hits save. 1 MiB fits Solana `getBlock` replies (1.6–7 MB, hit about
16% of the time). On ETH and Base, `eth_getBlockReceipts` replies run up to and past 1 MiB, so a
cap that low there cuts those entries; size the cap per chain from `smartrouter_cache_entry_bytes`.

`--cache-latest-block-share` is how long an answer about the newest block is kept, as a share of the
chain's block time from 0 to 1. Such an answer is filed under the newest block the router knows, so
a request that arrives after the router has seen a newer block never finds it; while the router has
not, the share is the oldest the answer can be. Off (0), it is kept for an eighth of a block or the
non-finalized floor, whichever is longer, and a client that polls once a second on a chain with
six-second blocks is sent to a node nearly every time. Choose the share by how old an answer about
the newest block the router's callers accept
([docs/RESP-CACHE.md](../../docs/RESP-CACHE.md#answers-about-the-newest-block)).

`--additional-cache-metrics` adds the series that say why a lookup was skipped, what a lookup found
by kind of key, which looked-up requests another spelling of the same call would share a key with,
what was written and why a reply was not, how old the cached answers about the newest block are, what
a longer hold on them would save and change, and on a RESP backend the bytes stored and the entry
lifetimes: up to 112 series per method of a listener, 14 per listener and 7 per router
([docs/METRICS.md](../../docs/METRICS.md#the-additional-cache-series)). It also adds the `cache`
object to each request's `relay_end` event, which carries the same decisions for that request in up
to 191 bytes ([docs/RELAY-END-EVENT.md](../../docs/RELAY-END-EVENT.md#cache)). Without it the
router exports none of those series and writes no `cache` object.

### In-flight merge (`--inflight-merge`)

Identical reads that arrive while the first of them is still out to a provider each make their own
provider call: the cache holds nothing for them until that first answer is written. With
`--inflight-merge pod` the router sends one. The first read for a cache key leads; a read for the
same key that no cache tier served waits for the leader's answer and is answered with it. Requests
are identical when they have one cache key: the same request hash and the same block the entry is
filed under, on one listener.

| | |
| --- | --- |
| What can wait | A read on its first dispatch, where the cache lookup found nothing. A request the cache step skips takes no part: a write, a cross-validated request, one that carries `router-force-cache-refresh` or a node-steering directive, one whose answer is never cached. Nor does a read under a block tag the cache writes no entry for (`earliest`, `pending`, `safe`, `finalized`), a `latest` read while the router knows no tip, or a read steered to the upstream that took its caller's write (`--read-your-writes-window`). |
| What a waiter is answered with | The entry the leader's cache write decided to store, or a reply that write refuses for its size alone (`--cache-max-entry-bytes`). The waiter gets it as a cache hit would hand it the stored entry: its own JSON-RPC `id`, the same headers, and only when the entry is not older than the block the waiter's caller has seen. Any other leader's answer (a node error, an empty result the cache refuses, an answer about an older block than the key's) is shared with nobody. |
| How long it waits | Until the leader's answer, `--inflight-merge-wait` (1 s) or half the read's own attempt window, whichever comes first. Then it goes to a provider itself, and its hedge fires when it would have without the merge. A provider call older than that takes no new waiters. A request that arrives while the answer is being written to the cache is given it at once, for as long as the cache would serve it and for 5 s at most. |
| When a leader shares nothing | Its waiters go to a provider at once, and the key is not joined for 1 s, then 2 s, doubling to 30 s while it keeps ending with nothing; a shared answer resets it. Reads that poll for something that is not there yet lose one leader's time, not one per poll. |
| Retries and hedges | Go to a provider. Only a request's first dispatch leads or waits. |

It needs a primary cache (`--cache-be` or the `resp-cache` block), whose write decision is the rule
for what may be shared: without one the flag merges nothing, and the router says so at startup. With
a `cache-be` server that is down when the router starts, the flag merges nothing until the router
has connected to it, and the startup line says that. With `pod` the merge is inside one router
process; identical reads on two replicas each lead on their own.

`--inflight-merge store` joins the replicas too. It includes `pod`, and needs the `resp-cache`
block as the primary cache: on any other backend it runs as `pod`, and the router says so at
startup; `config_effective` writes the flag's value, `store`, either way. The read that leads its
key on its process takes a claim on the key in the store, in one call, before it goes to a provider.
A read that leads on another process finds the claim held and waits for it instead of sending,
within the same limit. When the holder's entry is written and its claim removed, the waiting read
looks the entry up and is served it as a primary cache hit, and so are the reads waiting on it in
its own process. Only a stored entry crosses processes: when the holder's reply is not stored, a
reply over `--cache-max-entry-bytes` included, the claim says so and the waiting read goes to a
provider. Every store failure does the same.
[docs/RESP-CACHE.md](../../docs/RESP-CACHE.md#in-flight-merge-claims) has the claim's key, lifetime
and cost. A router with one replica has nothing to join across processes and runs `pod`.

A merged reply reads as a cache hit wherever a reply names its provider: `Router-Provider-Address:
Cached`, `served_by` `Cached` on `relay_end`, `provider_address="Cached"` on the request counters.
A reply served across processes is one, of the primary tier. What tells either apart is
`smartrouter_inflight_merge_total{ending="served"}` by `layer`, the `merge` object on its
`relay_end` ([docs/RELAY-END-EVENT.md](../../docs/RELAY-END-EVENT.md#merge)),
`served_from="merged"` on `smartrouter_own_latency_milliseconds`, and under the `router-debug-relay`
directive the `Router-Cache-Merge` reply header. [docs/METRICS.md](../../docs/METRICS.md#the-in-flight-merge)
lists the endings, the reads the merge turned away and why
(`smartrouter_inflight_merge_not_joined_total`), and the queries. The saving is the provider calls the waiters did not make; the
cost is the wait of a request the leader ends up not answering, at most `--inflight-merge-wait`.

`POST /debug/reset-all` and `POST /debug/reset-cache` empty the merge's table with the cache: no key
stays held, and the next read for any key leads. A read already waiting is still answered by the
leader it waits on. The table is part of the cache step, so the resets' `cleared` list names no key
for it. With `store`, the flush the resets run takes the claims of every router process on the
prefix with the entries: a read waiting on another process's claim sees it gone, finds no entry and
goes to a provider. The other processes keep their own tables until they are reset themselves.

### Per-request time budget (`router-relay-timeout`)

A caller can send `router-relay-timeout: <Go duration>` (for example `300ms` or `5s`) to set the
request's attempt window: how long the router waits on one endpoint before it also tries the next.
The router bounds the value (MAG-3600):

- A value that is not a positive duration (`-45s`, `0s`, `abc`) is ignored, and the router's own
  window applies.
- A value under 300ms is raised to 300ms, about one round trip. A much shorter window hedges before
  any endpoint could answer, fanning one request out to every endpoint the retry limits allow.
- A value above the request's own budget is held to that budget. The own budget is what the
  router gives the request with no header: `--default-processing-timeout`, doubled for calls of
  50 CU or more, and six times it for hanging, stateful or 100+ CU calls. A call whose own window is
  longer still keeps it: a hanging call waits twice the chain's block time, so Bitcoin's
  `sendrawtransaction` gets about 20 minutes. By default the header reshapes hedging but cannot
  make the router hold a request longer than that.

A value below the router's own window replaces it. On most calls that only makes hedging sooner.
On a call whose budget comes from its own window, such as that Bitcoin write, it also shortens the
budget, as it did before these bounds.

A value at or above the request's own budget turns hedging off for that request. The window is also
the hedge interval, and the budget is never shorter than the window, so such a value makes the two
equal and a hedge could only fire as the budget runs out. Retrying after a failed attempt works as
it does without the header, but an endpoint that goes quiet holds the request for the whole budget,
and no other endpoint, primary or backup, is tried while it does.

`--max-caller-relay-timeout` lets callers extend the budget, up to its value:

```bash
--max-caller-relay-timeout 2m        # default 0: callers cannot extend a request's budget
```

A request extended this way is one of those: its window is its whole budget, so one quiet endpoint
can hold it for as long as the caller asked, up to the flag's value.

A reply to a request that carried the header includes `Router-Relay-Timeout-Applied`: the window the
router actually used, as a Go duration. Like the router's other reply headers, it is absent when the
request failed without any reply.

### Request tracing headers

A caller can label a request so it can be found again in the router's logs and matched to
their own records. Three headers are read, on every interface:

| Header | Log field |
| --- | --- |
| `X-Request-Id` | `request_id` |
| `X-Task-Id` | `task_id` |
| `X-Tx-Id` | `tx_id` |

On JSON-RPC, REST and Tendermint RPC they travel as HTTP request headers; on gRPC they travel
as request metadata (`x-request-id` and so on: gRPC lower-cases metadata keys in transit, and
the router accepts either casing). The values are stamped on the request's context as it enters
the listener. Each listener logs them on the info-level line it writes when a request arrives,
and the errors logged when that request's relay fails carry them too; in debug mode
(`--debug-address`), `/debug/logs?request_id=<id>` returns those lines. They are not forwarded
to the upstream node, which is sent only the request headers its chain's spec declares, and
they are stripped before the cache key is built, so two callers asking the same question under
different ids still share one cache entry.

The headers are read per HTTP request or gRPC call. A gRPC streaming call is one subscribe
request on its own stream, so its ids stay per request: they label the subscribe, not the
notifications the stream delivers afterwards. A WebSocket connection's upgrade request is not
read, so messages sent over a WebSocket carry no caller ids today. Reading the upgrade's ids
would not be the same fix: one socket multiplexes many subscriptions and requests, so those ids
would label every request on the connection rather than the one the caller tagged.

An HTTP request or a gRPC call needs no caller id to be found again: the router names it by its
GUID, in the reply's `Router-Guid` header, or in the error id of an error reply without one. In debug
mode, `/debug/relay-end?guid=<GUID>` returns that request's `relay_end` event as one JSON object
([docs/RELAY-END-EVENT.md](../../docs/RELAY-END-EVENT.md#reading-one-requests-event)). The
exceptions are a WebSocket message answered successfully and a gRPC stream opened successfully: their
replies carry no GUID, so their events, though kept, are found only through `/debug/logs`. Their
error replies do carry it, as `Error_GUID` or in the gRPC status text.

### The answers one request received (`/debug/relay-answers`)

In debug mode (`--debug-address`), `GET /debug/relay-answers?request_id=<Router-Guid>` lists the
answers one request's attempts handed back, in the order they reached the router (MAG-4358). The
id is the `Router-Guid` header of the reply, not the caller's `X-Request-Id`. A write goes to every
primary at once, and what its caller gets depends on that order: a refusal that arrives first is
held while the router waits for an acceptance. This route shows the order without a log line or the
metrics port. It is read-only, and reading it does not change any reply.

One row per answer, oldest first:

| Field | Meaning |
| --- | --- |
| `Seq` | per-process order key, taken as the answer reached the request. The router reads a request's answers in this order; only two answers handed over in the same instant can swap |
| `ArrivedAt`, `ElapsedMs` | when the answer arrived, to the second, and how long after the request's relay processing started, to the millisecond. Two answers of one request usually share an `ArrivedAt`: order them by `Seq`, and compare `ElapsedMs` for the time between them |
| `ChainID`, `ApiInterface`, `RequestID` | the request |
| `Method` | the request's api, named as `relay_end` names it: without its leading slash, capped at 256 characters, and `Default-REDACTED` for an unlisted api the request named by URL, whose name would be the caller's own path |
| `ProviderAddress` | who answered |
| `StatusCode` | the status the upstream answered with. A 5xx or 429 that failed the attempt keeps its status here. `0` means no status came back. On gRPC a call that succeeded reads `200`, and a node's error reads its gRPC status code, `1` to `16` |
| `Outcome` | `success`, `node-error` or `protocol-error`: what the router made of the answer. A JSON-RPC 5xx whose body is a request or data answer, which counts as the same body inside a 200, is `node-error`, and keeps the 5xx's status. `unread` means the answer arrived after the router had stopped reading for its reply: a write's other deliveries, or a cross-validation straggler (see `/debug/cross-validation-events` for those) |

A cache hit, the router's own health check and a subscription record nothing: a subscription is
served by the subscription managers, not the relay processor. Without `request_id` the route lists
every request's answers. An optional `limit` keeps the most recent N rows. The route answers
**503** when the recorder is not installed, so "nothing was recorded" never reads as "nothing
answered". The ring holds the last 4096 answers, and the `X-Relay-Answers-Dropped` header counts
the evicted ones.

### Usage telemetry (OTel)

Off by default. When enabled, the smart router emits two event types as
OTLP/HTTP logs to a host-local OpenTelemetry collector — `relay_usage` (one
per relay) and `optimizer_qos` (one per (chain, provider) per sampling tick).
The collector fans out to whatever backend(s) you choose (S3 / Kafka /
ClickHouse) via exporter YAML — no smart-router code change to swap
destinations. With `--usage-otel-enabled=false` the relay/QoS paths pay one
inlinable no-op call and nothing else.

```bash
--usage-otel-enabled                       # master switch (both event types); off by default
--usage-otel-endpoint "127.0.0.1:4318"     # OTLP/HTTP collector endpoint
--usage-otel-service-name "smartrouter"
--usage-otel-service-instance-id "$HOSTNAME-eth"  # default: hostname-pid
```

### Extensions no node offers

A caller asks for an extension, such as `archive`, with the `router-extension` request header
(comma-separated for several, in upper or lower case). `router-extension: none` asks for none: the
router does not add `archive` to an old-block read, any node can answer it, and its answer is cached
apart from the answers to requests without the header. When no node on the router offers an extension
the caller asked for, the request is still served, from a node without it, and the reply says so. So
does the reply to a request that
holds a write, which takes no extension, named or added by the router: extensions describe the blocks
a request reads, and a write reads none.

| Header | Value |
| --- | --- |
| `Router-Extension-Unavailable` | The extensions the request was served without, comma-separated: the ones the caller asked for with `router-extension` that no node on this router offers, and, on a request that holds a write, every one it would have taken, named or added by the router. The answer came from a node chosen without them, so a caller that needs one of them should not trust it. |

The header is absent when the request was served with every extension it asked for. On any request
but one that holds a write, it names only extensions the caller requested: one the router adds on
its own, such as `archive` for an `eth_call` deep behind the head, is never listed, and
`router-extension: none` never produces it. A request that holds a write takes no extension, so its
header names every one it would have taken: the ones the caller asked for, and one the router would
have added, such as `archive` for an old-block read in the same batch, so the client learns that
read was served without it. The header arrives as an
HTTP response header on JSON-RPC, REST and Tendermint RPC, and as response metadata on gRPC;
messages over a WebSocket carry no headers.

A node configured with an extension offers it only while it serves it. When the only nodes
declaring one were refused it at startup, were unreachable then, or cannot take the request, the
request is served from a node without it and the reply says so the same way.

On the operator side the router logs a WARN once per extension per endpoint, the first time a
reply reports it, naming the extension, chain and interface, and counts every such request in
`smartrouter_extension_unavailable_total{spec, apiInterface, extension}`
([METRICS.md](../../docs/METRICS.md#extensions-no-node-offers)). The WARN says a gap exists; the
counter says how much traffic depends on it. Its `extension` label only takes names the spec
defines, so a caller sending made-up values cannot grow it. Neither covers an extension a write does
not take: the deployment lacks nothing.

## Upstream response headers

The router does not pass an upstream's response headers through to the client. Before its
own headers are appended, the reply keeps only:

| Kept | Why |
| --- | --- |
| `Content-Type`, `Content-Encoding` | the client needs them to decode the body (`common.TransportReplyHeaders`) |
| `Retry-After`, `Date` | a 429's wait is computed from them: an HTTP-date `Retry-After` is measured against the upstream's own `Date`. `Date` is kept for that reading; the HTTP response the client sees carries fasthttp's own |
| headers the chain spec declares in the reply direction (`pass_reply`, `pass_both`, `pass_ignore`) | part of that chain's API contract: today the Cosmos block-height header and Aptos's eight ledger-state headers, pagination cursor included. Resolved for the whole API interface, not the matched collection: Aptos declares them on its GET collection, its nodes send them on POST too, and the Aptos Rust SDK fails a call that comes back without all seven |

A REST upstream's reply that names no `Content-Type` is labelled by its body, where JSON-RPC,
Tendermint RPC and GraphQL, which relay JSON bodies only, send `application/json`:

| Body of a REST reply with no `Content-Type` | The client reads |
| --- | --- |
| any valid JSON value: an object, an array, a string, a number, `true`, `false` or `null`, a byte order mark ahead of it allowed | `application/json; charset=utf-8` |
| any other valid UTF-8 | `text/plain; charset=utf-8` |
| bytes that are not UTF-8 | `application/octet-stream` |
| empty | no `Content-Type` |

One reading serves a reply relayed as it came, a node error included, and a failed relay's reply.
A `Content-Type` header with no value names no type, so the body is read. A relayed reply with a
`Content-Encoding` other than `identity` and no `Content-Type` is not read, since its bytes are
encoded: it keeps `application/json`. The rule is `restUntypedReplyContentType` in
`protocol/chainlib/rest_reply_content_type.go` (MAG-6399).

Everything else the upstream or its CDN sends — server and ray ids, its CORS policy, cookies,
quota counters, product headers — is dropped, and so is any header an upstream sends under a
name the router owns (`router-*`, `Provider-Latest-Block`,
`status-code`), whether or not a spec lists it. A cache hit goes through the same filter
when it is served, from either tier, so an entry written by an older router or read from the
secondary cache replays the same reduced set (`docs/SECONDARY-CACHE.md`). The filter is
`common.FilterUpstreamReplyMetadata` in `protocol/common/reply_headers.go`, run once on the live
path in `SendDirectRelay`, on a primary hit when it is served, and on a secondary hit inside
`performance.SanitizeForeignCacheReply`; the spec's directives come from
`ChainParser.ReplyHeaderDirectives` (MAG-3104).

## Architecture

```
User Request --> Smart Router --> Provider Selection (QoS-based)
                      |
                Try Primary Providers
                      |
               [If all fail] --> Try Backup Providers
                      |
               Cache Response (optional)
                      |
               Return to User
```

## Failover Flow

1. **Primary Attempt**: Tries direct-rpc providers first (best QoS selected)
2. **Failure Detection**: Detects errors, timeouts, or unavailability
3. **Automatic Failover**: Switches to backup providers transparently
4. **Recovery**: Monitors primary providers and switches back when healthy

## Monitoring

```bash
# Prometheus metrics
curl http://localhost:7779/metrics

# Health check
curl http://localhost:3333/router/health
```
