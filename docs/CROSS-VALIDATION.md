# Cross-Validation

Cross-validation fans a single **read** request out to several upstream providers in
parallel, hashes each successful response (`SHA256(reply.data)`), and only returns an
answer once a **quorum** of providers agree on the same hash — optionally requiring the
agreeing providers to span multiple distinct vendor **groups**. It defends against a single
compromised or buggy provider returning a wrong-but-well-formed answer.

Providers that return the same data with different fields still agree: when no hash reaches
the quorum, a reply that enough providers contain in full forms it. See
[Replies that differ in shape](../protocol/rpcsmartrouter/README.md#replies-that-differ-in-shape).

This page is the **operator-facing setup guide**: how to wire it from a config file, with
two ready-to-run example configs. For the full knob/header/failure-reason reference and the
internals (outlier handling, per-group quorum selection, gRPC trailers), see the in-package
reference: [`protocol/rpcsmartrouter/README.md` → Cross-Validation](../protocol/rpcsmartrouter/README.md#cross-validation).

## When to use it

Cross-validation trades latency and upstream cost (you pay for N relays instead of 1) for
**answer integrity**. Reach for it on high-value, deterministic reads where a single wrong
answer is expensive — balances, receipts, `eth_call` against a contract — not on every
method, and never as a substitute for the stateful fan-out on writes.

## Two ingredients

Cross-validation only does something useful when both pieces are present:

1. **Multiple distinct sources per `chain<>interface`.** A quorum drawn from one vendor is
   not independent confirmation. Configure ≥ 2 providers for the same `(chain-id,
   api-interface)`, each tagged with a `group-label` (vendor / operator / region). Providers
   with no label fold into the implicit `"default"` group.
2. **A policy (or caller headers) that mandates a quorum.** Either a per-request header
   (`router-cross-validation-*`) or a per-method `cross-validation:` policy block. The two
   compose as `clamp(caller, floor, cap)`.

```yaml
direct-rpc:
  - name: eth-publicnode
    group-label: "publicnode"    # <-- group A
    chain-id: ETH1
    api-interface: jsonrpc
    node-urls:
      - url: https://ethereum-rpc.publicnode.com
  - name: eth-tenderly
    group-label: "tenderly"      # <-- group B
    chain-id: ETH1
    api-interface: jsonrpc
    node-urls:
      - url: https://mainnet.gateway.tenderly.co

cross-validation:
  policies:
    - chain-id: ETH1
      api-interface: jsonrpc
      method: eth_getBalance
      enabled: true              # mandate CV even with no caller headers
      agreement-threshold: 2     # 2 identical responses form the quorum
      max-participants: 2        # fan out to both
      min-groups: 2              # the quorum must span both groups (publicnode + tenderly)
```

### How caller headers compose with a policy

Each numeric knob resolves as `clamp(caller, floor, cap)`. The scalar shorthand above
(`agreement-threshold: 2`) means `{floor: 2}` — a **floor** is an operator *minimum* the
caller may exceed, so on that policy a caller asking for a stricter quorum gets it. A **cap**
is an operator *maximum*, and it bounds how strict a caller may ask to be: a request above the
cap is clamped down to it, and a knob written with `floor == cap` is pinned to that value
whatever the caller sends.

```yaml
      max-participants: { floor: 3, cap: 3 }     # pinned: a caller asking for 6 gets 3
      agreement-threshold: { floor: 2, cap: 3 }  # caller may raise 2 -> 3, and no further
```

Under `enabled: true`, a knob written without a floor is floored at its default: 3 for
`max-participants`, 2 for `agreement-threshold`, 1 for `min-groups` (MAG-2784). So
`enabled: true` alone still lets a caller ask for more, never for less: a caller sending
`agreement-threshold: 1` gets 2. A floor written in the policy replaces the default, whether it
is lower or higher, and a cap below the default still wins.

So the shorthand "a caller may make cross-validation stricter, never weaker" holds only **up
to the configured cap**. The cap is the one *configured* mechanism by which the router validates
less strictly than a caller asked, and it is an explicit operator decision — an operator who
wants a method's fan-out pinned regardless of caller headers sets `floor == cap`, and one who
wants the headers ignored outright sets `forbid-caller-cv: true`. One unconfigured mechanism
also does: a method in the stateful category ignores the caller's headers outright, whatever
they contain (see [Caveats](#caveats)).

With no policy for a **stateless** method the caller's headers are the only authority, and any
self-consistent shape is honored — including the degenerate `max-participants: 1` with
`agreement-threshold: 1`, which returns `router-cross-validation-status: success` after a
single response because the requested quorum of one was met. Nothing is compared in that
case; `…-all-providers` and `…-agreeing-providers` each list the one provider queried, so a
client that needs real corroboration should read those lists rather than `status` alone.

### Naming the groups a request may ask

A caller can limit a cross-validated request to the providers of some groups, with one more
request header:

```
router-cross-validation-max-participants: 2
router-cross-validation-agreement-threshold: 2
router-cross-validation-groups: external
```

The value is one `group-label`, or several separated by commas. The providers with no label are
the group named `default`.

- **It changes who can be asked, and nothing else.** Every provider of any other group, primary
  or backup, is left out of that request, the way `router-providers-block` leaves a named
  provider out. The two numbers, the response headers and an operator's policy work as before,
  on the providers that remain.
- **Too few providers in the named groups is refused before any provider is asked**, with
  `router-cross-validation-failure-reason: insufficient-capacity`. A name no provider carries
  ends the same way. The router does not fill the request from another group.
- **On a request that is not cross-validated it is refused** as invalid cross-validation headers.
  A caller who names groups and forgets the two numbers gets an error, never an answer from
  any provider. The one exception is the next point.
- **Where the caller's cross-validation headers are ignored, this one is ignored too:** on a
  method in the stateful category, on a method with `forbid-caller-cv: true`, and on a
  subscription (`eth_subscribe` and the like), which reads no cross-validation header at all.
  Such a request is served as if it carried no cross-validation header: any provider may answer
  it, and there is no error. One of them is still cross-validated: a GraphQL request that bundles
  a root under a mandated policy with a root under `forbid-caller-cv` runs the policy's
  cross-validation over every group. A caller that relies on the groups reads
  `router-cross-validation-all-providers` on the reply, which lists the providers asked. A reply
  without it was not cross-validated, and a reply that lists a provider outside the named groups
  was not limited to them.
- **Under an operator's policy** the header narrows the policy's cross-validation as well, with
  or without the caller's two numbers. The policy's own rules then apply to the named groups:
  a policy with `min-groups: 2` and a caller naming one group is refused as
  `insufficient-groups`, and `max-participants: primary` or `all` asks for more providers than
  the named groups hold, so it is refused as `insufficient-capacity`.
- **Backups follow the primaries the request may ask.** A backup of another group is left out
  like any other provider of it. A backup of a named group is not counted by the capacity check,
  and joins the way a backup joins without the header: once no primary the request may ask can
  take it. With the header those are the named groups' primaries alone, so when one of them
  cannot take a session while the providers are chosen (at its session limit, or every endpoint
  out of rotation), a backup of a named group takes its place, where without the header another
  primary would.

A use for it: a deployment labels its own nodes `internal` and third-party nodes `external`,
and one client asks "what do the third-party nodes agree on" without that question ever being
answered by one of its own nodes. Normal traffic, which sends no such header, is not affected.

### Comparing one field of the reply

Two honest providers can hold the same block and still send replies that differ. Seen between two
vendors of one chain: the same `hash`, and `size` is `0xf6d7` on one and `0xf6d6` on the other. The
whole replies do not agree, and the request fails `no-agreement`. A caller that needs only one value
to be proven can name it, with one more request header:

```
router-cross-validation-max-participants: 2
router-cross-validation-agreement-threshold: 2
router-cross-validation-compare-field: result.hash
```

The value is the path of one field: its keys separated by dots, from the top of the reply as the
provider sends it. On JSON-RPC and Tendermint RPC the path starts with `result` (`result.hash`, or
`result` for a plain value); `jsonrpc` and `id` are the same in every reply and are refused. On REST it starts at the document (`block_id.hash`). A path cannot go into an array, and a
key that holds a dot cannot be named. A field that is an object or an array is compared whole.

- **Only that field is proven.** The reply is one provider's, unchanged, and nothing vouches for the
  rest of it. `router-cross-validation-compared-field` on the reply names the field that was
  compared. When that header is absent, the whole reply was compared.
- **The reply is not written to the cache**, because later callers would be served it without that
  notice. A cross-validated reply that was compared whole is cached as before.
- **A reply without the field never counts toward agreement.** That holds for a missing field, a
  `null`, an empty reply and a reply that is not JSON. Two of them do not agree with each other.
  Such a provider is listed in `router-cross-validation-disagreeing-providers`, and it is not counted
  in `smartrouter_cross_validation_mismatch_total`: it showed no other value.
- **When no reply carries the field the reason is `compare-field-missing`**, not `no-agreement`. Check
  the path first; the requested object may also not exist.
- **Values are compared exactly as sent.** `0xAB` and `0xab` differ. Containment
  ([Replies that differ in shape](../protocol/rpcsmartrouter/README.md#replies-that-differ-in-shape))
  has no part in it.
- **An operator's policy wins.** On a method with an `enabled: true` policy the header is ignored,
  whatever it holds, and the whole reply is compared. Otherwise a caller could name a field that is
  the same in every reply (`jsonrpc`), and the policy would check nothing. The caller sees it by the
  absent `router-cross-validation-compared-field`.
- **A header the router cannot use is refused** as invalid cross-validation headers: a value that is
  not a path (an empty key, a space, more than 128 characters), a JSON-RPC
  path that does not start with `result`, a request without the two numbers, a JSON-RPC batch, and gRPC, whose replies are not JSON.
- **Where the caller's cross-validation headers are ignored, this one is ignored too**, in the cases
  listed for the groups header above.
- **Over a WebSocket it is ignored, not refused.** The caller's cross-validation headers have no
  effect on a WebSocket connection.

### max-participants: every configured upstream

`max-participants` also accepts two string values instead of a number (MAG-2783):

```yaml
      max-participants: primary   # every non-backup upstream for this chain and interface
      max-participants: all       # every upstream, backup tier included
```

Both resolve to a floor, exactly like the numeric shorthand (`max-participants: 2` means
`{floor: 2}`) — a caller may still ask for *more* via the header, though there is nothing
left to give once every configured upstream is already in the fan-out. `primary` counts the
same `direct-rpc` providers the group-diversity fan-out already draws on; `all` adds
`backup-direct-rpc` on top.

Both count only the providers that can take the request's method on its add-on and extensions. A
provider whose node urls' `methods` lists leave the method out of that route is not one of the
request's candidates, so `primary` and `all` leave it out as well. With three primaries and one
restricted to `eth_call`, `primary` is 2 for an `eth_getBalance` and 3 for an `eth_call`. The same
holds per add-on: when one primary's archive url lists other methods, `primary` is 2 for an archive
`eth_call` and 3 for a plain one.

A methods list alone therefore never leaves `primary` or `all` unmet while every configured provider
is up. A configured provider that is down still refuses the policy, as before. One that failed its
startup verification is counted as able to take every method until it is admitted, even when its
lists would leave it out, so the policy is refused while it is out.

A number is the operator's: `max-participants: 3` on a method only two providers have a url for is
refused with `insufficient-capacity`, and the startup check predicts it (below).

**A backup that `all` folds in is a group in the quorum.** When the quorum counts groups for
`min-groups`, a backup's answer counts under its own `group-label`, or under the implicit
`"default"` group when it has none: the same rule as for a primary. So with primaries in groups
`a` and `b` and an unlabeled backup, one primary of group `a` agreeing with the backup meets
`min-groups: 2`. Give each backup the `group-label` of its vendor, or it can stand in for a group
it does not belong to. The request-time `insufficient-groups` check and the selection still count
the primaries' groups alone, so a backup never makes a request pass that check.

Resolution happens once the router knows the endpoint's real provider counts (after dialing,
before serving), and for each request, by its method. From there the two strings behave like the
equivalent number: the same `insufficient-capacity` / `insufficient-groups` guards apply, and a
request can still be refused if a primary that can take its method is down and nothing backfilled
the shortfall. For `all`, the `insufficient-capacity` guard counts the backups that can serve the
request (not blocked, serving its addon and extensions, and with a url for its method) beside the
primaries; for `primary` and a number it counts the primaries alone.

## Worked examples

Two bundled example configs demonstrate the full setup end to end:

| Example config | What it shows |
| --- | --- |
| [`config/smartrouter_examples/smartrouter_cosmos.yml`](../config/smartrouter_examples/smartrouter_cosmos.yml) | **Two** distinct sources per Cosmos Hub interface (PublicNode · Polkachu), each `group-label`'d — the *fleet* a diversity policy needs. No policy block, so it's caller-driven until you add one. |
| [`config/smartrouter_examples/smartrouter_multichain_cross_validation.yml`](../config/smartrouter_examples/smartrouter_multichain_cross_validation.yml) | A full multi-chain fleet with **two** sources per `chain<>interface` (PublicNode + a second public vendor) **and an active `cross-validation:` policy block** mandating `min-groups: 2` corroboration on `eth_getBalance`, `eth_getTransactionReceipt`, Solana `getEpochInfo`, and a Cosmos Hub REST bank balance. |

Its plain (no-policy) sibling, [`smartrouter_multichain.yml`](../config/smartrouter_examples/smartrouter_multichain.yml), has the same two-source-per-interface fleet but leaves cross-validation off — diff the two to see exactly what the `cross-validation:` block adds.

Run the cross-validating multichain example:

```bash
smartrouter config/smartrouter_examples/smartrouter_multichain_cross_validation.yml \
  --use-static-spec specs/ --skip-websocket-verification
```

At startup the router logs the resolved provider→group layout and **rejects** a policy the
configured fleet can never satisfy (e.g. `min-groups: 3` with only two groups), so a
misconfiguration fails fast rather than silently degrading. It also rejects a policy that could never
apply at all: one whose `chain-id`/`api-interface` no endpoint serves, or whose `method` the spec does
not serve. A REST policy names the spec's path template, not the gRPC method name. These two refusals
happen before any endpoint binds its listener — the spec-backed checks run as each endpoint loads its
spec and wait on a boot barrier, so one refused policy stops the whole router before it announces itself,
rather than after some endpoints are already serving.

Three cases are warnings instead, and none of them stops the router: a provider that is down when the
router starts, a `max-participants` or `min-groups` larger than the configured primaries that can take the
policy's method can meet (never a startup error; a provider whose node urls' `methods` lists leave the
method out is not counted), and an
endpoint with no configured primary at all (cross-validation never draws on backup providers, so a policy
there can never be met). See the `ATTENTION` rows under [Troubleshooting](#troubleshooting).

A `floor` or `cap` only clamps a caller's headers under `enabled: true` today; a bound written on a
policy that does not also enable cross-validation changes nothing at request time, but is still checked
here for naming a chain/api and method the router serves.

## What the caller sees

A cross-validated response carries headers describing the quorum
(`router-cross-validation-status`, `…-agreeing-providers`, `…-disagreeing-providers`,
`…-pending-providers`, and on failure `…-failure-reason`, `…-plurality-size` and
`…-plurality-providers`). The quorum early-exits once the
threshold is met, so a provider that answers too late is reported as **pending** rather than
silently dropped — `disagreeing-providers` only ever lists dissent the router actually received,
and the straggler's late answer is still compared against the consensus asynchronously (log +
`smartrouter_cross_validation_straggler_total`). The router does **not** auto-retry on a quorum
failure — the structured signal lets the client decide whether to retry (quorum-time reasons) or
fall back (structural reasons). Header names, the closed failure-reason enum, and the gRPC-trailer
caveat are tabulated in the [in-package reference](../protocol/rpcsmartrouter/README.md#response-headers).

A router started with `--debug-address` additionally serves `GET /debug/cross-validation-events`, a
read-only per-request record of the dissent it observed (which provider, which group, which
recording path) for test suites that cannot scrape the metrics port — see
[Reading recorded dissent](../protocol/rpcsmartrouter/README.md#reading-recorded-dissent).

Separately, and **not** debug-gated, every cross-validated request — agreement or dissent, success or
failure — emits one structured compliance log record (digests and metadata only, never a body), always
on regardless of `--log-level` — see
[Compliance record](../protocol/rpcsmartrouter/README.md#compliance-record-always-on-not-debug-gated).

## Caveats

- **Writes.** Cross-validation does not apply to a method in the stateful category, by either
  route. An *operator policy* on one is rejected at startup, and the *caller-header* path is
  ignored on one — the request routes by its category and the headers have no effect, whatever
  they contain. No policy is needed for that (MAG-3603): cross-validating a broadcast only one
  node can accept cannot reach any agreement threshold, so the router used to answer HTTP 500
  after the transaction had already been submitted. `forbid-caller-cv: true` is for a
  **stateless** method an operator wants protected from caller-driven cross-validation.
  Caveats: the rule keys on the spec's stateful category, so it is only as right as the spec — a
  read the spec marks stateful loses caller cross-validation, and a submit it does not mark
  stateful is not covered. The shipped lava-specs mark the cosmos `tx` REST encode, encode/amino,
  decode and simulate endpoints `stateful: 0` (MAG-4034) and Aptos `POST /transactions` and
  `/transactions/batch` `stateful: 1` (MAG-4035); the in-repo `specs/` mirror predates both fixes.
  A malformed header pair on a stateful method (a value that does not parse, one header without
  its companion, a threshold above `max-participants`) used to refuse the request before anything
  was dispatched; it is now ignored like a well-formed pair, and the request goes out as a write.
  A `forbid-caller-cv: true` policy written on a stateful method under the earlier advice is now
  redundant; it still loads and is harmless.
- **The readiness health check is not cross-validated.** The router's own health check crafts a
  latest-block request (`eth_blockNumber`, `/cosmos/base/tendermint/v1beta1/blocks/latest`, whatever
  the spec tags) and takes one provider's answer. A policy on that method does **not** apply to it,
  deliberately: the check asks whether a provider can answer, and a single answer can never meet an
  agreement threshold above 1, nor a `min-groups` floor above 1. Before MAG-3746 the policy did
  apply, so every health check failed for as long as the policy stood — `/readyz` answered 503
  after each one and, under a readiness
  probe on that path, the pod never became Ready, while its providers were healthy and client
  requests were passing with the agreement the policy asked for. (A successful client request flips
  the flag back to healthy until the next check, so the 503 was persistent rather than literally
  uninterrupted.) With the agreement threshold as the only knob, a threshold of 1 was unaffected —
  one session is not fewer than one — and 2 and 3 were refused; with the reported policy's
  `min-groups: 2` the group floor refused even threshold 1. `TestHealthRelayUnderThePreFixWiring`
  pins both against the pre-fix wiring, and `TestSendCraftedRelays_IgnoresCrossValidationPolicy`
  drives the real health path under the same policies now. The exemption leaves one trace at
  runtime: under `--debug-relays` each health relay logs `caller cross-validation headers ignored`
  with `reason=internal relay: the router's own health check is never cross-validated`.
- **Readiness does not attest that a cross-validated method has quorum capacity.** It never did for
  any other method, and since MAG-3746 it does not for the latest-block one either. `/readyz`
  answers for the chain — can it serve relays — so a policy temporarily short of participants or
  groups leaves it 200 while requests for *that* method are refused with `insufficient-capacity`.
  That is deliberate: gating a whole chain and interface on one method's quorum is the over-coupling
  MAG-3746 was. Alert on the cross-validation failure series for policy capacity, not on readiness.
- **A cross-validated request goes only to providers the router trusts to hold its answer.**
  - **Never a blocked provider (MAG-2785).** When selection runs out of providers, an ordinary
    request ends the failover cascade on the blocked list. A cross-validated one stops before it
    and fails `insufficient-capacity`: a blocked provider's answer would count as a vote.
  - **Never a provider known to be below the block it names (MAG-2786).** A node asked for a
    block it does not have answers as if the block did not exist (`{"result": null}` on EVM, with
    no error). So two lagging providers used to agree on "not found" and outvote the one that held
    the block. A request for an explicit height goes only to providers that are not known to be
    below it. A provider one of whose urls has been seen at or above the height holds it. A
    provider is below it when every one of its urls has been polled recently and is below it, or,
    with no recent poll, when its last known block is below it. A provider whose block is unknown
    stays eligible. `latest` and the other tags are not held to a height, and historical reads
    still use providers behind the tip. A read that is not cross-validated uses the same test
    (MAG-4213) only to choose the providers that hold the block first, and only on a recent poll:
    when none is left it goes to the others, since its answer is not a vote.
  - **A block no provider has reached yet fails `insufficient-capacity`**, until one does. A
    client following the head under cross-validation gets that failure, not a validated `null`,
    for the next block.
- **Cost & latency.** N relays per request. Scope policies to the methods that warrant it.
- **A field only some providers send can be missing from the reply.** When providers differ only
  by a field some of them add, the delivered reply is the one every counted provider sent in
  full, so the added field is absent unless enough providers send it. A client that needs such a
  field asks for a quorum among providers that all send it. Two providers that each add a field
  of their own do not agree. See
  [Replies that differ in shape](../protocol/rpcsmartrouter/README.md#replies-that-differ-in-shape).
- **A group smaller than the agreement threshold is an availability risk.** Cross-validation
  does not retry or hedge, and a backup joins a request only when it is selected (see
  `max-participants: all` above): none stands in for a provider that goes quiet. With
  `min-groups: 2` and a group of one provider,
  that provider going quiet can leave the quorum only group diversity short. When the
  attempt window expires with the agreement count met, and only providers from groups
  smaller than the threshold could still complete a quorum, the request fails
  `diversity-unmet` (or `group-quorum-unmet` in per-group mode) at once, rather than waiting
  out the processing budget. This is the same window that paces hedging: usually
  `--min-relay-timeout`, but longer for a heavy or hanging method. The spec's `timeout_ms` or
  the caller's `router-relay-timeout` replaces it where set. A provider in such a group that is
  slower than the window fails the request when the quorum cannot be completed without it,
  even if it would have answered within the budget. While a provider from a group at least
  as large as the threshold could still complete a quorum, on any response, the request
  keeps waiting as before. In per-group mode a group smaller than the threshold cannot
  corroborate a response on its own, so there the early stop only ends a request that could
  no longer succeed. The router warns at startup when a group is smaller than the
  threshold; give every required group at least as many providers as the threshold.
  This early stop applies only when cross-validation policies are loaded (a
  `cross-validation:` block): the group sizes it reads are recorded at startup together
  with that warning. Cross-validation turned on by caller headers alone, with no policies
  loaded, does not treat any group as smaller than the threshold, so a quiet provider still
  counts as able to complete the quorum and the request waits out the processing budget
  as before. It stops at the window only when no provider still in flight could complete
  a quorum at all, which cannot change the outcome.
- **Public endpoints are best-effort.** The example fleets use rate-limited community
  endpoints; for production, point at your own nodes or keyed gateways.
- **No value-threshold escalation.** There is no knob that raises a method's policy for an
  individual request based on the value it carries (parsing `eth_sendRawTransaction` for a
  native amount, decoding ERC-20 calldata). That was descoped; a method's policy is the same
  for every client request to it (the router's own health check is the one exception — see above). Callers that need a stricter quorum on a specific request can still
  ask for one with the headers, up to the policy's cap.

## Local testing lanes

Two lanes, each bringing up its own stack, checking itself, and then printing how to drive
it by hand. They run the **same six simulator providers**, so the only interesting difference
between them is the configuration — which is the point of the second one, since comparing a
configured router against an unconfigured one is the backwards-compatibility claim.

| Lane | Covers |
| --- | --- |
| [`scripts/pre_setups/init_smartrouter_cv_demo.sh`](../scripts/pre_setups/init_smartrouter_cv_demo.sh) | Six simulator providers in three groups, seven policies. Sub-demos `--uc1` `--uc2` `--uc4` `--uc5` `--uc6` (or `--all`) drive per-method policy, group diversity, mismatch metrics, the structured failure signal, and outlier exclusion. |
| [`scripts/pre_setups/init_smartrouter_cv_default.sh`](../scripts/pre_setups/init_smartrouter_cv_default.sh) | The same six providers with **no** `cross-validation:` block and **no** group labels — the pre-feature shape, proving existing deployments and callers are untouched. |

**Run them one at a time.** Their router ports are distinct, but the simulator is shared
mutable state and both lanes drive the same provider ids, so a dissent injected by one is a
fixture the other is relying on. Neither lane ever issues the simulator's unscoped
`POST /reset/all` — each states the providers it owns explicitly — so they leave *other*
harnesses alone, but they cannot help colliding with each other.

Both are ownership-safe: they reclaim only the process they recorded starting (pid plus a
start-time fingerprint), never run `killall`, and **refuse to start** if their ports are held
by anything else, printing a ready-made override. Generated configs land in `debugging/`,
which is gitignored. Tear down with `--stop`; `--status` reports what is up.

They drive the sibling **`provider_simulator`** rather than real endpoints, because half of
these behaviours only exist when providers *disagree* and real endpoints agree on finalized
state — a shared-truth fleet can never manufacture a dissent. The simulator's per-method body
override returns a valid-but-divergent result, which is exactly the one input the mismatch
surface admits: a successful content outlier on a deterministic method. Its latency knob
decides who wins the race to quorum, so the reply-time and straggler paths are selected
deterministically rather than by luck. Point the lanes at a checkout with `SIM_DIR=…` if it
does not sit next to this one.

The router-side unit tests need no infrastructure:

```bash
go test ./protocol/rpcsmartrouter -run 'CrossValidation|Quorum|Group' -v   # policy resolution, fail-fast, event recorder
go test ./protocol/relaycore     -run 'Diversity|Straggler|Quorum'   -v   # quorum computation, group selection, the async watcher
go test ./protocol/metrics       -run 'CrossValidation'              -v   # label shapes and cardinality
```

## Walkthrough

Six scenarios. The first five run against one router that stays up between them, so you can
interleave your own `curl`s; the sixth is the second lane.

### Setup

```bash
scripts/pre_setups/init_smartrouter_cv_demo.sh
```

| | Where | Role |
| --- | --- | --- |
| provider_simulator | control `127.0.0.1:19000`, eth-sim on `18545-18547` + `18560-18562` | six upstreams whose answers you control |
| Smart Router | `0.0.0.0:3396`, metrics `:7794`, debug `:6796` | seven policies over three provider groups |

The fleet is deliberately lopsided in a useful way — three groups of two:

```yaml
tier-1   sim-1  sim-2
external sim-3  sim-4
archive  sim-5  sim-6
```

It ends with a self-check, so a broken stack is caught before you start:

```
[Smoke] policy load -> fan-out -> quorum
    router /router/health                  200
    policies loaded                        policies=7
    distinct groups                        distinctGroups=3
    mandated cross-validation              success
    agreeing providers                     sim-1,sim-4

  SMOKE PASS — the stack is demo-ready.
```

`policies=7` and `distinctGroups=3` come from the router's own startup line — the resolved
provider→group layout, logged once so an operator can confirm the diversity a config actually
yields rather than the diversity it looks like it asks for. `distinctGroups`, `groupSizes` and
`groupAssignments` describe the primaries that passed verification and are serving;
`configuredGroups`, `configuredGroupSizes` and `configuredGroupAssignments` on the same line
describe the configured fleet the startup checks judged. The two differ only while a primary
that failed verification is out. `policies` and `methods` count only the policies of that
line's own endpoint; `methods` names each as `policy #N <method>`, its position in
`cross-validation.policies`.

Knobs, all optional: `SIM_DIR` for the simulator checkout, `ROUTER_PORT` / `METRICS_PORT` /
`DEBUG_PORT` / `NEG_PORT` to move ports, `SKIP_SMOKE=1`.

### 1. A method's policy outranks what the caller asked for (UC-1)

```bash
scripts/pre_setups/init_smartrouter_cv_demo.sh --uc1
```

```
[1] 'eth_getBalance' has a policy with enabled: true — no caller headers sent
    status                                 success
    all-providers                          sim-1,sim-2,sim-3,sim-4,sim-5,sim-6
    agreeing-providers                     sim-2,sim-3

[2] 'eth_getBlockByNumber' has NO policy and the caller sent no headers
  PASS  not cross-validated — a policy is scoped to its own method

[4] 'eth_gasPrice' carries forbid-caller-cv — the same headers are IGNORED
  PASS  cross-validation is off for this method whatever the caller asks

[5] precedence on 'eth_getCode' — floor 2/cap 3 threshold, max-participants pinned to 3
    a caller asking for MORE than the cap is clamped down to it:
    requested                              max-participants 6, threshold 6
    all-providers                          sim-2,sim-4,sim-6
    a caller asking for LESS than the floor gets the floor:
    requested                              max-participants 1, threshold 1
    all-providers                          sim-1,sim-4,sim-6
```

Step 5 is the answer to "which wins, the header or the policy?": **neither, categorically** —
each knob resolves as `clamp(caller, floor, cap)`. A caller who asks for six providers on a
capped method gets three; a caller who asks for one gets three as well. The two directions are
the same rule, and `forbid-caller-cv` (step 4) is the escape hatch for a method where the
caller should have no say at all.

The resolution is logged per request at debug level (`CrossValidation mode enabled
(policy-resolved)`), so you can see which authority produced the numbers a given relay used.

### 2. A quorum that isn't independent is not a quorum (UC-2)

```bash
scripts/pre_setups/init_smartrouter_cv_demo.sh --uc2
```

`eth_getTransactionCount` carries `min-groups: 2`. The interesting case is the failure: every
provider outside `tier-1` is made to answer a *distinct* wrong value, so the only pair that
agrees is `sim-1` + `sim-2` — a legitimate count quorum, drawn entirely from one vendor.

```
[2] a count quorum that all came from ONE group must be REJECTED
    status                                 failed
    failure-reason                         diversity-unmet
```

`eth_call` uses the stronger form (`per-group-quorum: true`): each of two groups must reach
its *own* quorum of two and the winners must then agree. Breaking one provider in every group
leaves no group able to reach its internal quorum:

```
[4] break ONE provider in EVERY group — no group can reach its own quorum
    status                                 failed
    failure-reason                         group-quorum-unmet
```

Two distinct reasons for two distinct policies, which is what lets a client tell "the fleet
disagreed" from "the fleet agreed but not diversely enough".

The lane then starts two throwaway routers with policies the fleet can never satisfy, and both
refuse to boot:

```
[5] a policy the fleet can NEVER satisfy is refused at STARTUP, not per request
  PASS  refused to start — min-groups: 4 over a 3-group fleet
        ERR cross-validation min-groups policy cannot be satisfied: configured provider groups are fewer than required
  PASS  refused to start — per-group-quorum with max-participants 3 < 2 * 2
        ERR invalid cross-validation configuration error="… per-group-quorum needs max-participants >= min-groups * agreement-threshold"
```

The second one is caught by the config preflight, before a single provider is dialled. A
misconfigured diversity policy is a deployment error, not a per-request failure — so it costs
you a failed rollout rather than a silent quorum you were not actually getting.

### 3. Divergence after quorum reaches the alerting surface (UC-4)

```bash
scripts/pre_setups/init_smartrouter_cv_demo.sh --uc4
```

`sim-6` (group `archive`) is made to answer first, and to answer wrong:

```
[1] reply-time dissent: sim-6 (archive) answers FIRST and answers wrong
    status                                 success
    disagreeing-providers                  sim-6
    mismatch_total{group=archive}          0 -> 1

smartrouter_cross_validation_mismatch_total{apiInterface="jsonrpc",finality="finalized",group="archive",method="eth_getBalance",spec="ETH1"} 1
```

The request succeeded — the honest majority answered — and the divergence is still visible.
The labels are the point: `group` rather than provider address keeps cardinality bounded and
stable enough to alert on, and `finality="finalized"` is the high-signal case, because
divergence on settled state cannot be explained away as propagation lag. That label is why the
lane queries block `0x1000000` rather than `latest`.

The second scenario delays the same outlier past the quorum early-exit, so it is still in
flight when the reply ships:

```
[2] straggler dissent: the SAME outlier, delayed past the quorum early-exit
    status                                 success
    pending-providers                      sim-1,sim-3,sim-5,sim-6
    straggler_total{outcome=disagreed}     0 -> 1
```

It is reported as **pending**, never silently dropped and never accused in
`disagreeing-providers` — which lists only dissent the router actually received. An async
watcher compares its late answer against the reached consensus and increments the same
mismatch counter, deduped per group. A dissenter that answers after the quorum closed still
reaches alerting instead of vanishing.

Per-request detail lives at `GET /debug/cross-validation-events` (the lane passes
`--debug-address`), which names the provider, its group, and which path recorded it:

```bash
curl -s "http://127.0.0.1:6796/debug/cross-validation-events?outcome=disagreed" | jq
```

### 4. A quorum failure is not a generic upstream error (UC-5)

```bash
scripts/pre_setups/init_smartrouter_cv_demo.sh --uc5
```

```
[1] QUORUM-TIME failure: all six answer differently, so nothing reaches 2
    status                                 failed
    failure-reason                         no-agreement
    all-providers                          sim-1,sim-2,sim-3,sim-4,sim-5,sim-6

[2] STRUCTURAL failure: a caller asks for more providers than exist
    http status                            400
    status                                 failed
    failure-reason                         insufficient-capacity
  PASS  refused as the caller's to fix, not as the fleet's 503
  PASS  the router's REQUEST_REFUSED names the headers to change
  PASS  no provider lists — nothing was queried, and the headers say so

[3] the contrast: a REAL upstream error on a cross-validated method
    body      {"error":{"code":-32093,"data":{"guid":"…","router_error":"NO_PROVIDER_ANSWER"},"message":"Too few…
    status    failed
    failure-reason  insufficient-responses
  PASS  the upstream error reaches the client as an error
  PASS  not reported as a disagreement (reason: insufficient-responses)
```

Step 3 is the one that is easy to get wrong. Every provider is made to return a JSON-RPC
error, so nothing disagreed — nobody answered at all — and the router says exactly that:
`insufficient-responses`, never `no-agreement`. A client that keys its retry logic on the
reason therefore cannot mistake "your fleet is down" for "your fleet disagreed".

The split in the reason enum is the client's decision procedure. A **quorum-time** reason
(`no-agreement`, `insufficient-responses`, `diversity-unmet`, `group-quorum-unmet`) means
responses came back and did not agree — a retry against a different set may help.
`compare-field-missing` means they came back without the field the caller named: check the path. A
**request-time structural** reason (`insufficient-capacity`, `insufficient-groups`) means the
candidate set could not even be assembled, so the client should fall back. Retrying this router
helps only once the set can be assembled: a blocked provider is re-admitted, or a provider reaches
the block the request names (see [Caveats](#caveats)). The structural case carries no provider
lists precisely because no provider was queried; `failure-reason` is the whole signal.

The same split is on the metrics side, so alerts can distinguish them without parsing logs:

```
smartrouter_cross_validation_failures_total{method="eth_getBalance",reason="no-agreement",…} 1
smartrouter_cross_validation_failures_total{method="eth_getTransactionCount",reason="diversity-unmet",…} 1
smartrouter_cross_validation_failures_total{method="eth_call",reason="group-quorum-unmet",…} 1
```

Step 2 adds no line here: its refusal is the caller's (see below), and a caller's refusal moves
no `smartrouter_cross_validation_*` series. A set the providers cannot assemble is counted as
`insufficient-capacity` or `insufficient-groups`, under the method it refused.

Neither request was retried against a different provider set. That is deliberate: the router
applies the policy, returns a structured result, and emits metrics; retry, fallback and
resubmission policy belong to the client, which is the only party that knows what the request
was for.

Who must act decides the reply's status (MAG-6223). When only the caller's own
cross-validation headers make the set impossible, the request is the caller's to fix. Two things
hold then. The headers ask for more than the router has for the request even with every
provider it holds back in rotation; a configured primary that has not passed its verification yet
counts as one it has. And the providers in rotation could serve the request without those
headers: some provider can take it, and it passes under the operator's policy alone, or with no
cross-validation at all. The router refuses it with HTTP 400 `REQUEST_REFUSED`
(`INVALID_ARGUMENT` on gRPC), and the sentence names the headers to change. Lowering
`router-cross-validation-max-participants` or `router-cross-validation-agreement-threshold`, or
naming more groups, helps; sending it again does not. Every other refusal keeps the fleet's
reply, whatever the headers asked: a request that fails only because a provider is blocked or
otherwise out of rotation now, one the providers cannot staff under the operator's policy either,
and one no provider can take at all. That reply is `503` `NO_PROVIDERS` on REST, JSON-RPC and
Tendermint RPC, `UNAVAILABLE` on gRPC, and the server error it always was on GraphQL. Either way `failure-reason` is the same `insufficient-capacity` or
`insufficient-groups`. Only the fleet's refusal is counted in the cross-validation metrics: the
caller's moves no `smartrouter_cross_validation_*` series, so an alert on `insufficient-capacity`
does not fire on a caller whose headers ask too much. relay_end records both, with `error_code`
`USER_INVALID_REQUEST` for the caller's refusal and `PROTOCOL_INSUFFICIENT_PROVIDERS` for the
fleet's. Like every request that ends in an error to the client, both still count in
`smartrouter_customer_requests_failed_total`.

### 5. An outlier is outvoted, not filtered (UC-6)

```bash
scripts/pre_setups/init_smartrouter_cv_demo.sh --uc6
```

The same single divergence, under two policies:

```
[1] tolerant policy ('eth_getBalance', 2 of 6): one provider diverges
    status                                 success
    disagreeing-providers                  sim-5
    result returned to the client          0x0

[2] unanimous policy ('eth_getStorageAt', 6 of 6): the SAME single divergence
    status                                 failed
    failure-reason                         no-agreement
```

There is no separate outlier-detection step. An outlier is just a successful response that holds
a different value from the reached consensus: it forms its own bucket of one and loses the vote.
It never becomes the answer (`0x0`, not the injected value) and it is never silently dropped —
it is named in `disagreeing-providers` and counted on the mismatch metric.

Whether it *blocks* the request therefore falls out of the policy rather than being a separate
rule. Under `2 of 6` the agreeing providers still clear the threshold, so the outlier is
excluded and the client is served. Under `6 of 6` there is no slack: the largest bucket is five
against a threshold of six, and the request correctly fails rather than returning a quorum that
quietly excluded a dissenter. Choosing unanimity is choosing to fail closed.

### 6. A deployment that never adopts any of this (UC-7)

```bash
scripts/pre_setups/init_smartrouter_cv_default.sh
```

A second router on `:3399` whose config has no `cross-validation:` block, no `group-label:`
on any provider, and no thresholds:

```
[1] the startup log carries no policy layout at all
  PASS  absent, not 'policies=0' — the resolver was never populated

[2] 'eth_getBalance' — the method the demo lane MANDATES — is plain here
  PASS  one provider, one relay — nothing changed for existing callers

[3] a caller that DOES send the headers still gets cross-validation
    status                                 success
    all-providers                          sim-1,sim-2,sim-3

  UC-7 PASS — existing deployments and existing callers need zero changes.
```

The policy-layout line being *absent* rather than reading `policies=0` is the honest signal:
the resolver was never populated, so the router is on the path it ran before this feature
existed, not on the new path in a disabled state. Because both lanes run the same six
providers, the diff between their configs is the feature and nothing else — the
`cross-validation:` block, the `group-label:` lines, and the listen port:

```bash
diff debugging/smartrouter_cv_default.yml debugging/smartrouter_cv_demo.yml
```

The lane also demonstrates the degenerate caller request worth knowing about:

```
[5] the degenerate caller request the docs warn about
    (max-participants 1 + agreement-threshold 1: a 'quorum' of one)
    status                                 success
    all-providers                          sim-3
```

`status: success` after a single response, having compared nothing. It is self-consistent and
so it is honored, which is why a client that needs real corroboration should read the provider
lists rather than `status` alone — and why an operator who cannot audit every caller sets a
policy floor instead.

### Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| Lane refuses: "port(s) are held by process(es) it does not own" | Another stack holds them. The lane prints a ready-made override; nothing was killed. |
| `$SIM_DIR/run.py not found` | The simulator checkout is not a sibling. Pass `SIM_DIR=/path/to/provider_simulator`. |
| A dissent shows up as *pending* instead of *disagreeing* | The quorum early-exited before the outlier answered. Give the honest providers a `latency_ms` so the outlier wins the race — that is exactly what the lane does to pick the reply-time path. |
| `finality="unknown"` on the mismatch metric | The request did not carry a resolvable block number, or the chain tracker had not learned the head yet. Query a concrete finalized block, not `latest`. |
| A cross-validated method answers without fanning out | Something served it from cache. These lanes configure no cache for that reason; if you add one, vary the request parameters. |
| The pod never becomes Ready / `/readyz` answers 503 while client requests succeed | Fixed in MAG-3746. On a build before it, a policy on the **latest-block** method (`eth_blockNumber`, `/cosmos/base/tendermint/v1beta1/blocks/latest`) made the router's own health check impossible to pass, because the check takes one session and one session cannot meet a threshold above 1. Tell-tale: repeated `insufficient sessions for cross-validation consensus` with `sessionsAcquired 1`, and no `[+] init relay succeeded`, which such a build writes at INFO. Workarounds on such a build: drop the policy from that method, set its `agreement-threshold` to 1 (only if the policy has no `min-groups` floor above 1 — that floor refuses a one-session check on its own), or probe readiness elsewhere. |
| Router exits at startup with a cross-validation error | Working as intended for an unsatisfiable policy. The error itself carries the numbers: `requiredGroups` / `configuredGroups` on the `min-groups` refusal, `groupSizes` on the per-group one. Don't look for the `distinctGroups` startup line — the validation runs *before* it, so a router that exits this way never logs it. A policy that could never apply is refused the same way. `no endpoint serves` lists the endpoints that do exist, and `does not serve` flags a method the spec lacks. Both name each policy by its position in `cross-validation.policies`, counting from 0. The position matters for a gRPC method name: the redactor reads `pkg.Service/Method`, with or without a leading `/`, as a url and prints its method part as `[redacted]`. It does so in log lines, in `smartrouter health` rows and in a gRPC node error's message alike, so the position is what identifies the policy. |
| Startup logs `ATTENTION: the providers that passed startup verification cannot meet a cross-validation policy` | A primary failed its startup verification (it is named in `unavailableProviders`), and the primaries left cannot meet a policy: fewer groups than its `min-groups` (`requiredGroups`), or fewer providers than its `max-participants` (`requiredProviders`). The router is serving: requests without cross-validation are answered, and requests under that policy fail fast with `insufficient-groups` or `insufficient-capacity` until the background retry re-admits the provider, which happens at most 3 minutes after it recovers. `configuredGroupSizes` is the configured layout and `verifiedGroupSizes` the one serving now. |
| Startup logs `ATTENTION: the configured primaries cannot meet a cross-validation policy` | The configured primaries themselves are too few for a policy's `max-participants` (`requiredProviders`), so no recovery closes the gap: lower the bound, add primaries, or give more primaries a node url for the policy's method. Each policy is counted by the primaries that can take its method: a primary whose node urls' `methods` lists leave the method out does not count. A `max-participants` above the fleet is reported here rather than refused at startup. `unavailableProviders` may name a primary that is out as well; re-admitting it still leaves the policy unmet. |
| Startup logs `ATTENTION: this endpoint has no configured primary, and cross-validation never draws on backup providers` | The endpoint is configured with backup providers only. Its plain requests are served from them, but cross-validation selects among primaries, so every request one of its policies governs is refused. Add primaries or remove the policies. |
| Startup logs `ATTENTION: the verified primaries that can take a cross-validation policy's method on this add-on or extension cannot meet the policy` | A policy falls short on one add-on or extension (`addon` / `extensions`), counted the way the request-time guard counts it: only the primaries that serve the add-on or extension with a url for the policy's `method` (node url `addons` and `methods` lists). `primary` and `all` resolve for that route too. Requests of the method on that route are refused with `insufficient-capacity` or `insufficient-groups`; other routes are served. Lower the policy, or give more primaries such a url. |
| A request is refused with `insufficient-capacity` / `insufficient-groups` and no `ATTENTION` line was logged | The startup check judges the base collection, and each add-on and each extension alone, on the primaries that passed verification. A request can still be refused without a warning: it carries an add-on together with an extension, a primary is down or out of rotation now, or the request's headers raised `max-participants`. The refusal's own log line names the `method`, `addon` and `extensions` it counted, with `candidateEndpoints` / `candidateProviderGroups`. |
| `/debug/cross-validation-events` is refused / connection reset | The router was started without `--debug-address`, so there is no debug listener at all. A **503** is a different state — the listener is up but the recorder was never installed — and it is not an empty result: "nothing was recorded" and "nothing dissented" are opposite answers. |
