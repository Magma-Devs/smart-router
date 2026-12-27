# Chain tracker idle mode

The router keeps one chain tracker per upstream URL, per chain and API interface. Each tracker asks
its node for the latest block every `average_block_time / --chain-tracker-poll-divisor` (half the
block time by default: 6.5 s on Ethereum, 1 s on Base), and never more often than every 400 ms, so
that when a client request arrives the router already knows which node is at the head.

A `ws://` or `wss://` URL is asked every 30 s instead when its provider also lists an HTTP URL that
has a tracker, on a chain whose own interval is shorter than that. No client request goes to a
WebSocket URL, and the HTTP URL already reads the head, so these polls only say whether the WebSocket
URL answers, refuses the router or limits it. The provider's score and the majority vote on the
chain's height leave such a URL out: its last reading can be 30 s old while nothing is wrong with it.
A WebSocket URL with no such HTTP URL beside it is polled as any other.

This has two effects on the chain's height that the router keeps:

- **The height is a little older**, because fewer polls read it. On local nodes with 250 ms blocks,
  with two providers of one HTTP and one WebSocket URL each and 20 requests a second, it trailed the
  chain by 0.55 blocks on average and 2 at most. With every URL polled at the chain's own interval it
  trailed by 0.32 on average and 1 at most.
- **Fewer URLs vote on it.** A majority is at least two URLs, and more than half of those that vote,
  within 5 blocks of each other. A single voting URL has no majority, and two have one only while they
  are within 5 blocks of each other. Without a majority the height still follows the answers, and an
  answer more than the outlier limit above a height that is up to date is still refused.

In those runs, with one node behind or frozen, it answered about as many client requests either way.
A router with one provider or with three, several pods, subscriptions and other chains were not
measured.

Polling does not depend on traffic. A router that serves nothing still sends the full poll
volume to every node — on a metered node the customer pays for answers nobody reads. The relay
traffic gate only helps a busy endpoint (served relays refresh its tip, so its poll is skipped);
an endpoint with no traffic polls every cycle. Idle mode covers that case.

Idle mode is **off by default**. The unused backups of a chain that does have traffic are
[parked backups](PARKED-BACKUPS.md).

**Before turning it on for a tenant:** an idle chain's `smartrouter_latest_block` stands still on
purpose, and the `sr-tip-frozen` alert (critical, pages the phone) fires when that gauge has not
moved for its window (15 min on most chains). Do not enable idle mode on a tenant until
[smart-router-infrastructure#844](https://github.com/Magma-Devs/smart-router-infrastructure/pull/844)
is merged; it skips routers whose every pod is idle (`smartrouter_chain_idle`) and adds a
"Chain Idle" panel to the fleet war room.

## How it works

- **The signal.** Each chain + API interface keeps the time of its last *client* request: HTTP,
  REST, gRPC, and unary JSON-RPC over a websocket. The router's own health relay does not count,
  and neither does a request carrying the `router-internal-probe` header (any value): that is how
  our monitoring, such as the hub's serving probes, asks a chain a question without keeping it
  awake. Such a request is routed and answered as usual, on an idle chain from the tips the router
  already has, and the header is never forwarded to the node.
  A freshly started process counts as active for one full idle window.
- **Going idle.** When no client request has arrived for `--chain-tracker-idle-after`, every
  tracker of that chain + interface skips its cycles: no upstream request, no poll-health change,
  failure backoff preserved. The first skipped cycle logs `chain idle`;
  `smartrouter_chain_idle` reads 1 from the next 5 s probe cycle.
- **Heartbeat (optional).** With `--chain-tracker-idle-poll-interval`, an idle tracker still
  polls once per that interval, so a node that dies while idle is noticed and the stored block at
  wake is never older than one interval.
- **Waking.** The client request that ends an idle period polls every endpoint of the chain once,
  in parallel (`chain awake`, then, at debug, `wake burst finished` with the counts). That request — and any
  that arrive while the burst runs — waits until the first poll has recorded a fresh block, at most
  **1 second**, then is routed as usual. Past 1 s it routes as a freshly started router would,
  while the burst finishes in the background. Normal polling resumes after the wake.
- **Resume.** Routing at the wake works as it always does: the consistency check compares each
  endpoint's last polled block with the chain tip. An endpoint the burst has already re-polled is
  current; one whose wake poll has not landed yet, or failed, still holds its pre-idle block and
  is treated as lagging, exactly as with idle mode off.
- **Scores do not decay over silence.** While a chain is idle, and until its wake burst finishes,
  the prober withholds its QoS feed: with no polls every endpoint would read "not alive" and every
  provider would be scored unavailable for being unpolled.
- **No new head-stall marks on silence.** While a chain is idle, and until its wake burst finishes,
  the probe does not mark any url head-stalled (MAG-3986). This is its own decision, not tied to
  the QoS feed: both follow idle mode today because in that window an endpoint's block shows when
  it was last polled, not whether it is stuck. While the wake burst (or an idle heartbeat) is still
  re-polling, the first url to answer raises the chain's highest block and the others still hold
  their pre-idle block; a url that reached the same-block threshold before the chain went idle
  would otherwise be taken out of rotation for not having answered yet. Marking resumes on the
  first probe cycle after the burst, together with the never-empty pass.
- **A recovered url comes back while idle.** Releasing does not pause (MAG-5742). A url that was
  head-stalled before the idle period is back in rotation on the first probe cycle after a poll
  shows it above the block it was stuck on, and its provider is released with it. A url that moved
  but is again N cycles behind the tip, past the grace, stays out: the add rule would take it out
  again on the first cycle after the wake. With `--chain-tracker-idle-poll-interval` set, that poll
  is the next heartbeat; without it nothing is polled while idle, so the url waits for the wake
  burst.

## Settings

Both are process-wide flags and config-file keys (same name, no `--`). The state they produce is
per chain + API interface.

| Flag | Default | Effect |
| --- | --- | --- |
| `--chain-tracker-idle-after` | `0` (off) | Quiet time after which polls pause. Minimum `10s`; a smaller non-zero value logs a warning and leaves idle mode off. |
| `--chain-tracker-idle-poll-interval` | `0` | While idle, poll each endpoint once per this interval. `0` polls nothing. A value faster than the normal cadence is raised to the cadence. No effect without `--chain-tracker-idle-after`. |

Choosing `--chain-tracker-idle-after`: longer than the customer's normal gap between requests.
A window shorter than that gap makes every request a wake (one poll per endpoint, plus up to one
round trip of extra latency). `5m` is a reasonable starting point.

Fixed values: the wake wait cap is 1 s; the minimum idle window is 10 s.

Related settings: `--relays-health-interval` (default 5m) keeps running while idle and sends one
request to one endpoint per interval without waking the chain. Full provider verification also
continues on its independent `--verifications-interval` schedule (default 15m plus up to 2m of
`--verifications-jitter`), including the checks required by each endpoint's capabilities.
`--epoch-duration` only rotates sessions; it sends no verification requests. With
`--enable-fork-detection` a wake also fetches block hashes, so it costs more per endpoint.

## What it costs and saves (measured locally)

| | Without idle mode | Idle mode |
| --- | --- | --- |
| Ethereum, tracker requests per node over 180 s quiet | 25–28 | 0 (3 with a 60 s heartbeat) |
| Solana, tracker requests per node per minute quiet | 92 | 0 |
| First request after a quiet period | 0.12 s (Ethereum) / 0.30 s (Solana) | 0.22 s / 0.55 s |
| First request when every node takes 2.5 s | 2.5 s | 3.5 s (the full cap) |

## Limits

- While a chain is idle, `smartrouter_latest_block` does not move (no polls), and a provider that
  dies is not noticed until the next heartbeat or wake. The frozen-tip alert is skipped for idle
  routers (see the note at the top), so a dead pool on a quiet chain pages only once traffic
  returns. A heartbeat (`--chain-tracker-idle-poll-interval`, e.g. `5m`) keeps the tip moving
  and notices a dead provider, at one poll per endpoint per interval.

- A websocket **subscription** (`eth_subscribe` and its pushes) is not activity: it neither keeps
  the chain awake nor wakes it. The next unary request pays one wake.
- An external monitor that sends a real RPC request more often than the idle window keeps the
  chain awake permanently.
- The first request after a long pause is routed once the first endpoint is re-polled (or after
  1 s); endpoints whose wake poll has not landed yet are treated as lagging for that request.
- A **disabled endpoint cannot recover through normal tracker polls while they are paused.**
  Recovery can come from a successful periodic full verification, the existing proactive health
  path, a successful last-chance relay (MAG-4232), or fresh heartbeat/wake polls followed by the
  normal probe re-enable. Epoch rotation alone does not clear disabled endpoint health.

## Observing it

| Where | Reading |
| --- | --- |
| `smartrouter_chain_idle{spec,apiInterface}` | 1 idle, 0 active, absent when idle mode is off. Published every 5 s (probe cycle), so it is at most one cycle behind. `sr-tip-frozen` skips a router whose every pod reads 1; the fleet war room's "Chain Idle" panel shows it |
| `rpc_endpoint_tracker_gate_skips_total{source="idle"}` | one per skipped cycle |
| `rpc_endpoint_internal_operations_total{operation=~"latest_block\|block_hash"}` (and the deprecated `rpc_endpoint_tracker_requests_total`) | flat while idle, one per endpoint at each wake |
| `/debug/endpoint-state` | `IdleMode` (`off` / `active` / `idle`), `LastClientRelay`, `IdleSince`, `WakeInProgress` |
| `/debug/probe-loop` | `QoSFeedPausedIdle` (QoS feed withheld) and `HeadStallPausedIdle` (head-stall marking paused; releases still run), for the last cycle |
| Log | `chain tracker idle mode enabled`, `chain idle`, `chain awake`; at debug, `wake burst finished` and `routing before the first poll landed` |
