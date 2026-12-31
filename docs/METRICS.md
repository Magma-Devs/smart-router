# Smart Router — Metrics Reference

Every metric the Smart Router exposes over Prometheus, with its type, labels, and
meaning. Metrics are defined under [`protocol/metrics/`](../protocol/metrics/), except the
[rate-limit hold-off](#rate-limit-hold-off) pair, which the registry that owns the events
emits itself from [`protocol/holdoff/metrics.go`](../protocol/holdoff/metrics.go).

## Exposition

Metrics are served in Prometheus text format from an HTTP server started by the
metrics manager.

| Path | Format | Description |
| --- | --- | --- |
| `/metrics` | Prometheus | All registered metrics ([`newMetricsPageHandler`](../protocol/metrics/metrics_page.go)). A metric that cannot be gathered is left out, logged, and counted as `promhttp_metric_handler_errors_total{cause="gathering"}`, and the rest of the page is still served. The library default answers `500` with no metrics at all and logs nothing. |
| `/metrics/overall-health` | text | `200 Health status OK` if ≥1 endpoint is healthy, else `503 Unhealthy` |
| `/metrics/health-overall` | text | Alias of the above (backward-compat path) |

The page reports on itself in three families, which the Prometheus client library registers when
the metrics server starts:

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `promhttp_metric_handler_requests_total` | Counter | `code` | Scrapes of `/metrics`, by the HTTP status the page answered. |
| `promhttp_metric_handler_requests_in_flight` | Gauge | — | Scrapes being served at this moment. |
| `promhttp_metric_handler_errors_total` | Counter | `cause` | Errors the page met while serving a scrape. `cause="gathering"`: a family could not be gathered and was left out of that scrape; the alert on this counter, under [CSM state-store sizes](#csm-state-store-sizes-diagnostics), watches it. `cause="encoding"`: the page could not be written. |

> **What the health readings attest.** `/metrics/overall-health` and `/readyz` (served on this same
> port) answer whether this router reaches the upstreams of a chain: the router's own health check
> asks for the latest block, one provider at a time. That check is exempt from per-method cross-validation policies
> (MAG-3746), and neither reading attests that a policy-governed method currently has quorum
> capacity — a router reporting healthy and Ready can still refuse such a method with
> `insufficient-capacity`. Alert on the cross-validation series below for that, not on readiness.
>
> **When they change.** Each chain+interface is healthy or unhealthy, and the router is healthy while
> any one of them is. Its health check sends the latest-block request, moving to another upstream
> when a try fails, and ends in one of three verdicts:
>
> - **A result** from an upstream makes the chain healthy.
> - **No answer at all** makes it unhealthy: every try timed out, failed to connect, or had no
>   upstream to go to. This is what differs between replicas, so it is what takes one out of
>   rotation.
> - **An error, an error status or a rate limit** from an upstream leaves the chain as it was. The
>   answer shows this router reaches its upstreams, and every replica sharing them gets the same
>   one, so it is no reason to take this replica out. It does not show the chain serves either, so
>   an unhealthy chain stays unhealthy until a check gets a result.
>
> The check runs every `--relays-health-interval` (default `5m`), and each client relay an upstream
> answers with a result pushes it back, so a busy healthy chain is not probed. A client relay no
> upstream answered brings the check to within `--relays-health-unhealthy-interval` (default
> `15s`), and so does another chain+interface of the same router turning unhealthy. A client relay
> an upstream answered with an error, a cache hit and a client that hangs up change nothing. While
> unhealthy the check repeats at that interval, so recovery shows within it.

### Configuration

| Flag / env | Default | Effect |
| --- | --- | --- |
| `--metrics-listen-address` | `disabled` | Address to expose Prometheus metrics on, e.g. `:7779` or `localhost:7779`. The literal `disabled` turns the metrics server off entirely. |
| `--optimizer-qos-sampling-interval` | `1s` | How often the optimizer-QoS sampler refreshes the `rpc_optimizer_selection_score` gauge and — when `--usage-otel-enabled` is set — emits `optimizer_qos` events to the OTel usage pipeline. |
| `--enable-fork-detection` | `false` | Turns per-endpoint block-hash polling on. Off by default, which pins `rpc_endpoint_tracker_requests_total{kind="block_hash"}` and `rpc_endpoint_internal_operations_total{operation="block_hash"}` at zero and is the single largest term in tracker request volume. Process-wide: it applies to every chain the process serves, and cannot be scoped to one of them. |
| `--chain-tracker-gate-full-interval` | `false` | How long a block read by a client request, or by another pod, replaces a tracker poll: one block time, or with this on a full poll interval where that is longer. It saves polls where they are further apart than one block time: with `--chain-tracker-poll-divisor` below 1, and at any divisor on a chain whose blocks are shorter than the 400 ms minimum poll interval. Where the interval is the longer one, a reading from another pod must also bring a higher block than this pod holds, so every pod keeps polling a node that is stuck, and a chain that is halted. Where a chain's blocks come less often than its polls, most readings repeat the block and are refused, so the setting saves less there, and on a chain that is halted three pods send about 4% more polls than with it off. A reading can be about two poll intervals old before the next poll, against one interval and one block time with the setting off, and older by the retry wait, a minute at most, when that poll fails. A node that misses one poll can then read as not answering until the retry, and a sticky session on it can move to another provider ([sticky sessions](../docker/sticky-test/README.md)): at divisor `0.25` on a chain of 12 s blocks for up to 36 s, and not at all with the setting off. **Leave it off where the chain really makes more blocks in two poll intervals than its lag limit** (twice the spec's `allowed_block_lag_for_qos_sync` by default, at least 10): healthy providers can then read as too far behind. At divisor `0.25` two intervals are 8 declared blocks (more where the spec declares blocks under 100 ms, which is far inside those chains' lag limits), so that takes a chain at least a quarter faster than its spec, such as one that declares 2 s blocks and makes them every 0.2 s. A mined chain, whose blocks come in bursts, goes past the limit now and then. `rpc_endpoint_tracker_gate_skips_total` with `source` `relay` and `peer` counts the polls not sent. Process-wide flag. |
| `--chain-tracker-idle-after` | `0` (off) | Idle mode ([CHAIN-TRACKER-IDLE-MODE.md](CHAIN-TRACKER-IDLE-MODE.md)). Once a chain+interface has served no client request for this long, its per-endpoint tracker polls pause until the next client request, which polls every endpoint once and is held up to 1s for the first poll to land before it is routed. Minimum `10s`. `rpc_endpoint_internal_operations_total{operation=~"latest_block\|block_hash"}` (and the deprecated `rpc_endpoint_tracker_requests_total`) flattens and `rpc_endpoint_tracker_gate_skips_total{source="idle"}` climbs while idle; `smartrouter_chain_idle` reads `1`. The router's own health relay does not count as a request and keeps running. Process-wide flag, per chain+interface state. |
| `--chain-tracker-idle-poll-interval` | `0` (poll nothing while idle) | Idle heartbeat: while a chain is idle, still poll each endpoint once per this interval, so a dead upstream is noticed and the tip at wake is at most this old. Needs `--chain-tracker-idle-after`; a value below the normal poll cadence is raised to it. |
| `--chain-tracker-park-backups-after` | `0` (off) | Parked backups ([PARKED-BACKUPS.md](PARKED-BACKUPS.md)). A backup provider that has served no client request for this long is polled once per `--chain-tracker-park-poll-interval`, and once more before the request that picks it, which waits up to 1s for the answer. Two providers of a chain whose heads move always stay on the normal cadence. Minimum `10s`. `rpc_endpoint_tracker_gate_skips_total{source="parked"}` counts the polls not sent; `rpc_endpoint_parked` reads `1` per parked provider. |
| `--chain-tracker-park-poll-interval` | `5m` | How often a parked backup is still polled, so one that dies unused is noticed. Needs `--chain-tracker-park-backups-after`; a value below the normal poll cadence is raised to it, and one over `8m` logs a warning: an alert on a block that stands still for 10 minutes would fire on every parked backup. |

```bash
# enable, then scrape
smartrouter ... --metrics-listen-address ":7779"
curl http://localhost:7779/metrics
```

The flag is defined at
[`rpcsmartrouter.go:1974`](../protocol/rpcsmartrouter/rpcsmartrouter.go#L1974); the flag
name and the `disabled` sentinel live in
[`flags.go`](../protocol/metrics/flags.go#L8).

> **Optimizer scores are always on.** The optimizer-QoS client is created
> unconditionally, so `rpc_optimizer_selection_score` is populated on `/metrics`
> regardless of telemetry config. Remote shipping of these reports now flows through the
> OTel usage pipeline (`--usage-otel-enabled`), not a dedicated push address. (There is no
> separate `GET /provider_optimizer_metrics` endpoint.)

### Conventions

- **Latency histograms** all share the same buckets, in **milliseconds**
  ([`buckets.go:7`](../protocol/metrics/buckets.go#L7)):
  `1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000`. The exception is
  `smartrouter_own_latency_milliseconds`, whose buckets start at `0.05`.
- **Attempt histograms** (`retry_attempts`, `hedge_attempts`) use integer buckets `1…10`.
- **`smartrouter_served_lag_blocks`** counts blocks, in buckets `0, 1, 2, 5, 10, 20, 40, 80, 160, 640`.
- **Common labels**:
  - `spec` — chain spec id (e.g. `ETH1`, `COSMOSHUB`).
  - `apiInterface` — `jsonrpc`, `tendermintrpc`, `rest`, `grpc`.
  - `endpoint_id` — the provider entry's name in the router's configuration.
  - `provider_address` — the provider the relay was routed to, by the same name, or `Cached`;
    the families that carry it carry `endpoint_id` beside it.
  - `method` — RPC method name.
  - `kind` — closed-set request classifier (`rpc_endpoint_tracker_requests_total` only):
    `latest_block` or `block_hash`. Never a raw method name — that would be unbounded.
  - `operation` — closed-set classifier of the router's own requests
    (`rpc_endpoint_internal_operations_total` only): `latest_block` and `block_hash`, the
    tracker's two kinds, or `reflection`, the router's gRPC method-definition sessions.
  - `outcome` — `success` or `failed` (`rpc_endpoint_internal_operations_total` only).
  - `source` — closed-set gate classifier (`rpc_endpoint_tracker_gate_skips_total` only):
    `relay` or `peer`.
  - `op` — closed-set fleet-store operation (`rpc_endpoint_tracker_gate_errors_total` only):
    `fetch` or `publish`.
  - `transport` — how the router reaches a provider (`rpc_endpoint_connection*` only): `http`,
    `websocket` or `grpc`.
  - `stage` — the step of opening a connection (`rpc_endpoint_connection_*` only): `dial`, `tls` or
    `handshake`.
  - `served_from` — what served the reply (`smartrouter_own_latency_milliseconds` only): `provider`,
    `cache`, `merged` or `none`.
  - `function` — the method, on the families that carry `method` beside it.
- **Label names**: see [Canonical label names](#canonical-label-names).
- **Boolean gauges** encode `1 = true / healthy / present`, `0 = false / unhealthy / absent`.
- **Protocol version** gauges encode `major*1e6 + minor*1e3 + patch`.
- Metrics are registered with `registerOrReuse`, which returns the already-registered
  collector instead of panicking on a duplicate — so re-registration (e.g. across test
  runs sharing the default registry) is safe.

### Canonical label names

One thing has one label name: `method` for the RPC method, `endpoint_id` for the provider entry,
`spec` for the chain. A family that has always used another name for one of them carries the
canonical name beside it, with the same value on every series:

| Old label | Canonical label | Families |
| --- | --- | --- |
| `function` | `method` | `rpc_endpoint_total_relays_serviced`, `rpc_endpoint_total_errored`, `rpc_endpoint_total_cancelled`, `rpc_endpoint_requests_in_flight`, `rpc_endpoint_end_to_end_latency_milliseconds`, `smartrouter_total_relays_serviced`, `smartrouter_total_errored`, `smartrouter_end_to_end_latency_milliseconds` |
| `provider_address` | `endpoint_id` | `smartrouter_requests_*` (eight families), `smartrouter_node_errors_total`, `smartrouter_node_results_total`, `smartrouter_provider_refusals_total`, `smartrouter_cross_validation_provider_agreements_total`, `smartrouter_cross_validation_provider_disagreements_total`, `smartrouter_csm_provider_blocked`, `smartrouter_upstream_subscriptions_active`, `smartrouter_upstream_subscription_notifications_total` |
| `provider` | `endpoint_id` | `smartrouter_provider_verification_failed`, `smartrouter_provider_verification_check_failures_total`, `smartrouter_provider_access_refused_total`, `smartrouter_provider_refusal_episode` |
| `chain_id` | `spec` | `smartrouter_errors_total`, `smartrouter_spec_errors_section_dropped_total`, `smartrouter_spec_error_rows_hits_total`, `smartrouter_spec_error_rows_mismatch_total`, and the cache's `cache_api_specifics` |

The canonical label is copied from the old one as each series is scraped
([`label_alias.go`](../protocol/metrics/label_alias.go)), so it is a function of the old label and
adds no series; `TestCanonicalLabels_AddNoSeries` drives every family above through its setters and
checks both. A query can join these families with the others on `method`, `endpoint_id` and `spec`
alone.

What the values are:

- `function` and `method` hold the same name: the method the request was relayed as, after the
  method label's budget (`Default-other`, `batch:` and the rest, as below).
- `endpoint_id` is the provider entry's name in the router's configuration, on the `rpc_endpoint_*`
  families as on the ones that copy it from `provider_address` or `provider`. Those copy every
  value, so `endpoint_id="Cached"` on the `smartrouter_requests_*` families is a reply the cache
  served, as `provider_address="Cached"` is: no endpoint has that name.
- `spec` and `chain_id` hold the chain's spec id (`ETH1`). On `smartrouter_errors_total` both are
  `""` for an error no chain was named for.

Two labels keep their own name, because their values are not the canonical label's:

- `provider` on `smartrouter_rate_limit_holdoffs_total` and `smartrouter_rate_limit_holdoff_seconds`
  is the hold-off registry's key: a provider name, or `scheme://host` of a node url the WebSocket
  path held off. It is not always an `endpoint_id`.
- `kind`, `source`, `op`, `reason` and the other closed-set labels name different things on
  different families and stay as they are.

Deprecation path: a reader moves to the canonical name while both are written. The old names stay
on every release that still runs in production, and every alert, board, recording rule, the
dashboard and the MCP match them today; removing one is a breaking change of its own, released
once no reader matches it.

### Telemetry catalog

[`telemetry-catalog.json`](telemetry-catalog.json) lists, as JSON, what this version exposes to its
readers, read from the code by [`cmd/telemetrycatalog`](../cmd/telemetrycatalog/main.go):

- `schema_version`: the shape of the file. It changes only when a reader of an older shape would
  misread the new one.
- `version` and `commit`: the build the file describes, from the same `-ldflags` stamp
  `smartrouter_build_info` reports. The release's copy carries its tag and full commit. A file
  generated outside a release says `dev` and `none`, as the committed one does.
- `metrics`: every family the router and its cache register, their metrics pages' own
  `promhttp_metric_handler_*` families among them. The Go runtime's `go_*` and `process_*`
  families are the only ones a page serves that are not in it. A family has one row per process
  that serves it, so a name both serve (`promhttp_metric_handler_requests_total` and
  `promhttp_metric_handler_requests_in_flight`) is in it twice, once per `component`. Each row
  has:

  | Field | Meaning |
  |---|---|
  | `name`, `type`, `help` | as the family registers them; `type` is `counter`, `gauge`, `histogram` or `summary` |
  | `labels` | the variable labels, in order |
  | `const_labels` | labels with one fixed value; left out when there are none |
  | `unit` | what the value is measured in: `seconds`, `milliseconds`, `bytes`, `unix_seconds` (a point in time, seconds since the Unix epoch, not a duration) `block_height` (a block number of the series' chain) or `blocks` (a number of blocks of the series' chain: a distance, not a height); `""` when the value has none |
  | `unitless` | why the value has no unit: `count` (it counts events, or things at a moment), `flag` (1 or 0), `code` (a code the help decodes), `info` (always 1; the labels carry the information) or `score` (a dimensionless score); `""` when `unit` is set |
  | `component` | the process that serves the family: `router` or `cache` |
  | `requires` | the setting without which the process does not register the family: `resp-cache` for the RESP backend's `smartrouter_resp_cache_*`, and `additional-cache-metrics` for the families that flag adds, of which `smartrouter_resp_cache_entry_*` take `resp-cache` too; `""` when the process registers it whenever it serves metrics, as it does its page's own families |
  | `notes` | reading guidance; the generator leaves it `""` |

- `events`: every declared log event the router writes, with its `schema`, `level`, the document
  that is its `contract`, and its `fields`: `type`, `always` (written on every line, or only when it
  applies) and `items`, the fields of an object, or of each object of an array of objects. An
  object keyed by flag name (`flags` and `withheld` of `config_effective`) has no `items`. The
  events are of two kinds:
  - those `utils.LogEvent` writes, a line of the event's fields alone, at `info`:
    `config_effective`, `connection_end`, `relay_end`, `router_shutdown`, `subscription_end` and
    `verification_end`;
  - the narrative lines `utils.FormatEvent` writes as declared events, the
    [provider lifecycle events](PROVIDER-LIFECYCLE-EVENTS.md) (`provider_*`). Their fields are
    `event`, `schema`, `error` where the call passes one, then the call's attributes, each a string;
    the message is not a field. A call writes each of its attributes on every line, a count or a
    flag as its text (`"3"`, `"false"`) and one with nothing to say as `""` (`upstream` of
    `provider_pool_empty`), so `always` is true for a field every call that writes the event
    passes. `level` names each level their calls write at, lowest first, joined by `|`:
    `provider_reverified` is `info|warn`.
- `error_codes`: the error registry, the `error_name` of `smartrouter_errors_total` and the
  `error_code` of `relay_end`.

A family's unit is declared beside its collectors, in the units map of its package
([`family_units.go`](../protocol/metrics/family_units.go) for the metrics manager,
`smartrouter_errors_total` and the router's page), from what the code writes, never from the name
or the help. A family's `requires` is declared on its source row in the generator.

Each release attaches the file, stamped with its version and commit. A reader picks the one of the
version a router reports in `smartrouter_build_info`. `go test ./cmd/telemetrycatalog/` fails when:

- the committed file differs from what the code registers, in anything but `version` and `commit`,
  or carries a stamp;
- a file builds a collector, or writes an event (`utils.LogEvent`, `utils.LogEventLine`, or
  `utils.FormatEvent` with a `utils.DeclaredEvent`), that the generator does not read;
- an event's `level` is not the one it is written at: `info` for `utils.LogEvent`, and for
  `utils.FormatEvent` exactly the severities its calls pass;
- a `utils.FormatEvent` event is written by more or fewer calls than its describer lists;
- a provider lifecycle row disagrees with
  [PROVIDER-LIFECYCLE-EVENTS.md](PROVIDER-LIFECYCLE-EVENTS.md): its events, their levels, the
  fields declared on every event, and each event's own fields;
- a router started with a listen address serves a family on its first page that is not one of the
  catalog's `router` rows, `go_*` and `process_*` aside. This is what holds the families the client
  library registers, whose names are not in this repository;
- a family declares no unit and no `unitless` reason, a units map names a family nothing builds, or
  a name's `_seconds`, `_milliseconds` or `_bytes` suffix disagrees with its unit;
- a family's `requires` disagrees with registration: a start that serves metrics registers it and
  it names a setting, or that start does not and it names none.

The provider lifecycle rows are also held to the lines the router writes at `--log-level warn`
(`TestLifecycleEventsCatalog_MatchesTheLinesWritten`, `TestProviderReverifiedCatalog_MatchesTheLinesWritten`):
those tests drive every call that writes one, each `route` of `provider_epoch_release` and each
`outcome` of `provider_reverified` among them.

`go run ./cmd/telemetrycatalog -out docs/telemetry-catalog.json` regenerates it.

---

## Smart Router metrics

These are the metrics specific to running as a Smart Router, defined in
[`smartrouter_metrics_manager.go`](../protocol/metrics/smartrouter_metrics_manager.go).
They split into **endpoint-scoped** (`rpc_endpoint_*`) and **router-scoped**
(`smartrouter_*`) families.

### Endpoint-scoped — `rpc_endpoint_*`

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `rpc_endpoint_total_relays_serviced` | Counter | `spec`, `apiInterface`, `endpoint_id`, `function`, `method` | Relays this endpoint answered. An answer that carries a node error counts here too, and on `smartrouter_node_errors_total` unless it is the caller's mistake (C2, such as `execution reverted`), which that family no longer counts (Part I R-0.3, MAG-5250). A JSON-RPC 5xx whose body is a request or data answer (the caller's mistake, a method or a feature the node does not serve, data it does not hold, the chain's answer about a transaction or a call) counts as the same body inside a 200 does: here, and on `smartrouter_node_errors_total` unless it is C2, not on `rpc_endpoint_total_errored`. Every other answer inside a 5xx (the node's capacity or timeout, the node refusing the router's key or plan, the node's own state, and an answer that cannot tell which it is, such as any non-Solana `-32005`) goes to `rpc_endpoint_total_errored`, as before; so do other upstream error statuses (a not-found answer aside), transport failures and timeouts. So a query that subtracts `smartrouter_node_errors_total` from this counter, to find an endpoint that serves but fails, now keeps its C2 answers as served. Whether the endpoint answers clients' reads with results is `smartrouter_node_results_total`. |
| `rpc_endpoint_total_errored` | Counter | `spec`, `apiInterface`, `endpoint_id`, `function`, `method` | Errored relays for this endpoint. Excludes relays the router itself cancelled — see `rpc_endpoint_total_cancelled`. Excludes a JSON-RPC 5xx whose body is a request or data answer (the caller's mistake, a method or a feature the node does not serve, data it does not hold, the chain's answer about a transaction or a call) too: that is the endpoint's answer, on `rpc_endpoint_total_relays_serviced`, as inside a 200 (Part I R-0.3, MAG-5250). Every other answer inside a 5xx (the node's capacity or timeout, the node refusing the router's key or plan, the node's own state, and an answer that cannot tell which it is, such as any non-Solana `-32005`) counts here, as before. |
| `rpc_endpoint_total_cancelled` | Counter | `spec`, `apiInterface`, `endpoint_id`, `function`, `method` | Relays the router aborted before completion: the losing side of a hedged read, a broadcast delivery still running 5 s after the caller was answered, client disconnects, an attempt the request's budget cut before the attempt's window ran out, and gRPC attempts given up before anything was sent (see below). **Not an endpoint fault** — excluded from `rpc_endpoint_total_errored` and from QoS/availability scoring. An attempt still silent when the budget ran out with its whole window inside the budget counts on `rpc_endpoint_total_errored` instead: its window runs from when the router asked for the attempt, and the first attempt's from the start of the budget. A read's attempt that goes out only once the budget has ended stays here, however early the router asked for it. A broadcast delivery, which the budget's end cuts 5 s later, counts there when its whole window lay inside the budget and those 5 s (MAG-6428). |
| `rpc_endpoint_requests_in_flight` | Gauge | `spec`, `apiInterface`, `endpoint_id`, `function`, `method` | Relays currently in flight to this endpoint. |
| `rpc_endpoint_end_to_end_latency_milliseconds` | Histogram | `spec`, `apiInterface`, `endpoint_id`, `function`, `method` | End-to-end latency per function for this endpoint. |
| `rpc_endpoint_overall_health_breakdown` | Gauge | `spec`, `apiInterface` | Aggregate health per chain/interface. |
| `rpc_endpoint_selection_score` | Gauge | `spec`, `apiInterface`, `endpoint_id`, `score_type` | Selection scores by `score_type` (availability / latency / sync / stake / composite). |
| `rpc_endpoint_latest_block` | Gauge | `spec`, `apiInterface`, `endpoint_id` | Latest block reported by the endpoint. |
| `rpc_endpoint_url_latest_block` | Gauge | `spec`, `apiInterface`, `endpoint_id`, `url`, `internal_path` | Latest block one node url of a provider answered with, written on every answered poll (the same block again included) and by the relay harvest: one series per (provider, url), for the stuck-provider alerts. `rpc_endpoint_latest_block` is written by every url of the provider, so it cannot show a url that froze while another moves on (MAG-4204). `url` is a fingerprint of the node url, the first 8 hex digits of its sha256, and nothing of the url itself, since a node url can hold an api key in any part of it; `/debug/endpoint-state` shows it as `URLFingerprint` beside each endpoint, on a router run with its debug server. Every log line that names a node url writes it in its `endpoint` field, after the provider name where the line has one (`node-a/7b58e34d`). `internal_path` is the spec path the url serves (`/v2`), empty for the root. A url that declares no `internal-path` but whose path already ends in one (`.../rpc/v0_8`), on a spec with a root collection, is dialed as it stands for both, and its series carry the path: the label is kept per url, and the path's entry is registered after the root's. ws/wss urls and unregistered urls have no series; a url whose tracker is removed loses it. |
| `rpc_endpoint_url_answered_until_seconds` | Gauge | as `rpc_endpoint_url_latest_block` | Unix time until which the url counts as answering: its last answer, an answered poll or a harvested relay, plus max(2m, 6 x the interval the url's tracker polls at, and for a backup with `--chain-tracker-park-backups-after` set, one `--chain-tracker-park-poll-interval` plus two of those intervals): up to 4 polls the traffic gate skips, the poll after them, and one interval for that poll's answer. The tracker caps that interval at 1 minute, so BTC polls every minute and a BTC url that dies reads as down 6 minutes after its last answer; ETH and TON keep the 2-minute floor. Past it, the url has stopped answering: it is down, not stuck, and serves no stale block. Compare with `timestamp(rpc_endpoint_url_answered_until_seconds)`, the time the sample was scraped, not `time()`: with `time()` a scrape that arrives late flips an answering url to down, where `timestamp()` only delays the verdict. |
| `rpc_endpoint_url_relays_serviced_total` | Counter | as `rpc_endpoint_url_latest_block` | Relays one node url of a provider answered, an answer carrying a node error included: the per-url counterpart of `rpc_endpoint_total_relays_serviced`, so a page about a url can ask whether customers' requests reach it. |
| `rpc_endpoint_url_block_tracking` | Gauge | as `rpc_endpoint_url_latest_block` | Whether the router tracks the head of the url: `1` = it has a block tracker, `0` = not tracked by design. A url is not tracked by design when it serves only its add-on collections (`standalone-addons`) and none of them declares a way to read the head, for example a service that only accepts transactions. A custom-head chain such as Solana also leaves an explicitly configured `WS-ONLY` ws/wss connection untracked when it has no declared unary head method. The spec must support subscriptions; ordinary HTTP and general-purpose WebSocket RPC connections keep their head trackers. A url whose `methods` list leaves out the method the head is read with (`eth_blockNumber` on an EVM chain, the head request of a custom-head chain) is not tracked by design either, while another url of the same provider entry reads the head: one with no list, or with a list that names that method, and the provider's head comes from that url (MAG-5861). Such a url has no block polls, no `rpc_endpoint_url_latest_block` series and no probe score; its health is known only from the relays it serves. A url whose list leaves out the head method, with no other url in its entry that reads the head, is polled as any url is, and its series is `1`. When every url of the entry leaves the head method out, the first of them in the entry's configured order is polled and reads the head for the rest, which are `0`. A url on an internal path whose collections declare no way to read the head, while another path's collections do, is not tracked by design either: the head request it would borrow is a method of that other path. Avalanche's `/C/avax`, `/P` and `/X` beside `/C/rpc`, and Starknet's `/rpc/pathfinder/v0.1`, are such paths. An internal path the spec does not list, or a spec whose collections declare no way to read the head at all, keeps its tracker, whose start fails and is retried. Use it to tell "no block height by design" from "block polls are missing". Unlike `rpc_endpoint_url_latest_block`, a ws/wss url has this series too: `0` for a subscription-only connection held untracked by design, otherwise `1`. The router writes it again for every url on each tracker reconcile pass (every 15 seconds), and deletes it when the url leaves the pairing: it is removed from the config, or periodic re-verification demotes its provider. |
| `rpc_endpoint_url_out_of_rotation` | Gauge | as `rpc_endpoint_url_latest_block`, plus `reason` | 1 while one node url of a provider is out of rotation, labelled with why (MAG-5244). `reason` is `unreachable` (requests to it got no answer), `node-error` (the node answered with its own failure), `access-refused` (the url refused the router, HTTP 401, 402 or 403 or gRPC 7 or 16, and so did the probe sent at once: the refusal path, [REFUSAL-PATH.md](REFUSAL-PATH.md), MAG-6269), `head-stalled` (it answers, but its block stopped moving while the chain moved on), `verification-inconclusive` (verification could not run a check on it, for want of a gRPC method definition no provider of the chain has given, MAG-5134, or a check decided nothing about its node: a timeout, a transport failure, an HTTP error status other than 401, 402 or 403 (a refusal of the router, which leaves the url out, [REFUSAL-PATH.md](REFUSAL-PATH.md)), a body that is not the protocol's shape, an error reply that is not method-unknown (a REST 404 included, which the router reads as data the node does not hold, except as the answer to a pruning or archive check's own request: that node does not hold the block, and the check fails), a failed head read, MAG-5861 for a check asked although the url's `methods` list leaves out its method, MAG-6424 for any other; it is admitted, lent only as a route's last url, and its replies are never cached) or `unspecified` (should not appear). A url out for two reasons has two series. The series exists only while the url is out, so "is anything out" is `count(rpc_endpoint_url_out_of_rotation)`. Absent does not mean the url gets traffic: a url held off after a 429 (rate-limit hold-off) is skipped by selection and has no series here. Written once per probe cycle (every 5s by default, `--probe-loop-interval`), from the same record `/debug/endpoint-state` shows, so it can be up to one cycle behind. ws/wss urls have no series: no relay is sent to one and the head-stall step skips them. The refusal path can still take one out (`access-refused`, after a refused subscription upgrade and a refused probe) and writes no series for it; on a provider with only ws/wss urls, the url's live subscriptions then end once it has stayed out for the head-stall grace. A url refused by a verification has none either; it is on `smartrouter_provider_verification_failed` with `scope="url"`. That includes a gRPC url the router could not dial at boot (a refused connection, a host that does not resolve): a dial is no check, and boot refuses the url under `connect`. A re-verification that cannot dial a gRPC url keeps it as it was (MAG-6424). A url verification admitted held has one, `verification-inconclusive`, from its first cycle until a pass runs the check; the operator reset (`/debug/reset-all`) runs no check and leaves it. This is the cause behind a blocked provider: `smartrouter_csm_provider_blocked` says a provider has no usable url, and this says why each url is out. A provider demoted by a verification is not here; it is on `smartrouter_provider_verification_failed` with `scope="provider"`. When the chart lists one url twice (an `archive` entry), the url is out for a reason when either entry is. |
| `rpc_endpoint_url_out_of_rotation_exits_total` | Counter | as `rpc_endpoint_url_out_of_rotation` | Times the url went from in rotation to out, under the reason that took it out. One outage is one exit: a url that is out and gains a second reason (a url out for `node-error` that the head-stall step also marks) adds nothing, and the gauge shows both reasons while they hold. When the url went out for several reasons within one probe cycle, the exit carries the first of them in this order: `unreachable`, `node-error`, `access-refused`, `head-stalled`, `verification-inconclusive`. So `sum by (url) (increase(rpc_endpoint_url_out_of_rotation_exits_total[6h]))` is how many times the url went out, and the `reason` label why each time. It counts a hold shorter than a scrape interval too, which the gauge cannot show. Every url that takes relays has a series at 0 for `unreachable`, `node-error`, `access-refused`, `head-stalled` and `verification-inconclusive` from the first probe cycle, in rotation or not, so `increase()` sees its first exit on a new pod as well. The exception is a url the router builds held (`verification-inconclusive`): it is out from its first cycle, so on a new pod that exit is born with its series and `increase()` cannot see it; the gauge shows it. A url a later verification pass holds after it served is counted. Not counted: a url that came back and went out again within one probe cycle (5 s by default), since it reads out at both; and an exit on an endpoint that a pairing rebuild replaced before the next cycle read it. When the chart lists the url twice (an `archive` entry), the url is out when either entry is, and the two going out are one exit. Not `rpc_endpoint_url_out_of_rotation_total`: in the OpenMetrics format that name would declare the gauge's family a second time and make the page invalid. |
| `rpc_endpoint_fetch_latest_fails` | Counter | `spec`, `apiInterface`, `endpoint_id` | Latest-block fetch failures. An **event** counter, not a request counter — see the note below. |
| `rpc_endpoint_fetch_block_fails` | Counter | `spec`, `apiInterface`, `endpoint_id` | Block-by-number fetches the chain tracker made that got no block hash: an error answer, a rate limit, a reply with no hash, a transport failure. Only fork detection (`--enable-fork-detection`, off by default) fetches blocks by number, so without it this series is absent. A failed fetch fails the poll cycle without counting in `rpc_endpoint_fetch_latest_fails`. One count per fetch: a Solana-family fetch that steps back over skipped slots is one fetch. |
| `rpc_endpoint_fetch_latest_success` | Counter | `spec`, `apiInterface`, `endpoint_id` | New-block **detections** by the chain tracker, not successful requests — see the note below. |
| `rpc_endpoint_fetch_block_success` | Counter | `spec`, `apiInterface`, `endpoint_id` | Block-by-number fetches the chain tracker made that got the block's hash; absent without `--enable-fork-detection`, as `rpc_endpoint_fetch_block_fails`. With `rpc_endpoint_tracker_requests_total{kind="block_hash"}` (or `rpc_endpoint_internal_operations_total{operation="block_hash"}` summed over `outcome`) it gives the block-hash failure rate: on a chain that does not retry a skipped slot, `fails + success` equals those requests plus the failed fetches that sent no request, which count in `fails` alone: a gRPC fetch the router could not build, for want of a method definition no provider of the chain has given (MAG-5134), and a fetch by a tracker that holds no connection to its url. |
| `rpc_endpoint_tracker_requests_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `kind` | Upstream requests the per-endpoint chain tracker sent or tried to send, by `kind` (`latest_block`, `block_hash`): the sends `rpc_endpoint_internal_operations_total` counts for those operations, as its row says, some sends that failed in the router before reaching the network included. A gRPC poll the router could not build, for want of a method definition no provider of the chain has given, never left the router and is not counted here or in `rpc_endpoint_internal_operations_total`. Measures tracker **request volume**, as `rpc_endpoint_internal_operations_total`'s `latest_block` and `block_hash` do — see the note below. **Deprecated** (MAG-4563): replaced by `rpc_endpoint_internal_operations_total`, and emitted beside it with the same counts for at least one release. Move dashboards and alerts to `sum without (outcome) (rpc_endpoint_internal_operations_total{operation=~"latest_block\|block_hash"})`, where `operation` holds what `kind` held. Removing this family is a breaking change of its own, released once no reader matches it, as the deprecation path above says for old label names. |
| `rpc_endpoint_internal_operations_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `operation`, `outcome` | Two kinds of request the router sends, or tries to send, an upstream on its own behalf, by `operation` and `outcome` (MAG-4563): the chain tracker's requests and the router's gRPC reflection. It is not all of the router's own traffic: see the list below the table. One rule decides `outcome` for every operation: `failed` is a request that returned an error, the node's error status included, and `success` is one that returned none. **`latest_block` and `block_hash`** are the tracker's requests, counted where `rpc_endpoint_tracker_requests_total` counts them: summed over `outcome`, each equals that metric's series of the same `kind`. A poll can send more than one (with fork detection, its block-hash requests too), and a Solana-family block fetch sends one per slot it steps back over. A request is counted once the tracker tries to send it on its url's connection, whether or not it reached the node. Two are not counted: a poll by a tracker that holds no connection to its url, and a gRPC poll the router could not build, for want of a method definition no provider of the chain has given. `failed` is any error the connection returned: no answer, a timeout, the node's error status (an HTTP status of 400 or more, or any gRPC status other than OK), and the errors the router raised itself before anything reached the network, which count as `failed` all the same. Those include a gRPC poll whose own context ended while it waited for its method definition, a gRPC request without its method path, a request body the router could not convert to the method's input, an HTTP request it could not build, and a connection it had closed. A gRPC reply the node answered with OK is `failed` too when the router could not re-encode it. The old tracker counter counts at the same place, so it counts all of these. A JSON-RPC error object inside a 200 reply is `success`: the send did not fail. **`reflection`** is the router's gRPC method-definition work on a url, one count per reflection session that tried to open a stream on the node, counted when the session ends: the warm-up sweep that takes its snapshot (one session, however many services it looks up), snapshot reads, lookups of names a snapshot lacks, and the resolver's lookups of a method's service (for a client request, a poll or a subscription stream pool). A session counts even when its stream never opened and the node saw nothing (an unreachable node). It is `failed` when any request it sent the node returned an error, whatever the error (a transport failure, a timeout, a refusal for rate, any error status), and when a warm-up sweep's budget ran out, or its connection closed, before the sweep took its snapshot. A lookup of a name the node does not describe is `failed` too: the node's `NotFound` is an error. So a client asking for a method no upstream describes raises `failed` here, as a node whose reflection fails does. The one exception is a url whose descriptor source has a protoset in front of the node (`hybrid`): a node there that serves no reflection is a supported configuration, and its `UNIMPLEMENTED` fails no session the protoset answered for. On such a url the protoset is read first. A lookup it answered sends the node nothing and is not counted. A snapshot read asks the node for its service list too, so it counts, and is `success` when the protoset answered. The warm-up sweep reads the node's list alone, and is `success` when the node refuses it for serving no reflection. A lookup the protoset cannot answer needs the node, and the node's error, `UNIMPLEMENTED` included, fails it. Any other error the node returns fails the session, as on any url. A `descriptor-source: file` url never asks its node, and none of its sessions is counted. None of these is a client request, and none moves a client failure counter or a provider's per-request QoS; the tracker's requests reach provider selection only through the probe loop, which scores each provider from its latest poll, as before. |
| `rpc_endpoint_tracker_gate_errors_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `op` | Failed calls to the shared fleet observation store, by `op`: `fetch` (reading a peer's observation before polling — the pod polled instead) or `publish` (sharing this pod's own observation). Non-zero means the cache backend is unreachable, slow, or older than the observation RPCs. |
| `rpc_endpoint_tracker_gate_skips_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `source` | Poll cycles the tracker's traffic gate suppressed (no upstream request sent), by `source`: `relay` (served traffic kept the tip fresh), `peer` (another pod's poll, borrowed through the cache backend — needs `--shared-state` and a cache backend, `--cache-be` or `resp-cache:`), `idle` (the chain served no client request within `--chain-tracker-idle-after`), or `parked` (a backup unused for `--chain-tracker-park-backups-after`). The other half of the tracker's cadence next to `rpc_endpoint_internal_operations_total{operation=~"latest_block\|block_hash"}` (and the deprecated `rpc_endpoint_tracker_requests_total`). |
| `rpc_endpoint_parked` | Gauge | `spec`, `apiInterface`, `endpoint_id` | Per backup provider: `1` while it is parked ([PARKED-BACKUPS.md](PARKED-BACKUPS.md)), so its `rpc_endpoint_latest_block` is up to one `--chain-tracker-park-poll-interval` old; `0` while it is polled at the normal cadence. Absent for primaries, and while parking is off. |
| `rpc_endpoint_parked_checks_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `result` | Requests that picked a backup whose latest block was from before it was parked, by what its poll had given when the request was routed: `answered`, `failed`, `timeout` (no answer within 1 s), `rate_limited` (held off, not polled), `not_run` (its tracker could not take the poll), `not_awaited` (a write, sent without waiting). |

**What `rpc_endpoint_internal_operations_total` does not count.** The router sends its upstreams
other requests on its own behalf, and they are not in it:

- **The relays monitor's health relay** (its crafted latest-block request, at boot and on each
  relays health check). It goes through the client relay path, so it is counted with client
  attempts in `smartrouter_requests_*` (see the request group below), not here.
- **Boot verification and each epoch's re-verification**, with their retries.
- **WebSocket and gRPC subscription restores**, and a WebSocket unsubscribe on teardown or keepalive
  ping.
- **Verification's own reflection**, which reads a node's method definitions through a client of
  its own.
- **The `google.protobuf.Any` type lookups** in a client's JSON gRPC request. They run inside that
  request's attempt, on its own connection, and a failed one ends that attempt.
- **The refusal path's probe**, the latest-block read sent once to a url that refused the router
  ([REFUSAL-PATH.md](REFUSAL-PATH.md)). A refused probe is on `smartrouter_provider_access_refused_total`
  with `source="probe"`.

> **Tracker requests vs. fetch events.** `rpc_endpoint_fetch_latest_success` counts NEW BLOCK
> detections and `rpc_endpoint_fetch_latest_fails` counts latest-block fetch failures. Neither
> counts requests, and neither sits on the block-hash path at all — so a change in how much the
> chain tracker asks of an upstream node moves neither of them.
> `rpc_endpoint_internal_operations_total{operation=~"latest_block|block_hash"}` is the one that
> does, as the deprecated `rpc_endpoint_tracker_requests_total` does with the same counts: it
> increments at the transport chokepoint, once per request the tracker tried to send on its
> connection, failed ones included (its row above lists the failures that never reached the network).
> The block-hash path's outcomes are `rpc_endpoint_fetch_block_success` and
> `rpc_endpoint_fetch_block_fails`, one per fetch.
>
> For the tracker, `operation` (`kind` on the deprecated family) is a closed set of two.
> `latest_block` is the "what is your latest block?" poll (`eth_blockNumber`,
> `getLatestBlockhash`, ...), sent on every poll tick the relay traffic gate does not suppress.
> `block_hash` is a block-hash fetch (`eth_getBlockByNumber`, `getBlock`), which only fork
> detection asks for — so that series is **exactly zero** unless the router runs
> with `--enable-fork-detection`, and the drop to zero is what makes the traffic reduction
> provable. `/debug/endpoint-state` reports the matching `HashPolling` reason per endpoint
> (`on`, `off-operator-choice`, or `off-spec-no-block-by-num`).
>
> `rpc_endpoint_tracker_gate_skips_total` is the complement: one increment per poll tick the gate
> suppressed, labelled by what made the poll redundant. `source="relay"` is the relay traffic gate
> (served traffic kept the endpoint's tip fresh). `source="peer"` is the fleet gate: with
> `--shared-state` and a cache backend, every pod publishes its successful polls to the cache and
> borrows a fresh observation from another pod instead of polling, so an endpoint is polled about
> once per interval fleet-wide rather than once per pod. A pod never borrows its own observation,
> and the gate's skip budget still forces a local poll every few ticks, so the tracker's request
> count never drops to zero on a live endpoint. For a url that is out of rotation
> (`rpc_endpoint_url_out_of_rotation`) neither `relay` nor `peer` replaces a poll, because the
> polls of this pod are what bring it back. Idle mode, a parked backup's heartbeat, a rate-limit
> hold-off and the wait after a failed poll still apply to it. The exception is a url out for
> `verification-inconclusive` alone: no poll brings that one back, so its polls are replaced as in
> rotation. The router reads which urls are out once per probe cycle. On a multi-replica deployment,
> `peer` skips climbing while `rpc_endpoint_internal_operations_total{operation="latest_block"}`
> flattens is the feature working.
>
> `source="idle"` is idle mode (`--chain-tracker-idle-after`): the chain served no client request
> for the idle window, so nobody would read the poll's answer and every tick is skipped — this one
> IS unbounded, so `requests_total` does drop to zero on an idle chain (or to the heartbeat rate
> with `--chain-tracker-idle-poll-interval`). `smartrouter_chain_idle` reads `1` meanwhile, and
> `/debug/endpoint-state` reports `IdleMode` (`off` / `active` / `idle`), `LastClientRelay`,
> `IdleSince` and `WakeInProgress` per row. The next client request ends it: every endpoint is
> polled once (a burst of `requests_total`), and `/debug/probe-loop` shows `QoSFeedPausedIdle`
> and `HeadStallPausedIdle` flipping back to `false` once the burst is done — while idle the prober
> withholds its QoS feed rather than score every provider unavailable for being unpolled, and marks
> no url head-stalled rather than mark one stuck for not having been polled yet. It still releases a
> head-stalled url as soon as a poll (an idle heartbeat included) shows it above its stuck block.
>
> `peer` stuck at zero has several unrelated causes. `rpc_endpoint_tracker_gate_errors_total`
> narrows it to two groups, and the log separates the pair that share a metric shape:
>
> | Reading | Cause |
> |---|---|
> | `op="fetch"` climbing, `publish` flat | the cache backend is **slow** — reachable, but answering the gate's read past its budget (`min(200ms, pollInterval/4)`) while still inside `publish`'s 1s timeout |
> | **both** ops climbing steadily at full tick rate | either the backend is **unreachable** or it **predates the observation RPCs** — these two are indistinguishable by metric; see the log line below |
> | errors flat at zero | no peer has anything to share — expected on a single replica, since a pod never borrows its own observation |
> | errors flat at zero, `publish` succeeding | the published TTL is clamped below the freshness window. The TTL is `min(2 × window, MaxEndpointObservationTTL=5m)` and must outlive the window, which is `avgBlockTime` or, with `--chain-tracker-gate-full-interval`, a poll interval of at most a minute where that is longer, so this bites only above a **5-minute** block time |
>
> Both ops climbing at full tick rate is ambiguous **by design** — `op` names the operation, not the
> outcome — so use the log to tell the two apart:
>
> - **unreachable**: `cache service connection error detected, triggering reconnection` with
>   `code = Unavailable`, followed by a reconnect loop that recovers on its own.
> - **out of date**: `fleet tracker gate: the cache backend does not implement endpoint observations`,
>   logged **once per listen endpoint** (one adapter is built per chain+interface), and it will not
>   clear until the backend is upgraded. The same line with `polling locally` from a router below
>   v1.6.0 on the RESP backend (`resp-cache:`) means the same thing: that release carries the
>   gate on both backends, earlier ones only on `cache-be`.
>
> A URL mismatch between pods presents as `peer` at zero with errors **also** at zero, exactly like a
> healthy single replica: observations are keyed by `chain | apiInterface | sha256(url)`, so pods that
> disagree about an endpoint's URL by even one character publish into separate keys and never see each
> other. If peers should be sharing and are not, confirm every pod polls the byte-identical URL before
> suspecting the cache.
>
> Errors are advisory — every failure degrades to a local poll — so a low, steady rate costs cadence
> and nothing else.
>
> Turning fork detection off can make `rpc_endpoint_fetch_latest_success` **increase** on
> endpoints with flaky hash fetches. With it on, a failed hash fetch aborts the poll cycle before
> the new-block callback fires, so new blocks stop being counted at all; without the hash step
> they are recorded again.
>
> Like `rpc_endpoint_fetch_*`, this counter fans out across every provider configured on a shared
> URL, so `endpoint_id` carries a provider name. Group by `endpoint_id` when reading it — a bare
> `sum()` counts one physical request once per provider sharing that URL.

> **Reading cancelled relays.** A cancelled relay is one the router stopped: the losing side of a
> hedged read, whose other attempt answered first; a broadcast delivery still running 5 s after the
> caller was answered (below); or a relay whose client hung up. It is not a fault signal.
>
> A gRPC attempt the router gave up on before sending anything is counted here too: a JSON request
> the picked node gave no definition for (of the method, or of a type the request names), and one
> the method's message cannot read. Nothing reached the node, so the attempt says nothing about it.
>
> A stateful method (`stateful: 1` in the spec — e.g. `eth_sendRawTransaction`, Solana
> `sendTransaction`) is broadcast to *every* endpoint. The caller gets the first acceptance, and
> since MAG-4032 the other deliveries keep running for up to 5 s after that answer, so that every
> endpoint actually receives the transaction. One still running then is cut off and counted here,
> unscored, as every loser was before MAG-4032. A delivery that finishes is recorded like any
> other relay, with one exception: when it finishes with a rejection after another endpoint
> accepted the write — `already known`, `Known transaction`, `nonce too low`, any JSON-RPC error
> in an HTTP 2xx answer — it is neither scored nor held against the endpoint's health, because the
> rejection is about the transaction, not the endpoint. A delivery refused or reset at the
> transport, or answered with an HTTP error status, still counts. Before
> MAG-4032 the other deliveries were cancelled on the first acceptance, and a healthy endpoint
> under write traffic showed roughly `(N-1)/N` of every broadcast in
> `rpc_endpoint_total_cancelled`.
>
> The two counters partition the non-success outcomes: `total_errored` is the endpoint's
> fault, `total_cancelled` is ours. Cancelled relays still decrement
> `rpc_endpoint_requests_in_flight`, and never move the `smartrouter_requests_*` family, so
> `requests_total == requests_success + requests_failed` remains exact.
>
> Measured on a 3-endpoint SOLANAT router before MAG-4032 (MAG-2648): 90 stateful broadcasts
> produced 103 serviced + 167 cancelled = 270 relays = 90 × 3, with zero errored.

#### Connections to providers

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `rpc_endpoint_connections_opened_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `transport` | Connections opened to the provider: the TCP connect is done, and the TLS handshake where the url uses TLS. |
| `rpc_endpoint_connection_failures_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `transport`, `stage` | Connections that failed, by the stage that failed. `dial`: the name lookup or the TCP connect. `tls`: the TLS handshake. `handshake`: the WebSocket upgrade, or gRPC's HTTP/2 preface, on a connection that had opened. A connection the router gave up on is not counted; one that ran out of time is. |
| `rpc_endpoint_connection_setup_milliseconds` | Histogram | `spec`, `apiInterface`, `endpoint_id`, `transport`, `stage` | How long a stage that succeeded took: `dial` or `tls`. |
| `rpc_endpoint_http_requests_total` | Counter | `spec`, `apiInterface`, `endpoint_id`, `connection` | HTTP requests sent to the provider, by the connection each went on. `new`: the request waited for it to open. `reused`: it was already open. |

The counters exist from boot, at zero.

What is in them:

- **The traffic:** relays, block polls, the router's health checks and subscriptions. The checks that
  verify a url at boot and again later are not, though a relay can reuse a connection they opened.
- **HTTP:** providers on one host share one pool. A connection counts for the provider whose request
  asked for it. A connection can open after its request got another one, or gave up: it counts as
  opened, and the request that uses it first reads `reused`. So `connections_opened_total` is the
  number of connections, and `http_requests_total{connection="new"}` is the number of requests that
  waited for one.
- **WebSocket:** the first connection of a client and each reconnect.
- **gRPC:** each channel, and each connection the channel opens by itself when it reconnects. Of a
  reconnect, the dial is not timed, and a TCP connect that fails is not counted. The failure shows in
  `rpc_endpoint_total_errored` when a relay needs the channel. A url the router tries in plain text
  and then with TLS counts each try. A transaction write (`BroadcastTx`, `ExecuteTransaction`,
  `SendBlockItem`) is sent on a connection of its own, which no channel holds: it counts as one
  opened connection, its dial and TLS handshake timed.

```promql
# share of a provider's HTTP requests that reused a connection
sum by (endpoint_id) (rate(rpc_endpoint_http_requests_total{connection="reused"}[5m]))
  / sum by (endpoint_id) (rate(rpc_endpoint_http_requests_total[5m]))

# p95 of the TLS handshake, per provider
histogram_quantile(0.95, sum by (endpoint_id, le) (rate(rpc_endpoint_connection_setup_milliseconds_bucket{stage="tls"}[5m])))
```

### Optimizer

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `rpc_optimizer_selection_score` | Gauge | `spec`, `endpoint_id`, `score_type` | Periodic optimizer selection score per provider, by `score_type`. |

### Router-scoped — `smartrouter_*`

#### Core relay & health

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_total_relays_serviced` | Counter | `spec`, `apiInterface`, `function`, `method` | Relays the router's endpoints answered, an answer carrying a node error included. |
| `smartrouter_total_errored` | Counter | `spec`, `apiInterface`, `function`, `method` | Errored relays. |
| `smartrouter_end_to_end_latency_milliseconds` | Histogram | `spec`, `apiInterface`, `function`, `method` | Router-level end-to-end latency. |
| `smartrouter_overall_health` | Gauge | — | Overall router health (1 / 0). |
| `smartrouter_overall_health_breakdown` | Gauge | `spec`, `apiInterface` | Per-chain/interface health. |
| `smartrouter_latest_block` | Gauge | `spec`, `apiInterface` | Latest block known to the router. |
| `smartrouter_latest_block_regressions_total` | Counter | `spec`, `apiInterface`, `reason` | Times the router's latest block moved backwards; each one also logs `chain latest block went backwards` at ERROR. `reason="consensus"`: the tip led the endpoint majority by more than the outlier threshold and was snapped down to it. `reason="stale_tip"`: nothing re-confirmed the tip for a TTL and a lower observation was adopted. `reason="unconfirmed_start"`: the tip was taken with nothing to check it against (the first observation, or one over a stale tip with no majority) and went three block times without advancing, and a url's head far below it moved forward: a load balancer's bad backend answered first. Alert on `increase(...) > 0`. |
| `smartrouter_chain_idle` | Gauge | `spec`, `apiInterface` | Idle mode state: `1` while the chain has served no client request within `--chain-tracker-idle-after` and its tracker polls are paused, `0` while active. Absent when idle mode is off. Published by the probe loop every cycle (5 s), not on transitions. The infra `sr-tip-frozen` alert skips a router whose every pod reads `1`. |
| `smartrouter_spec_lock_enforced` | Gauge | `spec`, `apiInterface`, `rule` | How many of the chain's apis the router loaded under a rule the spec did not satisfy, as state since boot. `rule="stateful"`: the write methods (`eth_sendRawTransaction` and its kin on every interface, the table in `utils/keeper/write_methods_table.go`) the spec cleared or omitted `stateful` on, which the router relays stateful anyway — to every provider at once and never again (MAG-5593). Written at boot for every chain and interface, `0` included, so an alert reads the value (`> bool 0`), not `increase()`: the enforcement happens before the first scrape. Non-zero means the spec is wrong: fix the spec and restart. |
| `smartrouter_spec_policy_fallback` | Gauge | `spec`, `apiInterface`, `reason` | `1` while the chain runs on the router's own error rules (reduced coverage) because the boot check refused its spec's `errors` section or one it imports, or runs on an earlier spec because its file failed in a source (`source_file_failed`), `0` otherwise (MAG-5847, PRD §5.6). The check is `cmd/specvalidate`'s rules, the validator lava-specs CI is to run as well (lava-specs #229). `reason`: `schema_unknown` (an unknown `schema_version` or key), `rule_violation` (a validator rule fails), `dependency_invalid` (a spec the chain imports, directly or not, fails: its dependants fall back with it), `interface_not_bundled` (the chain serves an interface its bundled spec does not declare; no check sets it yet, so it reads `0`), `source_file_failed` (the chain's file failed in a `--use-static-spec` source beside good ones and no later source loaded it, so the chain kept the spec it had before that source, its bundled one or an earlier source's, with the bundled `errors` section: nothing is dropped, but the chain does not run on the spec that source meant to give it; MAG-5601). For the validator's reasons the section is dropped whole; the chain's apis load as before. A chain with no section, its own or imported, reads `0`: no rows is not reduced coverage. A `1` for one of the validator's reasons leaves the chain no policy: its spec rows and shapes are neither counted (`smartrouter_spec_error_rows_*`) nor, once the switch acts, used (MAG-5606, MAG-5609). Written at boot for every chain, interface and reason, `0` included, so an alert reads the value (`== bool 1`, `sr-spec-policy-fallback`). The warnings "Chain's errors section failed validation" and "Spec files failed beside good ones" name each finding and failed file. Non-zero means the spec, or the source's file, is wrong: fix it and restart. |
| `smartrouter_spec_errors_section_dropped_total` | Counter | `chain_id`, `reason`, `spec` | Chains whose `errors` section the boot check dropped, or whose file failed in a source (`source_file_failed`: the chain keeps the bundled section and nothing is dropped; PRD §5.6 counts it here), once per chain and reason per process however many interfaces the chain serves; reasons as `smartrouter_spec_policy_fallback`, each written at `0` for every chain at boot. The check runs before the first scrape, so read the value, not `increase()`. |
| `smartrouter_spec_source_info` | Gauge | `kind`, `source`, `commit` | `1` for each spec source the router loaded at boot (MAG-5601, PRD §6). `kind="url"`: a GitHub or GitLab repository given with `--use-static-spec`; `kind="folder"`: a folder or file given the same way. `kind="bundled"`: the lava-specs commit in `--bundled-spec-dir` (default `/smart-router/specs`), which the router boots on with no `--use-static-spec`, whose `errors` sections win over a source's, and over which a source loads its api definitions only. Its rows act only when it and every source are pinned (`smartrouter_spec_rows_may_act`). The released image has no bundle, so it writes no such series unless a deployment adds one. `commit`: the bundle's `SPEC_COMMIT`, the commit a repository archive names, or `unknown` (a folder without `SPEC_COMMIT`, a repository the listing API served). A URL's user info and query are left out of `source`. A source that failed is not named: `smartrouter_spec_source_fallback` says so, and the bundle is. |
| `smartrouter_spec_rows_may_act` | Gauge | — | `1` when the chains' spec error rows may act at the stage `--spec-error-rows-stage` names, `0` when they are counted and never used at any stage (MAG-5609, PRD §5.4). `1`: every spec source the router loaded is pinned: a `github.com/magma-devs/lava-specs` URL whose ref is a full commit (`tree/<40 or 64 hex>/`), or a folder whose `SPEC_COMMIT` names a commit, a folder mounted at `--bundled-spec-dir` included. A branch, a tag, an abbreviated commit, another repository (a fork included) and a folder without `SPEC_COMMIT` are not pinned. The router reads the ref from the URL only; that lava-specs main holds the commit is checked where the deployment pins it. The log line "Spec source loaded" names each source with `pinned`. Written once, before the first scrape: before setting `reads`, `min(smartrouter_spec_rows_may_act)` over a deployment's routers must be `1`. |
| `smartrouter_spec_source_fallback` | Gauge | `reason` | `1` while the `--use-static-spec` sources failed as a whole and the router runs on its bundled specs for every chain, `0` otherwise (MAG-5601, PRD §5.6). `reason`: `host_unreachable` (no answer, a status other than 404, a download cut off partway, or a local path the router may not read), `ref_not_found` (a 404, or a local path that does not exist), `not_archive` (what the host served is no archive), `no_spec_parsed` (nothing in the source parsed). Written at boot for every reason, `0` included, so an alert can read the value (`== bool 1`); no published rule reads it. The warning "Spec source failed" names the source and the cause. A router with no bundle, such as the released image, stops instead, so while one runs every reason reads `0`. |
| `smartrouter_spec_source_fallback_total` | Counter | `reason` | Times the sources failed as a whole and the router fell back to its bundled specs; reasons as `smartrouter_spec_source_fallback`, each written at `0` at boot. The router loads its specs once, before the first scrape, so read the value, not `increase()`. |
| `smartrouter_spec_write_rows` | Gauge | `spec`, `apiInterface` | `1` where the chain's write rows have shipped and act: `--spec-error-rows-stage=all`, every spec source the router loaded is pinned (`smartrouter_spec_rows_may_act`), and the chain's own `write_rows` names the interface (PRD §2.1, §9; MAG-5609). `write_rows` is never inherited, so a child of a declaring chain reads `0`. The chain's unknown-write alert reads it. Written at boot for every chain and interface, `0` included. |
| `smartrouter_spec_error_rows_hits_total` | Counter | `chain_id`, `apiInterface`, `row_id`, `scope`, `spec` | Node errors a chain's spec row read at the family stage, per row (PRD §7 Step 1, MAG-5606): which rows matter. The router evaluates every chain's effective rows (its imports' included, PRD §2.5) beside its own family rows on every node error, whatever the switch stage; a hit changes no verdict until the switch lets spec rows act. `scope`: `read`, or `write` for a stateful api. |
| `smartrouter_spec_error_rows_mismatch_total` | Counter | `chain_id`, `apiInterface`, `kind`, `row_id`, `code_error`, `spec_error`, `scope`, `spec` | Node errors on which a chain's spec rows and the router's family rows disagree at the family stage (PRD §7 Step 1, MAG-5606), the switch's criterion: reads switch after 7 days with none on `scope="read"`, writes after 7 days with none on `scope="write"` (MAG-5609, PRD revision 19). `kind="differ"`: both read the reply with different verdicts (`code_error`, `spec_error`). `kind="code_only"`: a family row read it and no spec row did, counted even when the transport rows give the same final verdict, since deleting the family tables would lose that coverage. `kind="spec_only"`: a spec row read it and no family row did. `row_id` is the spec row, `""` for `code_only`. The stages ahead of the family stage (a 429, no reply, the XRP rows that come first, the Cosmos broadcast refusals) run on both sides and are compared nowhere. Only the families whose tables Step 1 moved are compared (Solana, Bitcoin, NEAR, Starknet, XRP, Cosmos SDK): on a chain of any other family, every reply a spec row reads counts as `kind="spec_only"` with an empty `code_error` (on lava-specs main, 13 Dec 2026: CARDANO, TEZOS, XLM and their testnets), and the windows leave those out (PRD §7 Step 1). |
| `smartrouter_build_info` | Gauge | `version`, `commit`, `spec_version` | `1`, one series per process, naming the build. `version`: the release tag the binary was stamped with (`git describe` for a build past one, `dev` for an unstamped build). `commit`: the full commit the binary was built from (`none` unstamped). `spec_version`: the lava-specs commit the bundled specs name (`--bundled-spec-dir`, the `kind="bundled"` source of `smartrouter_spec_source_info`), `unknown` when the bundle names none, `none` when the router runs without a bundle, as the released image does. Written once the specs load, before the endpoints start. Join on it to read any series by release: `sum by (version) (rate(smartrouter_requests_total[5m]) * on (instance) group_left (version) smartrouter_build_info)`. |
| `smartrouter_protocol_version` | Gauge | `version` | The release as a number, major×1,000,000 + minor×1,000 + patch, under the fixed label `version="version"`; a pre-release or a build past a tag reads as the tag. For ordering and comparing releases numerically; `smartrouter_build_info` names the build. |

#### WebSocket

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_ws_connections_active` | Gauge | `spec`, `apiInterface` | Active WebSocket connections. |
| `smartrouter_ws_subscriptions_total` | Counter | `spec`, `apiInterface` | Total WebSocket subscription requests. |
| `smartrouter_ws_subscription_errors_total` | Counter | `spec`, `apiInterface` | Failed WebSocket subscription requests. |
| `smartrouter_subscription_clients_dropped_total` | Counter | `spec`, `apiInterface` | Clients dropped from a shared subscription for falling behind its pushes: the client's reply buffer stayed full for the send grace (100 pushes and 10 ms today, both code constants). Counts WebSocket and gRPC subscriptions alike; `apiInterface` tells them apart. A dropped gRPC client's stream ends with `UNAVAILABLE`; a dropped WebSocket client's socket is closed with close code 1013 (try again later), which ends its other subscriptions on that socket too. |

#### Upstream subscriptions

The families above count the client side. These count the subscriptions the router holds open on
each provider, and what each delivers, for WebSocket subscriptions and gRPC streams alike
(`apiInterface` tells them apart).

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_upstream_subscriptions_active` | Gauge | `spec`, `apiInterface`, `provider_address`, `endpoint_id` | Subscriptions the router holds open on the provider: one per upstream subscription, however many clients share it. |
| `smartrouter_upstream_subscription_notifications_total` | Counter | `spec`, `apiInterface`, `provider_address`, `endpoint_id` | Notifications the provider delivered on those subscriptions, each counted once however many clients it goes to. |

How to read them:

- **The gauge** rises when the provider acknowledges a subscribe the router sends it. A client that
  joins a live subscription adds nothing. It falls when the router ends the subscription: its last
  client unsubscribes or its connection closes, the provider ends it, a restore fails and the router
  gives it up, or its url stays out of rotation for the head-stall grace and the router ends it. A
  subscription the router is restoring on its own url after its connection dropped stays counted. A
  gRPC stream the router moves to the next endpoint, because the provider ended it before its first
  message, takes its count with it.
- **The counter** counts each notification frame on a WebSocket subscription and each message on a
  gRPC stream, as the router receives it and before it sends it to the clients. The provider's answer
  to the subscribe is not a notification. The series is written at `0` when the provider's first
  subscription opens, so a provider that acknowledges a subscribe and delivers nothing reads `0`, not
  no data.
- `provider_address` is the provider entry's name, the same value as on the other per-provider
  families, and `endpoint_id` beside it holds the same name. No label names a subscription or its
  params, so the series grow with the providers, never with the clients.
- Each router process reports its own subscriptions, so read them per pod.
- A provider can deliver nothing for a reason that is not a fault: every subscription the router
  holds on it follows something quiet, such as the logs of an idle contract, an account that does
  not change or a transaction already confirmed. A provider that holds a head subscription
  (`newHeads`, `slotSubscribe`) delivers on every block or slot. Read the counter beside the chain
  moving, as below.

```promql
# a provider that held a subscription for 10 minutes and delivered nothing while its chain moved
(
  min_over_time(smartrouter_upstream_subscriptions_active[10m]) > 0
  and
  increase(smartrouter_upstream_subscription_notifications_total[10m]) == 0
)
and on (spec, apiInterface)
  (max by (spec, apiInterface) (delta(smartrouter_latest_block[10m])) > 0)

# notifications per second each provider delivers, per subscription it holds
sum by (spec, apiInterface, endpoint_id) (rate(smartrouter_upstream_subscription_notifications_total[5m]))
  / sum by (spec, apiInterface, endpoint_id) (smartrouter_upstream_subscriptions_active)
```

#### Request breakdown

`requests_total` = `success` + `failed`. `read`/`write` partition by statefulness;
`debug_trace` and `archive` are orthogonal addon flags; `batch` is mutually exclusive
with read/write.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_requests_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | All requests. |
| `smartrouter_requests_success_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Successful requests. A JSON-RPC 5xx whose body is a request or data answer (the caller's mistake, a method or a feature the node does not serve, data it does not hold, the chain's answer about a transaction or a call) counts here, as the endpoint's answer, the same as inside a 200, not on `smartrouter_requests_failed_total` (Part I R-0.3, MAG-5250). Every other answer inside a 5xx (the node's capacity or timeout, the node refusing the router's key or plan, the node's own state, and an answer that cannot tell which it is, such as any non-Solana `-32005`) counts as failed, as before. |
| `smartrouter_requests_failed_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Failed requests. Not a JSON-RPC 5xx whose body is a request or data answer (the caller's mistake, a method or a feature the node does not serve, data it does not hold, the chain's answer about a transaction or a call): that counts on `smartrouter_requests_success_total`, as inside a 200 (Part I R-0.3, MAG-5250). Every other answer inside a 5xx (the node's capacity or timeout, the node refusing the router's key or plan, the node's own state, and an answer that cannot tell which it is, such as any non-Solana `-32005`) counts here, as before. |
| `smartrouter_requests_read_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Read (stateless) requests. |
| `smartrouter_requests_write_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Write (stateful) requests. |
| `smartrouter_requests_debug_trace_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Debug/trace addon requests. |
| `smartrouter_requests_archive_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Archive requests. |
| `smartrouter_requests_batch_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Batch requests. |

These count **relays**, not client requests: a request retried, hedged or
cross-validated increments them once per attempt, and the router's own health
check relay is in them too (the relays monitor's latest-block request, sent at
boot and on each relays health check, described above). The tracker's polls and
the router's gRPC reflection are not: they are
`rpc_endpoint_internal_operations_total`. For what the client experienced, use
the per-customer family below, summed over `customer`.

#### Request size and the router's own latency

These count **client requests**: one observation per request, whatever its attempts did.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_request_size_bytes` | Histogram | `spec`, `apiInterface` | Body size of each client request. Buckets 64 B to 64 MiB in steps of 4. |
| `smartrouter_reply_size_bytes` | Histogram | `spec`, `apiInterface` | Body size of each reply served, before it is compressed for the client. Same buckets. |
| `smartrouter_request_bytes_total` | Counter | `spec`, `apiInterface`, `method` | Bytes of client request bodies, by method. |
| `smartrouter_reply_bytes_total` | Counter | `spec`, `apiInterface`, `method` | Bytes of reply bodies served, by method. |
| `smartrouter_own_latency_milliseconds` | Histogram | `spec`, `apiInterface`, `served_from` | The request's time without the time at least one provider was being waited on. `served_from`: `provider`, `cache`, `merged` for another request's answer the request waited for ([the in-flight merge](#the-in-flight-merge)), or `none` when no reply was served. The wait of a merged request is time on a provider, the other request's, and is not counted here. |

The sizes are the `request_bytes` and `reply_bytes` of the request's
[`relay_end`](RELAY-END-EVENT.md) event. `method` is normalized as on
`smartrouter_requests_total`.

**Own latency** runs from the parsed request until the reply is handed to the listener. An attempt
waits on its provider from its send until its reply is read, the connection's opening included, and
attempts that overlap count once. A request that ends its chain's idle period
(`--chain-tracker-idle-after`) is held until the chain's first poll lands, at most 1 s, and waits on
that poll's provider for the hold. A read that picks a parked backup
(`--chain-tracker-park-backups-after`) waits on that backup's poll the same way. So choosing a provider, the cache lookup, reading the reply and a
pause between two attempts are the router's. The attempts still running when the router has its
answer (a hedge's loser, a cross-validation straggler) change nothing after it. Reading the request
off the client's connection and writing the reply to it are in neither part.

| What | Sizes | Own latency |
| --- | --- | --- |
| A request a provider answered, with a result or a node error | Both | `provider` |
| A retried, hedged, broadcast or cross-validated request | Once: the request, and the reply served | Once |
| A cache hit | Both | `cache`: all of its time is the router's, an idle chain's wake hold aside |
| A request that failed, or was refused before any provider was asked | The request. The router's own error body is not a reply served | `none` |
| A batch | One request, under its `batch:` method | One observation |
| A subscribe or unsubscribe | The request. Its reply and the pushes after it are not counted | Not observed |
| A request with no body, as a REST GET | `0` for the request | As any other |
| A request that did not parse | Not counted | Not observed |
| A subscription method over HTTP, or a batch that holds one, which the router refuses before it relays it | The request | Not observed |
| A monitoring request from outside, as a serving probe | As any client's | As any client's |
| The router's own health check and block polls | Not counted | Not observed |

```promql
# p99 of what the router adds to a request a provider served
histogram_quantile(0.99, sum by (spec, le) (rate(smartrouter_own_latency_milliseconds_bucket{served_from="provider"}[5m])))

# the methods that carry the most reply bytes
topk(10, sum by (spec, method) (rate(smartrouter_reply_bytes_total[1h])))
```

**Series.** A listener (one chain on one interface) adds 79 series, 2 for each method it has served,
and for each provider 39 over https, the [connection families](#connections-to-providers) included.
With 5 providers and 30 methods that is 334.

#### Per customer — the `customer-id` header

A caller may label each request with its own customer id in the `customer-id`
header (HTTP header or gRPC metadata; on a WebSocket, on the upgrade request).
This works the same on every interface: JSON-RPC, REST, Tendermint RPC,
GraphQL, WebSocket and gRPC. Before MAG-4727 the header was named `project-id`;
that name is no longer read, so a request that sends only `project-id` counts
as `DefaultDappID`.
The router counts the request under that label and does nothing else with it:
the header is never sent to an upstream, and it is not part of the cache key or
of any routing decision. Requests without it are counted under
`customer="DefaultDappID"`.

Each client request is counted once, after the reply, with its final outcome.
A subscribe is counted once, whether it succeeds or fails; the pushes on an
open subscription are not. A
request the router could not parse is not counted.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_customer_requests_total` | Counter | `spec`, `apiInterface`, `customer`, `method` | Client requests. |
| `smartrouter_customer_requests_failed_total` | Counter | `spec`, `apiInterface`, `customer`, `method` | Client requests that ended in an error to the client. |
| `smartrouter_customer_end_to_end_latency_milliseconds` | Histogram | `spec`, `apiInterface`, `customer` | Latency of successful client requests. No `method`: it is the family whose series multiply. |
| `smartrouter_customer_overflow_total` | Counter | `spec` | Values collapsed to `customer="other"`. |

`customer` is bounded: the first 512 distinct values per spec keep their own
series for the life of the process, and later ones — or any value longer than
128 bytes or not valid UTF-8 — become `customer="other"`. An empty value counts
as `DefaultDappID`. Non-zero
`smartrouter_customer_overflow_total` means that spec's per-customer numbers
are lossy. `method` is normalized as on `smartrouter_requests_total`.

```promql
# requests per customer per chain
sum by (customer, spec) (increase(smartrouter_customer_requests_total[1h]))
# success rate per customer and method
1 - sum by (customer, method) (rate(smartrouter_customer_requests_failed_total[5m]))
  / sum by (customer, method) (rate(smartrouter_customer_requests_total[5m]))
# p95 per customer per chain
histogram_quantile(0.95, sum by (customer, spec, le) (rate(smartrouter_customer_end_to_end_latency_milliseconds_bucket[5m])))
```

#### Per request outcome — the success rate (MAG-5250)

`smartrouter_requests_outcome_total` counts each client request once, by the
class of the reply the client got, from Part I R-D's closed list. It is one
rule on every interface: JSON-RPC, Tendermint RPC, REST, GraphQL and gRPC. It
sits beside the per-customer families above, which keep their meaning; whether
those are retired, kept or dual-written is a release step.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_requests_outcome_total` | Counter | `spec`, `apiInterface`, `customer`, `method`, `outcome`, `write_outcome`, `write`, `not_found`, `client_gone` | Client requests, by outcome (below). |

| `outcome` | What the client got | In the success rate |
| --- | --- | --- |
| `answer` | A node's answer (C1), a null or empty one and a cache hit included. A forwarded not-found reply too, with `not_found="true"`: a chain's not-found row (a C3 verdict whose reason is `not_found`), or an answer the router reads as "this provider does not hold the record" (a JSON-RPC null for a block named by its number, bitcoind's -5, Sui's null transaction). | success |
| `caller_error` | The caller's mistake (C2, reason `invalid`), such as `execution reverted`. | outside |
| `over_limit` | The caller's request over a limit every node enforces (C2, reason `over_limit`): a chain row that declares the reason, or a bare REST 413. | outside |
| `cannot_serve` | C3 other than a not-found row: pruned, behind the block asked for, method off, a bare REST 404, 405, 410 or 501, a 4xx no row recognises. A gRPC method no provider describes, sent as JSON or binary (see below). | failure |
| `throttled` | A provider's rate limit (C4). | failure |
| `provider_fault` | A provider fault (C5): a 5xx, a node that is syncing or broken. | failure |
| `access_refused` | A provider refusing the router's key or plan (C6: 401, 402, 403). | failure |
| `unknown` | An error no row recognises (Part I R-G): inside a 2xx reply, or a 1xx or 3xx. Under a 4xx it is `cannot_serve`. | failure |
| `router:REQUEST_REFUSED` | The router refused the client's own request (a body that is not JSON, a batch over the limit, a `router-select-provider` name the router does not have, headers it cannot use, a WebSocket frame that does not parse, a gRPC call the listener's gate refuses (a method the spec switches off, a stream it does not serve), a batch sent over HTTP that holds a subscription method beside other requests, cross-validation only the caller's own `router-cross-validation-*` headers make impossible). | outside |
| `router:CLIENT_RATE_LIMITED` | The router's own per-client rate limit refused the client's request: a WebSocket frame over its connection's limit (`--rate-limit-websocket-requests-per-connection`, or the `x-router-websocket-rate-limit` header the connection opened with). The frame is answered with JSON-RPC's rate-limit error (code 429, `Too Many Requests`; the router's `CLIENT_RATE_LIMITED` reply code is reserved) and never parsed, so it is `method="unparsed"` whatever it holds, and on no customer family. | outside |
| `router:NO_PROVIDERS`, `router:NO_PROVIDER_ANSWER`, `router:OUTCOME_UNKNOWN`, `router:ROUTER_FAULT`, `router:PROVIDER_UNAVAILABLE` | The router's own reply. | failure |

One reply is counted by the nodes' verdict rather than by the router code the
client got: a gRPC JSON request for a method every provider asked says it does
not describe. The listener answers it UNIMPLEMENTED with `Router-Error:
REQUEST_REFUSED`, as the router built the request for no provider, and its
`relay_end` names the nodes' verdict (`error_code` `NODE_UNIMPLEMENTED`). It
counts `cannot_serve`, by Part I: its gRPC status table reads 12 UNIMPLEMENTED
as C3, whether or not the spec lists the method ("Unknown methods": a node's
refusal of a method the spec does not list ends the request, as every provider
is expected to refuse it; for one it lists another provider is asked), and R-D
counts a C3 other than a not-found row `cannot_serve`. Every provider refusing
the method is that C3, so the request counts as a binary call to the same
method does by the nodes' own UNIMPLEMENTED, and as a JSON-RPC method the nodes
answer `-32601`. Its method label follows the rule for a name the spec does not
list (below).

`write="true"` marks a write; `write_outcome` is the outcome its reply's
`Router-Write-Outcome` names (`accepted`, `rejected`, `not_sent`, `unknown`),
`none` on a read and on a write whose reply names none. `client_gone="true"`
marks a request whose client hung up first; it is outside the success rate.
Only WebSocket and gRPC see a hang-up today (the HTTP listeners build the
request context from `Background`), so on HTTP the series reads zero and is no
evidence. `customer` and `method` are normalized as on
`smartrouter_customer_requests_total`, except an unlisted api a request named
by URL (REST, Tendermint URI), which is `method="Default-REDACTED"` as in
`relay_end.method`, and a request refused before its method could be read,
which is `method="unparsed"`. A name the spec does not list is the caller's,
so it never gets a label of its own past a bound, by one rule. A request the
router parsed carries its `Default-*` shape, as on
`smartrouter_customer_requests_total` (one named by URL is `Default-REDACTED`,
above): each spec admits 32 shapes, and every later one is `Default-other`,
counted on `smartrouter_default_method_overflow_total` (a gRPC JSON request
for a method no provider describes included). Off REST, an unlisted name is
cut to its first 64 bytes, with control characters escaped, before it spends
one of the 32, on this family and on `smartrouter_customer_requests_total`
alike (rulebook Part I, lines 904, 930 and 184): a 60 KiB gRPC method name,
which the gRPC server takes, is labelled by its first 64 bytes, and so is one
a Tendermint RPC body names. A request refused before the
router parsed it is `method="unparsed"`, except a request for a method the
spec lists but switches off, which keeps that method on every interface: a
gRPC call the listener's gate refuses, and a JSON-RPC, Tendermint RPC, REST or
GraphQL request (a WebSocket frame included) the parser refuses. On REST it is
the spec's path, not the one the caller wrote, and a batch refused for such an
element keeps that element's method. Only the spec's names are a bounded set.
Cross-validated, subscribe and unsubscribe requests are not counted here (a
cross-validated request the router refuses because only the caller's own
cross-validation headers make it impossible is `router:REQUEST_REFUSED`: no
`smartrouter_cross_validation_*` series counts it), nor
a gRPC subscription the gate refuses because the listener serves none; a
WebSocket frame the rate limit refuses is counted, whatever it holds, as the
router never reads it (`router:CLIENT_RATE_LIMITED`). A
subscribe or unsubscribe is one whose spec entry carries a `SUBSCRIBE`,
`UNSUBSCRIBE` or `UNSUBSCRIBE_ALL` directive, on every interface and however it
came: a JSON-RPC `eth_subscribe` or a Tendermint `subscribe` sent over HTTP is
refused before any node is asked (400 `REQUEST_REFUSED`), and is not counted
either. A batch has no directive of its own, so a batch is one when every
element is; a batch that mixes a subscribe with any other request is refused
whole over HTTP, and is counted as any batch, by its reply:
`router:REQUEST_REFUSED`, under the batch's method. A subscribe sent over HTTP
is on no outcome family: not this one, not `smartrouter_ws_subscription*`,
which counts the WebSocket's only, and not `smartrouter_customer_requests_total`,
which counts no request the router refuses before it relays it.
Nor is a REST request the web framework refuses
before the router reads it: a body or a header block over the limit, a request
it cannot read, and a method it does not know (each a 400 or 405
`REQUEST_REFUSED`), nor `/favicon.ico` in a method other than GET or HEAD,
which is no chain request.

A request refused before its method could be read spends no place in the
per-spec customer budget, since the customer id is a header the caller sets:
it keeps its customer's name only when that customer already counted a parsed
request on the spec since the router started, and is `customer="other"`
otherwise. One customer's refusals can so be split between its name and
`other`, and the split starts again at every restart.

The class is today's verdict for the reply. On an EVM chain a -32000 that no
row matches is still read as the node software's server error, so it counts as
`provider_fault`, not `unknown`. A verdict that declares no reason (such as
`CHAIN_BLOCK_NOT_FOUND`, a gRPC `NotFound`, a Cosmos REST 404) is
`cannot_serve`, not a not-found row, so a chain whose callers often ask for
records no node holds reads a lower rate than its providers deserve. The
router's own C2 verdicts declare no reason either, so only a chain row's or a bare
REST 413 counts `over_limit`. A bare 413 on JSON-RPC or Tendermint RPC never
does: it counts as today's verdict for any bare 4xx there, which is
`caller_error` (the reply is marked not retryable). Part I R-E makes it C3,
`cannot_serve`, and it counts so once that verdict is built. A chain's spec rows act only once the spec-rows
stage reads them (`reads` or `all`; the default is `shadow`): until then
Cardano's Blockfrost not-found 404 counts `cannot_serve`, not a not-found
answer, so don't read Cardano's rate before the stage moves. A batch counts
once, by the router's verdict on the whole reply, until the worst-element order
(Part I R-O, ticket 5248) is built: `[ok, -32603]` and `[pruned, ok]` count
`answer`, and two -32603 elements count `unknown` where one -32603 alone counts
`provider_fault`.

```promql
# success rate per customer and method: caller errors, the client's refused requests and hang-ups are outside it
sum by (customer, method) (rate(smartrouter_requests_outcome_total{outcome="answer", client_gone="false"}[5m]))
  / sum by (customer, method) (rate(smartrouter_requests_outcome_total{outcome!~"caller_error|over_limit|router:REQUEST_REFUSED|router:CLIENT_RATE_LIMITED", client_gone="false"}[5m]))
# caller errors and refused requests per customer
sum by (customer, spec, outcome) (increase(smartrouter_requests_outcome_total{outcome=~"caller_error|over_limit|router:REQUEST_REFUSED|router:CLIENT_RATE_LIMITED"}[1h]))
# failures by outcome
sum by (spec, outcome) (rate(smartrouter_requests_outcome_total{outcome!~"answer|caller_error|over_limit|router:REQUEST_REFUSED|router:CLIENT_RATE_LIMITED"}[5m]))
```

#### Batch requests and the `method` label

For a batch request there is no single method, so the `method` label carries a
**batch signature**: the sorted set of distinct sub-methods, prefixed with `batch:`.

```
[eth_call ×30, eth_getBalance]   →   method="batch:eth_call+eth_getBalance"
[eth_call ×3]                    →   method="batch:eth_call"
```

Order and repetition are deliberately dropped. They are what a raw joined label would
encode, and they make cardinality unbounded — order contributes permutations, repetition
contributes one series per batch length. The set is the part that identifies the *type*
of batch, and it is what client code actually determines. The magnitude that repetition
used to encode moves to `smartrouter_batch_size`.

Because the signature carries the method label on the whole request-breakdown family,
per-batch-type success rate, latency, and provider breakdown all work:

```promql
# error rate per batch type
sum by (method) (rate(smartrouter_requests_failed_total{method=~"batch:.*"}[5m]))
  / sum by (method) (rate(smartrouter_requests_total{method=~"batch:.*"}[5m]))
```

Single-method requests are untouched — `method="eth_call"` means exactly what it always
did, so a `method=~"batch:.*"` / `method!~"batch:.*"` pair cleanly splits batch from
single traffic.

Two bounds keep the label space finite. A spec may register at most **64** distinct
signatures, and one signature may name at most **8** distinct methods; anything beyond
either lands in `method="batch:other"`. Both are declared in
[`batch_method_label.go`](../protocol/metrics/batch_method_label.go).

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_batch_size` | Histogram | `spec`, `apiInterface` | Sub-requests per batch. Single-element batches produce no separator in the api name, so they are indistinguishable from single requests here and are not observed. |
| `smartrouter_batch_signature_overflow_total` | Counter | `spec`, `reason` | Normalizations that fell into `batch:other`. `reason="cap"`: the spec exhausted its 64-signature budget. `reason="wide"`: one batch spanned more than 8 distinct methods. `reason="invalid"`: the batch's name was not valid UTF-8. |

**Alert on the overflow counter.** While it is zero, batch-type breakdowns are complete.
Once it is non-zero they are lossy — some batch types are being merged into `batch:other`.
Under `reason="cap"` or `reason="wide"` that is a signal to raise the limit, not to distrust
the other series; `reason="invalid"` counts names that no limit would admit.

#### Unmatched names given by URL and the `method` label

A request that matches no api in the spec is labelled `Default-` and the name it gave. A REST
request matches no api when the spec does not list its path under its verb: a GET to an api the
spec serves over POST, or a path the spec does not list. A REST request names its api by URL, as
relay_end's `method` reads names (MAG-5258, rulebook Part I R-D), so each value in such a name is
replaced by `{}`: a segment of digits, a `0x` hex value, and any segment of **16 or more
characters** that the chain's spec does not name as a literal segment of one of its REST paths. A
REST name is one path, never a batch, whatever it holds (`&` included), and is never counted in
`smartrouter_batch_size`.

So an address, a hash or an id of 16 or more characters never becomes a label value. A route word
the spec names stays, so two unmatched requests that name two of the spec's apis keep two rows. Two
methods the spec does not list share a row when they differ only in a segment of 16 or more
characters. A shorter segment is kept unless it is digits or `0x` hex: 16 is the rule's threshold
(relay_end withholds such a name whole).

```
Default-/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions   →   method="Default-/v1/accounts/{}/transactions"
Default-/wallet/getdelegatedresourceaccountindexv2                      →   method="Default-/wallet/getdelegatedresourceaccountindexv2"   (a GET; TRX's spec names it under POST)
Default-/wallet/getsomethingnospecnames                                  →   method="Default-/wallet/{}"
Default-/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&x/transactions  →   method="Default-/v1/accounts/{}/transactions"   (not a batch)
```

Every other interface keeps the earlier rule: a JSON-RPC method, a GraphQL root field, a gRPC
method, and every Tendermint RPC method. A Tendermint URI GET names its method by URL too, but the
Tendermint parser gives an unlisted method the same name whether a URI or a JSON-RPC body named it
(`Default-unlisted_method/x`, `Default-dump_consensus_state_v2`), and that name is also the reply's
`router-user-request-type` and the usage record's `api_method`, so it is left as main writes it and
labelled by main's rule, with the 64-byte cut below. A Tendermint or JSON-RPC batch keeps its `batch:` signature, a body batch
whose first method is written as a path (`Default-/x&status&abci_info`) included. An unmatched gRPC method is
labelled by its own path (`Default-/pkg.v1.Service/Method`), and there, as for a JSON-RPC method a
caller wrote as a path, a segment is a value only when it is digits, `0x` hex, or 43 or more of an
address's or hash's characters with a digit, so a service name stays.

A chain may register at most **32** distinct `Default-` shapes; the rest land in
`method="Default-other"`. The budget bounds how many unlisted names a chain keeps; a cut bounds how
long one is. On every interface but REST (JSON-RPC, gRPC, GraphQL and Tendermint RPC) an unlisted
name, in its shape, is cut to its first **64 bytes** with control characters escaped (`\n`, `\x00`)
before it is admitted, and so is each unlisted name inside a `batch:` signature. Rulebook Part I
line 904 cuts an unlisted method "to 64 bytes with control characters escaped" everywhere but REST
and Tendermint URI, which are `Default-REDACTED`. Line 930 says that method is "normalised as the
request counter's method label", and line 184 keeps the 32 shapes per spec. A listed name is the
spec's and is never cut. REST keeps its path shape above. A Tendermint method a JSON-RPC body names
(POST or WebSocket) is cut, as line 904 says. A Tendermint URI GET's unlisted name is
`Default-REDACTED` on `smartrouter_requests_outcome_total`: the router reads a Tendermint request
with no body as named by URL, as `relay_end.method` does. On the families that keep main's name,
`smartrouter_customer_requests_total` and the per-endpoint families, a URI name keeps main's shape,
now cut to 64 bytes. Main left it as long as the path. Every family the shared normaliser labels is
cut. Two unlisted names that share their first 64 bytes share one label. `Default-` leaves 56 bytes
of a gRPC name, since the listener drops the call's leading slash. So on a chain whose spec does not
list them, the interchain-accounts controller's `Query/InterchainAccount` and `Query/Params` are
both `Default-ibc.applications.interchain_accounts.controller.v1.Query`, and the seven
`interchain_security.ccv.provider.v1.Query/QueryConsumer*` methods make three labels. The label
counts the requests. `relay_end.method` keeps each name whole, up to 256 bytes, and that is where
the weekly spec-gap review finds which method was asked. The
rules are in
[`url_method_label.go`](../protocol/metrics/url_method_label.go) and
[`default_method_label.go`](../protocol/metrics/default_method_label.go).

#### Extensions no node offers

A caller can ask for an extension (`archive`, …) with the `router-extension` request header. When no
node on the router offers it, the request is still served without it and the reply carries the
`Router-Extension-Unavailable` response header ([README](../protocol/rpcsmartrouter/README.md#extensions-no-node-offers)).

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_extension_unavailable_total` | Counter | `spec`, `apiInterface`, `extension` | Requests served without an extension the caller asked for, once per request per such extension — the same replies that carry `Router-Extension-Unavailable`, except for an extension a write does not take, which that header also names. Never counts an extension the router adds on its own (`archive` for a deep `eth_call`). `extension` is bounded by the spec: only names the spec defines as extensions (plus `websocket`) can be recorded, so arbitrary caller values do not create series. Non-zero means callers depend on an extension this deployment has no node for. |

#### gRPC requests whose block went unread

The router reads a gRPC request's block with the method's definition, inside the parser, before
an upstream is chosen. When it holds none, the request is still served, but the block it names is
not read: it takes its method's default block from the spec's parse directive (often the latest),
or no block when the method has none, as any request whose block cannot be read does.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_grpc_request_block_unread_total` | Counter | `spec`, `apiInterface`, `reason` | Client gRPC requests whose block the router could not read for want of a method definition, once per request however often its block is parsed (MAG-4563). `reason` is one of three. `no_snapshot`: no reflection snapshot is held, and no upstream's attempt to take one has failed: the requests after boot until the first is taken. The warm-up sweep takes it; when the sweep keeps none, the next request starts a snapshot read and returns at once, as `no_snapshot`. `upstream_lookup_failed`: a lookup of the method failed, and so does every request for it that the snapshot then answers from its memory of that lookup, for 30 seconds, without asking again; or no snapshot is held and an upstream's last attempt to take one failed, which holds until one is taken, retries being taken included. On a `descriptor-source: file` url, a method the protoset does not describe reads `upstream_lookup_failed` too: that lookup's not-found answer is not told from a failure. On a `hybrid` url, a method the protoset lacks is looked up on the upstream's reflection, and reads as on a `reflection` url. `not_in_snapshot`: the snapshot does not hold the method, and the upstream's reflection answered that it does not describe it, now or within the last 30 seconds, or within the url's `reflection-timeout` (`grpc-config`), for which the connection's descriptor resolver remembers that answer; or the router did not send the lookup, because the upstream's reflection was answering another lookup for as long as this one could wait. A lookup not sent says nothing about the upstream, and is not remembered. A request whose method the snapshot holds is counted under no reason, whatever failed: its definition is not missing, and the failure stays the error line `failed to dynamicResolve`, as any other failure to read a block does. One such failure is a method that a node's newer build of a file adds after the router built the older one: the router keeps the first build of each file it built until it restarts, so it reads no block for that method meanwhile. The reason is read from the snapshot held when the request is classified; across a snapshot refresh it can reflect the newer snapshot. While the snapshot held is partial, or past its 10-minute TTL, every lookup picks the snapshot again, so another request's lookup can change it between a request's lookup and its classification, and the snapshot then held, a newer one with no memory of lookups yet or another upstream's, can give another reason, or none when it holds the method. Per chain, since no upstream has been chosen yet. Each one is logged at debug. A lookup of the method on the upstream usually counts a `failed` `reflection` operation on `rpc_endpoint_internal_operations_total`: `not_in_snapshot` does when the upstream answered (its `NotFound` is an error), and so does `upstream_lookup_failed` when a request the session sent returned an error. A lookup whose answer could not be registered, because the node answered with a second build of a file the snapshot already holds, counts its session `success` and the request `upstream_lookup_failed`. A request can count more than one operation: a served binary request also has the connection's resolver look up the method's service in the background, which counts as an operation of its own when it asks the node. A request answered from the snapshot's memory or the resolver's, or whose lookup the router did not send, asks the upstream nothing and counts no operation. |

#### Errors

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_node_errors_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Node errors returned by endpoints. Not counted on a stateful request (a write): it goes to every provider and all but one refuse it. Not counted for the caller's mistake (C2, such as `execution reverted`): it is the same from every provider and no provider's fault (Part I R-0.3, MAG-5250). A JSON-RPC 5xx whose body is a request or data answer counts here as the same body inside a 200 does; every other answer inside a 5xx (the node's capacity or timeout, the node refusing the router's key or plan, the node's own state, and an answer that cannot tell which it is, such as any non-Solana `-32005`) does not, as before. |
| `smartrouter_provider_refusals_total` | Counter | `spec`, `apiInterface`, `provider_address`, `status`, `endpoint_id` | Replies in which a provider refused the router itself: HTTP 401, 402 or 403 (its key, plan or address; rulebook class C6), on any HTTP interface, reads and writes alike, the router's own health check included. The request goes to another provider and the refusing one is not blamed, so this is where a dead key shows before every provider refuses a customer (MAG-5248 item 1): alert on `increase(smartrouter_provider_refusals_total[10m]) > 0` per `endpoint_id`. |
| `smartrouter_provider_access_refused_total` | Counter | `spec`, `apiInterface`, `provider`, `url`, `source`, `status`, `endpoint_id` | Refusals of the router (rulebook class C6: HTTP 401, 402 or 403, or gRPC 7 or 16, a gateway's 401, 402 or 403 inside a gRPC status included) by the url that refused and where the router saw it: `source` is `client` (a client's request), `poll` (the url's tracker poll, or the router's own health check), `probe` (the probe the refusal path sends at once), `boot` (a boot check), `reverify` (a re-verification) or `subscription` (a WebSocket upgrade or a gRPC stream the node refused). `url` is the url's fingerprint, as on `rpc_endpoint_url_latest_block`; `status` is the HTTP status, else the gRPC code. One per refusal, each also written as an `access_refused` event ([REFUSAL-PATH.md](REFUSAL-PATH.md), MAG-6269). Unlike `smartrouter_provider_refusals_total`, it counts the probes, polls, checks and subscriptions too. |
| `smartrouter_provider_refusal_episode` | Gauge | `spec`, `apiInterface`, `provider`, `key_owner`, `state`, `endpoint_id` | 1 while a provider's refusal episode is open (`state="open"`), and while one of its probes was refused in it (`state="escalated"`): the warning and the critical refusal alerts read it. The episode opens on a provider's first refusal on any path, holds every url of the provider refused while it is open, and ends when every refused url answered since (a url the router does not track by design, which nothing can answer, counts as answered) and no refusal arrived for `--refusal-episode-quiet-window` (default 10m), or at once when every refused url is out for faults, held out by a check, refused by a check for another reason, or gone from the pairing: removed from the configuration, or its provider demoted by a re-verification (a url a check left out for the refusal itself keeps it open). A state that does not hold has no series. `key_owner` is the provider's `key-owner` (`magma`, `customer` or `unknown`). Written as it changes; an episode's end is checked once per probe cycle ([REFUSAL-PATH.md](REFUSAL-PATH.md), MAG-6269). |
| `smartrouter_node_results_total` | Counter | `spec`, `apiInterface`, `provider_address`, `method`, `endpoint_id` | Clients' reads an endpoint answered with a result: an answer, not a node error. Not counted: a stateful request (a write — its answers say nothing about who serves reads), the router's own health check, and an attempt that got no answer. This is the counter that says whether a provider is serving clients; `rpc_endpoint_total_relays_serviced` counts its node errors too. `provider_address` is the endpoint's name, the `endpoint_id` of the `rpc_endpoint_*` series. |

An attempt its upstream never answered is counted in `smartrouter_errors_total`, by chain and
interface, and in `smartrouter_requests_failed_total` for its provider and method. A refused, reset
or dropped connection, a DNS failure, an http url given for an https one, a timeout and a hang past
the request's deadline carry their `PROTOCOL_*` verdict there (`PROTOCOL_CONNECTION_REFUSED`,
`PROTOCOL_CONNECTION_CLOSED`, `PROTOCOL_CONTEXT_DEADLINE`, …); a failure the classifier names none
for, such as a refused certificate or a broken pipe, is `UNKNOWN_ERROR`. No series splits those failures by provider and method together:
`GET /debug/relay-errors` does.

`GET /debug/relay-errors` on the debug server (`--debug-address`) reports the router's own count of
node errors and protocol errors, one row per chain, interface, provider and method with a count above
zero: `ChainID`, `ApiInterface`, `ProviderAddress`, `Method`, `NodeErrors`, `ProtocolErrors` and
`PodID`. The router keeps these counts itself, beside the counters, and the route reads no
Prometheus counter, so it answers on a router run without `--metrics-listen-address` too.

* **Node errors** are counted where the router meters `smartrouter_node_errors_total`, under the
  same rule: never on a stateful request (a write), and never for the caller's mistake (C2). The
  router's own health check is not counted here either, although the metric counts it.
* **Protocol errors** are counted where a direct attempt went out on the wire and got no answer
  from the upstream: a refused or dropped connection, a body cut off or not JSON, a hang past the
  request's budget, or an attempt still silent when its window ran out. The last one counts even
  when a retry then answers and the attempt is cancelled, because the silence came first: a
  provider in simulator mode `hang` behind a `router-relay-timeout: 300ms` window gets its row
  although another provider answers the retry. A hang past the request's budget is read per
  attempt: the budget running out counts an attempt only when the attempt's whole window lay
  within the budget. The window runs from when the router asked for the attempt, and the first
  attempt's from the start of the budget, so a first attempt silent through the whole budget counts
  even when its window is the whole budget (MAG-6428). A read's attempt that goes out only once the
  budget has ended does not count, however early the router asked for it. These are not counted: an
  HTTP status (an answer), a request the router could not build, an attempt the router cancelled
  inside its window (a race it lost, or the request's budget ending before the attempt's window
  did), anything on gRPC, a write, and the router's own health check. A client that hangs up does
  not end an attempt on the HTTP or WebSocket listeners: the attempt runs on, and the same rules
  decide its row.
* `Method` is the API name the request was relayed as, named as `relay_end` names it
  ([RELAY-END-EVENT.md](RELAY-END-EVENT.md)): without its leading slash, capped at 256 characters,
  and `Default-REDACTED` for an api the spec does not declare that the request named by URL (a REST
  path, a Tendermint URI), whose name would be the caller's own path. A GraphQL operation with two
  root fields is `chainIdentifier&checkpoint`, not the metric's `batch:` label. Two kinds of name
  are still the request's own text: a `Default-...` name for an undeclared method named in the body
  (JSON-RPC), and a batch's or operation's `&`-joined names. Each kind keeps its own rows only within
  a budget per chain and interface, with the method label's numbers (32 `Default-` names, 64 joined
  names). Past that the attempt is counted on the `Default-other` or `batch:other` row, so the tally
  stays bounded whatever a client sends. An admitted name keeps its row. The label's own budget is
  per chain, and it counts a path's shape and a batch's set of methods rather than the name, so the
  label and these rows can differ for the same traffic.

Both counts are per attempt: a retry that answered hides the first attempt from the caller, and
this is where its classification shows. `chain_id`, `api_interface` and `provider` narrow the
rows; `provider` matches `ProviderAddress`, the value `Router-Provider-Address` carries. The counts
are per process and cumulative for its lifetime, and no `/debug/reset-*` route clears them: the
debug Service balances across a router's pods, so compare two readings only when their `PodID`
matches.

#### Retries

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_retries_total` | Counter | `spec`, `apiInterface`, `method` | Retry attempts triggered (beyond the first try). |
| `smartrouter_retries_success_total` | Counter | `spec`, `apiInterface`, `method` | Retried requests that succeeded. |
| `smartrouter_retries_failed_total` | Counter | `spec`, `apiInterface`, `method` | Retried requests that failed. |
| `smartrouter_retry_attempts` | Histogram | `spec`, `apiInterface`, `method` | Attempts per retried request (buckets 1…10). |

A hedged request is counted here as well. A hedge is an extra attempt, and these series are
recorded from the same count as the `Router-Retries` header, which includes every attempt the
router sent (MAG-1818), a hedge's losing attempt among them. The retry and hedging families
therefore overlap, so do not add them together.

#### Rate-limit hold-off

Emitted by the [hold-off registry](RATE-LIMIT-HOLDOFF.md) itself, so every consumer path
(re-verify, hot path, ws subscriptions) is covered without wiring. A
rate-limited relay releases its session with no QoS sample in either direction, so a
vendor cap does not show up in `rpc_endpoint_selection_score` — this pair is the direct
signal that an upstream is refusing us for load.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_rate_limit_holdoffs_total` | Counter | `provider`, `event` | Registry events. `event` is the closed set `recorded` (a rate-limit refusal held an endpoint off — a new hold-off, or a Retry-After that extended the pause past its end; a refusal inside a standing pause adds no strike and is not counted here, so a burst counts once. One inside the pause whose Retry-After outlasts the endpoint's own hold-off but not the pause moves that hold-off to it, so the endpoint stays held to the vendor's ask when a sibling's answer clears the escalation: it counts `suppressed` only, and the histogram does not see it), `escalated` (the hold-off widened to the whole provider entry — the provider on one chain and api-interface, not the same name on others (MAG-4732); counted once on the transition, not per refresh), `cleared` (an answer dropped a standing penalty — not counted when there was nothing to clear), `suppressed` (a rate-limit refusal that arrived while its endpoint was already held off, by its own hold-off or by its provider entry's escalation: the requests already in flight when the hold-off began, and any sent past it. One per such refusal, an extending one included, which is also `recorded`; besides a 429 or a rate-limit row it counts a node refusing new WebSocket subscriptions because it serves as many subscribing clients as it allows; none adds a strike or starts a hold-off, an escalated URL's included (Part I R-H). Read beside `recorded` to tell how hard a vendor keeps refusing: 28 429s in one second are 1 `recorded` and 27 `suppressed`, the name Part I R-H gives it (MAG-5061)). |
| `smartrouter_rate_limit_holdoff_seconds` | Histogram | `provider` | Applied hold-off duration per `recorded` event, in **seconds** (buckets `15, 30, 60, 120, 300, 600, 1800, 3600` — not the shared millisecond latency buckets). Shows upstream `Retry-After` magnitudes against the exponential default. |

`provider` is the configured provider name on the relay / probe / re-verify paths, summed
over chains and api-interfaces: the registry holds each entry apart, the label does not. The
WS and gRPC subscription paths and the per-url chain tracker key the registry by node URL
(the tracker so that its poll's 429 holds that URL, not the provider, off — MAG-4165); those
keys are reduced to `scheme://host` before they become a label, so a `sum by (provider)`
shows a tracker's or a subscription's 429s under the host, not the provider name, because node URLs can embed
API keys in their path or query and a credential must never reach a Prometheus series.
A url the router holds off for replacement subscriptions alone, after one failed there (MAG-5405), is
not rate-limited, and neither family counts it: the log shows it, at info (MAG-6835,
[RATE-LIMIT-HOLDOFF.md](RATE-LIMIT-HOLDOFF.md#metrics)). A replacement the url refused for rate is
counted, as a client's subscription is.

```promql
# upstreams currently tripping their caps
sum by (provider) (increase(smartrouter_rate_limit_holdoffs_total{event="recorded"}[15m])) > 0

# a vendor-wide cap: the hold-off escalated across the URLs of one provider entry (chain + api-interface)
increase(smartrouter_rate_limit_holdoffs_total{event="escalated"}[1h]) > 0

# how long upstreams are telling us to wait (p90)
histogram_quantile(0.9,
  sum by (provider, le) (rate(smartrouter_rate_limit_holdoff_seconds_bucket[1h])))

# 429s a vendor sent while already held off, per hold-off it caused or extended (how far over its plan the traffic is)
sum by (provider) (increase(smartrouter_rate_limit_holdoffs_total{event="suppressed"}[1h]))
  / sum by (provider) (increase(smartrouter_rate_limit_holdoffs_total{event="recorded"}[1h]))
```

#### Consistency

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_consistency_total` | Counter | `spec`, `apiInterface`, `method` | Requests enforcing consistency (seenBlock). |
| `smartrouter_consistency_success_total` | Counter | `spec`, `apiInterface`, `method` | Consistency-enforced requests that succeeded. |
| `smartrouter_consistency_failed_total` | Counter | `spec`, `apiInterface`, `method` | Consistency-enforced requests that failed. |
| `smartrouter_served_lag_blocks` | Histogram | `spec`, `apiInterface`, `endpoint_id` | How many blocks behind the chain head the answer to a request for the chain's latest block was, per provider that served it. See [how fresh a served answer is](#how-fresh-a-served-answer-is). |

##### How fresh a served answer is

The consistency counters say how often the router passed a provider over for being too far behind.
They move with the limit: a higher `allowed_block_lag_for_qos_sync` lowers them whether or not the
answers got fresher. `smartrouter_served_lag_blocks` measures the answers themselves.

- **What is observed.** One observation per client request for the chain's latest block that a
  provider answered: `eth_blockNumber`, `eth_getBlockByNumber("latest")` and their equivalents on
  other chains (the spec's `GET_BLOCKNUM` method, and its `GET_BLOCK_BY_NUM` method asked for
  `latest`). The block is read from the reply that reached the client, so a hedge's losing reply
  and the other replies of a cross-validated request are not observed.
- **The value** is the router's chain head, `smartrouter_latest_block`, minus the block the reply
  reported, read as the request ends. A reply at or ahead of the head is `0`.
- **What is not observed:** a cache hit, a reply about a historical block, a JSON-RPC batch, a
  REST or GraphQL reply (the router reads no block from them), a request that failed, and a
  request served while the router knew no fresh head. The Solana family is not observed either: a
  reply's `result.context.slot` is at the commitment its client asked for, and a `finalized` read
  is below a `confirmed` one on the same healthy node.
- **The head is the router's own.** It is the highest block its providers reported, in replies and
  in polls, so it is as fresh as the freshest of them, and the value is a lower bound of the
  distance to the chain's real head. What it leaves out is what the chain produced since that
  freshest report. Where several providers answer requests, that is the time since the last
  answer. Where one provider answers every request, the head is ahead of that provider only since
  the last poll of another one: a lag below the chain's block rate times the age of that poll
  reads `0`, which at a poll every 8 seconds on a chain of 5 blocks a second is up to 40 blocks.
  `served_block` of [`relay_end`](RELAY-END-EVENT.md) is the block itself, to compare with a head
  read outside the router.
- **Blocks, not seconds.** Divide by the chain's measured block rate for seconds.
- **Series.** 13 per provider that served such a request, per chain and interface.

```promql
# blocks behind, worst 5% of the answers each provider served
histogram_quantile(0.95, sum by (spec, endpoint_id, le) (rate(smartrouter_served_lag_blocks_bucket[15m])))

# share of answers more than 10 blocks behind
1 - sum by (spec, endpoint_id) (rate(smartrouter_served_lag_blocks_bucket{le="10"}[15m]))
  / sum by (spec, endpoint_id) (rate(smartrouter_served_lag_blocks_count[15m]))

# the same quantile in seconds, by the rate the router's head moves at
histogram_quantile(0.95, sum by (spec, endpoint_id, le) (rate(smartrouter_served_lag_blocks_bucket[15m])))
  / on (spec) group_left () max by (spec) (deriv(smartrouter_latest_block[15m]))
```

#### Hedging

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_hedge_total` | Counter | `spec`, `apiInterface`, `method` | Hedge (batch-ticker) relays sent. |
| `smartrouter_hedge_success_total` | Counter | `spec`, `apiInterface`, `method` | Hedged requests that succeeded. |
| `smartrouter_hedge_failed_total` | Counter | `spec`, `apiInterface`, `method` | Hedged requests that failed. |
| `smartrouter_hedge_attempts` | Histogram | `spec`, `apiInterface`, `method` | Hedge relays per request (buckets 1…10). |

#### Cross-validation

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_cross_validation_requests_total` | Counter | `spec`, `apiInterface`, `method` | Cross-validated requests. Includes request-time structural fail-fasts (`insufficient-capacity` / `insufficient-groups`) that abort **before fanning out to any provider**, so this is *not* the same as the number of provider fan-outs. A request refused only because the caller's own cross-validation headers ask for more than the router's providers could staff (HTTP 400 `REQUEST_REFUSED`, MAG-6223) is not counted in any `smartrouter_cross_validation_*` series: it is the caller's error, not a cross-validation failure. relay_end records it, with `error_code` `USER_INVALID_REQUEST`. Like every request that ends in an error to the client, it still counts in `smartrouter_customer_requests_failed_total`. |
| `smartrouter_cross_validation_success_total` | Counter | `spec`, `apiInterface`, `method` | Requests that reached consensus. |
| `smartrouter_cross_validation_failed_total` | Counter | `spec`, `apiInterface`, `method` | Requests that did not return a consensus answer — quorum-time failures (no-agreement / diversity / per-group) **and** request-time structural fail-fasts that never tried (`insufficient-capacity` / `insufficient-groups`), the caller's own refusal excepted (see `requests_total`). `requests_total == success_total + failed_total`. |
| `smartrouter_cross_validation_provider_agreements_total` | Counter | `spec`, `apiInterface`, `method`, `provider_address`, `endpoint_id` | Times a provider agreed with consensus. |
| `smartrouter_cross_validation_provider_disagreements_total` | Counter | `spec`, `apiInterface`, `method`, `provider_address`, `endpoint_id` | Times a provider disagreed with consensus. |
| `smartrouter_cross_validation_mismatch_total` | Counter | `spec`, `apiInterface`, `method`, `group`, `finality` | **Content outliers** by group: one increment **per distinct outlier group per successful deterministic cross-validation request** (a response that conflicts with the delivered reply, or is a hollow version of it; a provider that only adds or omits a field is not one, nor, on a request that compares one field, is a reply without that field, a `null` there included) — not a per-provider counter. Only emitted when a quorum was reached; quorum failures and node/protocol errors are excluded (failures report a `router-cross-validation-failure-reason` instead). `finality` is `finalized` / `not_finalized` / `unknown`; post-finality divergence is the high-signal alert. Bounded cardinality (keyed by operator-defined `group`, not provider address). |
| `smartrouter_cross_validation_contained_agreement_total` | Counter | `spec`, `apiInterface`, `method` | Successful cross-validations that no response hash reached: the delivered reply is one that enough providers contain in full, while they carry fields it does not. A rate above zero on a chain means its providers' replies differ in shape there; the log line `cross-validation agreed on a contained reply` names the fields. See [Replies that differ in shape](../protocol/rpcsmartrouter/README.md#replies-that-differ-in-shape). |
| `smartrouter_cross_validation_failures_total` | Counter | `spec`, `apiInterface`, `method`, `reason` | **Failures by reason** — the by-reason breakdown of `cross_validation_failed_total` (which stays unlabeled, so existing dashboards are unaffected). `reason` is the closed `router-cross-validation-failure-reason` enum: quorum-time `no-agreement` / `insufficient-responses` / `diversity-unmet` / `group-quorum-unmet` / `compare-field-missing`, or request-time structural `insufficient-capacity` / `insufficient-groups`. Use it to separate a structural failure (client should fall back) from a quorum disagreement (a retry may help). Bounded cardinality (the reason set is a closed enum). |
| `smartrouter_cross_validation_straggler_total` | Counter | `spec`, `apiInterface`, `method`, `outcome` | **Straggler resolutions** (MAG-2187): providers still in flight when the quorum early-exit built the reply (the `router-cross-validation-pending-providers` header), classified against the reached consensus once their late response lands. `outcome` is the closed enum `agreed` / `disagreed` / `node-error` / `protocol-error` / `not-received` (nothing arrived before the watcher deadline). A late confirmed `disagreed` on a deterministic method also increments `_mismatch_total` for the straggler's group, unless the reply only lacks the one field the request compares — deduped so the once-per-distinct-group-per-request contract holds across the reply-time and straggler paths combined. Only emitted when a quorum was reached. Bounded cardinality (closed outcome enum). |

> The `_mismatch_total` series is the group-level alerting surface for [outliers](../protocol/rpcsmartrouter/README.md#outlier-behavior). When enough providers still agree, a divergent provider is outvoted and recorded here; per-provider detail lives in the `cross-validation outlier detected` info log and the `router-cross-validation-disagreeing-providers` header. Dissenters that answered *after* the quorum closed reach it through the [straggler path](../protocol/rpcsmartrouter/README.md#straggler-behavior) (`cross-validation straggler resolved` info log + `_straggler_total`).

#### Cache

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_cache_requests_total` | Counter | `spec`, `apiInterface`, `method`, `cache_tier` | Cache lookup attempts per tier (`primary` \| `secondary`). A tier that is unconfigured, disconnected, or bypassed emits nothing for that request. |
| `smartrouter_cache_success_total` | Counter | `spec`, `apiInterface`, `method`, `cache_tier` | Cache hits per tier. |
| `smartrouter_cache_failed_total` | Counter | `spec`, `apiInterface`, `method`, `cache_tier`, `outcome` | Non-hit lookups, split by the closed enum `outcome` = `miss` (clean not-found) \| `error` (transport/server error, **or** the tier returned a JSON-RPC or Tendermint RPC entry this router refused as not a usable reply — empty, a web page, a truncated envelope, an envelope with neither `result` nor `error`. REST, GraphQL and gRPC entries are not judged this way: they are served as stored. On the secondary tier `error` also counts an entry the router failed to copy, on any interface. A refused entry logs `cache hit dropped` at warn with the GUID. The request then proceeds as on a miss) \| `timeout` (per-lookup budget exceeded). **`timeout` here means literally that the budget expired, which an unreachable RESP backend also does** — so for one incident this series can read `timeout` while `smartrouter_resp_cache_failed_total` reads `kind="error"`. The RESP series is the one that separates outage from saturation; prefer it when you need to know which. (MAG-3653 left these deliberately unaligned rather than widen a second enum; the decision to align them is recorded there.) |
| `smartrouter_cache_latency_milliseconds` | Histogram | `spec`, `apiInterface`, `method`, `cache_tier` | Cache lookup latency, observed on **every attempted lookup** (hits and non-hits). |
| `smartrouter_cache_lookup_bypassed_total` | Counter | `spec`, `apiInterface`, `method`, `reason` | With `--additional-cache-metrics`. Batches of a client request for which a cache tier was active and none was asked, by the rule that applied ([why no tier was asked](#why-no-tier-was-asked)). A batch is one attempt to serve the request: the first, each retry and each hedge; a write's broadcast and a cross-validated round go to several providers and are one batch each. Its cache step runs before a provider is chosen for it, so a batch is counted even when it then finds no provider left and sends nothing. `smartrouter_cache_requests_total` counts none of these. |
| `smartrouter_cache_lookup_results_total` | Counter | `spec`, `apiInterface`, `method`, `key`, `result` | With `--additional-cache-metrics`. Lookups on the primary tier, by the kind of key they used ([the kind of key](#the-kind-of-key)) and what they found ([what a lookup found](#what-a-lookup-found)). It splits the lookups `smartrouter_cache_requests_total{cache_tier="primary"}` counts and sums to it. |
| `smartrouter_cache_lookup_spellings_total` | Counter | `spec`, `apiInterface`, `method`, `spelling` | With `--additional-cache-metrics`. Lookups on the primary tier whose request is written a way another client writes differently, by the spelling it holds ([another spelling of the same call](#another-spelling-of-the-same-call)). A lookup is counted once under each spelling its request holds and not at all when it holds none, so the values do not sum to the lookups. Counting changes no key. |
| `smartrouter_cache_hold_replay_total` | Counter | `spec`, `apiInterface`, `method`, `share`, `result` | With `--additional-cache-metrics`. Answers about the newest block a provider gave, by what a longer hold would have done with the request ([what a longer hold would do](#what-a-longer-hold-would-do)). Each answer is counted once under every `share`; `result="asked_on_hit"` counts requests the cache answered. |
| `smartrouter_cache_latest_hit_age_milliseconds` | Histogram | `spec`, `apiInterface` | With `--additional-cache-metrics`. How old the entry was for each hit of the primary tier on an answer about the newest block (`key="latest"`): the time since a provider gave the answer. A hit on an entry that does not say when it was written is not observed, so the count can be below the hits. A request answered by [the in-flight merge](#the-in-flight-merge) made no hit. Buckets 100 ms to 60 s. |
| `smartrouter_cache_misses_in_flight_total` | Counter | `spec`, `apiInterface`, `method` | With `--additional-cache-metrics`. Client requests that no cache tier served, their primary lookup and then the secondary tier where one is active, while another such request for the same cache entry had not ended on this router. A request the secondary tier served is not counted (`TestCacheDecisions_ServedBySecondaryIsNotInFlight`). Once per client request, whatever its retries and hedges. A router run without `--inflight-merge` sends each of them; with it such a request waits for the other one's answer ([the in-flight merge](#the-in-flight-merge)) and is still counted here. Counted on one router; identical requests that land on two routers of a deployment are not seen. |
| `smartrouter_cache_writes_total` | Counter | `spec`, `apiInterface`, `method`, `key`, `store` | With `--additional-cache-metrics`. Replies handed to the cache backend for writing, by the kind of key and by the store, which decides the entry's lifetime: `finalized` or `non_finalized`. A `debug_traceBlockByHash` reply is the exception: under `non_finalized`, a whole trace is held for two minutes. Counted when the write is issued, whatever the backend then answers; the same writes `smartrouter_cache_entry_bytes` observes. A `key` of `final_block` under `store` `non_finalized` is a settled block that got the short lifetime: the batch also held a request that names no block, or the reply itself said it was not final. |
| `smartrouter_cache_write_skipped_total` | Counter | `spec`, `apiInterface`, `method`, `reason` | Replies the router decided not to write to the cache, by reason ([why a reply was not written](#why-a-reply-was-not-written)). `reason` = `size` is always counted; every other reason is counted with `--additional-cache-metrics`. Same on the gRPC and RESP backends. With the flag, it and `smartrouter_cache_writes_total` count every write decision. |
| `smartrouter_cache_entry_bytes` | Histogram | `spec`, `apiInterface`, `method` | Body size of every reply handed to the cache backend for writing, before the backend encodes it. Buckets 1 KiB to 64 MiB in steps of 4, so a 1 MiB cap is a bucket boundary. |
| `smartrouter_inflight_merge_total` | Counter | `spec`, `apiInterface`, `method`, `layer`, `ending` | With `--inflight-merge`. Client requests that waited for another request's answer to the same cache key instead of going to a provider at once, by where the other request was (`layer` = `pod`, this router process, or `store`, another router process on the same RESP store) and how the wait ended ([the in-flight merge](#the-in-flight-merge)). Only `ending` = `served` made no provider call of its own. Once per client request. |
| `smartrouter_inflight_merge_wait_milliseconds` | Histogram | `spec`, `apiInterface`, `layer`, `ending` | How long each of those requests waited. Buckets 1 ms to 5 s. |
| `smartrouter_inflight_merge_not_joined_total` | Counter | `spec`, `apiInterface`, `method`, `layer`, `reason` | With `--inflight-merge`. Client requests that came to the merge and neither led their cache key nor waited on it, so they went to a provider unmerged, by what turned them away ([the in-flight merge](#the-in-flight-merge)). Once per client request. |
| `smartrouter_inflight_merge_claim_milliseconds` | Histogram | `spec`, `apiInterface`, `result` | With `--inflight-merge store`. How long the call took that takes the claim on a cache key in the RESP store, by what it found ([the in-flight merge](#the-in-flight-merge)). It is on the request's path, once for each cache miss that is the first for its key on this router process. Buckets 0.05 ms to 250 ms. |

Per tier, `cache_requests_total` = `cache_success_total` + `sum without (outcome) (cache_failed_total)`.
Note the `sum without` — recovering the identity now takes an explicit aggregation
across `outcome`, where before `_failed_total` was a single series.
(`TestSmartRouterRecordCacheResult_TotalEqualsSuccessPlusFailedPerTier`.)

##### The in-flight merge

`--inflight-merge` is off by default
([the router's README](../protocol/rpcsmartrouter/README.md#in-flight-merge---inflight-merge)). With
`pod`, a read that no cache tier served waits for the answer of another request for the same cache
key that is out to a provider on the same router process. With `store` it also waits for one on
another router process that shares its RESP store, through that process's claim in the store
([RESP-CACHE.md](RESP-CACHE.md#in-flight-merge-claims)). `smartrouter_inflight_merge_total` counts
each request that waited, once, by the `layer` it waited on and how its wait ended:

| `ending` | The request |
| --- | --- |
| `served` | was answered with the other request's reply and made no provider call. |
| `not_shared` | waited until the other request ended with a reply the cache does not keep, or with no reply, and then went to a provider. On `layer="store"` also when the other process's write of the entry failed, and when its claim was already gone, with no entry, at the request's first read of it. |
| `failed_check` | was not handed the reply, because a lookup would not have served it the stored entry: the reply was taken at a block older than this request's caller has seen. On `layer="store"` it is the lookup itself that did not serve the entry it found. The request then went to a provider. |
| `waited_out` | waited until the other request had been out for `--inflight-merge-wait`, or for half its own attempt window when that is shorter, and then went to a provider. On `layer="store"` a wait ends when the other process's claim runs out or at this request's own limit, whichever comes first. The claim lives for that same time from when the other request took it, so a request that came late to it waits for less than the limit. A cache reset that removes the claim is counted here too. A rate that is high says that providers are often slower than the wait. |
| `cancelled` | was ended by its own caller while it waited. |
| `store_error` | waited on another router process until a call to the store failed, ran over its budget or was skipped by the backend's breaker, and then went to a provider. `layer="store"` only. |

A request that did not wait is not counted there. One that was turned away is counted once by
`smartrouter_inflight_merge_not_joined_total`, by `reason`:

| `reason` | The request |
| --- | --- |
| `held` | came while its key was held, after a provider call for the key that shared nothing. On `layer="pod"` for 1 s, doubling to 30 s while that keeps happening. On `layer="store"` it is the first for its key on its own process and found the mark another process left in the store, which stays for 1 s. No other request for the key need be out at that moment. |
| `too_old` | found another request for the key on this process that had been out for as long as this one may wait, or longer. `layer="pod"` only. |

With `store`, a request that is the first for its key on its own process takes the claim in the store,
in one call, before it goes to a provider. That call is time the merge adds to a cache miss, and
`smartrouter_inflight_merge_claim_milliseconds` is how long it took, by `result`:

| `result` | The call |
| --- | --- |
| `taken` | took the claim: the request leads its key on every process and goes to a provider. |
| `held` | found the claim of another process: the request waits, and `smartrouter_inflight_merge_total{layer="store"}` counts how that ends. |
| `nothing_stored` | found the mark: the request goes to a provider, and `smartrouter_inflight_merge_not_joined_total{layer="store",reason="held"}` counts it. |
| `error` | failed, ran over the lookup's budget (`--cache-timeout`), or was cut short by the request's own caller. The request goes to a provider. The store's own failures are also in `smartrouter_resp_cache_failed_total{op="merge_claim_set"}`. |

A call that was skipped took no time and is not in the histogram:
`smartrouter_resp_cache_skipped_total{op="merge_claim_set"}` counts it. That series rising while
`smartrouter_resp_cache_breaker_open` reads 0 says that the write endpoint is too slow for claims, or
refuses them, and that this router merges inside its own process alone
([RESP-CACHE.md](RESP-CACHE.md#in-flight-merge-claims)).

A reply served this way is named as a cache hit is wherever a reply names its provider:
`provider_address="Cached"` on `smartrouter_requests_total` and its group, `Cached` in the
`Router-Provider-Address` header and in `served_by` on `relay_end`. On `layer="pod"` it is no
tier's hit: `smartrouter_cache_success_total` does not count it, and the request's own lookup is
counted as the miss it was. So a share of answers "from cache" read off the provider label includes
those replies, and the store's own share is that minus `layer="pod",ending="served"`. On
`layer="store"` it is a hit of the primary tier: the request read the entry the other process stored,
with a second lookup, once that process's claim was gone. Both lookups are counted, the miss and the
hit, and `Router-Cache-Tier` reads `primary`. On `smartrouter_own_latency_milliseconds` a reply
served on either layer is `served_from="merged"`, with the wait counted as time on a provider.

```promql
# Provider calls the merge saved, by method and layer
sum by (spec, method, layer) (rate(smartrouter_inflight_merge_total{ending="served"}[5m]))

# Time the merge cost the requests it did not serve, in milliseconds per second
sum by (spec) (rate(smartrouter_inflight_merge_wait_milliseconds_sum{ending!="served"}[5m]))

# Requests the merge turned away, by method, layer and reason
sum by (spec, method, layer, reason) (rate(smartrouter_inflight_merge_not_joined_total[5m]))

# What the store layer adds to a cache miss, 95th percentile in milliseconds
histogram_quantile(0.95, sum by (spec, le) (rate(smartrouter_inflight_merge_claim_milliseconds_bucket[5m])))
```

The counter of waits holds up to 11 series per method of a listener, 5 endings on the pod layer and
6 on the store layer, and the counter of requests turned away up to 3. Per listener the histogram of
waits holds up to 11 label sets and the histogram of claim calls up to 4. A series exists once its
ending, reason or result happened. One request's wait is the `merge` object
of its `relay_end` ([RELAY-END-EVENT.md](RELAY-END-EVENT.md#merge)), and under the
`router-debug-relay` directive the `Router-Cache-Merge` reply header (`pod=served`, `store=served`, or `none` for a
request that did not wait), which a router run with `--inflight-merge` adds beside
`Router-Cache-Tier`.

##### The additional cache series

`--additional-cache-metrics` is off by default. With it the router records what its cache step
decided for each request: it exports the seven families marked above, every `reason` of
`smartrouter_cache_write_skipped_total`, and on the RESP backend the three
`smartrouter_resp_cache_entry_*` families, and it writes the `cache` object on each request's
`relay_end` ([RELAY-END-EVENT.md](RELAY-END-EVENT.md#cache)). Without it the router exports none of
those series, writes no `cache` object, keeps no count of the requests in flight and reads no
request's spelling: of these families it counts `smartrouter_cache_write_skipped_total{reason="size"}` alone
(`TestCacheDecisionSeries_WithoutTheFlag`, `TestCacheDecisions_WithoutTheFlag`,
`TestCacheDecisions_RecordedOnlyWithTheFlag`, `TestCacheSpelling_ReadOnlyWithTheFlag`).

The router looks up, serves and writes the same either way, under the same keys
(`TestCacheSpelling_EveryKeyIsTheKeyWithoutTheCount`). The sections below list the values the
series and the object carry. The flag costs the series in [How many series](#how-many-series), up to
191 bytes on each `relay_end` line, and one more read of each answer about the newest block that is
written to the cache: [the hold replay](#what-a-longer-hold-would-do) hashes it after its caller is
answered. That is well under a microsecond for a small answer and about 2 ms for each megabyte of a
large one (`BenchmarkHoldReplayAnswer`).

##### Why no tier was asked

`smartrouter_cache_lookup_bypassed_total{reason}` and `relay_end`'s `cache.bypass`. The rules are
tested in this order and the first that applies is the reason.

| `reason` | The rule |
| --- | --- |
| `cross_validation` | The request is cross-validated: it is answered by agreement between providers, never from the cache. |
| `stateful` | The request is a write. |
| `node_bound` | The method's answer belongs to the node that gave it: a filter id, a node's own accounts, its sync state. |
| `never_cache` | A GraphQL root field or a gRPC method whose answer follows the server version of the provider that gave it, such as introspection or a transaction simulation, or a REST path whose answer a provider can get wrong in a way nothing in the reply shows, such as Tron's `/wallet/getaccountbalance`. |
| `force_refresh` | The request carries `router-force-cache-refresh`. |
| `node_steering` | The caller chose the node: `router-select-provider`, `router-stickiness` or `router-providers-block`. |
| `cached_error_retry` | A retry after the cache answered an earlier batch of this request with a node error. |
| `no_block` | The method names no block, so there is no entry to look under. |
| `key_error` | The request's cache hash could not be computed. |

##### What a lookup found

`smartrouter_cache_lookup_results_total{result}` and `relay_end`'s `cache.lookup`. Each value
belongs to one `outcome` of `smartrouter_cache_failed_total`, or to a hit.

| `result` | What the primary lookup found | Counted on `cache_failed_total` as |
| --- | --- | --- |
| `hit` | An entry, which was served. | a hit |
| `not_found` | No entry under the key. Said by the RESP backend, which also answers this for a block tag it could not turn into a block. | `miss` |
| `stale` | An entry whose recorded chain tip is below both the block it is filed under and the tip this lookup carries: a router wrote it before it had seen that block. Said by the RESP backend. | `miss` |
| `hash_mismatch` | An entry bound to another block hash. Said by the RESP backend. | `miss` |
| `miss` | Nothing was served and the backend says no more. A `cache-be` backend answers the three above this way. | `miss` |
| `passed_over` | An entry this router never writes, so does not serve: a null or empty result, a batch reply with a failed or missing element. | `miss` |
| `unusable` | An entry whose bytes are not a reply the router can serve on the interface. | `error` |
| `error` | The backend failed the lookup. | `error` |
| `timeout` | The lookup ran past its budget. | `timeout` |

A lookup cannot tell an entry that expired from one that was evicted or never written: all three are
`not_found`. `relay_end`'s `cache.key` tells them apart for one request over time
([RELAY-END-EVENT.md](RELAY-END-EVENT.md#cache)).

##### The kind of key

`key` on `smartrouter_cache_lookup_results_total` and `smartrouter_cache_writes_total`, and
`relay_end`'s `cache.key_kind`: what an entry is filed under beside the hash of the request.

| `key` | Filed under | What it means for the hit rate |
| --- | --- | --- |
| `identity` | Nothing more. The request names its object by hash: a transaction, a receipt, a block by hash, a block's trace by hash. Or it asks for a page of Starknet events (`starknet_getEvents`) that starts at a fixed block: the filter starts at a block number, a block hash or the chain's first block, and the request carries no `continuation_token` or one that resumes at the start of a block (`<block>-0`). | The entry is found whatever the tip is. |
| `final_block` | The numbered block the request names, which is final by the router's own tip. | The entry is found until it expires. |
| `recent_block` | A numbered block that is not final by that tip, or any numbered block while the router knows no tip. | The entry is found for the short lifetime. |
| `latest` | The chain tip the router knew when it parsed the request. | The entry is found only by requests parsed at the same tip: every new block starts over. |
| `tag` | A block tag other than `latest`: `earliest`, `pending`, `safe`, `finalized`. | The router writes no entry (`reason` `block_tag`), so no lookup is served. |

The hash reads the question and not how the client laid it out: a JSON-RPC `id` is set aside,
and a JSON-RPC or Tendermint RPC request is read without the whitespace between its tokens and
with each object's members in name order
([One request, one key](RESP-CACHE.md#one-request-one-key)). Every token is read as written, so
the same call with another letter case (`0X64` for `0x64`) or another number spelling has
another hash and another entry. [Another spelling of the same call](#another-spelling-of-the-same-call)
counts the lookups written such a way.

##### Another spelling of the same call

`spelling` on `smartrouter_cache_lookup_spellings_total`. Two clients that write one call two ways
hold two entries, and each misses on what the other wrote. The router reads how each looked-up
request is written and counts the ones that hold a spelling below. It reads the bytes the key is
computed over and changes neither them nor the key.

| `spelling` | The request holds | Read on | In `cache.spelling_key` |
| --- | --- | --- | --- |
| `evm_hex_case` | a string value of `0x` and hex digits, one of them in upper case, in the params of an `eth_`, `debug_` or `trace_` call: a checksummed address beside the same address in lower case | JSON-RPC | yes |
| `jsonrpc_empty_params` | `"params":[]`, which JSON-RPC 2.0 lets a call leave out | JSON-RPC, Tendermint RPC | yes |
| `rest_query` | a query whose pairs are not in the order of their names, or a percent-escape written with a lower-case hex digit (`%2f` for `%2F`) | REST | yes |
| `evm_hex_prefix` | a string value of `0X` and hex digits in the params of an `eth_`, `debug_` or `trace_` call | JSON-RPC | no |
| `evm_hex_leading_zero` | a string value of `0x` or `0X` and 2 to 16 hex digits, the first of them a zero, in the params of an `eth_`, `debug_` or `trace_` call: `0x064` beside `0x64` | JSON-RPC | no |
| `jsonrpc_null_params` | `"params":null` | JSON-RPC, Tendermint RPC | no |
| `json_string_escape` | a string value with an escape its writer had no need of: `\u0041` for `A`, `\/` for `/` | JSON-RPC, Tendermint RPC | no |

The first three are spellings the protocol itself reads as one: hex digits decode alike in either
case, a call with no parameters may leave `params` out, a percent-escape reads the same in either
case, and query parameters of different names have no order. For a request that holds one of them
`relay_end` carries `cache.spelling_key`, the fingerprint of the key the request has with all three
written the plain way ([RELAY-END-EVENT.md](RELAY-END-EVENT.md#cache)). The other four are counted
and nothing more: a node can refuse `0X`, a leading zero or `null` where it takes the plain way, and
an escape is read only by decoding the string.

What a count takes in:

- **Once per lookup and spelling.** A request that holds two spellings is counted under both, and a
  batch is counted once under a spelling however many of its calls hold it. Sum no two values to
  count requests; compare each with `smartrouter_cache_lookup_results_total` of the same method.
- **Hex strings in three method families.** `evm_hex_case`, `evm_hex_prefix` and
  `evm_hex_leading_zero` read the params of methods named `eth_`, `debug_` or `trace_`, on the
  JSON-RPC interface. A member name is not read, and neither is a string with an escape or with a
  character that is no hex digit. Another method that takes hex strings is not counted.
- **A leading zero by its shape.** `evm_hex_leading_zero` counts a quantity written with a leading
  zero and also a byte string of up to 8 bytes whose first digit is a zero, a 4-byte selector among
  them, where the zero is part of the value. Read it as an upper bound. A longer string, such as an
  address or a hash, is not counted.
- **Every REST url.** `rest_query` reads the query as written and decodes nothing. A query with a
  `#`, a `;` or an empty pair is left alone. Pairs of one name keep their order, and so do all the
  pairs when a name holds a `%`, a space or a byte outside printable ASCII; the escapes are still
  read.
- **Escapes a batch is keyed with.** The key of a batch holds the characters `<`, `>`, `&`, U+2028
  and U+2029 as their lower-case `\u` escapes, so in a batch those five escapes are not counted.
- **Requests in one layout only.** A JSON request that keeps the hash of its own bytes
  ([One request, one key](RESP-CACHE.md#one-request-one-key)) is read as holding no spelling.

##### Why a reply was not written

`smartrouter_cache_write_skipped_total{reason}` and `relay_end`'s `cache.write_skip`. The gates are
tested in this order and the first that applies is the reason.

| `reason` | The reply is not written because |
| --- | --- |
| `unverified_url` | it came from a url held out of rotation, which verification could not check. |
| `degraded_extension` | a batch of the request went out without an extension the caller asked for. |
| `compare_field` | the request compared one field ([`router-cross-validation-compare-field`](CROSS-VALIDATION.md)): the rest of the reply is one provider's word. |
| `stateful` | the request is a write. |
| `node_bound` | the method's answer belongs to the node that gave it. |
| `never_cache` | the GraphQL root field, gRPC method or REST path is never cached. |
| `force_refresh` | the request carries `router-force-cache-refresh`. |
| `node_pin` | the request is pinned to a node with `router-select-provider` or `router-stickiness`, and the answer is that node's view. |
| `node_exclusion` | the request excludes nodes with `router-providers-block`, and the answer is the view of a node the caller's list left. |
| `node_error` | it is a node error. |
| `failed_batch_element` | it is a batch reply with a failed element beside a successful one. |
| `not_found_answer` | it says a record was not found, which a provider that holds the record answers differently. |
| `never_cached_answer` | it is an answer the router never caches, such as a failed `abci_query`. |
| `no_reply` | the result carries no reply. |
| `no_block` | the method names no block, so there is no entry to file it under. |
| `status` | its HTTP status is `429`, `504` or outside `2xx`. |
| `size` | its body exceeds `--cache-max-entry-bytes` (off by default). Counts secondary-tier hits too large to copy to the primary too. |
| `empty_result` | its JSON-RPC or Tendermint RPC `result` is `null` or `[]`, in the reply or in any element of a batch, or a batch reply holds more or fewer elements than the request. A `[]` is not refused when it answers a single `debug_traceBlockByNumber` that names its block by number, or a single `debug_traceBlockByHash`: that is the answer for a block with no transactions. |
| `no_answer_for_block` | its body answers nothing (`null`, `{}`, an error document) for a block at or below the router's tip. |
| `graphql_not_clean` | it is a GraphQL reply with an error, or with a root field that is `null` or an empty list. |
| `key_error` | the request's cache hash could not be computed. |
| `unsettled_page` | it is a page of Starknet events (`starknet_getEvents`) that can still change: it carries no `continuation_token`, or one that names no final block, or an event that is above that block, before the page's start, or without a `block_hash`, which is how a node writes an event of a block it is still building. |
| `no_tip` | the request reads `latest` and the router knew no chain tip to file the entry under. |
| `older_than_tip` | the request reads `latest` and the answer is about a block older than the tip the entry would be filed under: the node that answered is behind the router, or the answer carries its own older block, as a log query's first log does. |
| `block_tag` | the request names a block tag other than `latest`. |

##### What a longer hold would do

`smartrouter_cache_hold_replay_total{share,result}` says what `--cache-latest-block-share` would do
before it is set. Each answer about the newest block a provider gives is put to three holds side by
side, `share` = `0.25`, `0.5` and `1` of the chain's average block time. Each hold keeps an answer as
the cache would: under the request's key and the router's newest block, from the moment its write
returned, for its share of a block.

| `result` | Under the hold, the request |
| --- | --- |
| `asked` | goes to a provider as it did: the hold has no answer for it, or the lookup failed or refused the entry it found. |
| `same` | is served the held answer, which is the one the provider gave. |
| `changed` | is served the held answer, and the provider that gave it now answers differently. |
| `changed_across_providers` | is served the held answer, which differs from the one another provider gave. Two providers can differ about one block, so not all of this is the time between the answers. |
| `asked_on_hit` | goes to a provider, though the cache answered it: the held answer's time is up, and the newer entry the cache served would not have been written. |

```promql
# The share of today's provider calls for the newest block that half a block would save, by method.
1 - sum by (spec, method) (increase(smartrouter_cache_hold_replay_total{share="0.5",result=~"asked|asked_on_hit"}[1d]))
  / sum by (spec, method) (increase(smartrouter_cache_hold_replay_total{share="0.5",result!="asked_on_hit"}[1d]))

# Of the answers it would have served, the share that differ from what the same provider says now.
sum by (spec, method) (increase(smartrouter_cache_hold_replay_total{share="0.5",result="changed"}[1d]))
  / sum by (spec, method) (increase(smartrouter_cache_hold_replay_total{share="0.5",result=~"same|changed"}[1d]))
```

How to read it:

- **It replays, and changes nothing.** No request is served, held or sent by it.
- **The saving is an estimate.** Each router process replays its own answers, and a cache store
  several processes share would hold the others' too, so there it reads low. It reads a little high
  for the reason in the next point.
- **A longer hold also makes the router learn of new blocks later**, and the replay cannot show it.
  The router reads the chain's height off provider answers as well as from its own polls, and it asks
  less; the slower it polls (`--chain-tracker-poll-divisor`), the more it depends on the answers.
  Compare `smartrouter_latest_block` with a busy router of the same chain that runs without the hold.
  Where there is none, compare `seen_block` on `relay_end` with the times the chain gives its blocks,
  before and after the hold is set.
- **Leave `asked_on_hit` out and the saving reads too high.** Each time a hold runs out, the next
  request goes to a provider, also when the cache answers it today.
- **It compares only what a provider answered.** A longer hold also gives older answers to requests
  the cache answers today, and what a provider would have said to those is not known:
  `smartrouter_cache_latest_hit_age_milliseconds` is the age of what the cache serves.
- **Answers are compared by what they say**: without the request `id` a JSON-RPC reply repeats, and
  whatever the whitespace and the order of an object's members. An answer that carries a clock or a
  slot differs each time, though the part its caller reads may not.
- **Once `--cache-latest-block-share` is set**, a request inside that hold no longer reaches a
  provider, so shares up to the one in force have nothing to compare. Read the comparison before setting
  it.
- **Not counted**: a batch, a reply that is not written to the cache, a request that asked no cache
  tier, a chain whose spec states no block time, and an answer to a request beyond the 8,192 a
  listener follows at once.

`smartrouter_served_lag_blocks` does not answer this: an entry is filed under the router's own newest
block, so a hit is never behind it.

##### Counting cache decisions

On a router run with `--additional-cache-metrics`:

- **Lookups.** `sum without (key, result) (smartrouter_cache_lookup_results_total)` =
  `smartrouter_cache_requests_total{cache_tier="primary"}`, and its `result="hit"` share is
  `smartrouter_cache_success_total{cache_tier="primary"}`
  (`TestCacheDecisions_ByKeyKindOnTheRespBackend`).
- **Spellings.** `smartrouter_cache_lookup_spellings_total` counts those same lookups, each once
  under every spelling its request holds: a `spelling` over the lookups of its method is the share
  of them written that way (`TestCacheSpelling_CountedAndOnRelayEnd`).
- **Batches.** On a router whose primary tier is active, each batch of a request either looked up
  or was bypassed, so `cache_requests_total{cache_tier="primary"}` +
  `sum without (reason) (cache_lookup_bypassed_total)` counts its batches. A hit rate over that sum
  is the share of all batches the cache served; over `cache_requests_total` alone it is the share of
  the batches that were allowed to ask. A batch is counted when it reaches the cache step, which is
  before a provider is chosen for it: one that then finds no provider left has looked up and sent
  nothing. While a request's providers fail, its retries add lookups that find nothing with no send
  behind them, and the hit rate falls (`TestCacheDecisions_ABatchThatSendsNothingStillLooksUp`).
- **Write decisions.** A decision is made for each reply a provider gave without a relay error, a
  node error inside a normal reply included; for a cross-validated request, for its winner alone;
  and for each secondary-tier hit copied to the primary. A hedged request whose two providers both
  answer is two decisions. `sum without (key, store) (cache_writes_total)` +
  `sum without (reason) (cache_write_skipped_total)` counts them, and
  `sum without (key, store) (cache_writes_total)` is the count of `smartrouter_cache_entry_bytes`
  (`TestCacheWriteSkip_EveryReasonIsCountedAndCarried`, `TestCacheWrite_CountedByKeyAndStore`).

##### Reading a low hit rate

For one method, on a router run with `--additional-cache-metrics`, in this order:

1. **Is it asked at all?** `cache_lookup_bypassed_total` by `reason` beside `cache_requests_total`.
   A method that is all `node_steering` or `force_refresh` is kept out by its callers' headers, not
   by the cache.
2. **Under which kind of key does it miss?** `cache_lookup_results_total` by `key` and `result`.
   Misses under `latest` are requests parsed at a tip no earlier request was parsed at. Misses under
   `identity` or `final_block` are entries that were never written or did not live long enough.
3. **Is the entry there under another spelling?** `cache_lookup_spellings_total` by `spelling`
   beside the method's lookups. A share near zero rules spelling out. A large share of
   `evm_hex_case`, `jsonrpc_empty_params` or `rest_query` says clients write the call in more than
   one way, and `relay_end`'s `cache.spelling_key` says which requests would share an entry
   ([RELAY-END-EVENT.md](RELAY-END-EVENT.md#cache)).
4. **Is its reply written?** `cache_write_skipped_total` by `reason` beside `cache_writes_total` by
   `key` and `store`. A method with lookups and no writes can never hit, and the reason names the
   rule to look at (`size`, `older_than_tip`, `empty_result`, `block_tag`).
5. **Would joining identical requests help?** `cache_misses_in_flight_total` beside the lookups
   that no tier served: `cache_requests_total` minus `cache_success_total` on the primary tier, less
   `cache_success_total{cache_tier="secondary"}` where a secondary tier is active. The ratio is a
   floor: a request that was retried missed more than once and is counted in flight once.
6. **Would a longer lifetime help, and what would it cost?** For the newest block,
   `cache_hold_replay_total` ([what a longer hold would do](#what-a-longer-hold-would-do)). For any
   other kind of key, `relay_end`'s `cache.key` gives the gap
   between a write and the next request for the same key
   ([RELAY-END-EVENT.md](RELAY-END-EVENT.md#cache)). On the RESP backend
   `smartrouter_resp_cache_entry_lifetime_seconds` is the lifetime in force and
   `smartrouter_resp_cache_entry_stored_bytes_total` the bytes a second of it holds.

##### How many series

With `--additional-cache-metrics` the seven counters above hold one series per method and value
seen. The most one method of one listener can reach is 112: 10 for writes (5 kinds of key × 2 stores), 45 for lookups (5 kinds × 9
results), 9 bypass reasons, 25 skip reasons, 7 spellings, 15 for the hold replay (3 shares × 5 results) and 1 for in-flight misses
(`TestCacheDecisionSeries_AreBoundedByTheEnums`). A method reaches few of them, because the kind of
key follows from the request: a read by number moves between `final_block`, `recent_block` and
`latest`, and a read by hash stays on `identity`. The hold replay counts a
method's `latest` reads alone. The histogram of ages is 14 series per listener. The spellings follow from the interface: a
JSON-RPC method can hold six of the seven, a Tendermint RPC method three and a REST method one.
The six requests of
`TestCacheDecisions_ByKeyKindOnTheRespBackend`, which use every kind of key on three methods, leave
14 series. `method` is the bounded label the other cache families carry. On the RESP backend the
flag adds 7 series more per router: 2 stores on each of the two byte counters and 3 lifetimes.

Without the flag a method of a listener holds at most one of the 112,
`smartrouter_cache_write_skipped_total{reason="size"}`, and the RESP backend none of the 7.

> **Migration note (secondary-cache release).** These series previously had no
> `cache_tier` label, `_failed_total` had no `outcome`, and the latency histogram
> was observed on hits only. Aggregating queries (`sum by (spec, method)`) keep
> working; exact label matchers must add `cache_tier="primary"`, and
> latency-based alerts should expect non-hit observations (typically *lowering*
> percentiles, since misses return faster than hits — while timeouts now appear
> as a bounded tail instead of being invisible). The secondary tier
> (`cache_tier="secondary"`) appears only when `secondary-cache-be` is
> configured; see `docs/SECONDARY-CACHE.md`.

> **Do not use these counters to check a single request.** They are incremented
> on a detached goroutine **after** the reply is written, and nothing orders the
> two — so reading one straight after its reply is a race, and polling until it
> settles makes the result depend on how long you waited rather than on what the
> router did. Send the `router-debug-relay` directive instead and read
> `Router-Cache-Tier` / `Router-Cache-Outcome` off the reply, which cannot race
> because it *is* the reply. The `outcome` values are the same four, plus `off`
> / `skipped` / `unknown` for a tier that was not consulted (those three never
> label a metric — there was no lookup to count). See
> [SECONDARY-CACHE.md](SECONDARY-CACHE.md#reading-the-tier-per-request).
>
> For what the cache step decided on one request, read the `cache` object of its `relay_end`
> event ([RELAY-END-EVENT.md](RELAY-END-EVENT.md#cache)): a router run with
> `--additional-cache-metrics` writes it with the request, and it carries the label values of the
> decision counters above.

#### RESP cache backend — `smartrouter_resp_cache_*`

Present only when the router runs with a RESP-compatible (Redis/Valkey) cache
backend (the `resp-cache:` config block). The shared `smartrouter_cache_*`
series above keep firing unchanged regardless of backend; they cannot
distinguish a backend error or timeout from a clean miss — these can, and they
are the alerting surface for cache degradation.

They describe the router's own cache only. A RESP **secondary** tier
(`secondary-resp-cache`, MAG-4778) feeds none of them, so a dead secondary can
never read as the primary down: watch it through
`smartrouter_cache_failed_total{cache_tier="secondary"}` (`outcome` = `error` or
`timeout`) and `GET /debug/cache-state`, as for a gRPC secondary.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_resp_cache_failed_total` | Counter | `op`, `kind` | Backend-level operation failures (never clean misses): `op` = `get` \| `set` \| `sticky_get` \| `sticky_set` \| `observation_get` \| `observation_set` (the fleet tracker gate's fetch and publish) \| `merge_claim_get` \| `merge_claim_set` \| `merge_claim_end` (the in-flight merge's claim: read, taken, ended); `kind` = `error` (unreachable / protocol error) \| `timeout` (budget exceeded — saturation reads differently from outage). Under `topology: standalone`, `error` is also the reading when the store could not connect to the endpoint at all (refused, no route, no such host), **including when the operation's own budget expired first** — a read's budget is shorter than the backend's first dial retry, so it always does. Until MAG-3653 that made every `op="get"` outage arrive as `kind="timeout"` while `op="set"` on the same incident read `error` correctly. A dial that merely timed out stays `timeout`: a black-holed endpoint and a healthy backend too far away fail identically. **Under `sentinel` and `cluster` an unreachable endpoint still reads `kind="timeout"` on reads** — a dial there cannot be attributed to the one endpoint an operation used — so for outage detection on those topologies alert on `smartrouter_resp_cache_endpoint_connected{role}` / `smartrouter_resp_cache_connected` (the 10s PING probe, which reaches each endpoint under every topology), not on this series' `kind`. |
| `smartrouter_resp_cache_connection_errors_total` | Counter | — | Failed background health probes (PING, every 10s), whole cache: one per probe in which any endpoint failed. |
| `smartrouter_resp_cache_connected` | Gauge | — | Whole cache: 1 while the last health probe succeeded against every endpoint, 0 after any endpoint failed. Reachability *transitions* are also logged, naming the failing endpoint; steady state stays quiet. |
| `smartrouter_resp_cache_endpoint_connected` | Gauge | `role` | Per endpoint: 1 while its last probe succeeded, 0 after a failure. `role` = `write` \| `read` (`read` exists only with the read/write split configured). This is the series that says **which half** of a split cache is down; the unlabelled gauge cannot. |
| `smartrouter_resp_cache_endpoint_connection_errors_total` | Counter | `role` | Per endpoint: failed health probes, by `role`. A read outage never counts against the write endpoint, and vice versa. |
| `smartrouter_resp_cache_breaker_open` | Gauge | `role` | Per side of the relay path: 1 while that side's breaker is open. `role` = `write` (writes are being skipped: three consecutive write failures or a failed probe of the write endpoint opened it) \| `read` (lookups are being skipped: the same for the read endpoint). While open, the probe runs every second, and the breaker closes on the first probe that answers within the side's budget, once at least one interval has passed. Without a read/write split one breaker stands behind both roles and the two series move together; both exist as 0 from startup. |
| `smartrouter_resp_cache_skipped_total` | Counter | `op` | Operations an open breaker answered without I/O, `op` = `get` \| `set` \| `sticky_get` \| `sticky_set` \| `observation_get` \| `observation_set` \| `merge_claim_get` \| `merge_claim_set` \| `merge_claim_end` (a skipped sticky call is an error to its caller, never a missing claim; a skipped observation call is a fetch or publish error to the fleet tracker gate, which polls locally and counts it on `rpc_endpoint_tracker_gate_errors_total`; a skipped merge claim call sends its request to a provider). Never counted in `smartrouter_resp_cache_failed_total`: the backend never saw them. A rising rate is what an outage costs the relay path — nothing per relay beyond this. |
| `smartrouter_resp_cache_pool_total_conns` | Gauge | — | Connections currently held by the client pool(s) (write + read summed when the read/write split is configured). |
| `smartrouter_resp_cache_pool_idle_conns` | Gauge | — | Idle pool connections. |
| `smartrouter_resp_cache_pool_stale_conns` | Gauge | — | Stale connections removed from the pool. |
| `smartrouter_resp_cache_entry_body_bytes_total` | Counter | `store` | With `--additional-cache-metrics`. Reply body bytes of the entries the backend stored, before compression, by `store` = `finalized` \| `non_finalized`. Counted when the backend took the write, so a write the breaker skipped or the backend refused adds nothing. |
| `smartrouter_resp_cache_entry_stored_bytes_total` | Counter | `store` | With `--additional-cache-metrics`. Bytes of the values the backend holds for those entries. A value is the reply body, gzipped when it is 1 KiB or more and gzip makes it smaller, written in base64 inside a JSON envelope. Over `smartrouter_resp_cache_entry_body_bytes_total` it is how much of a reply the backend holds: below 1 for replies gzip shrinks, above 1 for short ones. |
| `smartrouter_resp_cache_entry_lifetime_seconds` | Gauge | `entry` | With `--additional-cache-metrics`. The lifetimes the backend gives its entries, with their multipliers applied, set once at start: the values `GET /debug/cache-state` reports. `entry` = `finalized` (a settled answer) \| `non_finalized` (the floor of a recent answer, which lives for the larger of this and an eighth of the chain's block time) \| `node_errors` (the cap on a cached node error). |

The bytes a store holds follow from its write rate and its lifetime:
`rate(smartrouter_resp_cache_entry_stored_bytes_total{store="finalized"}[1h])` ×
`smartrouter_resp_cache_entry_lifetime_seconds{entry="finalized"}` is what the settled entries
come to once the lifetime has passed, before the backend's own overhead per key. It is a ceiling:
a key written twice within the lifetime is held once, and an evicted entry is not held. It is the
figure to check a longer lifetime against the backend's memory limit with.

A failing backend never fails relays: lookups degrade to misses within the
caller's budget and requests proceed to the upstreams. Alert on
`smartrouter_resp_cache_connected == 0` or a `smartrouter_resp_cache_failed_total`
rate, not on request errors. With the read/write split configured, alert on
`smartrouter_resp_cache_endpoint_connected == 0` instead and put `role` in the
alert text, so the page names the endpoint to check rather than sending the
operator to whichever address they remember.

#### CSM state-store sizes (diagnostics)

Expose otherwise black-box Consumer-Session-Manager state so integration tests can
assert `/debug/reset-all` emptied each store (see MAG-1762). All drop to `0` after a reset.

The two blocked-provider gauges are also operator-facing — they answer "how many providers
went out, and which" — so read the alerting note under the table before building on them.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_csm_blocked_providers` | Gauge | `spec`, `apiInterface` | Providers currently blocked. **Non-zero means the chain is degraded** — but zero does not prove it is healthy; see the sampling note below. Counts block-list memberships only: a provider whose urls alone take it out shows in `smartrouter_csm_provider_blocked` and not here. Previously this reported the previous-epoch store instead and read 0 during outages. |
| `smartrouter_csm_previous_epoch_blocked_providers` | Gauge | `spec`, `apiInterface` | Size of the previous-epoch blocked-providers store (cross-epoch carry-over, briefly populated at an epoch boundary). This is what `smartrouter_csm_blocked_providers` reported before it was corrected. |
| `smartrouter_csm_provider_blocked` | Gauge | `spec`, `apiInterface`, `provider_address`, `endpoint_id` | Whether one specific provider is out of rotation — which provider went out, versus how many. 1: the router has blocked it, or none of its urls can take a relay right now (each disabled after too many straight failures, head-stalled, or held by verification, `verification-inconclusive`; a websocket url never takes a relay, so it counts only for a provider that has no other url), so it gets a request only as the last resort when nothing else can serve one. 0: at least one url is in rotation. A rate-limit hold-off does not show here (see the hold-off metrics). Covers the regular pairing and the backup pool, and is republished every second from the block lists and the urls' state, so it never sticks. A provider whose urls alone take it out reads 1 while no block list holds it, so `count(smartrouter_csm_provider_blocked == 1)` can exceed `smartrouter_csm_blocked_providers` + `smartrouter_csm_blocked_backup_providers`, and `/debug/provider-routing`, which reports the block lists, can still show it as serving. Labelled by provider name only: a node URL can embed an API key and must never reach a series. |
| `smartrouter_csm_blocked_providers_by_reason` | Gauge | `spec`, `apiInterface`, `reason` | How many providers are blocked, split by **why**: `all-endpoints-disabled`, `explicit-block-signal`, `blocked-in-previous-epoch`, `unspecified`. (`too-many-dead-sessions` and `never-served-successfully` were removed with FAILOVER-TASKS section 2 — both block triggers are gone, so the series no longer exist.) Every reason is republished on every tick including the zeros, so a reason that stops applying returns to 0 rather than sticking. It counts **both pools**, so the identity is `sum()` == `smartrouter_csm_blocked_providers` + `smartrouter_csm_blocked_backup_providers` — not the first alone. A provider cannot sit in both pools (the router refuses that configuration at boot), so the three count the same blocks. Deliberately carries **no provider label** — with one, a provider re-blocked under a different reason would leave the old reason's series stuck at 1. Use `smartrouter_csm_provider_blocked` or `/debug/provider-routing` for *which* provider; a provider that the per-provider gauge reads out on its urls alone, with no block, has no reason here. |
| `smartrouter_csm_blocked_backup_providers` | Gauge | `spec`, `apiInterface` | Size of the blocked-backup-providers store; `smartrouter_csm_provider_blocked` says which backups. |
| `smartrouter_csm_sticky_sessions` | Gauge | `spec`, `apiInterface` | Live sticky-session affinities held by THIS pod. With `--shared-state` this is a read-through cache of the fleet's claims, not the fleet total. A fleet claim whose lifetime has ended is not routed on, but it leaves this pod's table, and this count, only at the next epoch boundary: for a session that stopped sending requests the gauge can read high for up to one epoch. |
| `smartrouter_csm_sticky_claims_total` | Counter | `spec`, `apiInterface`, `outcome` | Cross-pod sticky-session claim resolutions. `outcome`: `local_hit` (answered from this pod, no round trip), `confirmed` (a claim this pod holds was 5 s old, so it read the registry again and found it unchanged: at most one per session, pod and 5 s), `adopted` (routed by a live claim read from the registry rather than one held in memory: a peer's claim, or this pod's own read back after it dropped its local copy — see `invalidated`), `claimed` (this pod's write created the claim, so the sum over the fleet's pods is the number of claims made), `lost_race` (this pod found no live claim and wrote one, but a peer's write landed first, so it adopted the peer's claim, whichever upstream it names), `moved` (the claim's upstream was gone from the config, down or out of rotation, so this pod moved the session to another one for the whole fleet; down is three client requests in a row that failed on this pod, or that it did not send because the upstream had gone silent and fallen too far behind the tip, while the upstream's last health poll failed too), `error` (the registry could not be reached and this pod held no live copy it could serve from, so the request failed rather than being served off an unverified pin), `no_candidate` (this pod had no primary upstream to offer, so backup serves the request if there is one — a pairing problem, not a registry one), `invalidated` (the request failed: its claim's upstream could not serve here and the claim could not be moved, because the cache server is too old to move one or because the upstream went away while the request was being placed). **`adopted` staying at zero on a multi-replica fleet means the feature is wired but never firing** — and note that `moved`, `no_candidate` and `invalidated` are the series that climb during an upstream incident, not `error`. Of the three, `invalidated` is the one that counts failed requests. The same counts, per endpoint, are readable at `GET /debug/sticky-claims` on the debug server (`--debug-address`; nothing passes that flag by default, so the deployment or the harness has to). There `SharedSticky` tells a router without the claim registry from one where it never fired, `SharedStickyReason` says whether the registry was never requested (`--shared-state` off) or was requested and refused by the cache backend, and `PodID` names the process that answered. The counts are per process and cumulative for its lifetime: the debug Service balances across a router's pods, so pin one pod (a port-forward) or compare two readings only when their `PodID` matches. A rise in `adopted` on a pod whose `invalidated` did not move is a peer's claim; the registry does not say whose claim it holds, so the route cannot split the two further. `/debug/reset-all` does not produce `adopted`: it clears the receiving pod's local pins and flushes the shared claims with them (one cache backs both), so that pod's next request re-claims (`claimed`), while the other pods keep serving the old upstream from `local_hit` until their next read of the registry, within 5 s — the fleet is split until then. The reset drops the pins without counting `invalidated`; the one reset that leaves a claim to read back is a skipped flush (a cache pod predating the `FlushCache` RPC), which the reset's response shows by omitting `cache-be` from its cleared list. |
| `smartrouter_csm_reported_providers` | Gauge | `spec`, `apiInterface` | Size of the reported-providers register. |

**When a url is head-stalled.** A url is marked `head-stalled`, and leaves rotation, while it keeps
answering but its highest block has not gone up for 10 × the poll divisor tracker cycles (never fewer
than 3; on a chain held at the 400 ms shortest poll interval, as many polls as 10 block times take)
and for at least 6 average block times (never less than 30 seconds), while the chain tip
(`smartrouter_latest_block`) is above it. All three must hold: the cycles show the URL kept answering,
the time is how long its block stood still (30 s on Solana, 72 s on Ethereum, 60 min on Bitcoin), and
the tip shows the chain moved on. A quiet chain, where the tip does not move, marks nothing. A tip
that has been checked refuses an answer far above it (more than the outlier limit), so one such
answer does not make the other URLs look behind. A tip that has not been checked can itself be that
answer: the first answer of a pod, or one that arrives after the tip went stale with no majority, has
nothing to be checked against, and a far-too-high block that comes then becomes the tip. So while
the tip is unchecked (`Provisional` in `/debug/chain-state`), or is not fresh, no URL is marked. The
mark clears once the URL's block goes above the one it was stuck on.

An answer the chain could not have reached does not count as the URL's highest block either. The
limit is the outlier limit above the checked tip, plus the blocks the chain could have made since the
tip last moved, at the most. So a URL that once answered a far-too-high block, went back to the real
head and then froze is marked like any other. Such an answer shows as a `LastAnsweredBlock` above
`HighestBlockSeen` in `/debug/endpoint-state`. While a URL's last answer is above its highest block,
the URL is not marked, and one that was out comes back: it may be ahead of a tip that lags. If the
answer was wrong, the URL is judged on its highest block again from its next answer.

A URL that stands still on the tip's own block cannot hold the tip there while another URL climbs
far ahead of it. When no majority of the URLs has agreed on a block and the tip has not moved, both
for 10 average block times and never less than 30 seconds (100 minutes on Bitcoin, 2 minutes on
Ethereum, 30 seconds on Solana), the tip follows the URL that is still climbing, and the URL that
stood still is then behind it and is marked. A URL far
above the tip that stands still itself is not followed, nor is a block the chain could not have
reached.

A majority is not overruled. Two URLs out of three that stand still on one block are a majority.
When the third URL keeps answering while they freeze, the tip follows it inside the outlier limit,
the two fall behind the tip, and both are marked like any stalled URL. When the third URL is already
more than the outlier limit ahead of them the first time they are compared, the tip stays with the
two, neither is marked, `smartrouter_latest_block` stops moving, and the third URL's
`rpc_endpoint_latest_block` climbs above it. That happens in three cases: at a pod start; after the
third URL was unreachable for longer than the limit takes (100 blocks, 20 minutes on Ethereum; 512
slots, about 205 seconds on Solana; 32 blocks, 5 hours 20 minutes on Bitcoin); and when the chain
wakes from an idle period longer than that with no idle heartbeat. A restart does not clear it,
because a pod start is the same case. That picture needs a person to check the nodes and take the
frozen ones out of the config.

When every url of a provider is out, `smartrouter_csm_provider_blocked` reads 1 for it. See
`/debug/endpoint-state` fields `StateReasons`, `SameBlockCycles`, `LastAnsweredBlock`,
`HighestBlockSeen`, `HighestBlockSince`.

**Alert on the maximum over a window, not the instant value.** When every provider is blocked
the failover cascade releases the whole blocked list so the pool has something left to serve
from, which drains the count to `0` until the providers fail again. During a sustained total
outage the gauge therefore sawtooths between `0` and the pool size rather than sitting high, and
a rule that requires the value to stay non-zero `for: 30s` can sample the trough and miss it.

```promql
# a chain that has had providers blocked at any point in the last 5 minutes
max_over_time(smartrouter_csm_blocked_providers[5m]) > 0

# which provider — the same window, per provider
max_over_time(smartrouter_csm_provider_blocked[5m]) > 0

# ...and why they are out
max_over_time(smartrouter_csm_blocked_providers_by_reason[5m]) > 0
```

For "is this chain serving at all", prefer `smartrouter_endpoint_serving_tier` (below): it is not
drained by the release path, and `0` means dark unambiguously.

**Alert on the metrics page's own error counter.** `/metrics` leaves out a family the registry
cannot gather and serves the rest with `200` (see the endpoints table), so scrape-success and `up`
read healthy while that family is missing from every scrape until the process restarts. The page
counts each such scrape itself:

```promql
# some family is missing from the page, and stays missing until the pod restarts
increase(promhttp_metric_handler_errors_total{cause="gathering"}[5m]) > 0
```

While that fires, read this counter and the router log (`metrics page: a metric could not be
served`), not the affected family: a family that gathers inconsistently keeps whichever of its
colliding children the registry met first, which can differ from one scrape to the next, so its
remaining values are not to be trusted.

#### Serving tier (availability)

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_endpoint_serving_tier` | Gauge | `spec`, `apiInterface` | Which provider tier the endpoint is serving from: `2` = primaries, `1` = degraded (backups only), `0` = dark (no healthy providers). A provider admitted only on node URLs held for checks that decided nothing (a 5xx, a timeout, a 404 on a wrong path) counts as no healthy provider: it stays in the pairing, each URL asked only as a route's last URL, but nothing proves it serves (MAG-6424). |

Before MAG-2525 an endpoint with no healthy provider exited the process, so a
CrashLoopBackOff was the de-facto alert. It now boots and reports unhealthy instead,
which is what makes a restart during a failover survivable — and it means **this gauge,
not pod restarts, is the signal that a chain cannot serve**. It is republished from
every path that mutates the live pairing (boot, background retry, periodic
promote/demote, config reload), so it tracks the current state rather than the boot
verdict.

A provider whose every node URL is held for a check that decided nothing — the only URL of a
chain answering 500, or 404 on a wrong path — is admitted and stays in the pairing (rulebook
Q156): each URL is asked only as a route's last URL, so relays still reach it. The gauge counts
it out all the same, as it did when such a check refused the URL, and the provider is published
failing its verification (`smartrouter_provider_verification_failed`, `scope=provider`): a chain
served only by such a provider reads `0`, and a held primary beside a backup that passes reads
`1`. When a held check's retry passes, the URL enters rotation, the provider counts again and
its series clears. The gauge reads verification alone. A provider in rotation whose node starts
answering 5xx, or timing out, after boot stays counted: such a check decided nothing, so no
re-verification counts it out. Only a check the node fails outright does (another chain's id, a
method-unknown reply). The relays take the URL out of selection
(`rpc_endpoint_url_out_of_rotation`), which this gauge does not read (MAG-6424).

Suggested alerts:

| Condition | Meaning |
| --- | --- |
| `smartrouter_endpoint_serving_tier == 0` | Endpoint is dark: no provider serves from a URL in rotation. Each one failed a check outright, or holds only URLs whose checks decided nothing since boot. Relays that answer 5xx after boot do not bring it here (see above). Page. |
| `smartrouter_endpoint_serving_tier < 2` | Serving on backups only. Redundancy is gone; the next failure is an outage. |

Sizing the `for:` window: while a chain is **dark**, at boot or after periodic
re-verification demoted its last provider, every provider out of the pairing is retried on
an adaptive schedule starting at ~2s and doubling to a 3m ceiling, so it typically
self-heals in seconds. So is every provider in it served only by URLs held for checks that
decided nothing, which leave the chain dark too (MAG-6424). Alert windows should assume the
3m ceiling.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_provider_verification_failed` | Gauge | `spec`, `apiInterface`, `provider`, `tier`, `scope`, `service`, `check`, `severity`, `endpoint_id` | While a configured provider is failing a verification: the unix time in seconds the failure started. At a re-verification that is when the failure takes effect, not its first failed run: a url or a provider that the demote grace keeps serving after its first failed pass (strike 1 of 2) has no series until the second strike takes it out, and that first failure shows only in `/debug/verification`, as its retry's `pendingSince`. A refused add-on or extension is switched off at the first failed pass, so its series starts there (MAG-3950). The series exists only while the failure lasts, and a provider that moves to another check in the same `scope` and `service` keeps its start (a `scope=none` warning never borrows another's). While a provider is out of the pairing it has only its `scope=provider` series; a failure it had before it went out comes back with its own start when it is readmitted and still fails, and no "passes again" line is logged for it at the demote. `tier` is `static` or `backup`. |
| `smartrouter_provider_verification_check_failures_total` | Counter | same as above | One per failed check run: at boot, each verification retry, and each independent full pass (`--verifications-interval`, default 15m plus up to 2m jitter; a grace run before a demotion included). Session epochs run no checks. A rate-limited run is inconclusive and not counted, on any path, and a missing websocket url (`missing-url`) ran nothing, so it is not counted either. Nor is an add-on or extension check that could not run because no provider of the chain has given a definition of the method it calls: its service is refused under `not-run`, and the check runs again once the chain gains the definition (MAG-5134). Nor is a check that decided nothing about the node (a timeout, a transport failure, an HTTP error status other than 401, 402 or 403, a body that is not the protocol's shape, an error reply that is not method-unknown, a REST 404 included unless it answers a pruning or archive check's own request): it holds its url at boot, an add-on check's service is refused under `not-run`, a re-verification leaves the url and the service as they were, and the check runs again on the retry backoff (MAG-6424). A url the router could not dial (a gRPC or websocket url whose connection is refused, or whose host does not resolve) is counted under `connect`, at boot and at each re-verification. Boot refuses it. A re-verification keeps a gRPC url as it was: no strike, and its provider stays paired with its demote count unmoved (MAG-6424). A websocket url's failed dial is still a strike, so a dead socket is refused at the second in a row: no relay is sent to a ws(s) url, so nothing else takes it out. `increase(...[$__interval]) > 0` draws one mark per failed run. |

The serving tier only drops when a whole tier is gone, so a single provider that fails
verification while others serve leaves it at `2` (or `1`). Such a provider also has no
other per-provider series — it never reaches the session manager — so this gauge is its
series. Its logs are `provider validation failed — excluding from provider list` at startup
and `retry: provider verification still failing` on each retry. It is published from
the same paths as the serving tier, so a provider demoted by the periodic re-verifier shows
too.

| Label | Values |
| --- | --- |
| `scope` | `provider`: the provider is out of the pairing, or is admitted only on node urls held for checks that decided nothing, each a route's last url (MAG-6424): it stays in the pairing and serves no rotation, and its `check` is the first check that held its first held url. The series clears when a url's held check passes. `service`: the provider still serves, but lost one add-on or extension: no url of it serves that service any more. `url`: the provider still serves, but one of its node urls was refused (MAG-4231 verifies every url on its own): whole when `service` is empty, else for that one service, which another url of the provider still serves. The websocket counts as a service: a ws(s) url carries only subscriptions, so a refused one is published with `service=websocket`, as `scope=service` when the provider has no ws(s) url left and `scope=url` while another still serves (MAG-3950). `none`: a check the spec gives severity `Warning` is failing; nothing was switched off. |
| `service` | The refused add-on or extension (`archive`, `debug`, ...), `websocket` for the provider's subscriptions (a refused ws(s) url, or none configured), or for `scope=none` the one the failing check covers; empty for `scope=provider`, for an http(s) url refused whole and for a basic check. |
| `check` | The spec verification that failed (`chain-id`, `pruning`, ...), or one of: `latest-block` (the head probe before any verification), `unsupported-addon` (a node url's addons name something the spec does not define: `scope=service` with that name as `service`, while the url serves the rest; only a `standalone-addons` url that names no add-on the spec defines is refused whole), `connect` (no connection to the node; at a re-verification a gRPC url's is no strike, and the url keeps its state, MAG-6424, while a websocket url's still is), `config` (the configured urls cannot work as given: no http(s) url), `missing-url` (`service=websocket`, `scope=service`, `PartialFail`: the provider has no ws(s) url on a chain that subscribes, so it serves everything over http but subscriptions; nothing ran and no retry is scheduled, since only a config change fixes it; gauge only, never counted. It is published with `--skip-websocket-verification` too, which the helm chart sets on every router), `not-run` (the provider's verification deadline passed before this check ran; it is no strike, so a provider that serves keeps its place, and a provider out of the pairing keeps the check it last failed. Also an add-on or extension check that could not run because no provider of the chain has given a definition of the method it calls, which refuses that service on the url until the check runs, MAG-5134, and one whose check decided nothing at boot, until the check passes, MAG-6424), `rate-limited` (a provider out at boot whose only answer so far is a 429; gauge only, never counted), `unknown`. |
| `severity` | As MAG-3950 names it: `Fail` when the failure takes a url or the provider out, `PartialFail` when it switches off only `service`, `Warning` when it switches off nothing (`scope=none`). A spec value that sets no severity takes the default for where its check sits: `Fail` for a basic check (the base collection's own, no add-on or extension), `PartialFail` for an add-on or extension check. An explicit `Fail` on an add-on check makes the add-on mandatory: its failure takes the url out. A rate-limited `Warning` check, or one the deadline never ran, is not counted: one that failed the last pass keeps its series, and a new one gets none. |

Each check a provider is failing that costs something (MAG-3950) is retried on its own
backoff: `--verification-retry-delay` (30s) after the pass that found it failing,
doubling for every pass in a row that still does, up to `--verification-retry-max-delay`
(15m), plus up to 20% jitter, and never before the provider's rate-limit hold-off ends.
That covers a provider out of the pairing (failed at boot, or demoted), a refused service
or url, and a url on its first strike. It does not cover a provider out of the pairing for
its configuration alone (MAG-5730): `config`, or `unsupported-addon` when no other url of
the provider has a check to retry. No retry can readmit it: only a config change fixes it,
and the router reads its config and specs once, at boot, so its series lasts until a restart.
The full verification pass still re-checks it, as it does every configured provider. A retry re-runs only the provider's checks that are
due, at each node url that failed them, and keeps every other verdict from the pass before:
with `debug` and `archive` both failing, each has its own schedule, and the checks that
pass (`chain-id` and the rest) are re-run by the epoch alone, as is a due check at a url
that passed it. A url that could not be dialed is retried by its dial alone (`connect`), and
so is a url a pass did not ask because it was held off after a rate limit (MAG-4733): once
the hold-off ends, that url alone is dialed and verified, and its siblings keep their verdicts.
Checks that failed in the same pass stay due together until
their attempts part. While its chain is dark (its serving tier reads 0), every provider out
of the pairing, and every one in it served only by urls held for checks that decided nothing
(MAG-6424), is verified whole from 2s instead, doubling to 3m, and those passes do not push
a check's own retry back. The epoch pass counts as an attempt for every check it finds failing, so
at the cap a check is re-run about once an epoch. A `Warning` check and an add-on name
the spec does not define are re-checked by the epoch alone. So a series appears and
clears within one retry of the change: 30s at first, at most 15m into a long outage (a
provider out for its configuration alone, above, aside).
A retry counts a failed run only for the checks it ran. Each provider's retry runs on its
own, at most five of a chain's at once, so one whose node holds every request delays no
other provider's while the chain has a slot free (five such providers hold every slot until
the check deadline); a provider has one retry in flight at a time (MAG-5727).

| Condition | Meaning |
| --- | --- |
| `time() - min by (spec, apiInterface, provider, tier) (smartrouter_provider_verification_failed{scope="provider"}) > 1800` | A configured provider has not passed verification for half an hour, on the check `check` names. The pool is smaller than configured. Aggregated by provider, so a provider that moves to another check keeps its start instead of starting a new 30 minutes. |
| `smartrouter_provider_verification_failed{scope="service"} > 0` | The provider still serves the chain, but not `service`: requests needing it go to other providers. |
| `smartrouter_provider_verification_failed{scope="url"} > 0` | The provider still serves the chain on its other urls; one was refused, whole or for `service`. |
| `smartrouter_provider_verification_failed{scope="none"} > 0` | A `Warning` check is failing. The provider serves everything it did; the node lacks what the check looks for (an index, a method). |

A long outage is retried at most every 15m, so keep the window above it.

#### Urls per route

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_route_urls` | Gauge | `spec`, `apiInterface`, `route`, `state` | How many distinct node urls, primaries and backups, a route has in each state (MAG-6837). |

The serving tier is about a whole chain and interface. A route can lose its last url while the tier
stays at `2`: the only archive url dies while the pruned ones serve on, or `/v3` goes down while `/v2`
answers. This gauge is per route.

`route` is `<add-on or extension, or ->/<internal path, or ->`: `-/-` is the base route, `archive/-` the
archive one, `-/v3` the base collection on `/v3`, `archive/v3` archive on `/v3`. The routes come from
the configured node urls, so the label is bounded by the add-ons and extensions they declare times the
internal paths the router dials for them. An internal path that holds what may be a key reads
`redacted`. An add-on the spec does not define is no route, and a route no url is configured for has no
series.

`state`:

- `in_rotation`: requests are sent to the url.
- `fallback`: a request is sent to the url only while no url of the route is in rotation. It is paused
  after a rate limit, or out for a reason `rpc_endpoint_url_out_of_rotation` names.

A url that verification refused, or whose provider is out of the pairing, takes no request and is in
neither state. Both states are written every probe cycle (5 s by default) for every configured route,
`0` included, so a route whose every url was refused at boot reads `0` and `0`.

A url that several entries list, under two providers or twice under one, counts once per route, and is
in rotation while any of its entries is. A ws/wss url takes no relay and is not counted. A url with a
`methods` list takes only the methods it names, so it counts only on a route where every configured url
has such a list.

Suggested alerts (Part I, R-I):

| Condition | Meaning |
| --- | --- |
| `smartrouter_route_urls{state="in_rotation"} == 0 and ignoring(state) smartrouter_route_urls{state="fallback"} > 0`, for 5m | Route on fallback: every url the route still has is out of rotation, and requests go to one of them. Warning. |
| `smartrouter_route_urls{state="in_rotation"} == 0`, for 30m | Route down: no url of the route came back into rotation. Page. |

---

## Shared metrics

### Classified errors — `smartrouter_errors_*`

Defined in [`error_metrics.go`](../protocol/metrics/error_metrics.go).

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `smartrouter_errors_total` | Counter | `error_name`, `error_category`, `retryable`, `chain_id`, `apiInterface`, `source`, `spec` | Errors classified by name, category, retryability, chain, interface and who sent the attempt. `apiInterface` is the attempt's interface (`jsonrpc`, `tendermintrpc`, `rest`, `grpc`, `graphql`), as on `smartrouter_node_errors_total`. `source` is `client` for a client's attempt, and for a client's REST request refused for a method the spec does not declare (see below); `boot` for the boot checks and the relays monitor's crafted relays until its first healthy verdict; `probe` for its crafted relays after that; `reverify` for a provider verified again; `subscription` for a subscribe the node refused (on a client's subscribe or on a restore) or an error frame it sent on an open subscription; `request` for a client request whose attempts all failed (see below). `poll` is reserved for the endpoint pollers, which reach no counted error today, so no series carries it yet. A client-facing number reads `source=~"client\|"` today: a router before v1.7.4 writes no `source`, and its series carry `""`. It reads `source="client"` once the fleet is on v1.7.4 or later and the companion changes to the SLA queries and the dashboard land. |

What one count is:

| Counted | When | `error_name` |
| --- | --- | --- |
| Once per failed attempt, by the attempt's sender | The upstream did not answer (a dropped, refused or reset connection, a DNS or TLS failure, no answer within the attempt's window or the request's deadline), or answered with an error status the router does not read as the node's reply (a `429`, a `5xx`). An attempt that fails after the request ended is counted when it ends, with one exception below. An attempt the router gave up on before the request reached the node (a JSON gRPC request it could not convert; `relay_end` reads the attempt `not_sent`) is counted too. Not counted: a race loser the router cancelled; a gRPC call type the router refuses before sending; and a single-reply gRPC call the node answered as a stream, with a second reply or with none, which reached the node but which the router does not serve. | The attempt's verdict: the `error_code` `relay_end` gives the attempt (`attempts[].error_code`); `PROTOCOL_CONTEXT_DEADLINE` for one that timed out, where `relay_end` gives none; for an attempt never sent, the sender's verdict (`NODE_UNIMPLEMENTED` for want of a method or type definition, `USER_INVALID_PARAMS` for JSON the method's message does not read). It is the verdict the attempt's sender gave it, the one its retry and the client's reply read (MAG-6556). On JSON-RPC and Tendermint RPC an upstream's `5xx` counts under its body's verdict where the body decides (a `500` carrying `-32602` counts as `USER_INVALID_PARAMS`, a `502` carrying `-32603` as `NODE_INTERNAL_ERROR`), and under its status's otherwise: where no row reads the body, and where the body would end the relay that the status alone would not (a `503` carrying the node's `-32005` counts as `NODE_SERVICE_UNAVAILABLE`, a `502` carrying "insufficient funds" as `NODE_BAD_GATEWAY`). By its status, a `5xx` no JSON-RPC status row names, Cloudflare's `520` to `530` included, is `NODE_UNLISTED_SERVER_ERROR`. An attempt no sender classified is read from the error's text and, on REST, the upstream's status. |
| Once per node error reply, by the results manager | The node answered with an error (a JSON-RPC error, a REST `4xx`, a gRPC status), including a not-found inside an upstream's `5xx` that the router serves as the node's answer. The results manager counts a reply when a relay processor reads it: a node error reply that arrives after the request stopped, a not-found inside a `5xx` included, is read by none and counted nowhere. | The reply's verdict. |
| Once per REST request refused for its method or its path, by the REST listener, under `source="client"` | The request's HTTP method is not one its path is served with (the listener answers `405` and `Allow`, a method the web framework does not know and a method other than `GET` and `HEAD` on `/favicon.ico` included), or no method is served on its path (`400`, "This path is not served."). The listener answers itself and sends nothing upstream. Not counted: a request to a router whose spec has no enabled REST collection, the router's configuration, which is logged at error level (MAG-5255). | `USER_INVALID_REQUEST`. Before MAG-5255 the listener answered such a request `501` and counted it as `NODE_ENDPOINT_NOT_FOUND`: a query that reads that name for REST reads `USER_INVALID_REQUEST` on a router with MAG-5255. |
| Once per failed client request, under `source="request"` | Every attempt of a client's request failed with an error the router classified, and the router answered with an error. Not for a request that ran out of time with no attempt back, nor for one answered with a node's error reply: `relay_end` has the request's `error_code` for every request. The router's own relays are not counted here, and neither is a cross-validated request: its failure is a missed quorum, which `relay_end`'s `cross_validation` fields and the cross-validation metrics report. | The verdict of the attempt the router reports, `relay_end`'s request `error_code`. |

So `smartrouter_errors_total{source="client"}` (with `source=""` added on a router before v1.7.4) reads a client's failed attempts, the node error replies a relay processor read, and the REST requests refused for their method or their path, each once, and one `error_name` compares with another. Its failed attempts read beside `smartrouter_requests_failed_total`, which counts failed attempts by provider and method, the router's own relays included.
