# verification_end event

The router writes one `verification_end` line when a listener's startup verification ends: the
verdict on each configured provider of one chain and interface, check by check, and the serving
tier the listener starts on. It is a declared event: readers select it by
`"event":"verification_end"` and parse it by `schema`, never by message text. This document is the
contract for `schema` 1.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is, through `utils.LogEvent`, as `relay_end` is. A router
  at `warn` writes it too.
- **Once per listener, at startup.** Each chain and interface the router serves verifies its primary
  providers, then its backup providers, before it registers them, and writes one event when both
  tiers are done, also when a provider's verification runs out of time (`BootValidateTimeout`).
  The verification retries and the re-verification passes that run later write no
  `verification_end`, and a listener that stops before its verification starts (its configuration
  refused) writes none.
- **An allowlist.** Every field is the router's own: the listener's chain and interface, a
  provider's configured `name`, a check's name from the spec, a name from a fixed list, a url's
  fingerprint, a count, a duration. No url, host, header, error text or reply is written.
- **No size cap.** The line grows with providers × urls × checks: three ETH1 providers of one url
  each measure about 1.7 KB, and 30 providers of 4 urls each measure 21.7 KB when every check
  passes and 33.3 KB when every url fails. containerd splits a container's log line at 16 KiB;
  every tenant's Alloy pipeline runs `stage.cri {}`, which by default rejoins up to 100 partial
  lines, so the event reaches the store whole.

```json
{"level":"info","event":"verification_end","schema":1,"trigger":"startup","chain":"ETH1","api_interface":"jsonrpc","duration_ms":412,"serving_tier":"primary","primary_configured":2,"primary_admitted":1,"backup_configured":1,"backup_admitted":1,"checks_failed":2,"providers":[{"id":"node-a","tier":"primary","verdict":"admitted","duration_ms":388,"urls":1,"urls_refused":[],"urls_held":[],"services_refused":[],"checks":[{"check":"chain-id","addon":"","extension":"","result":"pass"},{"check":"pruning","addon":"","extension":"","result":"pass"}]},{"id":"node-b","tier":"primary","verdict":"refused","refused_by":"chain-id","reason":"mismatch","duration_ms":201,"urls":1,"urls_refused":["845af3b3"],"urls_held":[],"services_refused":[],"checks":[{"check":"chain-id","addon":"","extension":"","result":"fail","reason":"mismatch","severity":"Fail","urls":["845af3b3"]},{"check":"pruning","addon":"","extension":"","result":"pass"}]},{"id":"node-c","tier":"backup","verdict":"admitted","duration_ms":12,"urls":1,"urls_refused":[],"urls_held":[],"services_refused":[{"service":"archive","check":"pruning"}],"checks":[{"check":"chain-id","addon":"","extension":"","result":"pass"},{"check":"pruning","addon":"","extension":"","result":"pass"},{"check":"pruning","addon":"","extension":"archive","result":"fail","reason":"mismatch","severity":"PartialFail","urls":["c6c736d7"]}]}],"time":1796339390436709000,"message":"verification_end"}
```

## Where it is written

`verifyProvidersAtStartup` (`protocol/rpcsmartrouter/verification_end.go`) runs both tiers through
`validateProviderTier` for each listener `CreateSmartRouterEndpoint` builds, and writes the event
when the backup tier is done, before the providers are registered with the session manager.

The run's own narrative lines `Validating providers` and `Provider validated successfully` are
written at debug. `provider validation failed — excluding from provider list` (WARN) and
`Providers validated for api-interface` (INFO) keep their level: automation's k3d diagnostic step
greps them. The per-url lines the checks write (`starting validation for url`, `[+] verified
successfully`, `[-] verify failed …`, `node url failed its checks`, `node url's checks did not
finish before the deadline`, `failed verification on provider startup`) keep their level too: the
same calls run on every re-verification, which this event does not report.

The router writes two more per-url WARN lines, with the url's `endpoint` (MAG-5731):

- `refusing node url`, once, when a url's refusal takes effect: at boot or on a retry of a provider
  out of the pairing, at once; for a url that was serving, at the failed pass that ends its grace,
  with `strike` and `of`. A url already refused is not logged again.
- `node url failed its checks; kept under the grace`, at each failed pass the grace keeps a serving
  url through, with `strike` and `of`.

A provider refused as a whole writes no `refusing node url` line for its urls. It is reported by
`provider validation failed — excluding from provider list` and the `node url failed its checks`
line of each failing url.

## Fields

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `event` | string | always | `"verification_end"` |
| `schema` | number | always | `1` |
| `trigger` | string | always | What ran the verification: `startup`. |
| `chain` | string | always | The listener's chain, as the spec names it: `ETH1`, `COSMOSHUB`. |
| `api_interface` | string | always | The listener's interface, as the spec names it. |
| `duration_ms` | number | always | Milliseconds from the start of the primary tier's verification to the end of the backup tier's. |
| `serving_tier` | string | always | The tier the verdicts leave the listener on, as `smartrouter_endpoint_serving_tier` publishes it: `primary` (2) when a primary provider is admitted, `degraded` (1) when only backups are, `dark` (0) when none is. A provider admitted only on urls held for checks that decided nothing (each url in `urls_held`: a 5xx, a timeout, a body that is not the protocol's shape) is admitted and stays a route's last url, but does not count toward the tier, so `primary_admitted` can exceed what the tier counts. It is the verdicts' tier: a failure to register the providers afterwards stops the listener with an error line of its own. |
| `primary_configured` | number | always | The primary (`direct-rpc`) providers configured for this chain and interface. |
| `primary_admitted` | number | always | Those the verification admitted. |
| `backup_configured` | number | always | The backup (`backup-direct-rpc`) providers configured for this chain and interface. |
| `backup_admitted` | number | always | Those the verification admitted. |
| `checks_failed` | number | always | The `checks[]` entries with `result` `fail`, over every provider. |
| `providers` | array | always | One object per configured provider: the primary ones, then the backups, each in config order. |

### providers[]

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `id` | string | always | The provider's `name`: the `provider` label of its metrics and the `upstream` of `relay_end`'s attempts. |
| `tier` | string | always | `primary` for a `direct-rpc` provider, `backup` for a `backup-direct-rpc` one, as `config_effective` names them. The `tier` label of `smartrouter_provider_verification_check_failures_total` reads `static` where this reads `primary`. |
| `verdict` | string | always | `admitted`: the provider is registered, minus any url or service it was refused. `refused`: it is left out, and the verification retry loop tries it again. |
| `refused_by` | string | `refused` | The check that refused it, by the name the `check` label of the verification metrics uses: a spec check (`chain-id`, `pruning`, ...) or `connect`, `config`, `latest-block`, `not-run`. `""` when the refusal names no check: a url left with no service to serve, or a path whose urls were only rate-limited. |
| `reason` | string | `refused` | Why that check failed; see [reason](#reason). |
| `duration_ms` | number | always | Milliseconds the provider's verification took. Providers of a tier are verified side by side (`SpecReVerifyConcurrency` at a time), so these overlap. |
| `urls` | number | always | The node url entries the verification asked: the configured ones and the per-path urls the router generates for them. A url the config lists twice (a base and an `archive` entry) is two. `0` when the provider was refused before any was asked (`config`). |
| `urls_refused` | array of strings | always | The fingerprints of the urls the router builds nothing for, each once. A fingerprint is the first 8 hex digits of the url's sha256, the `url` label of the per-url metrics (`metrics.URLFingerprint`). |
| `urls_held` | array of strings | always | The fingerprints of the urls admitted but held out of rotation (`verification-inconclusive`): a check could not run for want of a method definition, or a check decided nothing about the url's node (a timeout, a transport failure, an HTTP error status, a body that is not the protocol's shape, an error reply that is not method-unknown, a failed head read; MAG-5861, MAG-6424). The check that held it is in `checks` with `result` `fail` and its reason. |
| `services_refused` | array of objects | always | Each add-on or extension refused on some url, once, as `{"service":"archive","check":"pruning"}`: the service and the check that refused it. |
| `checks` | array of objects | always | Each check the verification ran, once, over every url that ran it, in the order it met them; `[]` for a provider refused before any url was asked. |

### providers[].checks[]

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `check` | string | always | The check's name in the spec. A url that could not be dialed is a `connect` check, and an add-on name the spec does not define is an `unsupported-addon` check with that name in `addon`. |
| `addon` | string | always | The add-on the check covers, `""` for the base collection. |
| `extension` | string | always | The extension the check covers (`archive`), `""` for none. |
| `result` | string | always | `pass` when every url that ran it passed, `fail` otherwise. |
| `reason` | string | `fail` | Why the first url that failed it failed; see [reason](#reason). |
| `severity` | string | `fail` | What its failure costs, the `severity` label of the verification metrics: `Fail` (the url), `PartialFail` (the service on that url), `Warning` (nothing). |
| `urls` | array of strings | `fail` | The fingerprints of the urls that failed it, each once. A url whose `methods` list leaves out the check's method takes the verdict of the url of its provider entry that runs the check (MAG-5861): a failure there is listed under both urls, since it is the restricted url's verdict too. Which url ran it is not in this event; `smart-router health` names it in the row's `checked_on`. |

A check that failed is not always a provider refused: a `PartialFail` costs one service, a
`Warning` costs nothing, a rate limit or the deadline decides nothing. `verdict`, `urls_refused`,
`urls_held` and `services_refused` say what the failures cost.

## reason

A name from a fixed list, never the error's text. The first rule that applies wins.

| `reason` | The check failed because |
| --- | --- |
| `no_method_definition` | No provider of the chain has given a definition of the gRPC method it calls, so it could not run. |
| `rate_limited` | The node refused the request as over its rate limit, or the url is held off after one. |
| `deadline` | The provider's verification deadline passed before the check, the dial or the head read finished, or before the check started. |
| `unreachable` | The url could not be dialed. |
| `config` | The provider's urls cannot work as given: no http(s) url. |
| `unsupported_addon` | The url names an add-on the spec does not define. |
| `no_latest_block` | The check is measured from the node's latest block, and reading it failed. |
| `unauthorized` | The node refused the check's request with HTTP 401 or 403: the credentials the router sent, or its access. A status the interface returns as a reply rather than as a failed request is classed as that reply (`node_error`, `bad_reply`). |
| `request_failed` | The check's request failed: a transport error, another HTTP error status (a 500), or no reply. |
| `node_error` | The node answered the check's request with an error its interface recognises: a JSON-RPC error object, a gRPC error status. |
| `bad_reply` | The node's reply is no error, and could not be parsed for the value the check reads. |
| `mismatch` | The node answered, and its value is not the one the spec expects: another chain's id, a block it has pruned, a head below the check's distance. |
| `spec` | The check could not be built from the spec's verification. |
| `other` | None of the above. |

## Tests

`protocol/rpcsmartrouter/verification_end_test.go` runs `verifyProvidersAtStartup` against fake
nodes over HTTP with stderr at `--log-level warn`: a provider that passes, one that answers another
chain's id, a backup whose archive url is a pruned node, one refused on its config, one whose node
answers 401, one that answers 403, one that answers 500, one whose node answers the debug check with
a JSON-RPC error, and one url listed twice. It decodes
each event against the field list above, so a field outside it fails the test, and requires that no
url, host, port, planted key or reply text is in the line. `TestVerificationEnd_BootWritesOneEventWhenAProviderTimesOut` boots
a listener through `CreateSmartRouterEndpoint` with a provider whose node never answers.
`TestFailureReason`, `TestRequestFailure` and `TestCheckVerdicts`
(`protocol/chainlib/check_verdict_test.go`) pin the order of the `reason` rules
and how a check's verdicts over several urls make one entry.

## Changing the contract

A field or a `reason` a reader matches is part of the contract: change it in this document, the
tests and `schema` together. A new field is added to `verificationEndLine` in
`verification_end_test.go` in the same change.

The release's [telemetry catalog](METRICS.md#telemetry-catalog) lists the fields this version writes,
read from the event's marshallers; `TestEventCatalogs_MatchTheirContracts` holds them to
the field tables above.
