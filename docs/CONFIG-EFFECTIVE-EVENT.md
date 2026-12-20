# config_effective event

The router writes one `config_effective` line when it starts: the configuration it runs with. It is a
declared event: readers select it by `"event":"config_effective"` and parse it by `schema`, never by
message text. This document is the contract for `schema` 1.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is, through `utils.LogEvent`, as
  [relay_end](RELAY-END-EVENT.md) is. A router at `warn` writes it too.
- **Once per process.** A router that starts writes it as soon as `Start` has loaded the specs,
  before any endpoint is created and any client listener binds: after the config file is read, the
  provider lists are parsed and checked, the rest of the command line and config file is accepted,
  the `smart-router Binary Version` line, and the metrics listener binding. The specs load after
  the metrics listener binds so that `/livez` answers while a remote `--use-static-spec` source is
  fetched. A router whose specs do not load writes it with no `derived` urls, then exits. A router
  refused after its provider lists are checked and before `Start` is called (its cache, its
  secondary cache, its selection weights, its epoch duration, a WebSocket setting,
  `--spec-error-rows-stage` or another setting) writes it as it exits, with no `derived` urls, since
  no spec was loaded. A router refused before that (a config file it cannot read, its endpoints, its
  cross-validation configuration, a profiler it cannot start, its provider lists) exits without it.
  No exit writes it twice: an error `Start` returns after the specs load leaves the one written
  then. `TestRouterCommand_RefusedBeforeStartWritesConfigEffectiveOnce` and
  `TestRouterCommand_SpecLoadFailureWritesConfigEffectiveAndExits` check both ways out.
- **Allowlisted, not redacted.** Nothing in the event passes through a redactor, because nothing
  secret is put into it. Each flag is classified in `configFlagVisibility`
  (`protocol/rpcsmartrouter/config_effective.go`): `flagWritten` flags are written with their value,
  `flagWithheld` flags only with whether they hold one. A provider is written by its id, tier, chain,
  interface and group, and each of its urls by its fingerprint, scheme and the url's own settings,
  with each url the router derives from it by its fingerprint and the internal path of the chain's
  spec it serves. No url, host, path, query, userinfo, auth header, auth query or certificate of the
  configuration is written. `TestConfigEffective_Golden` and `TestConfigEffective_DerivedURLs` fail
  when a key in a url's host, path or query, or in its auth headers, reaches the event.
  `TestConfigEffective_EveryFlagIsClassified` fails when a flag is added to the command without a
  classification.

```json
{"level":"info","event":"config_effective","schema":1,"version":"v1.7.6","commit":"17c04841e77ebd603a47281ab6a247a68317b404","config_file":"/config/router.yml","flags":{"log-level":"info","set-relay-retry-limit":3,"shared-state":false,"default-processing-timeout":"30s","...":"..."},"withheld":{"cache-be":false,"github-token":false,"resp-cache-addresses":true,"...":"..."},"providers":[{"id":"node-a","tier":"primary","chain":"ETH1","api_interface":"jsonrpc","group":"","urls":[{"fingerprint":"9ca92a0b","scheme":"https","addons":["archive"],"standalone_addons":false,"skip_verifications":[],"methods":[],"accept_encoding":"identity","timeout_ms":10000,"derived":[]}]}],"time":1796295094616336000,"message":"config_effective"}
```

`protocol/rpcsmartrouter/testdata/config_effective/` holds the event for the defaults and for a
command line and config file that set credentials, checked by `TestConfigEffective_Golden`.

## Fields

| Field | Type | Value |
| --- | --- | --- |
| `event` | string | `"config_effective"` |
| `schema` | number | `1` |
| `version` | string | The release the binary was built as (`version.Version`): `v1.7.6`, or `dev` for a build without one. |
| `commit` | string | The commit the binary was built from (`version.Commit`), or `none`. |
| `config_file` | string | The path of the config file the router read, `""` when its endpoints came from the command line. |
| `flags` | object | Every `flagWritten` flag, by name, at the value the router reads. Most flags the router reads through viper: the command line over the config file over the default. The flags in `configFlagsFromCommandLine` it reads from the command line alone (the variable the flag is bound to, or `cmd.Flags()`), so a config-file value for one of them is not used and not written. Typed by the flag's type: a bool as a boolean, an integer or a float as a number, a duration as Go writes it (`"30s"`, `"5m0s"`), a list as an array of strings, anything else as a string. Every `flagWritten` flag is present, whether or not it was set. |
| `withheld` | object | Every `flagWithheld` flag, by name: `true` when it holds a value (from the command line, the config file or a default), `false` when it is empty. The value itself is never written. |
| `providers` | array | One object per configured provider entry: the `direct-rpc` list (`tier` `primary`), then the `backup-direct-rpc` list (`tier` `backup`), each in config order. |

### Where a value is not the one in use

- `qos-availability-weight`, `qos-latency-weight`, `qos-stake-weight`, `qos-sync-weight`: when neither
  the command line nor the config file sets one, the router uses the weight of the preset
  `qos-selection-priority` names, and the event writes the flag's default.
- A value the router refuses at startup and replaces with its default, with a warning
  (`consistency-block-gap-factor` out of [2,8], for one), is written as given.

### Withheld flags

A flag is withheld when it is a credential or an address or url that can carry one:
`github-token`, `gitlab-token`, `cache-be`, `secondary-cache-be`, `resp-cache-addresses`,
`secondary-resp-cache-addresses`, `usage-otel-endpoint`, `pyroscope-address`, `pyroscope-tags`,
`use-static-spec`.

### providers[]

| Field | Type | Value |
| --- | --- | --- |
| `id` | string | The provider's `name`: the `provider` and `endpoint_id` of its metrics, and the `upstream` of `relay_end`'s attempts. |
| `tier` | string | `primary` or `backup`. |
| `chain` | string | Its `chain-id`. |
| `api_interface` | string | Its `api-interface`. |
| `group` | string | Its `group-label`, `""` when it has none. |
| `urls` | array | One object per `node-urls` entry, in config order. |

### providers[].urls[]

| Field | Type | Value |
| --- | --- | --- |
| `fingerprint` | string | The first 8 hex digits of the sha256 of the url as configured: the `url` label of the per-url metrics (`metrics.URLFingerprint`), which joins this entry to its series. |
| `scheme` | string | The url's scheme, lower-cased, when it is one of `http`, `https`, `ws`, `wss`, `grpc`, `grpcs`, `tcp`; `""` otherwise, including a url without one. |
| `addons` | array of strings | The url's `addons`, `[]` when it declares none. |
| `standalone_addons` | boolean | The url's `standalone-addons`. |
| `skip_verifications` | array of strings | The url's `skip-verifications`. |
| `methods` | array of strings | The url's `methods`. |
| `accept_encoding` | string | The Accept-Encoding the router sends this url: `identity` or `gzip`. A reply in a lone `gzip` under a status below 400 is inflated within 512 MiB; past it, it is not read and another provider is asked. |
| `timeout_ms` | number | The url's `timeout` in milliseconds, `0` when it sets none. |
| `derived` | array | Each url the router derives from this one and dials, `[]` when it derives none. |

### providers[].urls[].derived[]

A url that declares no `internal-path`, on a chain whose spec serves apis under internal paths
(`/C/rpc` on Avalanche, `/rpc/v0_8` on Starknet), is the root of each path its transport serves: the
router dials the url with the path appended (or in another path's place, below), verifies it on that
path's checks and writes its own per-url series for it (MAG-4214), under that url's fingerprint.
These entries map each such fingerprint to its configured url. A url pinned to an `internal-path`,
and a url whose path already ends in the path (a query or a trailing slash after it aside), are
dialed as configured and derive none for that path. A url whose path ends in another of the spec's
paths derives each other path in that one's place, its query kept:
`https://toncenter.com/api/v2?api_key=…` derives `/v3` at `https://toncenter.com/api/v3?api_key=…`,
and `.../ext/bc/C/rpc` derives `/P` at `.../ext/bc/P` (MAG-6275).

| Field | Type | Value |
| --- | --- | --- |
| `fingerprint` | string | The first 8 hex digits of the sha256 of the derived url: the `url` label of its per-url metrics. |
| `internal_path` | string | The internal path of the chain's spec the derived url serves (`/C/avax`). `""` when the path holds a value of the configured url that may be a key (a credential of its auth configuration, or a path segment, query value or userinfo the redactor counts as a secret): the entry is then named by its fingerprint alone. |

## Changing the contract

A field added to the event is a schema change: it goes into this document, the golden files and,
when it comes from a flag or a provider setting, an allowlist entry. A new flag needs a line in
`configFlagVisibility` before the tests pass; classify it `flagWithheld` when its value can be a
credential, a url or an address with userinfo.

The release's [telemetry catalog](METRICS.md#telemetry-catalog) lists the fields this version writes,
read from the event's marshallers; `TestEventCatalogs_MatchTheirContracts` holds them to
the field tables above.
