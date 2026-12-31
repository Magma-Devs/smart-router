# Provider lifecycle events

The lines that say why a router's provider pool changed are declared events: a provider blocked or
let back in, a reconnect, a re-verification's verdict, an empty pool. Readers select them by their
`event` field and read their fields by `schema`. This document is the contract for `schema` 1.

- **Every level.** Each line is written at its own level (INFO, or WARN where noted) on every
  enabled sink (stderr, the rolling log file, the debug buffer) whatever `--log-level` is, through
  `utils.FormatEvent`. A router at `warn` writes them too.
- **Text readers.** Each line's message and its own fields (the last column below) are what the war
  rooms and `make investigate` match, and they are part of this contract. The declared fields sit
  beside them.
- **Strings.** As on every narrative line (`utils.FormatLog`), each field other than `event` and
  `schema` is a string, redacted by the router's redactor: `"3"`, `"true"`.

```json
{"level":"info","event":"provider_blocked","schema":1,"upstream":"node-a","chain":"ETH1","api_interface":"jsonrpc","address":"node-a","block_reason":"explicit-block-signal","detail":"consecutiveErrors=16","reported":"true","scope":"primary","blocked_count":"1","valid_remaining":"2","GUID":"7003","time":1796295094616336000,"message":"provider blocked"}
```

## Declared on every event

| Field | Value |
| --- | --- |
| `event` | The event's name, below. |
| `schema` | `1`, a number. |
| `upstream` | The provider's name: the `upstream` of `relay_end`'s attempts and the `provider` label of its metrics. `""` on `provider_pool_empty`, which is about no one provider. |
| `chain` | The listener's chain, as the spec names it: `ETH1`. |
| `api_interface` | The listener's interface: `jsonrpc`, `rest`, `tendermintrpc`, `grpc`, `graphql`. |

## Events

| `event` | Message | Level | When | Its own fields |
| --- | --- | --- | --- | --- |
| `provider_blocked` | `provider blocked` | INFO | A provider is taken out of selection. Once per block that took effect. | `address` (the provider), `block_reason` (`BlockReason`: `all-endpoints-disabled`, `explicit-block-signal`, `blocked-in-previous-epoch`, `unspecified`), `detail`, `reported`, `scope` (`primary` or `backup`), `blocked_count`, `valid_remaining`, `GUID` |
| `provider_unblocked` | `provider released` | INFO | A block on a provider ends and the provider is back in selection, by any route. Once per block ended: a release of the whole blocked list (`pool-empty-release`, `operator-reset`) writes one line per provider. The pairing rebuild at an epoch writes none: the blocks it carries over stand. | `address`, `released_by` (`ReleaseRoute`: `health-probe`, `reconnect-loop`, `successful-relay`, `epoch-not-reported`, `epoch-probe`, `pool-empty-release`, `operator-reset`), `block_reason`, `blocked_for`, `scope`, `blocked_count` (the blocks standing once this one has ended) |
| `provider_reconnected` | `Reconnecting provider succeeded returning provider to valid addresses list` | INFO | The reconnect loop's probe of a blocked provider passed; `provider_unblocked` with `released_by` `reconnect-loop` follows. | `provider` |
| `provider_epoch_release` | `Re-blocked provider's probe succeeded, immediately unblocking` or `Re-blocked provider's comprehensive probe succeeded, immediately unblocking` | INFO | The epoch pass lets a provider it carried over blocked back in: one never reported (`route` `epoch-not-reported`), or one that passed its probe (`epoch-probe`). `provider_unblocked` follows. | `route`, `provider`, `isBackup`, `epoch`, `GUID` |
| `provider_reverified` | `re-verify: <tier> provider recovered`, `re-verify: rebuilding <tier> provider, admitted services changed`, `re-verify: active <tier> failed but kept — under demote threshold` (WARN), `re-verify: demoting active <tier>` (WARN) | INFO or WARN | A spec re-verification pass decided a provider's place in the pairing. `<tier>` is `static` or `backup`. | `tier`, `outcome` (`recovered`, `rebuilt`, `kept`, `demoted`), `provider`; `error` on `kept` and `demoted`; `consecutiveFailures` on `kept` and `demoted`, `demoteAfter` on `kept`, `servedOnlyHeldURLs` on `demoted` (`true` when the provider served only from node urls held for checks that decided nothing: the pass demotes it at its first failure, with no grace, MAG-6424) |
| `provider_pool_empty` | `provider pool empty` | WARN | No provider can be selected for a request. Written once per pairing generation and reason; a repeat for the same pair is a DEBUG line without `event`. | `reason` (`pairing-empty`, `addon-filtered`, `no-usable-endpoints`, `all-blocked`, `unspecified`), `repeat`, `pairing_generation`, `capable`, `capable_blocked`, `spec`, `pairing_size`, `valid`, `blocked`, `backup_pool`, `last_pairing_update`, `addon`, `extensions`, `GUID` |

Each message and the event it declares is pinned by `TestLifecycleEvents_EveryLineIsDeclared`
(`protocol/routersession/lifecycle_events_test.go`); the block, the release of one provider, the
pool-empty release, the operator reset and the empty pool are driven at `--log-level warn` by the
tests beside it.

## Changing the contract

A message or field a reader matches is part of the contract: change it in this document, the
test table and the `schema` together. The release's [telemetry catalog](METRICS.md#telemetry-catalog)
lists each event's fields from the calls that write it (`lifecycleCatalogLines` in
`protocol/routersession/lifecycle_events_catalog.go`, and `ProviderReverifiedCatalogEvent` in
`protocol/rpcsmartrouter`): a field added to a line is added there too, and
`TestLifecycleEventsCatalog_MatchesTheLinesWritten` and `TestProviderLifecycleCatalog_MatchesTheContract`
fail until it is. A new call that writes an event is a new line there, driven by the test beside
it; `TestCatalogNamesEveryDeclaredEvent` fails until the list has it. A new line about the provider
pool is declared here before it ships, with an event of its own or as a new `outcome` or `route`
value of an existing one.
