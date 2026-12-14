# The refusal path

A provider that refuses the router itself answers HTTP 401, 402 or 403 (its key, its plan, the
address it allows), or on gRPC `PERMISSION_DENIED` (7) or `UNAUTHENTICATED` (16), a gateway's 401,
402 or 403 that grpc-go reports inside another status included. The status decides alone: no vendor
wording is read. The router sends the request to another provider and does not score the refusing
one for it. A refusal never counts toward `--bench-after`.

The refusal path (rulebook Part I R-I, "Way in 2 - refusals") deals with a provider that keeps
refusing, so it does not keep taking a first pick that always costs the request an extra hop:

- **Every refusal is counted and written.** `smartrouter_provider_access_refused_total` counts it
  and an `access_refused` event (below) records it, on a client's request, on the url's tracker
  poll (and the router's own health check) and on the probe.
- **The url is probed at once.** The probe is the read the url's tracker polls with: the cheapest
  read for its interface and internal path, never the refused request. One probe is in flight per
  url at a time, whatever the number of refusals.
  - **Answered:** the url stays in rotation. The next client refusal sends the next probe.
  - **Refused:** the url leaves rotation, `rpc_endpoint_url_out_of_rotation{reason="access-refused"}`,
    and the provider's episode escalates. The provider's other urls stay unless they refuse too.
  - **Anything else** (a timeout, a 5xx, a 429, a bare 4xx): nothing changes.
- **The way back** is the fault ejection's: healthy polls after the ejection (3, then 6, then 12
  after each new ejection), then the probation every probe re-enable starts (3 failures put the url
  out again). A refused poll earns nothing, so the url stays out for as long as the key, plan or
  allowlist refuses the router. A refusal on a url already out sends no probe and changes nothing
  on it.

## The episode

A provider has one refusal episode per chain and interface, however many of its urls refuse. It
opens on the provider's first refusal on any path, and every url of the provider refused while it
is open joins it, so one shared credential pages once.

It ends in one of two ways (rulebook Part I R-I):

- every url it refused has answered a probe or a poll since its last refusal, and no refusal from
  the provider arrived for the quiet window, `--refusal-episode-quiet-window` (default 10m, the
  rulebook's "Refusal episode quiet window"; 0 or less keeps the default); or
- every url it refused is out for faults (an ejection for another reason), held out by a check
  (`verification-inconclusive`), or gone from the configuration, a url a check refused included.
  This way needs no quiet window.

A mix of the two keeps it open: one url answered and another ejected for faults is neither. A url
out because its block stopped moving is not out for faults. The episode escalates once, on the
first refused probe in it.

`smartrouter_provider_refusal_episode{spec, apiInterface, provider, key_owner, state}` is 1 while
the episode is open (`state="open"`) and, once a probe was refused in it, `state="escalated"` too.
A state that does not hold has no series, so an alert on it resolves when the episode ends. The
end is checked once per probe cycle.

The alert rules live in the infrastructure repository: a warning on
`max by (spec, apiInterface, provider) (smartrouter_provider_refusal_episode{state="open"}) == 1`
and a critical on `state="escalated"`, on a 1-minute rule-group interval.

## key-owner

Each provider says who can act when it refuses the router:

```yaml
direct-rpc:
  - name: vendor-a
    chain-id: ETH1
    api-interface: jsonrpc
    key-owner: customer   # magma | customer | unknown (the default)
    node-urls:
      - url: https://eth.vendor-a.example/v1/${RPC_KEY_ETH}
```

Any other value fails the configuration. It rides on the `access_refused` event and the episode
gauge, and changes nothing in routing.

## The access_refused event

One line per refusal, at INFO, written at every level. It is a declared event: readers select it by
`"event":"access_refused"` and parse it by `schema`, never by message text. This document is the
contract for `schema` 1.

```json
{"level":"info","event":"access_refused","schema":1,"GUID":"7719207242394595370","spec":"ETH1","api_interface":"jsonrpc","provider":"vendor-a","url":"5a79e877","status":"403","source":"client","probe":"false","key_owner":"customer","reply_head":"{\"message\":\"API key has been disabled\"}","method":"eth_getBalance","message":"provider refused the router"}
```

| Field | Value |
| --- | --- |
| `GUID` | The client request's GUID; `""` on the router's own requests (a poll, a probe). |
| `spec` | The chain. |
| `api_interface` | The interface. |
| `provider` | The provider's name: the `provider` label of its metrics. |
| `url` | The url's fingerprint, as on `rpc_endpoint_url_latest_block`: never the url, which may hold a key. |
| `status` | The HTTP status, else the gRPC code (`7`, `16`). A gateway's status inside a gRPC status is its HTTP status. |
| `source` | `client`, `poll` (the tracker's poll or the router's own health check) or `probe`. |
| `probe` | A JSON boolean: `true` on the probe's refusal, `false` on every other (rulebook Part I R-I, "probe (bool)"). |
| `key_owner` | The provider's `key-owner`. |
| `reply_head` | The vendor's text, untrusted: the first 512 bytes of the body (on gRPC, the status message) after masking (the node's address and any secret withheld), with control characters escaped (`\n`, `\x1b`). |
| `method` | On a client's refusal only: the request's method as `relay_end` names it (an unlisted api named by URL is `Default-REDACTED`), cut to 64 bytes, control characters escaped. |

## Not yet

- The boot check, re-verification and subscriptions do not feed the path yet; the rulebook lists
  them as sources too. The boot check runs before any listener's path exists, and a url it refuses
  leaves the configuration, so feeding it needs the path built earlier, per chain.
- A url whose spec has no latest-block read cannot be probed, so a client refusal opens the episode
  and counts, but never ejects it. Its polls cannot run either.
- While a url is ejected, its tracker polls stand in for the rulebook's probe backoff (30 s,
  doubling to 30 min): each poll is a cheap read, and a refused one keeps the episode open.
- The rulebook's `smartrouter_url_state` and `smartrouter_url_rotation_changes_total` are not on
  main; `rpc_endpoint_url_out_of_rotation` and its `_exits_total` carry the ejection under
  `reason="access-refused"`.
