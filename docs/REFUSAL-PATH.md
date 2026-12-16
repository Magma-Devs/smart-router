# The refusal path

A provider that refuses the router itself answers HTTP 401, 402 or 403 (its key, its plan, the
address it allows), or on gRPC `PERMISSION_DENIED` (7) or `UNAUTHENTICATED` (16), a gateway's 401,
402 or 403 that grpc-go reports inside another status included. The status decides alone: no vendor
wording is read. The router sends the request to another provider and does not score the refusing
one for it. A refusal never counts toward `--bench-after`.

The refusal path (rulebook Part I R-I, "Way in 2 - refusals") deals with a provider that keeps
refusing, so it does not keep taking a first pick that always costs the request an extra hop:

- **Every refusal is counted and written.** `smartrouter_provider_access_refused_total` counts it
  and an `access_refused` event (below) records it, on every path the rulebook names: a client's
  request, the url's tracker poll (and the router's own health check), the probe, the boot check,
  a re-verification and a subscription (below).
- **The url is probed at once.** The probe is the read the url's tracker polls with: the cheapest
  read for its interface and internal path, never the refused request. One probe is in flight per
  url at a time, whatever the number of refusals. A url the router does not track by design is
  never probed (below).
  - **Answered:** the url stays in rotation.
  - **Refused:** the url leaves rotation, `rpc_endpoint_url_out_of_rotation{reason="access-refused"}`,
    and the provider's episode escalates. The provider's other urls stay unless they refuse too.
  - **Anything else** (a timeout, a 5xx, a 429, a bare 4xx): nothing changes.
- **The probe backoff.** After a probe of a url, the next one a client's request or a subscription
  sends waits 30 s, then twice the last wait, up to 30 min, however many requests the url refuses
  meanwhile. A refused poll is the probe's own read refused and sends one at once, and a check's
  refusal (below) is probed at once too. The backoff ends with the episode.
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
  rulebook's "Refusal episode quiet window"; 0 or less keeps the default). A url the router does
  not track by design is neither probed nor polled, so for it the quiet window alone counts; or
- every url it refused is out for faults (an ejection for another reason), held out by a check
  (`verification-inconclusive`), refused by a check for another reason, or gone from the pairing
  (removed from the configuration, or its provider demoted by a re-verification). This way needs no
  quiet window. A url a check left out for the refusal itself is
  out for the refusal, as an ejected url is, and keeps the episode open (below). So does a held url
  whose probe was refused: a check holds a url for a 5xx or a timeout too, and a held url is still
  probed and lent as a route's last url.

A mix of the two keeps it open: one url answered and another ejected for faults is neither. A url
out because its block stopped moving is not out for faults. The episode escalates once, on the
first refused probe in it.

`smartrouter_provider_refusal_episode{spec, apiInterface, provider, key_owner, state}` is 1 while
the episode is open (`state="open"`) and, once a probe was refused in it, `state="escalated"` too.
A state that does not hold has no series, so an alert on it resolves when the episode ends. The
end is checked once per probe cycle.

## Refusals a check or a subscription meets

**The boot check and re-verification.** A check's request the node refused (the same statuses) is a
refusal under `source` `boot` or `reverify`. The url it was asked on:

- **Left out of rotation by the check.** A refusal decides the check (only a check that decided
  nothing, a 5xx or a timeout, admits a url held), so the check's refusal keeps the url out of the
  pairing, as before. It has no connection to probe: its verification retry,
  30 s later and doubling, stands in for the probe. A refused retry escalates the episode, as a
  refused probe does (rulebook Part I R-I acceptance: "a new URL of a healthy provider has a wrong
  key, answers its boot check 401 and its probe is refused, Then only that URL is ejected ... and the
  refusal alert fires once"). A pass that admits the url answers its refusal, and the url is held
  by its endpoint again once the pairing has it. A pass that refuses it for another reason (a wrong
  chain, a method the node says it does not know) removed it by a check. A pass that met only rate
  limits on it changes nothing, and nor does one whose checks on it decided nothing (a 5xx, a
  timeout): such a check holds the url and leaves it as it was (rulebook Q156, MAG-6424).
- **Kept by the pass** (the check that was refused costs an add-on, or is a Warning): it is a url in
  rotation refusing the router, and it is probed at once.

The boot checks run before the listener, and so its refusal path, exists: what they meet is held
and handed to the path, in order, when the listener starts.

**Subscriptions.** A WebSocket upgrade the node answers 401, 402 or 403, or a gRPC stream it answers
7 or 16, is a refusal under `source` `subscription`. The url, when the listener's pairing has it,
is probed over its relay connection, on the probe backoff as for a client's refusal. Like any
refusal, it is not scored: a refused upgrade books no optimizer failure and no hold-off on the url.

## The alert rules

The alert rules live in the infrastructure repository (smart-router-infrastructure #1954, a draft
until this change merges), on a 1-minute rule-group interval: a warning while
`smartrouter_provider_refusal_episode{state="open"}` is 1, and a critical while
`state="escalated"` is. Each is the rulebook's `max by (spec, apiInterface, provider)` read per
tenant: it groups by the tenant's `cluster`, `location`, `router` and `chain` labels, `spec`,
`apiInterface`, `endpoint_id` and `key_owner`, and the notification groups by `endpoint_id`, so one
refusing provider is one message for every router of the tenant it hits. A provider configured as a
url reaches the alert as its scheme and host. Both resolve when the episode ends.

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
{"level":"info","event":"access_refused","schema":1,"GUID":"7719207242394595370","spec":"ETH1","api_interface":"jsonrpc","provider":"vendor-a","url":"5a79e877","status":"403","source":"client","probe":false,"key_owner":"customer","reply_head":"{\"message\":\"API key has been disabled\"}","method":"eth_getBalance","message":"provider refused the router"}
```

| Field | Value |
| --- | --- |
| `GUID` | The client request's GUID; `""` on the router's own requests (a poll, a probe, a check) and on a subscription's. |
| `spec` | The chain. |
| `api_interface` | The interface. |
| `provider` | The provider's name: the `provider` label of its metrics. |
| `url` | The url's fingerprint, as on `rpc_endpoint_url_latest_block`: never the url, which may hold a key. |
| `status` | The HTTP status, else the gRPC code (`7`, `16`). A gateway's status inside a gRPC status is its HTTP status. |
| `source` | `client`, `poll` (the tracker's poll or the router's own health check), `probe`, `boot` (a boot check), `reverify` (a re-verification: the periodic pass or a retry) or `subscription` (a WebSocket upgrade or a gRPC stream). |
| `probe` | A JSON boolean: `true` on the probe's refusal, `false` on every other (rulebook Part I R-I, "probe (bool)"). |
| `key_owner` | The provider's `key-owner`. |
| `reply_head` | The vendor's text, untrusted: the first 512 bytes of the body (on gRPC, the status message) after masking (the node's address and any secret withheld), with control characters escaped (`\n`, `\x1b`). |
| `method` | On a client's refusal only: the request's method as `relay_end` names it (an unlisted api named by URL is `Default-REDACTED`), cut to 64 bytes, control characters escaped. |

## Not yet

- A url a check left out for its refusal is asked again on the verification retry's schedule (30 s,
  doubling to 15 min), not the rulebook's probe backoff (doubling to 30 min).
- A refused WebSocket upgrade's body is not read, so its event's `reply_head` is empty.
- A url the pass keeps whose refused check (an add-on or a Warning check) is asked only by the
  periodic pass, every 15 min, opens an episode at each pass that ends 10 min later under the
  default quiet window, so its warning opens and resolves once per pass.
- A url the router does not track by design is never probed: its served collections declare no
  latest-block read, or its `methods` list leaves the read out while another url of its provider
  reads the head. It has no polls, so a refused probe would leave it out of rotation with nothing to
  bring it back, and the probe would send it a method its list leaves out. A refusal on it counts
  and opens the episode, but never ejects it.
- While a url is ejected, its tracker polls stand in for the rulebook's probe backoff (30 s,
  doubling to 30 min): each poll is a cheap read, and a refused one keeps the episode open.
- The rulebook's `smartrouter_url_state` and `smartrouter_url_rotation_changes_total` are not on
  main; `rpc_endpoint_url_out_of_rotation` and its `_exits_total` carry the ejection under
  `reason="access-refused"`.
