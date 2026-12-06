# subscription_end event

The router writes one `subscription_end` line when a client's WebSocket subscription ends. It is a
declared event: readers select it by `"event":"subscription_end"` and parse it by `schema`, never by
message text. This document is the contract for `schema` 1.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is, through `utils.LogEvent`, as `relay_end` is. A router
  at `warn` writes it too.
- **Exactly once per client subscription.** A subscribe request the WebSocket subscription manager
  answers with a subscription, one it opened upstream or one it joined, ends in one
  `subscription_end`, on every way out: the client unsubscribing, its connection closing, the router
  dropping a client that fell behind, the node ending the subscription, the router losing it, a
  shutdown.
- **An allowlist.** Every field is the router's own: ids it made, the listener's chain and interface,
  the subscribe method's name, the provider's name, a name from a fixed list, a count. `customer` is
  the one value the caller sent. The subscription's params and ids, the client's address and the
  node's url are not written.

```json
{"level":"info","event":"subscription_end","schema":1,"GUID":"7715218933060201190","connection":"7715218933060201188","customer":"acme","chain":"ETH1","api_interface":"jsonrpc","method":"eth_subscribe","upstream":"node-a","shared":false,"end_reason":"client_too_slow","duration_ms":86412,"pushes":7204,"time":1796339390436709000,"message":"subscription_end"}
```

`GUID` is the subscribe request's, the one its [`relay_end`](RELAY-END-EVENT.md) carries, so one id
selects how a subscription started and how it ended. `connection` is the id every relay of the
client's connection carries.

## Where it is written

`directActiveSubscription.releaseClientLocked`
(`protocol/rpcsmartrouter/direct_ws_subscription_manager.go`) is the one place a client leaves a
subscription through, whatever the reason, and writes the event as it does. Each path that ends a
client's subscription notes why before it releases the client.

Not written for: a subscribe request that got no subscription (its `relay_end` says why); a gRPC
stream, which another manager serves; the upstream subscription several clients share, whose
restores and failures stay narrative lines.

## Fields

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `event` | string | always | `"subscription_end"` |
| `schema` | number | always | `1` |
| `GUID` | string | always | The subscribe request's GUID in decimal, the value its `relay_end` writes under `GUID`. `""` if the request's context carries none. |
| `connection` | string | when the request came on a connection the router numbered | The GUID of the client's WebSocket connection, as `relay_end` writes it under `connection`. |
| `customer` | string | when the request names a customer | The request's customer id, written as `relay_end` writes `customer`. |
| `chain` | string | always | The listener's chain, as the spec names it: `ETH1`, `COSMOSHUB`. |
| `api_interface` | string | always | The listener's interface: `jsonrpc` or `tendermintrpc`. |
| `method` | string | always | The subscribe method: `eth_subscribe`, `subscribe`, `author_submitAndWatchExtrinsic`. |
| `upstream` | string | always | The provider the subscription lived on when it ended, by its name in the router's configuration, as `relay_end` names a subscription's upstream; the url's fingerprint, the `url` metric label, when the manager holds no name for it. A restore can move a subscription, so this can differ from the `served_by` of the subscribe's `relay_end`. |
| `shared` | boolean | always | `true` when the client joined a subscription another client had already opened upstream. |
| `end_reason` | string | always | Why the client's subscription ended; see [end_reason](#end_reason). |
| `duration_ms` | number | always | Milliseconds from the subscribe request reaching the subscription manager to the event. |
| `pushes` | number | always | The subscription messages the router queued for this client. A client that fell behind was not sent the last of them. |

## end_reason

| `end_reason` | The client's subscription ended because |
| --- | --- |
| `client_unsubscribed` | The client sent an unsubscribe or unsubscribe-all request. |
| `connection_closed` | The client's connection ended while it held the subscription. Why the connection ended is on its `connection_end`, where the router writes one. |
| `client_too_slow` | The client fell behind the subscription's pushes and the router dropped it; its connection is closed with 1013. |
| `upstream_ended` | The node ended the subscription with an error on a connection that stayed up. |
| `upstream_lost` | The router lost the subscription upstream and could not restore it: the reconnect or the resubscribe failed, or it ran out of restores. The client's connection is closed with 1013. |
| `write_ended` | The subscription is a write (a submit-and-watch) and its upstream dropped. A write is never sent again, so it is ended, not restored. |
| `router_shutdown` | The router shut down. |
| `subscription_closed` | The subscription was torn down with the client still on it for no reason above: the periodic sweep found it cancelled, or its listener stopped. |

A client's own reason wins over the subscription's: a client that unsubscribes while its
subscription is being given up reports `client_unsubscribed`.

A stopping router wins over a closing connection. From the moment the router is told to stop
(SIGTERM or SIGINT), a subscription that ends with its connection reports `router_shutdown`, not
`connection_closed`: the stop closes every WebSocket connection with 1001 while the listeners drain,
and a subscription still attached after the drain ends as the subscription manager closes. A
connection the client closes itself in that time reports `router_shutdown` too. An unsubscribe
request still reports `client_unsubscribed`.

## Tests

`protocol/rpcsmartrouter/subscription_end_test.go` drives the manager against a WebSocket node
through each `end_reason`, and checks each event against the field list above: a field outside it
fails the test.

## Changing the contract

A field or an `end_reason` a reader matches is part of the contract: change it in this document, the
tests and `schema` together. A new field is added to the list in `subscription_end_test.go` in the
same change.
