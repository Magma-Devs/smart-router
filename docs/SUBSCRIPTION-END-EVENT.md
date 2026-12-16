# subscription_end event

The router writes one `subscription_end` line when a client's WebSocket subscription or gRPC
server-streaming subscription ends. It is a declared event: readers select it by `"event":"subscription_end"` and parse it by `schema`, never by
message text. This document is the contract for `schema` 2.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is, through `utils.LogEvent`, as `relay_end` is. A router
  at `warn` writes it too.
- **Exactly once per client subscription.** A subscribe request the WebSocket or gRPC subscription
  manager answers with a subscription, one it opened upstream or one it joined, ends in one
  `subscription_end`, on every way out: the client unsubscribing, its connection or stream closing,
  the router dropping a client that fell behind, the node ending the subscription, the router losing
  it, a shutdown.
- **An allowlist.** Every field is the router's own: ids it made, the listener's chain and interface,
  the subscribe method's name, the provider's name, a name from a fixed list, a count. `customer` is
  the one value the caller sent. The subscription's params and ids, the client's address and the
  node's url are not written.

```json
{"level":"info","event":"subscription_end","schema":2,"GUID":"7715218933060201190","connection":"7715218933060201188","customer":"acme","chain":"ETH1","api_interface":"jsonrpc","method":"eth_subscribe","upstream":"node-a","shared":false,"end_reason":"client_too_slow","duration_ms":86412,"pushes":7204,"time":1796339390436709000,"message":"subscription_end"}
```

`GUID` is the subscribe request's, the one its [`relay_end`](RELAY-END-EVENT.md) carries, so one id
selects how a subscription started and how it ended. `connection` is the id every relay of the
client's WebSocket connection carries. A gRPC client's subscription is the open of one server stream,
and its `GUID` is that stream's.

```json
{"level":"info","event":"subscription_end","schema":2,"GUID":"7715341079423430181","customer":"acme","chain":"SUI","api_interface":"grpc","method":"sui.rpc.v2.SubscriptionService/SubscribeCheckpoints","upstream":"node-a","shared":false,"end_reason":"upstream_ended","duration_ms":3600112,"pushes":14402,"time":1796367829768883000,"message":"subscription_end"}
```

## Where it is written

- **WebSocket.** `directActiveSubscription.releaseClientLocked`
  (`protocol/rpcsmartrouter/direct_ws_subscription_manager.go`) is the one place a client leaves a
  subscription through, whatever the reason, and writes the event as it does. Each path that ends a
  client's subscription notes why before it releases the client.
- **gRPC.** A client leaves a server-streaming subscription
  (`protocol/rpcsmartrouter/direct_grpc_subscription_manager.go`) in one of two places, each under
  the subscription's lock: `removeClientFromSubscription`, which the path that removes the client
  calls with its reason, and `cleanupSubscription`, which writes the event for every client still
  attached with the reason the path ending the subscription recorded (`grpc_subscription_end.go`).
  `Stop` writes the event of every client still attached itself, before it returns, since the
  cleanup that ends their streams runs after it. Each event is written once: its record goes as it
  is written.

Not written for: a subscribe request that got no subscription (its `relay_end` says why); a unary
gRPC call, which is a relay and not a subscription; the upstream subscription several clients share,
whose restores and failures stay narrative lines.

## Fields

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `event` | string | always | `"subscription_end"` |
| `schema` | number | always | `2` |
| `GUID` | string | always | The subscribe request's GUID in decimal, the value its `relay_end` writes under `GUID`. `""` if the request's context carries none. |
| `connection` | string | when the request came on a connection the router numbered | The GUID of the client's WebSocket connection, as `relay_end` writes it under `connection`. Absent on gRPC: each stream is its own subscription, and the stream's id is `GUID`. |
| `customer` | string | when the request names a customer | The request's customer id, written as `relay_end` writes `customer`. |
| `chain` | string | always | The listener's chain, as the spec names it: `ETH1`, `COSMOSHUB`. |
| `api_interface` | string | always | The listener's interface: `jsonrpc`, `tendermintrpc` or `grpc`. |
| `method` | string | always | The subscribe method: `eth_subscribe`, `subscribe`, `author_submitAndWatchExtrinsic`; on gRPC the streaming method as `service/Method`, `sui.rpc.v2.SubscriptionService/SubscribeCheckpoints`. |
| `upstream` | string | always | The provider the subscription lived on when it ended, by its name in the router's configuration, as `relay_end` names a subscription's upstream; the url's fingerprint, the `url` metric label, when the manager holds no name for it. A restore can move a subscription, so this can differ from the `served_by` of the subscribe's `relay_end`. |
| `shared` | boolean | always | `true` when the client joined a subscription another client had already opened upstream. |
| `end_reason` | string | always | Why the client's subscription ended; see [end_reason](#end_reason). |
| `duration_ms` | number | always | Milliseconds from the subscribe request reaching the subscription manager to the event. |
| `pushes` | number | always | The subscription messages the router queued for this client. A client that fell behind was not sent the last of them. |

## end_reason

| `end_reason` | The client's subscription ended because |
| --- | --- |
| `client_unsubscribed` | The client sent an unsubscribe or unsubscribe-all request. WebSocket only: a gRPC client has no unsubscribe request and ends its stream instead (`connection_closed`). |
| `connection_closed` | The client's connection ended while it held the subscription. Why the connection ended is on its `connection_end`, where the router writes one. On gRPC, the client's stream ended: the client cancelled it or its connection closed. |
| `client_too_slow` | The client fell behind the subscription's pushes and the router dropped it; its WebSocket connection is closed with 1013, its gRPC stream ends with UNAVAILABLE. |
| `upstream_ended` | The node ended the subscription. On WebSocket, with an error on a connection that stayed up. On gRPC, the node closed the stream with OK, which the client's stream ends with too, or with a status that refuses the request or the router's credentials, which a restore would only repeat. |
| `upstream_lost` | The router lost the subscription upstream and could not restore it: the reconnect or the resubscribe failed, or it ran out of restores. The client's WebSocket connection is closed with 1013, its gRPC stream ends with UNAVAILABLE. |
| `write_ended` | The subscription is a write (a submit-and-watch) and its upstream dropped. A write is never sent again, so it is ended, not restored. WebSocket only. |
| `left_rotation` | The subscription's url left rotation and stayed out for the head-stall grace, 6 of the chain's block times and at least 30 s, while another url could take the subscription. A url is out of rotation while the router has it switched off after repeated failures, or while any state reason holds it out, head-stalled and verification-inconclusive alike. A WebSocket url takes no relay, so it stands as the best of its provider's urls that do. Each time a url's subscriptions are ended while it stays out, the next wait doubles, up to 30 min; it is the grace again once the url is back in rotation. The client's WebSocket connection is closed with 1013, its gRPC stream ends with UNAVAILABLE, so that it subscribes again on a url in rotation. A WebSocket write subscription gets the final frame naming its outcome unknown instead ("the router stopped watching it after its node left rotation"), on a connection that stays open, and is never sent again. A WebSocket read subscription whose connection carries a live write subscription, on any url, is not ended while it does, since its 1013 close would end the write with it: it is ended at the first probe cycle after the connection carries none, once the write's final frame, if it got one, is sent. |
| `router_shutdown` | The router shut down. |
| `subscription_closed` | The subscription was torn down with the client still on it for no reason above: the periodic sweep found it cancelled, or its listener stopped. |

A client's own reason wins over the subscription's: a client that unsubscribes while its
subscription is being given up reports `client_unsubscribed`.

A stopping router wins over a closing WebSocket connection. From the moment the router is told to
stop (SIGTERM or SIGINT), a WebSocket subscription that ends with its connection reports
`router_shutdown`, not `connection_closed`: the stop closes every WebSocket connection with 1001
while the listeners drain, and a subscription still attached after the drain ends as the
subscription manager closes. A connection the client closes itself in that time reports
`router_shutdown` too. An unsubscribe request still reports `client_unsubscribed`.

A gRPC stream stays open through the listeners' drain and ends with UNAVAILABLE as the subscription
manager stops, which reports `router_shutdown`. A stream its client ends before that reports
`connection_closed`.

## Tests

`protocol/rpcsmartrouter/subscription_end_test.go` drives the manager against a WebSocket node
through each `end_reason` but `left_rotation`, and checks each event against the field list above:
a field outside it fails the test. `protocol/rpcsmartrouter/grpc_subscription_end_test.go` does the
same for gRPC: a real client stream through the router's gRPC listener to a streaming node, ended
by the client, by the node with OK and with a refusal, by a failure the router cannot restore, by a
shutdown, and for two clients sharing one stream; a client that falls behind and an unsubscribe
through the manager. `protocol/rpcsmartrouter/subscription_left_rotation_test.go` drives
`left_rotation` on WebSocket and gRPC.

## Changing the contract

A field or an `end_reason` a reader matches is part of the contract: change it in this document, the
tests and `schema` together. A new field is added to the list in `subscription_end_test.go` in the
same change.

| `schema` | Change |
| --- | --- |
| 1 | First version: WebSocket subscriptions (MAG-6037) and gRPC server streams (MAG-6042). |
| 2 | `end_reason` `left_rotation`: the router ended the subscription because its url left rotation and stayed out while another url could take it (MAG-5868). |

The release's [telemetry catalog](METRICS.md#telemetry-catalog) lists the fields this version writes,
read from the event's marshaller; `TestEventCatalogs_MatchTheirContracts` holds them to
the Fields table above.
