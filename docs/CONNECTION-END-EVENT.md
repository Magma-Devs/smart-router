# connection_end event

The router writes one `connection_end` line when a client's WebSocket connection ends. It is a
declared event: readers select it by `"event":"connection_end"` and parse it by `schema`, never by
message text. This document is the contract for `schema` 2.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is, through `utils.LogEvent`, as `relay_end` is. A router
  at `warn` writes it too.
- **Exactly once per connection.** Every WebSocket connection a listener serves ends in one
  `connection_end`, on every way out: the client closing it, the idle limit, the router shutting
  down, a subscription the router ended, a failed write, a failed read, a panic in the handler.
- **An allowlist.** Every field is the router's own: an id it made, the listener's chain and
  interface, a name from a fixed list, a count. `customer` is the one value the caller sent. The
  client's address, its headers, the url it dialed, a close frame's text and its frames' bodies are
  not written.

```json
{"level":"info","event":"connection_end","schema":2,"connection":"7715218933060201188","customer":"acme","chain":"ETH1","api_interface":"jsonrpc","close_reason":"client_too_slow","close_code":1013,"duration_ms":86412,"frames":3,"rate_limited":0,"subscriptions":1,"pushes":7204,"time":1796339390436709000,"message":"connection_end"}
```

`connection` is the value each of the connection's relays carries on its
[`relay_end`](RELAY-END-EVENT.md) under `connection`, so one id selects a connection's end and every
request it made.

## Where it is written

`ConsumerWebsocketManager.ListenToMessages` (`protocol/chainlib/consumer_websocket_manager.go`)
serves a connection on the JSON-RPC and Tendermint RPC listeners, and writes the event from its one
deferred way out, after the client's subscriptions are released and the connection's writer has
stopped.

Not written for: an upgrade the per-client connection limit refuses (the router closes it with
"Too Many Open Connections" before it serves it); a gRPC stream; an HTTP request.

## Fields

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `event` | string | always | `"connection_end"` |
| `schema` | number | always | `2` |
| `connection` | string | always | The connection's GUID in decimal: the value `relay_end` writes under `connection` for each of its relays, and the `GUID` of the connection's own narrative lines. |
| `customer` | string | when the connection names a customer | The `customer-id` header of the connection's upgrade request, written as `relay_end` writes `customer`: absent when the header is absent or empty or names the listeners' default id, made valid UTF-8 and cut to at most 128 bytes at a character boundary. |
| `chain` | string | always | The listener's chain, as the spec names it: `ETH1`, `COSMOSHUB`. |
| `api_interface` | string | always | The listener's interface: `jsonrpc` or `tendermintrpc`. |
| `close_reason` | string | always | Why the connection ended; see [close_reason](#close_reason). |
| `close_code` | number | when a close frame ended the connection, or the client's socket ended or was reset without one | The WebSocket close code of that frame: the client's when `close_reason` is `client_closed`, the router's otherwise. `1006` when the client's socket ended or was reset without a close frame: the code the WebSocket protocol keeps for a connection that ends without one, which no frame carries. Absent on `write_failed`, `read_error` and `router_error`. |
| `duration_ms` | number | always | Milliseconds from the router starting to serve the connection to the event. |
| `frames` | number | always | The frames the client sent. Each one the rate limit did not refuse is a relay with a `relay_end` of its own. |
| `rate_limited` | number | always | The frames the connection's rate limit refused (`--rate-limit-websocket-requests-per-connection`, or the connection's `x-router-websocket-rate-limit` header). They are answered with the rate-limit error and are not relays: no `relay_end` is written for them, and this is their only record. |
| `subscriptions` | number | always | The subscribe frames the router accepted. |
| `pushes` | number | always | The subscription messages handed to the connection's writer for the client, counted as the event is written. |

## close_reason

The first rule that applies wins.

| `close_reason` | `close_code` | The connection ended because |
| --- | --- | --- |
| `router_error` | absent | The handler ended without its read loop ending: a panic. |
| `idle_timeout` | `1000` | Nothing crossed the connection for the idle limit (`--limit-websocket-connection-idle-time`), and the router closed it. |
| `client_too_slow` | `1013` | The client fell behind a subscription's pushes; the router dropped it and closed the connection so that it reconnects and subscribes again. |
| `subscription_lost` | `1013` | The router lost a subscription of the connection upstream and could not restore it, and closed the connection for the same reason. |
| `subscription_left_rotation` | `1013` | A subscription of the connection was on a url that left rotation (switched off, or held out by any state reason) and stayed out for the head-stall grace (longer after an earlier end; see `subscription_end`'s `left_rotation`) while another url could take it; the router ended it and closed the connection so that the client subscribes again on a url in rotation. Not while the connection carries a live write subscription: the router waits until it carries none, so that the write's outcome reaches the client. |
| `router_shutdown` | `1001` | The router is shutting down. |
| `client_closed` | the client's code; `1006` when its socket ended or was reset without a close frame | The client ended the connection: it sent a close frame, or its socket ended or was reset without one. See [client_closed](#client_closed). |
| `write_failed` | absent | A frame could not be written to the client: it stopped reading and the write deadline passed (`--websocket-write-timeout`), or the write failed outright. |
| `read_error` | absent | The read failed in any other way, such as bytes that are not a WebSocket frame. |

`idle_timeout`, `client_too_slow`, `subscription_lost` and `subscription_left_rotation` are closes the
router decided on; when it decides on more than one, the first is reported, since one close frame
ends a connection.

### client_closed

`client_closed` is one of three ends:

| The client | The router's read returns | `close_code` |
| --- | --- | --- |
| sent a close frame | that frame | the frame's code, `1000` from a client that closes normally; `1005` when the frame carries none |
| ended its socket without a close frame (a TCP FIN), between frames or inside one | the end of the stream | `1006` |
| had its socket reset (a TCP RST): a client process killed with data unread, a load balancer that resets the flow | a connection reset | `1006` |

A reset is `client_closed` when the read itself fails with it. The router answers a client's ping
from inside the read, and when that reply cannot be written because the client is gone, the read
ends with the write's error instead: that is `write_failed`, a frame the router could not write.

## Tests

`protocol/chainlib/connection_end_test.go` drives a listener over a real connection through each
`close_reason` but `router_error`, `client_closed` by each of its three ends, and checks each event
against the field list above: a field outside it fails the test.
`TestConnectionCloseOf_FirstRuleWins` pins the order of the rules, `router_error` included.

## Changing the contract

A field or a `close_reason` a reader matches is part of the contract: change it in this document,
the tests and `schema` together. A new field is added to the list in
`connection_end_test.go` in the same change.

| `schema` | Change |
| --- | --- |
| 1 | First version (MAG-6035). |
| 2 | `close_reason` `subscription_left_rotation`: the router closed the connection because a subscription of it was on a url that left rotation and stayed out (MAG-5868). |

The release's [telemetry catalog](METRICS.md#telemetry-catalog) lists the fields this version writes,
read from the event's marshaller; `TestEventCatalogs_MatchTheirContracts` holds them to
the Fields table above.
