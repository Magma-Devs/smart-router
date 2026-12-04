# router_shutdown event

The router writes one `router_shutdown` line when it stops. It is a declared event: readers select
it by `"event":"router_shutdown"` and parse it by `schema`, never by message text. This document is
the contract for `schema` 1.

- **Every level.** The line is written at INFO on every enabled sink (stderr, the rolling log file,
  the debug buffer) whatever `--log-level` is, through `utils.LogEvent`, as `relay_end` is. A router
  at `warn` writes it too.
- **Once, before the process exits.** Each sink is written synchronously, so the line is out before
  the command returns or the process exits.
- **An allowlist.** Every field is the router's own: a name from a fixed list, a duration, a count.
  Nothing a client or a node sent is written.

```json
{"level":"info","event":"router_shutdown","schema":1,"cause":"signal","signal":"SIGTERM","exit_code":0,"uptime_ms":86400312,"drain_deadline_ms":25000,"drain_completed":true,"drain_ms":1840,"relays_at_stop":12,"websockets_at_stop":3,"subscriptions_at_stop":5,"relays_after_drain":0,"websockets_after_drain":0,"subscriptions_after_drain":0,"time":1796368215891015000,"message":"router_shutdown"}
```

## Where it is written

`protocol/rpcsmartrouter/router_shutdown.go`. The router command (`RunE` in `rpcsmartrouter.go`)
sets it up as it starts:

- **A stop signal.** `stopOnSignal` waits for the serve context to end, drains the router through
  `RPCSmartRouter.Stop` and writes the event once `Stop` returns: after the listeners drained, the
  upstream connections, the cache client and the usage sink closed. The command then returns no
  error.
- **A FATAL line.** `utils.FormatFatal` writes the event just before the FATAL line, whose write ends
  the process with exit code 1. This holds from the moment the command starts, so a FATAL line while
  the configuration loads writes it too. Nothing drains.

Not written for: a process killed without a signal it handles (SIGKILL, including Kubernetes'
after `terminationGracePeriodSeconds`; an out-of-memory kill); a panic; a second SIGINT or SIGTERM
during the drain, which ends the process at once; a command that returns an error before it serves
(its error line records it); the `test` command.

## Fields

| Field | Type | Present | Value |
| --- | --- | --- | --- |
| `event` | string | always | `"router_shutdown"` |
| `schema` | number | always | `1` |
| `cause` | string | always | Why the router stopped; see [cause](#cause). |
| `signal` | string | `cause` is `signal` | The signal that stopped it: `SIGTERM` or `SIGINT`. |
| `exit_code` | number | always | The code the process is about to exit with: `0` after a drain, when the command returns no error; `1` before a FATAL line, which exits with it. |
| `uptime_ms` | number | always | Milliseconds from the command starting to the event. |
| `drain_deadline_ms` | number | after a drain | `--shutdown-grace-period`, in milliseconds. |
| `drain_completed` | boolean | after a drain | `true` when every listener's `Shutdown` returned before the deadline. A `Shutdown` that returns its own error in time counts as returned. |
| `drain_ms` | number | after a drain | Milliseconds from the drain's start to every listener's drain returning. Closing the upstream connections, the cache client and the usage sink afterwards is not in it. |
| `relays_at_stop` | number | after a drain | Client relays open as the drain began. See [the counts](#the-counts). |
| `websockets_at_stop` | number | after a drain | Client WebSocket connections open as the drain began. |
| `subscriptions_at_stop` | number | after a drain | Client subscriptions open as the drain began. |
| `relays_after_drain` | number | after a drain | Client relays still open when the drain ended. |
| `websockets_after_drain` | number | after a drain | Client WebSocket connections still open when the drain ended. |
| `subscriptions_after_drain` | number | after a drain | Client subscriptions still open when the drain ended, read before the router releases them. |

## cause

| `cause` | `exit_code` | The router stopped because |
| --- | --- | --- |
| `signal` | `0` | It received SIGTERM or SIGINT, and drained. |
| `cancelled` | `0` | Its serve context ended without a signal, and it drained. The command never does this; a caller that runs the stop path with a context of its own can. |
| `fatal_error` | `1` | A FATAL line ended the process. The line follows the event on stderr. |

## The counts

Each count sums every listener the router serves. The first three are read as `Stop` begins, after
the serve context has ended: the WebSocket handlers have begun closing their connections with 1001
by then, so a count can be lower than it was a moment before the signal. The last three are read as
the listeners' drains return, or at the deadline.

- **Relays** are the client requests inside the router's relay path (`SendParsedRelay`), from
  routing to their [`relay_end`](RELAY-END-EVENT.md): HTTP requests, WebSocket frames and gRPC
  calls. Reading a request and writing its reply are outside it, and so are the WebSocket subscribe,
  unsubscribe and unsubscribe-all frames, which the subscription manager serves.
- **WebSocket connections** are those the JSON-RPC and Tendermint RPC listeners' drains wait for: an
  upgrade being answered, or a connection being served.
- **Subscriptions** are the clients attached to each WebSocket subscription and gRPC server stream
  the subscription managers serve: two clients on one upstream subscription count as two.

## Tests

`protocol/rpcsmartrouter/router_shutdown_test.go`:

- `TestRouterShutdown_SignalIsWrittenBeforeExit` sends SIGTERM and SIGINT to a child process at
  `--log-level warn`, which exits the moment the stop returns, and reads the event from its stderr.
- `TestRouterShutdown_FatalLineWritesTheEvent` writes a FATAL line in a child process and reads the
  event before it on stderr, with exit code 1; `TestRouterShutdown_CommandWritesTheEventOnAFatalLine`
  runs the router command on a config file it cannot parse and reads the same.
- `TestRouterShutdown_SecondSignalEndsTheDrain` sends a second SIGTERM during a drain: the process
  dies of it, with no event.
- `TestRouterShutdown_DrainMissesItsDeadline` holds two WebSocket clients on one subscription
  through a drain; `TestRouterShutdown_DrainCompletesBeforeTheClosesAfterIt` closes a usage sink
  that outlasts the deadline after a drain that met it.
- `TestRouterShutdown_Counts*` pin each count against a live listener, a relay held at its upstream
  and the subscription managers.

Every test checks each event against the field list above: a field outside it fails the test.

## Changing the contract

A field or a `cause` a reader matches is part of the contract: change it in this document, the
tests and `schema` together. A new field is added to the list in `router_shutdown_test.go` in the
same change.
