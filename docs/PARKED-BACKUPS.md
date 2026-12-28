# Parked backups

The router asks a backup provider only once every primary has been tried, or when a request names
it, yet it polls each backup for its latest block as often as a primary. On a metered node the
operator pays for those answers. With parking on, a backup nobody has used for a while is polled on
a slow heartbeat, and polled once more before the request that picks it.

Parking is **off by default**. [Idle mode](CHAIN-TRACKER-IDLE-MODE.md) covers a chain with no traffic
at all; parking covers the unused backups of a chain that is busy. The two work together: while a
chain is idle, idle mode paces every url.

**Alerts.** Between two polls a parked backup's `rpc_endpoint_latest_block` stands still, for the
heartbeat plus up to a minute. An alert that reads a provider standing still as stuck must take longer
than that to fire, its window and its hold time together. With a 5m window and a 5m hold, keep the
heartbeat at 8m or less: from 10m on, the alert fires and resolves again and again for every parked
backup. The router logs a warning at startup for a heartbeat over 8m. Leaving out the providers whose
`rpc_endpoint_parked` is `1` also silences it for a backup that really is behind.

## How it works

- **When a backup is parked.** Its provider has served no client request and carried no client
  subscription for `--chain-tracker-park-backups-after`, it is in rotation, and its last poll was
  answered. A url that a primary also lists is never parked. The plan is made again every probe cycle
  (5 s).
- **Two providers stay polled.** A primary that lags or freezes is found only by comparing its block
  with another provider's. A chain with one healthy primary therefore keeps one backup on the normal
  cadence, the first by name, so every pod keeps the same one. A primary that stops answering its
  polls, or leaves rotation, brings another backup back within a probe cycle.
- **Only a provider whose head moves counts as one of the two.** One that keeps answering the same
  block for 6 block times, and at least 30 seconds, cannot show that the chain moved. It stays polled,
  and a parked backup is polled in its place. When both freeze together, two backups come back.
- **Heartbeat.** A parked url is polled once per `--chain-tracker-park-poll-interval`. When that poll
  fails, the backup is not parked any more: it is polled at the normal cadence, with the usual
  backoff, until it answers. The same goes for a heartbeat that shows its head has stood still that
  long: it is polled at the normal cadence, where the head-stall rule judges it.
- **The first use.** A request that picks a parked backup unparks its provider and polls the url.
  A read waits for that poll, at most **1 second**, and requests that arrive meanwhile share it. A
  write is sent without waiting.
- **A request that names a backup.** A `router-select-provider` header can name a backup, and that
  backup is then asked while the primaries are healthy. Such a request is a use like any other: it
  unparks the backup and polls it as a first use does. A backup that callers name more often than
  `--chain-tracker-park-backups-after` is never parked.
- **What the lag check decides.** An answer that shows the backup behind has it passed over, as if it
  had been polled all along. With no answer in time, a failed poll, or a url held off after a rate
  limit, the backup is asked, like a url the router has no block for. The block from before it was
  parked never counts against it. Two failed polls in a row end that, and the backup is judged like
  any other.
- **Scores.** The probe leaves a parked backup out of its availability samples and does not mark it
  head-stalled. Its old block does not enter its sync score, and a reply it serves does not report
  that block in the `Provider-Latest-Block` header.
- **What does not unpark a backup.** The router's own health relay, and a request that carries the
  `router-internal-probe` header. A backup they reach answers them without being polled first.

## Settings

Both are process-wide flags and config-file keys (same name, no `--`).

| Flag | Default | Effect |
| --- | --- | --- |
| `--chain-tracker-park-backups-after` | `0` (off) | How long a backup provider must go unused before it is parked. Minimum `10s`; a smaller non-zero value logs a warning and leaves parking off. |
| `--chain-tracker-park-poll-interval` | `5m` | How often a parked backup is polled. A value faster than the normal cadence is raised to it. Keep it at `8m` or less while an alert calls a provider stuck after a 5m window and a 5m hold; a longer one logs a warning. |

`1h` is a reasonable start for `--chain-tracker-park-backups-after`: each time a parked backup is
picked costs one poll and up to one round trip.

## Watching it

| Where | What |
| --- | --- |
| `rpc_endpoint_parked` | Per backup provider: `1` while every url it is polled on is parked, `0` otherwise. Absent while parking is off. |
| `rpc_endpoint_parked_checks_total` | Requests that picked a backup whose block was from before it was parked, by `result`: `answered`, `failed`, `timeout`, `rate_limited`, `not_run`, `not_awaited` (a write). |
| `rpc_endpoint_tracker_gate_skips_total{source="parked"}` | The polls that were not sent. |
| `/debug/endpoint-state` | `Parked`, and `ReadingPredatesPark`: the row's block is from before a skipped poll. |

The wait is provider wait, so it is not in `smartrouter_own_latency_milliseconds`.

## Limits

- **The state is per pod.** Pods that share their polls (`--shared-state`) poll a url at the normal
  cadence while any one of them has it unparked. A pod that has just started parks nothing for one
  whole window, so after a deploy or a scale-up the saving returns once the newest pod's window has
  passed.
- **A chain with one primary and one backup saves nothing**: both stay polled.
- **Two polled providers that freeze together are noticed later.** The parked backups are polled again
  once both heads have stood still for 6 block times, at least 30 seconds, plus up to one probe cycle
  and one poll. Until then the router serves the frozen block. With parking off, the other backups show
  that the chain moved with their next poll, and the frozen providers are passed over once they are
  behind by more than the lag limit. A much longer `--probe-loop-interval`, or a chain many times faster
  than its spec says, can bring the backups back only once the chain is past the outlier limit. A frozen
  pair that outvotes a single backup then holds the chain's height.
- **The two polled providers are the whole vote on the chain's height.** When both report the same
  wrong block, for example two urls behind one vendor, they are a majority and the height follows them.
  Too high, it stays there while they repeat it: a parked backup's heartbeat does not correct it, since
  a block below a fresh height is ignored. With parking off it takes a majority of all the providers.
  When only one of the two is wrong, parking changes nothing.
- **A chain whose head stands still parks nothing**: on a quiet testnet or a halted chain, every backup
  is back at the normal cadence until the head moves.
- A parked backup that dies is noticed at its next heartbeat. A request that picks it before then
  spends an attempt on it, then goes on to the next provider.
- **A parked backup whose node is stuck stays in rotation until its next heartbeat, or until a request
  picks it.** Meanwhile it counts as a usable url. A read that picks it finds it behind and passes it
  over. A write does not wait for the check, so it is sent to the stuck node.
- The wait holds back the request's next attempt too, so a hedge can go out up to 1 second later.
