# RESP Cache Backend (Redis / Valkey)

The Smart Router can run its cache against any **RESP-compatible backend** (Redis, Valkey,
and managed services such as AWS ElastiCache or MemoryDB) instead of the default
`smartrouter cache` sidecar. The router executes the same cache engine in-process — lookup
rules, validity checks, and TTLs are identical to the default cache — and stores entries in
the backend you configure.

Parity is structural rather than reimplemented: the cache semantics live in one
storage-agnostic engine (`ecosystem/cache/core`) that both the sidecar and this backend
execute, over a Ristretto store and a Redis/Valkey adapter respectively. The router consumes
both through one interface, so no call site can tell them apart.

## When to use it

The default sidecar holds cache state in memory, per process. Reach for a RESP backend when
that costs you something concrete:

- **Persistence** — cache survives router and cache restarts; no re-warming from your
  upstream nodes.
- **Shared state** — every router replica reads and writes the same cache, so horizontal
  scaling stops costing hit rate.
- **High availability** — Sentinel or Cluster failover is handled by the backend and followed
  transparently by the router.
- **Multi-region replication** — with infrastructure such as ElastiCache Global Datastore,
  entries cached in one region serve reads in others; the router only needs the read/write
  endpoint split below.

The goal is resource efficiency — fewer calls to (and fewer copies of) your blockchain node
infrastructure. Latency wins are a side effect.

## Quick start

One flag against an existing backend:

```bash
smartrouter config.yml --resp-cache-addresses "my-valkey:6379"
```

Or the config block — the full surface lives here; an explicitly passed flag outranks the
YAML value, and environment variables are not read:

```yaml
resp-cache:
  addresses: ["my-valkey:6379"]
```

If more than one router deployment shares the backend, also give each its own `key-prefix`
(or `--resp-cache-key-prefix`) — see
[Sharing a backend between routers](#sharing-a-backend-between-routers).

Docker Compose (starts a valkey next to the router):

```bash
SR_CONFIG=config/smartrouter_examples/smartrouter_eth_resp_cache.yml \
  docker compose -f docker/docker-compose.yml \
                 -f docker/docker-compose.resp-cache.yml up --build
```

## Configuration reference

Everything lives under the `resp-cache:` block. Setting any of it **without `addresses`** is
rejected at startup (dangling configuration), as is every invalid combination below — the
router never starts half-configured. A key the block does not define is rejected too: a
misspelled `key-prefix` used to be ignored and put the router on the shared default without
a word.

| Key | Default | Meaning |
| --- | --- | --- |
| `topology` | `standalone` | `standalone` \| `sentinel` \| `cluster`. |
| `addresses` | — (required) | Standalone: the node address — **exactly one**; a longer list is refused at startup rather than silently truncated to its first element, because standalone has no failover to give a spare to. Sentinel: the **sentinel** addresses. Cluster: the **configuration endpoint** used as the discovery seed — never a node list; the client discovers topology itself. |
| `read-addresses` | *(unset)* | Optional separate endpoint(s) for **reads** (reader endpoints). Writes stay on `addresses`. Selects an *endpoint*, not a replica role — see the caveat under [Multi-region reads](#multi-region-reads-readwrite-split). |
| `master-name` | — | Sentinel only (required there): the monitored master set name. Refused under any other topology — a `master-name` with the `topology: sentinel` line forgotten is dangling configuration, since the router would otherwise dial the first sentinel address as a plain data node. |
| `username` / `password` | *(unset)* | Static data-node credentials (AUTH / ACL). Without `tls.enabled: true` they are sent readable on every new connection; the router warns about that once at startup (`credentials are configured without tls`), which is fine for a loopback or private-network backend and the thing to fix for any other. |
| `password-file` | *(unset)* | Rotation-capable credentials: the file is polled and changes are pushed to **live connections**, which re-authenticate in place — no restart, no connection loss (standalone and cluster; under sentinel rotation applies on reconnect — see [Credential rotation](#credential-rotation)). Holds the password, or `username:password` to rotate the ACL user too — so a password containing `:` cannot be expressed here. Surrounding ASCII whitespace (spaces, tabs, CR, LF) and a leading UTF-8 byte order mark are trimmed, from the file and from each half of `username:password`; every other byte is sent as part of the credential, and a file that is empty once trimmed is refused at startup. Mutually exclusive with `password`. |
| `credential-refresh-interval` | `10s` | Poll cadence for `password-file`. |
| `sentinel-username` / `sentinel-password` / `sentinel-password-file` | *(unset)* | **Sentinel control-plane** credentials — sentinels authenticate independently of the data nodes; hardened deployments fail discovery without these. Only valid with `topology: sentinel`, and read once at startup (rotating them needs a restart). The file is read like `password-file`: ASCII whitespace and a leading byte order mark trimmed, every other byte kept, an empty file refused. |
| `db` | `0` | Logical database (standalone/sentinel only; rejected for cluster). |
| `key-prefix` | `sr` | The keyspace this router occupies; flag form `--resp-cache-key-prefix` (outranks the block). Restricted to `[A-Za-z0-9._-]+` (flush uses it as a `SCAN MATCH` glob). **Routers on one prefix serve each other's cached answers and resolve `latest` off one chain tip**, and the default puts every router that leaves it unset in one keyspace — give each deployment sharing a backend its own prefix unless its routers are replicas reading the same nodes; flush isolation follows from it. See [Sharing a backend between routers](#sharing-a-backend-between-routers). |
| `tls.enabled` | `false` | TLS to the backend. **Required (`true`) whenever any other `tls.*` key is set** — a `tls` block without it is refused at startup as dangling configuration, because the alternative is a plaintext connection carrying `username`/`password` readable on the wire. That holds for an explicit `enabled: false` beside those keys too. To run without TLS, remove the other `tls.*` keys or the whole block; `tls: {enabled: false}` on its own is accepted. |
| `tls.ca-file` | *(system pool)* | PEM CA bundle for server verification. |
| `tls.cert-file` / `tls.key-file` | *(unset)* | Client keypair for mTLS (both or neither). |
| `tls.server-name` | *(unset)* | Overrides the verification/SNI name. |
| `tls.insecure-skip-verify` | `false` | Skips server verification (testing only). Warned about at startup, carried on the "backend configured" line, and shown in `GET /debug/cache-state` as `tls=insecure-skip-verify` in the tier's `address`, so a development setting that travelled to production is visible to whoever reads the deployment later. |
| `dial-timeout` / `read-timeout` / `write-timeout` | `500ms` dial; client defaults for read/write | Per-operation network limits. A **fresh** connection's dial and TLS handshake are bounded by `dial-timeout` *and* by the caller's own deadline, whichever is sooner — the default is deliberately sub-second so a black-holed backend cannot make cold lookups linger. Under `topology: sentinel`, `dial-timeout` also sets how long a sentinel has to answer before the router leaves it: see [Topologies](#topologies). |
| `pool-size` | client default | Connection pool size (per client; the read client has its own). |
| `expiration.finalized` | `1h` | Lifetime of a settled (finalized) answer. The sidecar's `--expiration`. Every `expiration.*` duration needs a unit (`1h`, `3600s`, `250ms`): a bare number is read as nanoseconds, so `3600` is 3.6µs, and any lifetime that resolves below one millisecond — the precision a RESP expiry has — is refused at startup with a message saying what the number became. |
| `expiration.finalized-multiplier` | `1` | Multiplier on `expiration.finalized`. The sidecar's `--expiration-multiplier`, which the published chart sets to `1.5` (90 minutes) — this is where a router on a RESP backend keeps that. A multiplied lifetime that resolves below one millisecond (the precision a RESP expiry has), or past what a duration can hold, is refused at startup: below that the client would round every write up to 1ms, and to the store a zero lifetime is a key that never expires, not one that expires at once. |
| `expiration.non-finalized` | `500ms` | Floor for a recent (non-finalized) answer; the effective TTL is max(averageBlockTime/8, this). A block trace asked for by hash (`debug_traceBlockByHash`) is held for two minutes instead, or for `expiration.finalized` when that is shorter: a trace names no block, so the router cannot file it as final. A copy of a trace taken from the [secondary tier](SECONDARY-CACHE.md) is not held: it gets the lifetime above. An answer about the newest block is held for a share of a block when the router runs with `--cache-latest-block-share` ([Answers about the newest block](#answers-about-the-newest-block)). The sidecar's `--expiration-non-finalized`. |
| `expiration.non-finalized-multiplier` | `1` | Multiplier on `expiration.non-finalized`. The sidecar's `--expiration-non-finalized-multiplier`. |
| `expiration.node-errors` | `250ms` | Cap on a cached node error for a finalized block. The sidecar's `--expiration-finalized-node-errors`. |
| `expiration.blocks-hashes-to-heights` | `48h` | Lifetime of a block-hash→height mapping. The sidecar's `--expiration-blocks-hashes-to-heights`. The router writes no mappings, so this governs nothing on it: see [Block-hash to height mappings](#block-hash-to-height-mappings). |

TTLs default to the cache engine's own table (finalized 1h, non-finalized scaled to the chain's
block time with a 500ms floor, short-lived node errors) — the same defaults the sidecar applies
from its flags. The sidecar's flags are set by the chart; a router on a RESP backend takes the
same values from the `expiration` block above, and `GET /debug/cache-state` reports the
lifetimes actually in force under `lifetimes`. With `--additional-cache-metrics` the same three are
on the `smartrouter_resp_cache_entry_lifetime_seconds{entry}` gauge, which a metrics store keeps for
every router. Without the block, a cache moved from the sidecar
to a RESP backend runs on the defaults, not on whatever the chart had set for the sidecar.

One budget lives on the **router**, not in this block: every cache **lookup** runs inside
the per-relay `--cache-timeout` flag (default `50ms`, sized for a same-zone backend; writes
are asynchronous under a separate 5s budget). A warm-connection read costs one network
round trip, so a backend further away than the budget times out on **every** lookup —
`smartrouter_resp_cache_failed_total{kind="timeout",op="get"}` climbs while writes keep
landing, and no relay is ever served as `Cached`. For a cross-region backend raise the flag
above the round-trip time (e.g. `--cache-timeout 400ms`), and prefer co-locating the router
with the backend: a hit always costs ~1 RTT, and a miss waits out the budget before falling
through to the upstream. (`--secondary-cache-timeout` is the same knob for the secondary
tier.)

A backend that is **gone** rather than far reads differently, but only under
`topology: standalone`: there a lookup that failed while the store's dial was being refused
(connection refused, no route, no such host) is counted as `kind="error"` even though the
lookup's own budget expired first, so an outage and a too-distant backend no longer share
one series (MAG-3653). A dial that only timed out stays `timeout` — a black-holed endpoint
and a healthy one too far away fail identically. Under `sentinel` and `cluster` a dial
cannot be attributed to the one endpoint a lookup used, so an unreachable endpoint still
reads `kind="timeout"` on reads there; for those topologies alert on
`smartrouter_resp_cache_endpoint_connected{role}` / `smartrouter_resp_cache_connected`, the
10s PING probe, which reaches each endpoint under every topology.

The router also decides what it **writes**: when `--cache-max-entry-bytes` is set (it is off
by default), a reply body larger than it is served but never written, on this backend as on
cache-be. Each one counts in `smartrouter_cache_write_skipped_total{reason="size"}`.

### Answers about the newest block

A request for the newest block (`eth_blockNumber`, a balance at `latest`, a REST path at `head`)
is filed under the newest block the router knew when it parsed the request. A request parsed after
the router has seen a newer block is looked up under that block and never finds the older entry.
While the router's newest block stands still, the entry's lifetime is what ends it: an eighth of
the chain's block time, or `expiration.non-finalized` when that is longer.

`--cache-latest-block-share` sets that lifetime as a share of the chain's block time, from 0 to 1.
It is off by default (0). With `0.5` an answer about the newest block is served for at most half a
block, with `1` for at most one block. A share that comes to less than the lifetime above changes
nothing, so a chain whose blocks are shorter than `expiration.non-finalized` is unaffected. A value
outside 0 to 1 is refused at startup, on the command line and in the config file.

| | Kept for |
|---|---|
| A fresh answer filed under the newest block | the share of a block, when the flag is set |
| A numbered block that is not final | the short lifetime |
| An answer keyed by the object it names, not final | the short lifetime; a whole block trace by hash two minutes |
| A copy written back from the secondary tier | the short lifetime: the router does not know its age |
| A final answer | `expiration.finalized` |

A router run with `--additional-cache-metrics` says what each share would save on its own traffic, and
how many of the held answers would differ from what the provider says by then, before the flag is set
([METRICS.md](METRICS.md#what-a-longer-hold-would-do)).

What to weigh before setting it:

- **The share is the oldest an answer about the newest block can be.** The router learns of a new
  block from its polls and from the block-number replies its nodes serve; a reply served from the
  cache teaches it nothing. On a chain with long blocks its newest block can stand still for more
  than one block, which is why the share stops at one block.
- **It covers every request filed under the newest block**: a balance or a nonce at `latest`, a fee
  estimate, a node's status, a read of a fixed block whose request the chain's spec does not parse
  a block from, and a transaction looked up by its hash on a chain where the router does not key
  that lookup by the hash. Some of these change inside a block, such as a fee estimate drawn from
  pending transactions. A caller that sends a transaction and then reads the newest state sees the
  change up to the share of a block later.
- **The store holds more entries that are not final**: each answer about the newest block stays up
  to eight times as long as it does with the flag off, at a share of one block.
- **A node that is behind.** The router does not write an answer when the node that gave it is
  behind the tip the entry would be filed under. It knows a node's block from that node's own
  replies and polls, so between two polls it can miss that a node fell behind, and that node's
  answer is then served for the hold.
- **The router's own newest block can trail.** On an interface where a block-number reply moves
  the router's tip, a held reply is served from the cache and moves nothing, so the tip waits for
  the next poll or the end of the hold.
- **The block time is the one the chain's spec states** (`average_block_time`), not the pace the
  chain keeps. Where the two differ, so does the hold.
- **A `cache-be` server of an older release ignores the ask** and keeps the short lifetime.

`smartrouter_cache_lookup_results_total{key="latest"}` (with `--additional-cache-metrics`) shows the
effect: the share of `result="hit"` among a method's lookups.

Config values are **not** environment-expanded: a `${VAR}` written here is read literally as
the value.

## Topologies

**Standalone** — one address; also the shape for managed *primary/reader endpoints*
(cluster-mode-disabled):

```yaml
resp-cache:
  addresses: ["cache.internal:6379"]
```

**Sentinel** — automatic failover. The router connects to the sentinels, discovers the
primary, and follows promotions transparently — no restart, no manual intervention. Note the
two independent credential domains:

```yaml
resp-cache:
  topology: sentinel
  addresses: ["sentinel-1:26379", "sentinel-2:26379", "sentinel-3:26379"]
  master-name: "mymaster"
  password-file: /etc/smartrouter/resp-cache.pw          # data nodes
  sentinel-password-file: /etc/smartrouter/resp-sentinel.pw  # sentinels
```

Supplying only the data-node credential is the common misconfiguration — a hardened sentinel
set fails *discovery*, before any data node is reached.

The router asks one sentinel, the one it is attached to, for the primary each time it opens a
connection to it. That sentinel has two fifths of `dial-timeout` (200ms at the default) to
complete a connection, and the same again to answer each request. A sentinel that misses that,
because its node is gone or its process hangs, is left inside the same connection attempt:
the router asks every sentinel it knows of at once, attaches to the first that answers, and
connects to the primary that one names. The cache operation that needed the connection fails,
and the next one succeeds. None of this depends on `pool-size`.

A healthy sentinel that is far away is held to the same limit: one that takes longer than two
fifths of `dial-timeout` to connect or to answer is treated as silent and is never used. With
sentinels in another region, set `dial-timeout` to at least 2.5 times the slowest sentinel's
connection time.

Connections already open to the old primary are dropped when the attached sentinel announces
the switch. When that sentinel was lost together with the primary, no announcement arrives:
each idle connection to the lost primary fails the operation that picks it up, after that
operation's timeout, and the router asks a sentinel again only once it opens a new connection.
While the health probe is the only traffic (a 3s timeout, one probe a second), that is about
4s for each idle connection.

**Cluster** — sharded. Point at the **configuration endpoint** (e.g. the ElastiCache cluster
configuration endpoint); node membership, slots, and replicas are discovered and tracked
automatically:

```yaml
resp-cache:
  topology: cluster
  addresses: ["my-cluster.cfg.euw1.cache.amazonaws.com:6379"]
```

## Multi-region reads (read/write split)

With replicating infrastructure (ElastiCache Global Datastore, MemoryDB Multi-Region), give
routers in secondary regions their local reader endpoint:

```yaml
resp-cache:
  addresses: ["primary.global.cache:6379"]        # writes
  read-addresses: ["reader.eu-west-1.cache:6379"] # reads
```

Reads go to `read-addresses` and writes (cache population) to `addresses`; a reset reaches both,
see **Resets reach both endpoints** below.
Replication lag is safe by construction: an entry that hasn't replicated yet is a plain cache
miss, and the router's block-freshness validation (seen-block rules) runs on every hit — a
lagging replica can never serve data older than what the client has already seen.

**This selects an endpoint, not a replica role.** Under `standalone` the addresses are dialled
exactly as given, so a managed reader endpoint really does serve the reads; that is the shape
this feature is for. Under `sentinel` and `cluster` the read client runs its **own discovery**
from the seeds you give it and resolves to the master(s) of whatever topology they front — so
pointing it at replicas of the *same* deployment routes your reads straight back to the
primary. It is still meaningful pointed at a **separate replicated deployment**, which is why
the router logs a warning rather than rejecting the config. Replica reads within one sentinel
set or cluster are not supported; use the managed reader endpoint in `standalone` shape.

**Resets reach both endpoints.** `/debug/reset-all` scans and unlinks under the key prefix on
the read endpoint as well as the write endpoint, because a separate read store is one the
write endpoint never feeds, and an entry left there kept being served after every reset. Before
scanning the read endpoint the router asks it `ROLE` (or `INFO replication` where `ROLE` is not
answered): one that reports itself a replica is not scanned at all, since every unlink there
would answer `READONLY` and a `SCAN` walks the node's whole keyspace whatever the `MATCH`, which
on a shared managed reader is a full walk per reset for no effect. The master it names, and
whether that is the configured write address, are logged at debug level. A read endpoint that
answers neither is scanned, and a `READONLY` at the unlink is left to replication the same way;
the reset still succeeds. A read endpoint that cannot be reached fails the reset, naming the
read side.

## Credential rotation

Use `password-file` with whatever refreshes the file (Kubernetes secret mounts, a sidecar
token refresher). On change, the router pushes the new credentials to every live connection,
and go-redis re-authenticates each one **in place** — no restart, no dropped operations. Custom
credential sources (e.g. an IAM SigV4 signer) can implement the `CredentialsSource` interface in
`ecosystem/cache/redisstore`; the router deliberately bundles no cloud SDKs.

Two caveats come from go-redis (v9.23) itself. First, re-authentication is driven by traffic:
the push only marks each connection, and the worker that re-authenticates a connection starts
when that connection is next checked out and returned (a checkout of a marked connection is
refused, which is what schedules the work). A connection that sits idle after the push, with no
operation or probe reaching it, stays authenticated as the previous user for as long as it
stays idle, so a fixed wait after rewriting the secret proves nothing about retirement. Second,
the scheduled worker can miss the notification that the connection went idle (the pool's hot
path marks a connection idle without notifying waiters; reported upstream as
redis/go-redis#4027, fix opened as redis/go-redis#4028; tracked here as MAG-3769). Such a
connection serves no traffic while the worker waits, and when the wait expires after the pool
timeout the client closes it and dials a fresh connection under the new credentials. That
timeout bounds the scheduled worker's wait only, not the time from rewriting the secret; it is
`read-timeout` + 1s when a read timeout is set (six seconds with the client's default of five)
and thirty seconds when `read-timeout` is negative, which go-redis reads as "no read timeout".
The stalled connection also keeps its pool slot until then, so a pool already at `pool-size`
dials and drops a replacement for every operation in that window; leave the pool headroom.

No operation is dropped either way. What an operator may see is one connection replaced rather
than re-authenticated per rotation, and connections that stay authenticated as the previous
user for a while. Do not treat a rotation as complete after a timed wait: verify it on the
server with `CLIENT LIST`, whose `user=` field names the ACL user of every connection, and to
force it, delete the previous ACL user (`ACL DELUSER`) or run `CLIENT KILL USER <previous>`;
both disconnect every session still authenticated as it, and the client reconnects with the
current credentials. Keep the previous credential valid until then.

Under `topology: sentinel` the go-redis failover client (v9.23) does not support in-place
streaming re-auth, so rotated credentials are resolved fresh **per connection attempt** — they
apply on reconnects and failovers rather than being pushed to idle connections. Keep the
previous credential valid for a rotation grace window (standard ACL dual-credential practice)
and rotation is seamless there too. This applies to the **data-node** password under sentinel,
not just `sentinel-password-file`. Because no in-place re-auth is possible there, the router
does not run the rotation poller under sentinel at all; it logs once at startup that rotation
applies on reconnect, rather than reporting rotations it cannot deliver.

> **A password containing `:` cannot be expressed in a password file.** The first colon is
> always the `username:password` separator, so a file holding `p@ss:word` authenticates as user
> `p@ss` with password `word`. That fails closed, but it surfaces as an opaque `WRONGPASS` —
> the router deliberately withholds the server's auth reply from logs — so the router logs a
> warning once at startup when the file contains a colon, naming only the parsed username.
> Either avoid `:` in the password or use the explicit `username:password` form deliberately.

> **What the file trim removes, and what it keeps.** Surrounding ASCII whitespace (spaces,
> tabs, CR, LF) and a leading UTF-8 byte order mark are trimmed, on the file and on each half of
> `username:password`; every other byte is the credential. A credential that begins with another
> invisible rune (a zero-width space, a non-breaking space) is sent as written, and the router
> warns once at startup naming the file and the code point, never the value. A file that is empty
> once trimmed is refused at startup; one that is empty for a moment mid-rotation (a secret mount
> being rewritten) is a failed read, and the live connections keep the credentials they have.

If the file becomes unreadable while the router runs — a mount that dropped, a rotation that
failed, a permission change, a file that is empty once trimmed — the router keeps the credentials
it last read, on every connection: live connections are untouched, and a connection opened during
the outage (pool growth, a reconnect after a network blip, an idle replacement) is handed the same
credentials rather than failing its setup on the unreadable file. The router says so **once** when
the outage starts, once more if its cause changes, and once when the file is readable again; a
rotation that lands with the recovery is pushed to every connection, including those opened
during the outage. It does not repeat the warning on every poll, so a long outage costs one
log line rather than one per interval.

A store that closes or refuses connections while requests are flowing does not cost the router
memory: a connection whose setup failed is released, buffers and socket included, once the
garbage collector reclaims it, rather than being kept by the rotation machinery for the life of
the process. Its file descriptor therefore closes at the next collection, not at the failure,
and a collection is triggered by heap growth (`GOGC`), not by the failure. Every failed
handshake allocates the same two 32 KiB buffers, so the sockets open at once during an outage
are roughly `live heap × GOGC/100 ÷ 64 KiB`: about 4,000 for a router with 256 MiB live, one
cycle's worth, which is where the figure the defect was measured at came from. Under a low
`nofile` limit (1024 is a common service default) that is exhaustion before the first cycle,
and the router's other sockets fail alongside. Bounding how many connections an outage opens at
all is the job of the request-path breaker (MAG-3676), a separate change; this one bounds how
long each failed connection is held. Together they are the fix.

## Sizing and eviction (`maxmemory-policy`)

Recommended: **`volatile-lru`** with a `maxmemory` fitting your working set.

- Every key the router writes carries a TTL, so `volatile-lru` can evict across the router's
  whole keyspace by recency — and it will never touch non-TTL keys owned by other applications
  on a shared backend.
- `allkeys-lru` behaves identically on a dedicated backend and is the safer choice if you ever
  write non-TTL keys under memory pressure; on a shared backend it can evict other tenants'
  data.
- Avoid `noeviction` for cache workloads: at `maxmemory` the router's cache writes start
  failing (visible in `smartrouter_resp_cache_failed_total`) until TTLs free space — the cache
  keeps serving hits, but stops growing.

Blockchain cache entries skew heavily toward the long finalized TTL, so steady state approaches
`maxmemory` and stays there — that is eviction working as intended, not a leak.

## Failure behavior and monitoring

A failing backend **never fails requests**: lookups degrade to cache misses within the relay's
budget and requests proceed to your upstreams; writes are best-effort. Recovery is automatic.
Alert on the dedicated series (full reference in
[METRICS.md](METRICS.md#resp-cache-backend--smartrouter_resp_cache_)):

- `smartrouter_resp_cache_connected` — 0 after a failed health probe (PING, 10s cadence)
  against any endpoint, or once the breaker below opens; reachability transitions are also
  logged, naming the failing endpoint, and an authentication rejection is reported as such
  rather than as "unreachable" (the credential itself is never logged).
- `smartrouter_resp_cache_endpoint_connected{role}` — the same verdict per endpoint, `role` =
  `write` | `read`. With reads split this is the series to alert on, because it says **which
  half** is down; `GET /debug/cache-state` names it too, in `detail`.
- `smartrouter_resp_cache_failed_total{op, kind}` — backend-level operation failures (never
  clean misses), with `kind` splitting `error` from `timeout` so saturation reads differently
  from outage. Under `standalone` a read that failed while the endpoint was refusing
  connections reads `error` even though its budget expired first; under `sentinel` and
  `cluster` it still reads `timeout`, so alert on the two gauges above for an outage there.
- `smartrouter_resp_cache_connection_errors_total`, pool gauges.

- `smartrouter_resp_cache_breaker_open{role}` and `smartrouter_resp_cache_skipped_total{op}` —
  the breaker, below.

Not for alerting, for sizing, and exported only with `--additional-cache-metrics`:
`smartrouter_resp_cache_entry_body_bytes_total{store}` and
`smartrouter_resp_cache_entry_stored_bytes_total{store}` add up what the router wrote and what the
backend holds for it, and with the lifetime gauge they give the memory a lifetime needs
([METRICS.md](METRICS.md#resp-cache-backend--smartrouter_resp_cache_)).

**An unreachable backend trips a breaker, per side.** Writes and the write endpoint's probe
steer one breaker; lookups (entries, the chain tip, sticky claims) and the read endpoint's probe
steer another. Three consecutive failures on a side, or one failed probe of its endpoint, open
that side's breaker; while it is open every operation on that side returns at once with no I/O
(counted on `smartrouter_resp_cache_skipped_total`, never as a failure the backend saw), the
probe runs every second instead of every ten, and the breaker closes on the first probe that
answers **within that side's budget**, once it has been open for at least one probe interval.
The other side is untouched: with reads split, a writer outage skips writes while lookups keep
hitting on the reader, and a reader outage skips lookups while the writer keeps being populated.
Without a read split one breaker stands behind both sides. Without any of this, every lookup
paid its full budget against a dead backend and every asynchronous write held a connection for
its 5s budget, so under steady traffic the pool filled with stalled writes and lookups queued
behind them — a forty-fold drop in serving rate for the length of the outage, and one more
connection opened per operation. An outage now costs the relay path the handful of failures
that opened the breaker, and recovery is noticed within about a second.

The budget matters for a backend that is **slow rather than dead**: one that answers `PING`
but cannot answer a lookup within the relay's lookup budget (`--cache-timeout`, 50 ms by default)
keeps its read breaker open, in one transition, instead of closing it on every probe and
reopening it on the next three lookups. Raise `--cache-timeout` for a remote backend and the read
breaker closes within the raised budget too.
`smartrouter_resp_cache_connected` can therefore read 1 while `smartrouter_resp_cache_breaker_open{role="read"}`
reads 1: the endpoint answers, and is too slow to serve lookups. The write side's budget is the
5 s write budget, beyond the probe's own deadline, so a write breaker closes on any answered
probe.

The shared `smartrouter_cache_*` hit/miss series keep working unchanged.

A router started with `--debug-relays` adds `Router-Cache-Backend` to cache-served responses,
naming the node that served the hit — the current master under sentinel, the touched shard
under cluster. It is debug-gated because it exposes internal infrastructure addresses.

The client library's own lines go through the router's logger, in the router's log format. A
change of primary or of sentinel is logged at info, every time:

| Message | Attributes |
|---|---|
| `resp-cache client follows a new primary` | `master`, `address` |
| `resp-cache client attached to a sentinel` | `sentinel`, `primary` |
| `resp-cache client discovered a sentinel` | `sentinel`, `master` |

Every other line of the library is logged at warn as `resp-cache client reported a failure`,
with the library's text in `detail`. Each kind of failure is printed at most once in 10s; the
next line of that kind carries `suppressed`, the number dropped in between. The library has one
logger for the process, so these lines do not say which store they are about when a secondary
tier is configured.

### `GET /debug/cache-state`

A router started with `--debug-address` serves a read-only snapshot of which backend is
actually caching for it:

```bash
curl -s http://127.0.0.1:6161/debug/cache-state | jq
```

```json
{
  "schema_version": 1,
  "engine": "resp",
  "tiers": {
    "primary": {
      "configured": true,
      "engine": "resp",
      "address": "redis-primary:6379 read=reader.eu-west-1:6379 topology=standalone prefix=sr tls=insecure-skip-verify",
      "reachable": true,
      "reachable_checked_at": "2026-09-09T14:31:02Z",
      "reachable_detail": "no error reported",
      "when_unreachable": "skipped",
      "lifetimes": {"finalized_seconds": 3600, "non_finalized_seconds": 0.5, "node_errors_seconds": 60},
      "breaker": {"write_open": false, "read_open": false}
    },
    "secondary": {"configured": false, "engine": "", "address": "", "reachable": null,
                  "reachable_checked_at": "", "reachable_detail": "", "when_unreachable": "", "lifetimes": null,
                  "breaker": null}
  }
}
```

Five things are easy to misread:

- **`address` is the tier's configuration summary, not one address.** For a RESP tier it
  carries the write addresses, `read=` when reads are split, `topology=` as **resolved** (an
  omitted `topology:` line shows as `standalone`, which is how a sentinel block missing that
  line reads at runtime), `master=` under sentinel, `prefix=` for the keyspace, and
  `tls=insecure-skip-verify` only when certificate verification is off — its presence on a
  production deployment is the finding, which is why the example above shows it. The startup
  line says the same and then scrolls away; this field does not.
- **`reachable` has three values.** `true`, `false`, and `null` for *not yet determined* — a
  RESP backend before its first probe returns, a `cache-be` connection mid-dial. `null` is not
  "unreachable"; a router polled immediately after startup legitimately answers it. Whether a
  tier exists is `configured`, never the presence of this field.
- **`when_unreachable` says what an unreachable tier costs the relay path.** Both shipped tiers
  report `skipped`. A `cache-be` tier returns not-connected before any I/O. A RESP tier opens
  its breaker (above) and skips that side until a probe answers within its budget, so an outage
  costs the few failures that opened it and nothing per relay afterwards; `breaker` says which
  side, since with a read/write split `reachable` alone cannot (`null` for a `cache-be` tier,
  which has none). Older routers reported `attempted` for a RESP tier: every relay paid the
  full cache timeout.
- **`reachable_checked_at` marks a snapshot.** The RESP verdict comes from the 10s health
  probe, so it can be up to ~13s old. The `cache-be` verdict is read live from the connection
  and carries no timestamp.
- **`lifetimes` is `null` for a `cache-be` tier.** Those TTLs are configured in, and applied
  by, the cache-server pod; this router does not know them. `null` says so — a number would
  assert a value no deployment uses. Where they are reported, they are the policy's base
  values: the effective non-finalized TTL is `max(averageBlockTime/8, non_finalized_seconds)`
  per chain, so that field is a floor.

Reading this endpoint never touches the backend. That is deliberate rather than incidental:
the obvious liveness accessor on the `cache-be` client dials on demand, so a monitoring scrape
would otherwise change the state it is measuring, and a backend that recovered between two
polls would look healthy *because of* the first poll.

> **Bind the debug listener to loopback.** This is the first `/debug` route to publish the
> router's own backing-store addresses, and the debug listener has **no authentication** — any
> route on it is readable by anything that can reach the port. No credential is exposed
> (`password` / `password-file` are separate configuration and never appear here), so this is
> an exposure decision rather than a leak: under `topology: sentinel` these are sentinel
> control-plane addresses, and they name infrastructure worth not advertising. Pass
> `--debug-address 127.0.0.1:6161` rather than `:6161`, and reach it through
> `kubectl port-forward` in a cluster.

## Block-hash to height mappings

The cache has a keyspace for which block a hash belongs to (`h2h:` keys), with its own
lifetime, `expiration.blocks-hashes-to-heights` (the sidecar's
`--expiration-blocks-hashes-to-heights`). The router writes no mappings, so the keyspace stays
empty and the setting governs nothing on it (MAG-3807). No request is routed by a mapping
either. A lookup asks only for the hashes a spec's `BLOCK_HASH` parser finds, and a request
whose parser finds one parses to no block number, which the router serves without a cache
lookup. That rule rests on parser order inside a spec: BTC's `getblockstats` lists a
`BLOCK_HASH` parser before a `BLOCK_LATEST` one on the same argument, so a hash argument takes
no lookup and a height argument does. `TestBTCGetblockstatsHashArgumentTakesNoCacheLookup`
(`protocol/chainlib`) pins that order.

A state replay that names an old transaction or block by hash therefore goes to whichever
endpoint selection picks, and reaches an archive node only when a retry adds archive. Of the
bundled replays, `trace_transaction` and `trace_replayTransaction` are the hash-parsed ones;
`debug_traceTransaction` has no `BLOCK_HASH` parser, resolves to `latest` and does take a
lookup, with an empty hash list, and ends in the same place. The retry route is itself going
away: open PR #389 (stop rewriting the request on retry) removes it, after which nothing routes
such a replay to archive. Routing it there by a known height is MAG-3892.

## Sharing a backend between routers

A keyspace is one cache. Every router in it reads and writes the same entries, resolves
`latest` / `safe` / `finalized` / `pending` through the same chain tip, and — under
`--shared-state` — shares the same seen-block, sticky-session claims and fleet tracker gate
observations (see [Caveats](#caveats) for how the gate's reach differs from the sidecar's). That is exactly right
for **replicas of one deployment**: they read the same nodes, so an answer one of them cached is
the answer any of them would have fetched.

It is wrong for two routers that declare the same chain but read **different nodes** — a
paid tier beside a free one, a canary beside production, a router being migrated onto a new
node set while the old one still serves. In one keyspace whichever router asks first decides
the answer both give for as long as the entry lives, the response reports `Cached` in place
of a node name, and nothing on either side signals it (MAG-3521). The condition is therefore:
**routers sharing a keyspace must read the same nodes.** Anything else needs its own
keyspace:

| Backend | Setting | Default |
| --- | --- | --- |
| RESP (this page) | `resp-cache.key-prefix` / `--resp-cache-key-prefix` | `sr` — one shared keyspace for every router that leaves it unset |
| gRPC sidecar (`cache-be`) | `cache-be-key-prefix` / `--cache-be-key-prefix` | empty — the shared keyspace every router occupied before the setting existed |

Both take the same character set (`[A-Za-z0-9._-]+`), so one value works on either backend.
On the RESP backend the prefix heads every key (`<prefix>:rel:f:ETH1:…`); on the sidecar it
travels inside each request and the server folds it into every key it derives
(`rel:f:<prefix>:ETH1:…`), which is why **the sidecar has to be a build that knows the
field** — an older `smart-router cache` drops it on the wire and isolates nothing. The router
does not have to take that on trust: the server echoes the prefix it scoped by on every reply,
and a router that sent one and reads no echo warns once per connection
(`cache-be-key-prefix is set but the cache server did not echo it`) and keeps serving from the
shared keyspace. `GET /debug/cache-state` names the keyspace in the tier's `address`
(`prefix=…`) on both backends, so two routers can be checked for separation without sending
traffic; on the sidecar the prefix reads `prefix=… (unconfirmed)` until the first reply on a
connection and `prefix=… (ignored by the cache server)` once a reply came back without the
echo, and bare `prefix=…` only once the server has confirmed it.

A prefix is a **cooperative namespace, not a tenant boundary**. The sidecar has no
authentication, so any client that can reach it can name any keyspace; the server refuses a
prefix that is malformed (outside the character set, `InvalidArgument`), never one that
belongs to someone else. Isolation between deployments that must not read each other's
answers is a network question, not a naming one.

What a prefix does **not** do: replicas that share a keyspace on purpose still share one
chain tip, so what one replica publishes is what the others resolve block tags against.
Two rules keep a single replica from poisoning it (MAG-3755): a router only ever publishes
the head it itself believed — a reply's claimed latest block is bounded by the router's
own anti-lie-guarded tip before the cache write — and the tip's write guard yields to a
lower write once the stored value has gone stale for readers (the embedded sub-second
deadline), so a false high value that nobody keeps refreshing stops fencing honest
writers as soon as readers stop trusting it, on both backends. A lie that passes the
router's own outlier guard is still shared, for as long as the router itself believes it.
On a primary-cache hit, `Provider-Latest-Block` is read from the stored reply, so it carries
the writing router's bounded value rather than the node's raw claim at write time: for a
node that was ahead of that router's tip, the header reads the tip.

### One request, one key

An entry is found by a hash of the request and the block it reads. The hash reads the question,
not how the caller wrote it down:

- The JSON-RPC `id` is left out.
- On JSON-RPC and Tendermint RPC the request is read in one layout: no whitespace between
  tokens, and each object's members in the order of their names. Two client libraries that
  order the members of a call differently, or indent it, ask the same question and find the
  same entry. The request a node receives is the one the caller sent.

Everything else is read as written. `"0xAB"` and `"0xab"`, `1` and `1.0`, the order of an array
and the order of the calls in a batch are different requests: whether two such spellings mean
the same thing is the node's reading, not the router's. A request the layout cannot be applied
to keeps the hash of its own bytes: one that is not valid JSON, one with an object that repeats
a member name (case ignored), one with a member name written with an escape or a byte outside
printable ASCII, and one nested deeper than 16 levels. A REST body, a gRPC message and a GraphQL
query are hashed as their bytes. With `--additional-cache-metrics` the router counts the lookups
whose request is written a way another client writes differently, and changes no key for it
([METRICS.md](METRICS.md#another-spelling-of-the-same-call)).

Routers that share a keyspace must build the key the same way. A router that reads the layout
and one that does not find each other's entries only for a request already written in that
layout; for any other request each writes and reads entries of its own. The same holds between
a router and the store of its [secondary cache](SECONDARY-CACHE.md).

## In-flight merge claims

With `--inflight-merge store`
([the router's README](../protocol/rpcsmartrouter/README.md#in-flight-merge---inflight-merge)) the
routers of one keyspace send one provider call for identical reads that are in flight together on
different router processes. The request that goes to the provider holds a claim on its cache key in
the store while it is out. A router that finds the claim held waits for the entry instead of
sending.

| | |
| --- | --- |
| Key | `<key-prefix>:mrg:<chain>:<request hash>:<block>`: the relay entry's key with `mrg:` in place of `rel:f:` or `rel:t:`. Two routers agree on a claim exactly when they agree on the entry, so only routers on one `key-prefix` join. |
| Value | The claim's name: the router process, a number, and the `GUID` of the request that took it. Or `-`, once its holder ended without storing an entry. |
| Lifetime | The longest a request may wait on the holder: `--inflight-merge-wait`, or half the holder's attempt window when that is shorter. A claim whose router died expires by itself, and so does one whose provider is slower than that. The `-` mark lives 1 s. |
| Taken | By a read that no cache tier served and that is the first for its key on its own process, in one script call before it goes to a provider. The script sets the claim when the key is free, and answers who holds it. |
| Ended | By its holder alone, in one script call, once the entry's write has returned. The claim is removed when the entry is stored. A holder that hedged can write twice, and the first write that stores the entry removes the claim. It is turned into `-` when no entry is stored and none can still be: a reply the cache does not keep, a reply over `--cache-max-entry-bytes`, a write that failed, a request that ended with no answer. |
| Read | By a router that found the claim held: after 2 ms, then at doubling gaps up to 10 ms, until the claim is gone, reads `-`, or the request's own limit comes. Each read is one `GET`, where entries are read. |

A router that sees the claim go makes one ordinary lookup and serves what that lookup serves, as a
hit of the primary tier. With no entry there the claim ran out: the router goes to a provider, and the
wait is counted as `waited_out`, or as `not_shared` when the claim was already gone at the router's
first read. One that reads `-` goes to a provider, and takes no claim while the mark
stays. One whose limit comes goes to a provider and leaves the claim as it is. The requests on a
router's own process that wait for the request that talks to the store wait in memory, and add no
store call.

**What it adds to the store.** For each cache miss that is the first for its key on its process: one
script call before the provider call, inside the lookup's budget (`--cache-timeout`, 50 ms), and one
after the entry's write, off the request's path. `smartrouter_inflight_merge_claim_milliseconds` times the
first, by what it found ([METRICS.md](METRICS.md#the-in-flight-merge)). A router alone on its keyspace pays both and joins
nothing, so it runs `--inflight-merge pod`.

**When the store fails.** The three calls are skipped while the backend's breaker on their side is
open, as lookups and writes are, and are counted under `op` = `merge_claim_set`, `merge_claim_get`
and `merge_claim_end` on `smartrouter_resp_cache_failed_total` and
`smartrouter_resp_cache_skipped_total`. A call that fails, runs over its budget or is skipped sends its
request to a provider, as a miss does without the merge. The store may hold the claim of a take that
failed, when only its answer was lost, so the request ends that claim as its holder would. A claim
that could not be ended expires by itself.

Claims that cannot be taken or ended never stop entries from being written or read. Taking a claim has
a breaker of its own: three failures in a row stop the taking of claims, and nothing else, until the
write endpoint answers a health probe within the lookup's budget. Ending one counts toward no breaker.
Reading one is a lookup and counts as one. The claims' breaker shows as
`smartrouter_resp_cache_skipped_total{op="merge_claim_set"}` and as a warning in the log when it opens.
It is not on `smartrouter_resp_cache_breaker_open`, and it leaves `smartrouter_resp_cache_connected`
as it is.

**Topologies.** Each call is one key, a `GET` or a script of `GET`, `SET` and `UNLINK`, so it runs under
`standalone`, `sentinel` and `cluster`, and inside an ACL user restricted to `~<prefix>:*`. The claims
use no command the backend does not already use for entries and resets. With
`read-addresses` a claim is taken on the write endpoint and read on the read endpoint. A read
endpoint that trails the write endpoint by more than a few milliseconds shows a waiting router no
claim before the claim has arrived: its lookup then finds no entry, and it goes to a provider. That
costs the provider call the merge would have saved, never a wrong answer. A write endpoint further
away than the lookup's budget (`--cache-timeout`, 50 ms), as one in another region can be, cannot
answer a claim in time. The router then stops taking claims, as above, and merges inside its own
process alone, as `--inflight-merge pod` does. Raising `--cache-timeout` lets the claims through, and
every leading miss then waits that long for its claim, so `pod` is the better setting there.

## Flush semantics

The router's `/debug/reset-all` flushes the RESP backend **prefix-scoped**: `SCAN` over
`key-prefix:*` with single-key `UNLINK`s. `FLUSHDB` is never issued, so a shared backend's
other tenants (and other prefixes) are untouched. If two deployments must be flush-isolated,
give them distinct prefixes.

The gRPC sidecar is the exception: its in-memory store cannot enumerate keys by prefix, so a
`/debug/reset-all` on any router empties **every** keyspace on that sidecar — the prefix
scopes what a router reads and writes, and is not a flush boundary there. Routers that must
be flush-isolated from each other need separate sidecars, or the RESP backend.

`POST /debug/reset-cache` (MAG-2454) runs the same `Flush` call, alone — the BTC-safe,
cache-only alternative to `/debug/reset-all` for a test that only needs a clean cache. It
skips every in-process reset `/debug/reset-all` bundles with it (session-manager state,
scores, pairing, endpoint health, chain trackers) but one: both empty the in-flight merge's
table ([`--inflight-merge`](../protocol/rpcsmartrouter/README.md#in-flight-merge---inflight-merge)),
which stands in front of the cache and is cleared with it. The flush itself is the one above:
same prefix scoping, same read/write endpoint reach, same sidecar full-keyspace caveat. That
flush empties everything the backend holds for the router, not only replies: the in-flight
merge's claims, and under `--shared-state` the fleet's sticky-session claims and fleet tracker
gate observations, go with them. Unlike `/debug/reset-all`, it leaves this pod's own sticky pins in place, so the
pod keeps serving a pinned session from its local pin while the fleet's claim is gone.

## Precedence and rollback

Switching backends is a configuration change; the RESP cache starts cold (no data migrates).

- `resp-cache:` configured → the RESP backend serves, **including when `cache-be:` is also
  set** (the router logs a prominent warning naming the precedence). Keeping `cache-be:` in
  place is deliberate — it is the rollback path.
- Rollback = delete the `resp-cache:` block (or flag). The preserved `cache-be:` takes over on
  the next start. Nothing is migrated and nothing is destroyed; the RESP data ages out on its
  own TTLs.
- Neither configured → the default cache, exactly as before. Existing deployments need zero
  changes: the RESP backend is never constructed, so its metrics are absent rather than zero.

## Caveats

- **Fleet tracker gate needs v1.6.0 or later.** The per-endpoint chain-tracker gate (MAG-2981)
  lets pods borrow each other's successful upstream polls. Since v1.6.0 the observations travel
  through the same key/value seam as everything else this backend stores, so the gate works
  here as it does on `cache-be`, with one difference in reach: here the observations sit under
  `key-prefix` like every other key, so only routers on the same prefix borrow each other's
  polls. The sidecar keeps them outside any keyspace, so routers on different
  `cache-be-key-prefix` values share them there. Routers on different RESP prefixes each poll
  for themselves — more upstream polls, never a different answer — and the keys stay inside
  an ACL user restricted to `~<prefix>:*` and inside the prefix-scoped flush. A router older
  than v1.6.0 logs `fleet tracker gate: the configured cache backend does not implement
  endpoint observations; polling locally` once per listen endpoint and polls locally —
  nothing fails, every replica just polls its upstreams itself.
- **Sentinel credential rotation** applies per connection attempt, not in place — see
  [Credential rotation](#credential-rotation).
- **`read-addresses` selects an endpoint, not a replica role** — see
  [Multi-region reads](#multi-region-reads-readwrite-split).
- **Cold start.** No data migrates in either direction when switching backends.
- **A secondary tier beside a RESP primary is a RESP one.** Give the other zone's store as
  the `secondary-resp-cache` block ([SECONDARY-CACHE.md](SECONDARY-CACHE.md#a-resp-redisvalkey-secondary),
  MAG-4778). `secondary-cache-be` is a gRPC cache, so pairing it with `resp-cache` mixes
  cache engines across the two tiers, which is not a supported configuration (MAG-2596):
  the router logs a warning at startup naming both and still runs both tiers; it does not
  refuse to start (MAG-4777).

## Local testing lanes

Scenario lanes — each brings up its own infrastructure, checks itself, and prints how to drive
it. All are ownership-safe: they reclaim only what they started and refuse to run if their
ports are held by anything else.

| Lane | Covers |
| --- | --- |
| `scripts/pre_setups/cache/init_smartrouter_eth_redis_demo.sh` | Redis + router; drop-in caching, and degraded mode when the backend is paused |
| `scripts/pre_setups/cache/init_smartrouter_eth_redis_sentinel.sh` | Primary + replica + 3 sentinels, both credential planes. `--failover` kills the primary and follows the promotion, `--recover` rejoins it, `--status` reports the topology |
| `scripts/pre_setups/cache/init_smartrouter_eth_redis_multiregion.sh` | Two regions and two routers; `--demo` shows a region-local read served from a replica while writes go to the primary region |
| `scripts/pre_setups/cache/init_smartrouter_eth_sidecar_cache.sh` | No RESP infrastructure — router + cache sidecar only |
| `scripts/pre_setups/cache/init_smartrouter_eth_resp_cache.sh` | Single-node lane against the checked-in example config (`RUN_DEMO=1` for an end-to-end check) |

Test lanes — the docker-gated ones fail hard if docker is unreachable rather than skipping, so
a documented command never prints PASS for a lane that verified nothing:

- **Cross-backend parity** (every behavioural case against both the gRPC cache server and the
  RESP backend, no docker needed): `go test ./protocol/performance -run TestParity -v`
- **Sentinel failover** (Linux only: three nodes, each a Valkey store and a sentinel, reached at
  their container addresses through the production dialer and both password files. A hung
  sentinel, a stopped sentinel, a node cut off the network and a stopped primary each end with
  a write on the current primary, and in-flight merge claims are taken and ended before and
  after a failover. CI runs it on every pull request):
  `RESP_CACHE_TEST_SENTINEL_DOCKER=1 go test ./ecosystem/cache/redisstore -run TestSentinelFailover -v -timeout 5m`
- **Cluster** (three masters joined via one configuration endpoint; cross-slot pipelined
  lookups, in-flight merge claims taken and ended across slots, and prefix-scoped purge across
  masters):
  `RESP_CACHE_TEST_CLUSTER_DOCKER=1 go test ./ecosystem/cache/redisstore -run TestClusterDocker -v -timeout 5m`
- **Real-server TLS/mTLS** (Valkey with `--tls-auth-clients yes`; certificate-less clients
  rejected): `RESP_CACHE_TEST_TLS_DOCKER=1 go test ./ecosystem/cache/redisstore -run TestTLSDockerValkey -v -timeout 3m`
- **Live credential rotation** — needs a server you provide; running only the `go test` line
  fails with a dial error:

  ```bash
  docker run --rm -d --name rot-valkey -p 127.0.0.1:63795:6379 valkey/valkey:9.1.3
  RESP_CACHE_TEST_VALKEY_ADDR=127.0.0.1:63795 \
    go test ./ecosystem/cache/redisstore -run TestLiveRotationAgainstRealValkey -v
  docker rm -f rot-valkey
  ```
- **In-flight merge claims on a real server** — the claim's scripts and its expiry, then two
  routers on one store. Without the variable both run on an in-process store. Each test keeps
  to a key prefix of its own and removes it:

  ```bash
  docker run --rm -d --name merge-valkey -p 127.0.0.1:63796:6379 valkey/valkey:9.1.3
  RESP_CACHE_TEST_VALKEY_ADDR=127.0.0.1:63796 \
    go test ./ecosystem/cache/redisstore -run TestMergeClaim -v
  RESP_CACHE_TEST_VALKEY_ADDR=127.0.0.1:63796 \
    go test ./protocol/rpcsmartrouter -run TestStoreMerge -v
  docker rm -f merge-valkey
  ```

## Walkthrough

Five scenarios, each driven by a lane that brings up its own infrastructure and verifies
itself before handing over. The standalone, sentinel and multi-region lanes use distinct
ports and can run at the same time; the `sidecar-cache` lane reuses the standard ports, so stop
the standalone one first.

### Setup

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_demo.sh
```

| | Where | Role |
| --- | --- | --- |
| Redis | docker, `127.0.0.1:63790` | the cache backend (`volatile-lru`, 256mb) |
| cache sidecar | `127.0.0.1:20100` | configured but unused — the rollback path |
| Smart Router | `0.0.0.0:3360`, metrics `:7779` | caches into Redis |

It ends with a self-check, so a broken stack is caught before you start:

```
[Smoke] relay -> cache write -> cache hit
  router /router/health          200
  relay eth_blockNumber          ok
  cache hits                     7
  resp_cache_connected           1
  keys in redis under 'sr:'      3

  SMOKE PASS — the stack is demo-ready.
```

Knobs, all optional: `ETH_RPC_URL_1/2/3` and `ETH_WS_URL_1/2/3` for your own upstreams
(defaults are public, key-less endpoints), `REDIS_PASSWORD` to enable AUTH, `REDIS_IMAGE` to
swap Redis for Valkey, `RESP_CACHE=off` to start without the RESP block, `SKIP_SMOKE=1`, and
`ROUTER_PORT` / `METRICS_PORT` / `CACHE_PORT` / `REDIS_PORT` to move ports.

The lanes never run `killall`: each reclaims only the processes it recorded starting (pid plus
a start-time fingerprint), removes only its own labelled containers, and **refuses to start**
if its ports are held by anything else — printing a ready-made override. Generated configs and
credential files land in `debugging/`, which is gitignored, because upstream URLs may embed API
keys. Tear down with `--stop`.

### 1. Drop-in external cache

Ask for a **finalized** historical block. That matters: a finalized entry gets the 1h TTL and
stays inspectable, while a `latest` query is cached with a sub-second TTL and expires before
you can look at it — which reads as "nothing was cached".

```bash
curl -s -X POST http://127.0.0.1:3360 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x1",false],"id":1}'

docker exec smartrouter-demo-redis redis-cli --scan --pattern 'sr:*'
```

```
sr:chaintip:ETH1
sr:rel:f:ETH1:653e91892d1884713eacc837c0e571c471d73b777760cce79eef589e8e6c6d88:1
```

`rel:f:` is the finalized variant of the relay entry; `chaintip:` is the chain-level tip the
sidecar also keeps. The TTL policy travelled with them:

```bash
docker exec smartrouter-demo-redis redis-cli ttl "$(docker exec smartrouter-demo-redis \
  redis-cli --scan --pattern 'sr:rel:f:*' | head -1)"     # 3599
docker exec smartrouter-demo-redis redis-cli ttl sr:chaintip:ETH1        # 86399
```

Issue the same request again and it is served from the backend:

```
Router-Provider-Address: Cached
Router-Cache-Backend: 127.0.0.1:63790
```

`Router-Cache-Backend` appears only under `--debug-relays` (which the lanes pass). To read a
stored value, note that `response.data` is base64 and, above the compression threshold,
gzipped:

```bash
# Derive the key rather than retyping it — the hash is per-request.
K=$(docker exec smartrouter-demo-redis redis-cli --scan --pattern 'sr:rel:f:*' | head -1)

docker exec smartrouter-demo-redis redis-cli get "$K" | jq 'del(.response.data)'
docker exec smartrouter-demo-redis redis-cli get "$K" | jq -r '.response.data' | base64 -d | gunzip | jq .
```

If `jq '.is_compressed'` reports `false` (entries below the compression
threshold), drop the `gunzip`. `gunzip: unexpected end of file` means the `get`
returned nothing — usually a key that no longer exists, or a container that is
not running.

Re-run the lane with `REDIS_PASSWORD=…` to bring Redis up with `--requirepass` and point the
router at a password *file* — the rotation-capable credential form rather than an inline
literal.

### 2. Backend failure

Freeze the backend and reissue the request that was being served from cache:

```bash
docker pause smartrouter-demo-redis

curl -s -X POST http://127.0.0.1:3360 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x1",false],"id":1}'
```

The relay still answers — it goes to the providers instead. After ~15s (10s probe cadence, 3s
PING timeout):

```bash
curl -s http://127.0.0.1:7779/metrics | grep smartrouter_resp_cache
```

```
smartrouter_resp_cache_connected 0
smartrouter_resp_cache_connection_errors_total 2
smartrouter_resp_cache_failed_total{kind="timeout",op="get"} 2
smartrouter_resp_cache_failed_total{kind="timeout",op="set"} 1
```

No request failed and the router never restarted. `kind` separates a frozen backend
(`timeout`) from one that is gone (`error`), so saturation alerts differently from an outage;
a backend stopped with `docker stop` refuses connections, so under `standalone` its reads
land on `kind="error"` too (see [Configuration reference](#configuration-reference) for the
topology limits of that reading).

```bash
docker unpause smartrouter-demo-redis
```

Recovery is automatic within ~10s and logged (`resp-cache backend reachable again`); the same
request reads `Cached` again, because the entry was never lost — only unreachable.

Use `pause`, not `stop`: the container runs with `--rm`, so stopping it deletes it and the
lane has to be re-run.

### 3. Sentinel failover

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_sentinel.sh
```

A primary, a replica and three sentinels, with the data plane and the sentinel control plane
authenticated independently — and a router config that holds **no data-node address at all**:

```yaml
resp-cache:
  topology: sentinel
  addresses: ["127.0.0.1:26390", "127.0.0.1:26391", "127.0.0.1:26392"]
  master-name: "mymaster"
  password-file: …          # data nodes
  sentinel-password-file: … # the sentinels themselves
```

This lane listens on **`:3370`**, not `:3360`, so it can run alongside the standalone one.
Sending these commands to `:3360` reaches the standalone router, which answers happily while
naming its own single Redis.

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_sentinel.sh --status
# sentinel reports master: <lan-ip>:63811
#   sr-demo-primary    master
#   sr-demo-replica    slave

scripts/pre_setups/cache/init_smartrouter_eth_redis_sentinel.sh --failover
```

```
master before:  <lan-ip>:63811
[Failover] stopping the primary (sr-demo-primary)
[Failover] waiting for the sentinels to promote the replica
  promoted: <lan-ip>:63811  ->  <lan-ip>:63812
[Failover] the router was never restarted; relaying again
  relay after:    {"id":1,"jsonrpc":"2.0","result":{"difficulty":"0x3ff800000"…
  smartrouter_resp_cache_connected 1
```

The router re-asked the sentinels and followed the new master; the connectivity gauge never
left 1. With `--debug-relays`, `Router-Cache-Backend` flips from `…:63811` to `…:63812` on the
next cache hit, so the promotion is observable from outside the system. Call the endpoint
twice — the first relay warms the cache, the second carries the header.

`--recover` restarts the stopped node and confirms the sentinels demote it to a replica of the
new master rather than letting it fight for the role.

`<lan-ip>` is your host's own LAN address, detected at startup. Sentinel does not proxy — it
hands the client an address to dial — so every announced address must resolve both inside
docker (sentinels monitoring each other and the data nodes) and on the host (the router).
`127.0.0.1` means "itself" inside a container, container names do not resolve on the host, and
`host.docker.internal` does not resolve on macOS hosts; the LAN address is the one form that
works on both sides. Only the **port** identifies the node here: `63811` is the original
primary, `63812` the replica. `--status` warns if your host's address has changed since the
lane started. In Kubernetes or a VPC every node already has one routable address and none of
this applies.

### 4. Multi-region read/write split

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_multiregion.sh
```

| | | |
| --- | --- | --- |
| region A redis | `127.0.0.1:63821` | the write endpoint — where the data lives |
| region B redis | `127.0.0.1:63822` | a replica of A — region B's local reader |
| router-A `:3380` | reads and writes region A | the region with the blockchain nodes |
| router-B `:3381` | writes → A, reads → B | a secondary region |

The two generated configs differ by exactly one line:

```yaml
resp-cache:
  addresses:      ["127.0.0.1:63821"]   # writes — both routers
  read-addresses: ["127.0.0.1:63822"]   # router-B only: reads served locally
```

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_multiregion.sh --demo
```

```
[1] relay block 0x5 through router-A (region A, where the nodes are)
      sr:rel:f:ETH1:a706caf8…:5
[2] the infrastructure replicates it to region B
      sr:rel:f:ETH1:a706caf8…:5
[3] the SAME request through router-B — served locally, no node call
    Router-Provider-Address: Cached
    Router-Cache-Backend: 127.0.0.1:63822
[4] a DIFFERENT block (0x6) through router-B — writes go to region A
    new entry in region A (the WRITE endpoint):
      sr:rel:f:ETH1:7868f0c4…:6
    region B never received a write — it gets the entry by replication
```

Step 3 is the point of the feature: region B answered from its own replica without calling a
blockchain node, and the header names which node served it. Step 4 shows the other half —
writes are directed to the write endpoint even when the router reads elsewhere.

Two things to keep in mind: Redis's own replication stands in for the replicating
infrastructure a real deployment would use, and `read-addresses` selects an endpoint rather
than a replica role, so this lane uses `standalone` — the shape the feature is for. Under
`sentinel`/`cluster` the read client re-discovers and lands back on the master.

### 5. No RESP infrastructure

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_demo.sh --stop
scripts/pre_setups/cache/init_smartrouter_eth_sidecar_cache.sh
```

Router plus cache sidecar, no Redis and no `resp-cache:` block — today's deployment shape:

```
  cache backend          cache sidecar (cache-be)
  relay                  ok
  cache hits             1
  resp-cache metrics     none (backend never built)

  UC-5 PASS — current behavior preserved; existing deployments need no changes.
```

Relay by hand — call it twice, the second is served from the sidecar:

```bash
curl -s -X POST http://127.0.0.1:3360 -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x1",false],"id":1}'
```

The `smartrouter_resp_cache_*` series are *absent* rather than zero: they register only when a
RESP backend is constructed, so a deployment with no `resp-cache:` block is not running this
feature in a disabled state — it is on exactly the path it ran before.

### 6. Persistence across restarts

The cache lives outside the router, so restarting the router does not cost the cached data.

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_demo.sh --persistence
```

```
[1] cache block 0x8 through this router
    entry in redis                     sr:rel:f:ETH1:33a8a0bb…:8
    hits before restart                9

[2] restart the router (redis keeps running, untouched)
    hits after restart (fresh process) 0

[3] the FIRST request after the restart
    served by                          Cached — no upstream call
    hits now                           1

  PASS — a restarted router serves a warm cache; nothing was re-fetched.
```

The counter reading `0` immediately after the restart is what makes the next line meaningful:
a fresh process, and its very first request is already a hit. The in-memory sidecar comes back
empty and re-fetches every entry from the upstream nodes.

Redis-side durability across a *backend* restart (RDB/AOF, persistent volumes) is an
infrastructure choice and outside what the router controls.

### 7. Shared state across replicas

Two routers, one backend: what one caches, the other serves.

```bash
scripts/pre_setups/cache/init_smartrouter_eth_redis_demo.sh --shared-state
```

```
[1] starting a second router on :3365 against the SAME redis
    peer router                        UP on :3365
    peer cache hits (fresh)            0

[2] cache block 0x9 through router 1 (:3360) only
    entries in redis                   2

[3] the FIRST request for 0x9 on router 2 — which never saw it
    served by                          Cached — router 2 made no upstream call

  PASS — replicas share one cache; scaling out does not cost hit rate.
```

Router 2 never relayed that block, and answered without an upstream call. With the
per-process sidecar each replica keeps its own copy, so a request landing on a cold replica is
a miss — which is what makes horizontal scaling cost hit rate today.

Router 2 stays up on `:3365`; `--stop` removes both.

### Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| Lane refuses: "port(s) are held by process(es) it does not own" | Another stack holds them. The lane prints a ready-made override; nothing was killed. |
| `/metrics/overall-health` returns 503 right after boot | Fail-closed until the first relays health sweep. The lanes shorten the cadence to 15s; wait one cycle. |
| `--scan` shows only `sr:chaintip:ETH1` | A `latest` query was relayed — sub-second TTL. Use a finalized block. |
| `Router-Cache-Backend` missing | Either the response was not a cache hit (check `Router-Provider-Address`), or the router lacks `--debug-relays`. Call the endpoint twice. |
| Header names an unexpected backend | You are talking to a different lane's router — check the port (standalone `:3360`, sentinel `:3370`, multi-region `:3380`/`:3381`). |
| `resp_cache_connected` is 0 | Backend unreachable — the container may have been `docker stop`ped, which deletes it (`--rm`). Re-run the lane. |
| Relays fail or the smoke check fails | Public endpoint rate limits. Set `ETH_RPC_URL_1/2` and `ETH_WS_URL_1/2` to your own endpoints. |
| Startup fails: `tls.* options are set but tls.enabled is not true` | The `tls` block carries `ca-file`, `cert-file`, `key-file`, `server-name` or `insecure-skip-verify` while `enabled` is missing or written as anything but `true` (`false`, `0`, `null`, `""`). The router will not open a plaintext connection on a block that reads as encrypted, and a switch turned off by hand with the paths left in place is refused the same way. Set `enabled: true` (the files are then read and verified at startup), or drop the other `tls.*` keys: a bare `tls: {enabled: false}`, or no block at all, runs without TLS. |

Readiness timing note: `/metrics/overall-health` (and the container health that follows it)
starts **fail-closed** and turns 200 once at least one chain has verified a provider — at
endpoint-setup completion on a healthy boot. A 503 that persists means the health probe found no
upstream answering, and none has answered it with a result since; while unhealthy the router re-probes every `--relays-health-unhealthy-interval`
(default 15s), so recovery shows within seconds. The lanes also shorten `--relays-health-interval`
so the periodic backstop sweep runs often enough to watch.
