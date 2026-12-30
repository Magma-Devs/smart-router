<div align="center">

<a href="https://github.com/Magma-Devs/smart-router" target="_blank" rel="noopener noreferrer">
  <img
    src="./docs/assets/banner.png"
    alt="Smart Router — the reliability and security layer for blockchain RPC"
    width="100%"
    style="cursor: pointer;"
  >
</a>

# Smart Router

[![Build and Test](https://github.com/Magma-Devs/smart-router/actions/workflows/smartrouter.yml/badge.svg?branch=main)](https://github.com/Magma-Devs/smart-router/actions/workflows/smartrouter.yml)
[![Release](https://img.shields.io/badge/release-v1.8.7-brightgreen)](https://github.com/Magma-Devs/smart-router/releases/latest)
[![Go](https://img.shields.io/badge/go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/license-source--available-orange.svg)](LICENSE.md)

</div>

The reliability and security layer for blockchain RPC. Smart Router monitors and orchestrates multiple RPC upstreams in real-time, providing failover, cross-validation, caching, observability & more — across EVM and non-EVM networks.

<div align="center">

[Docs](https://docs.magmadevs.com) · [Quick Start](#quick-start) · [How it works](#how-it-works) · [Supported Chains](#supported-chains) · [Releases](#releases) · [License](#license) · [Contributing](./CONTRIBUTING.md) · [Security](./SECURITY.md)

</div>

---

## What is Smart Router

RPC proxies have been built in-house thousands of times — along with the failover, caching, and monitoring that surround them. Smart Router is that layer as a standard, actively maintained component: a single endpoint in front of all your RPC upstreams. Instead of building and maintaining your own, you get:

- **Automatic failover** — retries a bad upstream on another, hedges slow ones in parallel, skips out-of-sync upstreams, and trips a circuit breaker when the pool is exhausted.
- **Data cross-validation** — fans a read out to several upstreams and returns only once a quorum agrees, stopping conflicting or malicious responses before they reach you.
- **Block-aware caching** — serves repeat reads without hitting an upstream and without serving stale data; shareable across replicas.
- **Transaction broadcasting** — sends writes (`eth_sendRawTransaction` and equivalents) to all eligible upstreams in parallel to raise success rate and speed.
- **Multi-chain, multi-protocol** — JSON-RPC, REST, gRPC, Tendermint RPC, and WebSocket across EVM chains, Solana, UTXO chains, Cosmos chains, and more; chains are defined by JSON specs.
- **Built-in observability** — Prometheus metrics, OpenTelemetry traces, structured logs, and a typed error taxonomy, with a companion [Smart Router Dashboard](https://github.com/Magma-Devs/smart-router-dashboard).

## Quick Start

The fastest way to start: install the binary, point it at a YAML config, run.

### Prerequisites

- [Go 1.27+](https://go.dev/dl/)

### Build & run

```bash
make install
smartrouter config/smartrouter_examples/smartrouter_eth.yml --use-static-spec specs/
```

After running, you get:

- An RPC endpoint per chain interface (ports from the YAML config; conventional default `:3360`).
- Prometheus metrics on `:7779` — see [docs/METRICS.md](docs/METRICS.md) for the full reference.
- A health endpoint at `/router/health`.
- Provider rotation, RPC-aware retry, response caching, and metrics — all driven by the YAML config.

### Config wizard

Don't want to hand-write the YAML? A Charm-based TUI builds a smartrouter config
and runs the local docker compose stack — from "which chains?" to a running,
health-verified router.

```bash
make wizard          # from the repo root (builds the router, then launches)
# or
cd tools/wizard && go run . --repo /path/to/smart-router
```

See [tools/wizard/README.md](tools/wizard/README.md) for the full walkthrough.

### Health check (`smartrouter health`)

A spec-driven, one-shot diagnostic that sends every configured node URL the relays its spec defines,
over that URL's own connection, then prints a single JSON report to stdout. It's **chain-agnostic** —
it relies entirely on the loaded specs, so any chain or interface with a spec works out of the box
with no per-chain code. Each node URL gets the standard latest-block call plus every verification the
spec declares for what that URL serves (the base collection and its `addons`/`extensions`). A
`ws(s)://` URL answers for the checks of a collection that subscribes.

```bash
# Probe every node-url under direct-rpc in a config file
smartrouter health config/smartrouter_examples/smartrouter_eth.yml --use-static-spec specs/

# Or probe an ad-hoc endpoint inline (node-url chain-id api-interface)
smartrouter health https://ethereum-rpc.publicnode.com ETH1 jsonrpc --use-static-spec specs/
```

The report is the only thing on **stdout** (all logs go to stderr), so it pipes cleanly into `jq`
or a downstream verifier:

```bash
smartrouter health smartrouter_eth.yml --use-static-spec specs/ 2>/dev/null | jq '.results[] | {name, url, ok, router}'
```

The document is a uniform envelope — consumers always `JSON.parse` stdout and read `.ok` / `.error` /
`.results`; **they never inspect the exit code**, which is `0` for any completed run (endpoint
failures are reported as data, not as a non-zero exit). Only a fatal setup error (bad config,
missing `--use-static-spec`) exits non-zero, and even then a JSON envelope with a populated `error`
is printed first.

```json
{
  "ok": false,
  "error": null,
  "results": [
    {
      "name": "eth-publicnode",
      "chainId": "ETH1",
      "apiInterface": "jsonrpc",
      "url": "https://ethereum-rpc.publicnode.com",
      "transport": "http",
      "addons": ["archive"],
      "extensions": ["archive"],
      "specValid": true,
      "latestBlock": 25374584,
      "ok": false,
      "verifications": [
        { "name": "chain-id", "addon": "", "extension": "",        "severity": "Fail", "ok": true },
        { "name": "pruning",  "addon": "", "extension": "archive", "severity": "PartialFail", "ok": false, "error": "block not found" }
      ],
      "router": { "verdict": "admitted", "refusedServices": ["archive"] }
    }
  ]
}
```

There is **one row per node URL**, and every field in it is that URL's own: its checks ran over its
own connection, and `latestBlock` is its own height — `0` when the spec gives it no height request,
`-1` when the request failed (`latestBlockError` says why). A row's `ok` is `true` only when the spec
loaded (`specValid`), the URL was reached, every add-on it names is one the spec defines, and every
verification passed, whatever its `severity`.
Top-level `ok` is the AND of all rows.

`router` is what a router started with the same flags does with that URL:

| `verdict` | Meaning |
| --- | --- |
| `admitted` | Served, minus any `refusedServices` — the add-ons and extensions whose own checks failed, or that the spec does not define. This includes a URL held out of rotation, served only as a route's last URL and never cached, with `reason` saying why: a check that decided nothing about the node (a 5xx, a timeout, a transport failure such as a refused connection, a body that is not the protocol's shape; the router runs the check again on the backoff and the URL enters rotation once it passes), or no definition of the method a check calls. A provider admitted only on held URLs counts as serving nothing: the router publishes it failing its verification and counts it out of the serving tier |
| `refused` | Dropped: it failed a `Fail` check decisively (a wrong value, a node that does not know the check's method, a refusal of the router's key: a basic check, or an add-on check the spec makes mandatory), or a gRPC URL could not be dialed. The provider serves from its other URLs |
| `excluded` | The whole provider is dropped: a path it serves has no URL left, or its node URLs are a list the router cannot serve from (`reason` says which) |
| `unknown` | The probe could not decide — its spec did not load, it timed out, or the URL's checks were only rate-limited |

`severity` is what a failure of that check costs: `Fail` takes the URL out, `PartialFail` only the
add-on or extension it covers, `Warning` nothing. A spec value that sets none takes the default for
where its check sits: `Fail` for a basic check, `PartialFail` for an add-on or extension check.

A failed `Warning` check fails the row but never the verdict: the router logs it and serves.

`checked_on` is set on a verification the URL was not asked itself: its `methods` list leaves out
the method the check calls (or the head read a check measures from), and another URL of the same
provider runs that check on the same path, so the URL takes that URL's result. It names that URL
as the logs do, `provider/fingerprint`. A result is taken only when that URL's node gave one (a
pass, a wrong value, or the node not knowing the method) and that URL did not fail its own
`chain-id`; otherwise the URL is asked the check itself, and the field is absent. A check of the
URL's own chain, such as `chain-id`, is always asked of the URL itself. It has `checked_on` only
when the URL's node does not know the check's method, which its list leaves out, and another URL of
the same provider passed the check: the URLs of one provider entry are one node. With no such URL,
the URL is refused: its chain cannot be verified. The field is absent when the URL was asked and
answered.

A name in a URL's `addons` that the spec does not define fails the row, with an `error` naming it,
but not the verdict: the router ignores the name and serves the rest, and the verdict lists it in
`refusedServices`, with `reason` saying it is not defined by the spec. Only a `standalone-addons` URL
that names no add-on the spec defines is refused, since it serves nothing.

When a URL's latest-block call fails, its row reports `latestBlock: -1` and the cause in
`latestBlockError`. Checks that measure a distance from the head are then reported failed with
`latest block unavailable` instead of being sent; every other check still runs, so the row still
shows what the node does answer.

| Flag | Default | Purpose |
| --- | --- | --- |
| `--use-static-spec` | (required) | Spec source(s) — file, directory, or remote URL (same paths as the main command) |
| `--github-token` / `--gitlab-token` | none | Token for a private spec repository |
| `--include-backup` | `false` | Also probe upstreams under `backup-direct-rpc` |
| `--timeout` | `30s` | Per-upstream budget for dialing and every relay; a slow or blocked node aborts instead of hanging, and an upstream that has not finished `5s` after it is reported as a timed-out row |
| `--concurrency` | `8` | How many upstreams are probed at once |
| `--skip-websocket-verification` | `false` | Only dial `ws(s)://` URLs, running no check over them (see note) |
| `--use-tls` / `--allow-insecure-connection` | `false` / `false` | Inline gRPC endpoints only; a config's node URLs carry their own `auth-config`. Unset, the dial tries plaintext first and upgrades to TLS when that fails |
| `--log-level` | `info` | Log verbosity (written to stderr) |

> **Websockets mirror the router's flag.** By default a `ws(s)://` URL runs, over the socket, every
> check of a collection that subscribes, as a router does without `--skip-websocket-verification`.
> With the flag the socket is only dialed, as it is by a router started with it. Run health with the
> same flag your routers run with, and `router` reads as theirs.

### Run with Docker Compose

No host Go toolchain needed — build and run the binary (plus an optional cache) in Docker:

```bash
docker compose -f docker/docker-compose.yml up --build
```

A single parameterized stack serves every example config (`SR_CONFIG=…`), with the cache added by layering an overlay compose file. See [`docs/LOCAL-COMPOSE.md`](docs/LOCAL-COMPOSE.md) for the full guide — config switching, the cache overlay, multi-chain examples, and logging/metrics.

#### With the monitoring dashboard

The **[Smart Router Dashboard](https://github.com/Magma-Devs/smart-router-dashboard)** is a
Prometheus-driven observability UI for the router (chain/upstream health,
RPS, latency, errors, a live request console, and more). It lives in its own
repo and ships a self-contained stack — router + Prometheus + dashboard — from
one command, so there's nothing to run from here.

```bash
git clone https://github.com/Magma-Devs/smart-router-dashboard
cd smart-router-dashboard
make up          # router + Prometheus + api (:8000) + web (:3000) + logs (Grafana :3001)
```

See the [dashboard README](https://github.com/Magma-Devs/smart-router-dashboard/blob/main/README.md)
for configuration (auth, the values file, logs profile, pointing it at an
existing router on `:7779`, etc.).

### Run on Kubernetes

Smart Router runs on Kubernetes, and Magma Devs supports Kubernetes deployments: [contact the team](https://magmadevs.com/contact) to run it on your cluster or for help with one. [`docs/KUBERNETES.md`](docs/KUBERNETES.md) lists the probes and flags a cluster needs.

## AI / Codex setup

Using Codex or another AI coding agent to run Smart Router locally?

See [AGENTS.md](./AGENTS.md).

### Configuration

Upstream endpoints are configured in a YAML file. See `config/smartrouter_examples/smartrouter_cosmos.yml` for an example targeting Cosmos Hub with two distinct public sources per interface (REST + gRPC + Tendermint RPC), and `config/smartrouter_examples/smartrouter_multichain_cross_validation.yml` for a multi-chain fleet with an active [cross-validation](docs/CROSS-VALIDATION.md) policy block. Every bundled example points at public RPC vendors (PublicNode and each chain's official/community endpoints) — no API key required.

Setup scripts are available in `scripts/pre_setups/`:

```bash
# Ethereum (JSON-RPC)
./scripts/pre_setups/init_smartrouter_eth.sh
```

## How it works

```
   Clients  (JSON-RPC, REST, gRPC, Tendermint RPC)
                            │
                            ▼
   ┌──────────────────────────────────────────────────────────┐
   │                     Smart Router                         │
   │                                                          │
   │   per-interface listener  ─▶  cache check  ─▶  hit? ──┐  │
   │                                       │ miss          │  │
   │                                       ▼               │  │
   │                              QoS-weighted upstream    │  │
   │                                   selection           │  │
   │                                       │               │  │
   │                                       ▼               │  │
   │                              relay + retry / failover │  │
   │                                       │               │  │
   │                                       ▼               │  │
   │   ◀─── response (+ metadata headers, metrics) ────────┘  │
   └────────────────────────────┬─────────────────────────────┘
                                │
                                ▼
            Statically-configured upstream RPC providers
              (PublicNode, Infura, Alchemy,
               self-hosted nodes, ...)
```

The hot path for a single request:

1. **Listen** — a per-interface listener (JSON-RPC, REST, gRPC, or Tendermint RPC) accepts the request and parses it into a normalised internal shape.
2. **Cache lookup** — for cacheable methods (historical block data, immutable receipts, etc.), the cache layer (`ecosystem/cache`) checks for a recent response. Hits return immediately. Methods the chain spec marks stateful (writes) and the node-bound family (filters, subscriptions, one node's keys, mempool and status; `protocol/rpcsmartrouter/node_bound_methods.go`) are never cached: their answers belong to the node that produced them. Nor is a JSON-RPC reply whose `result` is `null` or `[]` (or a batch with one), a GraphQL reply with an error or an empty root field, or the answer to a request pinned to a node with `router-select-provider` or `router-stickiness`, which reads the cache no more than it writes it: each is one node's view, not the chain's answer.
3. **Upstream selection** — on cache miss, the upstream optimiser (`protocol/provideroptimizer`) picks an upstream from the configured pool using QoS-weighted scoring. Healthy/fast upstreams are preferred; flaky ones get backed off automatically.
4. **Relay + failover** — the request is sent to the chosen upstream. On failure (timeout, malformed response, certain status codes), the retry state machine picks an alternate upstream and retries within a configurable budget.
5. **Response** — returned to the client with metadata headers (`Router-Version`, `Router-Provider-Address`, retry counts, etc.) annotating which upstream served the response. Prometheus metrics are emitted in parallel. The upstream's own response headers are not passed through: apart from the transport headers (`Content-Type`, `Content-Encoding`, and `Retry-After` with the upstream's `Date`, read for a 429's wait) and the headers the chain spec declares in the reply direction for the API interface (today the Cosmos block-height header and Aptos's eight ledger-state headers, pagination cursor included), every header the client sees is the router's. A REST reply whose upstream names no `Content-Type` is labelled by its body: `application/json` for any valid JSON value, `text/plain` for other text, `application/octet-stream` for bytes that are not UTF-8, and no type for an empty body.

**Cross-validation (optional).** For read methods that warrant extra assurance, the relay step can instead fan out to several upstreams in parallel and only return an answer once a quorum agree on an identical response — optionally requiring the quorum to span multiple distinct upstream groups (or each group to reach its own quorum). It defends against a single upstream returning a wrong-but-well-formed answer, and surfaces dissent via response headers and a bounded mismatch metric. See [`docs/CROSS-VALIDATION.md`](docs/CROSS-VALIDATION.md) for an operator setup guide with runnable example configs, or [`protocol/rpcsmartrouter/README.md`](protocol/rpcsmartrouter/README.md#cross-validation) for the full knob/header reference.

### What it's not

- **Not a load balancer.** Generic L4/L7 balancers don't speak RPC. They can't distinguish a transient timeout (retry against another upstream), "block not yet produced" (retrying anywhere won't help), and a malformed JSON-RPC envelope (return the error, don't retry). They can't cache by method+params, and they can't back off an upstream that's silently serving stale block data while still returning `200 OK`. Smart Router does all of these.
- **Not a node.** Smart Router doesn't sync chain state or hold a block tree. It forwards requests to upstreams (managed services or self-hosted nodes) configured statically via YAML and scores them on response quality. If every configured upstream goes dark, the router has nothing to fall back on — pair it with an upstream set wide enough to survive operator-level outages.

## Supported Chains

Smart Router ships with specs for **120+ chain networks** — EVM L1s and L2s, Cosmos SDK chains, non-EVM L1s (Solana, Sui, TON, Starknet, NEAR, Aptos, Move, …), Bitcoin-family chains, Ethereum Beacon, and more. The **Index** column is the value to reference in your YAML config or `--chain-id`.

<details>
<summary>Full list (click to expand)</summary>

| Chain | Index | Interfaces |
|-------|-------|------------|
| Agoric Mainnet | AGR | gRPC, REST, Tendermint RPC |
| Agoric Testnet | AGRT | gRPC, REST, Tendermint RPC |
| Aptos Mainnet | APT1 | REST |
| Arbitrum Mainnet | ARBITRUM | JSON-RPC |
| Arbitrum Nova Mainnet | ARBITRUMN | JSON-RPC |
| Arbitrum Sepolia Testnet | ARBITRUMS | JSON-RPC |
| Avalanche C Chain Mainnet | AVALANCHEC | JSON-RPC |
| Avalanche C Chain Testnet | AVALANCHECT | JSON-RPC |
| Avalanche Mainnet | AVAX | JSON-RPC |
| Avalanche P Chain Mainnet | AVALANCHEP | JSON-RPC |
| Avalanche P Chain Testnet | AVALANCHEPT | JSON-RPC |
| Avalanche Testnet | AVAXT | JSON-RPC |
| Axelar Mainnet | AXELAR | gRPC, REST, Tendermint RPC |
| Axelar Testnet | AXELART | gRPC, REST, Tendermint RPC |
| Base Mainnet | BASE | JSON-RPC |
| Base Sepolia Testnet | BASES | JSON-RPC |
| Berachain Bartio Testnet | BERAT2 | JSON-RPC |
| Berachain Mainnet | BERA | JSON-RPC |
| Bitcoin | BTC | JSON-RPC |
| Bitcoin Cash Mainnet | BCH | JSON-RPC |
| Bitcoin Cash Testnet | BCHT | JSON-RPC |
| Bitcoin Testnet | BTCT | JSON-RPC |
| Blast Mainnet | BLAST | JSON-RPC |
| Blast Sepolia Testnet | BLASTSP | JSON-RPC |
| BSC Mainnet | BSC | JSON-RPC |
| BSC Testnet | BSCT | JSON-RPC |
| Canto Mainnet | CANTO | gRPC, JSON-RPC, REST, Tendermint RPC |
| Cardano Mainnet | CARDANO | REST |
| Cardano Preprod Testnet | CARDANOT | REST |
| Casper Mainnet | CASPER | JSON-RPC |
| Casper Testnet | CASPERT | JSON-RPC |
| Celestia Arabica Testnet | CELESTIATA | gRPC, JSON-RPC, REST, Tendermint RPC |
| Celestia Mainnet | CELESTIA | gRPC, JSON-RPC, REST, Tendermint RPC |
| Celestia Mocha Testnet | CELESTIATM | gRPC, JSON-RPC, REST, Tendermint RPC |
| Celo Alfajores Testnet | ALFAJORES | JSON-RPC |
| Celo Mainnet | CELO | JSON-RPC |
| Cosmos Hub Mainnet | COSMOSHUB | gRPC, REST, Tendermint RPC |
| Cosmos Hub Testnet | COSMOSHUBT | gRPC, REST, Tendermint RPC |
| Dogecoin Mainnet | DOGE | JSON-RPC |
| Dogecoin Testnet | DOGET | JSON-RPC |
| Elys Testnet | ELYS | gRPC, REST, Tendermint RPC |
| Ethereum Beacon Mainnet | ETHBEACON | REST |
| Ethereum Mainnet | ETH1 | JSON-RPC |
| Ethereum Testnet Holesky | HOL1 | JSON-RPC |
| Ethereum Testnet Sepolia | SEP1 | JSON-RPC |
| Evmos Mainnet | EVMOS | gRPC, JSON-RPC, REST, Tendermint RPC |
| Evmos Testnet | EVMOST | gRPC, JSON-RPC, REST, Tendermint RPC |
| Fantom Mainnet | FTM250 | JSON-RPC |
| Fantom Testnet | FTM4002 | JSON-RPC |
| Filecoin Mainnet | FVM | JSON-RPC |
| Filecoin Testnet | FVMT | JSON-RPC |
| Fuel Network Graphql | FUELNETWORK | REST |
| Fuse Mainnet | FUSE | JSON-RPC |
| Fuse Testnet | SPARK | JSON-RPC |
| Hedera Mainnet | HEDERA | JSON-RPC |
| Hedera Testnet | HEDERAT | JSON-RPC |
| Hyperliquid Mainnet | HYPERLIQUID | JSON-RPC |
| Hyperliquid Testnet | HYPERLIQUIDT | JSON-RPC |
| Injective Mainnet | INJECTIVE | gRPC, REST, Tendermint RPC |
| Injective Testnet | INJECTIVET | gRPC, REST, Tendermint RPC |
| IOTA Mainnet | IOTA | JSON-RPC |
| IOTA Testnet | IOTAT | JSON-RPC |
| Juno Mainnet | JUN1 | gRPC, REST, Tendermint RPC |
| Juno Testnet | JUNT1 | gRPC, REST, Tendermint RPC |
| Kakarot Sepolia Testnet | KAKAROTT | JSON-RPC |
| Litecoin Mainnet | LTC | JSON-RPC |
| Litecoin Testnet | LTCT | JSON-RPC |
| Manta Pacific Mainnet | MANTAPACIFIC | JSON-RPC |
| Manta Pacific Testnet | MANTAPACIFICT | JSON-RPC |
| Mantle Mainnet | MANTLE | JSON-RPC |
| Monad Mainnet | MONAD | JSON-RPC |
| Monad Testnet | MONADT | JSON-RPC |
| Moralis Advanced API | MORALIS | REST |
| Movement Mainnet | MOVEMENT | REST |
| Movement Testnet Bardock | MOVEMENTT | REST |
| Namada SE Testnet | NAMTSE | Tendermint RPC |
| NEAR Mainnet | NEAR | JSON-RPC |
| NEAR Testnet | NEART | JSON-RPC |
| Optimism Mainnet | OPTM | JSON-RPC |
| Optimism Sepolia Testnet | OPTMS | JSON-RPC |
| Osmosis Mainnet | OSMOSIS | gRPC, REST, Tendermint RPC |
| Osmosis Testnet | OSMOSIST | gRPC, REST, Tendermint RPC |
| Polkadot Asset Hub Mainnet | POLKADOTASSETHUB | JSON-RPC |
| Polygon Amoy Testnet | POLYGONA | JSON-RPC |
| Polygon Mainnet | POLYGON | JSON-RPC |
| Ripple Mainnet | XRP | JSON-RPC |
| Ripple Testnet | XRPT | JSON-RPC |
| Scroll Mainnet | SCROLL | JSON-RPC |
| Scroll Sepolia Testnet | SCROLLS | JSON-RPC |
| Secret Mainnet | SECRET | gRPC, REST, Tendermint RPC |
| Secret Testnet | SECRETP | gRPC, REST, Tendermint RPC |
| Side Testnet | SIDET | gRPC, REST, Tendermint RPC |
| Solana Mainnet | SOLANA | JSON-RPC |
| Sonic Mainnet | SONIC | JSON-RPC |
| Sonic Testnet | SONICT | JSON-RPC |
| Stargaze Mainnet | STRGZ | gRPC, REST, Tendermint RPC |
| Stargaze Testnet | STRGZT | gRPC, REST, Tendermint RPC |
| Starknet Mainnet | STRK | JSON-RPC |
| Starknet Sepolia Testnet | STRKS | JSON-RPC |
| Stellar Mainnet | XLM | JSON-RPC, REST |
| Stellar Testnet | XLMT | JSON-RPC, REST |
| Stride Mainnet | STRIDE | gRPC, REST, Tendermint RPC |
| Stride Testnet | STRIDET | gRPC, REST, Tendermint RPC |
| Subsquid-Powered Subgraph | SQDSUBGRAPH | REST |
| Sui Testnet | SUIT | JSON-RPC |
| Tezos Mainnet | TEZOS | REST |
| Tezos Shadownet Testnet | TEZOST | REST |
| TON Mainnet | TON | REST |
| TON Testnet | TONT | REST |
| Tron Mainnet | TRX | REST |
| Tron Shasta Testnet | TRXT | REST |
| Union Testnet | UNIONT | gRPC, REST, Tendermint RPC |
| Westend Asset Hub Testnet | POLKADOTASSETHUBT | JSON-RPC |
| Worldchain Mainnet | WORLDCHAIN | JSON-RPC |
| Worldchain Sepolia Testnet | WORLDCHAINS | JSON-RPC |
| zkSync Era Mainnet | ZKSYNC | JSON-RPC |
| zkSync Era Sepolia Testnet | ZKSYNCSP | JSON-RPC |

</details>

## Development

### Build targets

```bash
make build          # Build smartrouter binary to build/
make install        # Install smartrouter to $GOPATH/bin
make snapshot       # Reproduce a release locally in dist/ (binaries + multi-arch Docker image)
make setup          # One-time: ensure docker buildx is configured (auto-run by `make snapshot`)
make test           # Run all tests
make test-short     # Run smart router tests only
make lint           # Run go vet
make tidy           # Run go mod tidy
make clean          # Remove build artifacts
```

`make build` and `make install` inject the same version metadata via ldflags that CI uses (`git describe` for `Version`, `git rev-parse HEAD` for `Commit`), so a local build on a given commit is byte-identical to CI's for that commit (under the same Go toolchain).

### Project structure

```
cmd/smartrouter/    — Standalone Smart Router binary
protocol/           — Core protocol implementation
  chainlib/         — Chain-specific parsers and proxies
  rpcsmartrouter/   — Smart router server and relay logic
  routersession/    — Session and connection management
  provideroptimizer/ — QoS-based upstream selection
  relaycore/        — Relay processing pipeline
  metrics/          — Prometheus metrics
types/              — Shared type definitions
specs/              — Chain specification JSON files
```

### Debug endpoints

When started with `--debug-address <addr>`, the router serves a small reset HTTP API for integration tests. It is **off by default**, and every build carries it, so pass the flag only where the test harness alone reaches the address (for example `--debug-address 127.0.0.1:9999`).

The reset tests rely on is **`POST /debug/reset-all`**, which drains the router's internal state stores (optimizer scores, Ristretto, seen-block caches, session-manager state, the in-flight merge's table) and — so a single call returns the router to a serving state after an all-providers-down stress burst — also **re-enables endpoint health and cold-rebuilds pairing**.

An endpoint that hits `MaxConsecutiveConnectionAttempts` consecutive connection failures is disabled (`Endpoint.Enabled=false`). Recovery follows a successful relay, the proactive health prober or a completed full verification pass; session rotation alone does not prove recovery. For an explicit test reset, `reset-all` re-enables endpoint health and re-admits demoted providers via a cold `rebuildPairingFromConfig` without re-probing.

For tests that only need the endpoint-health reset, **`POST /debug/reset-endpoint-health`** does exactly that and nothing else; its name mirrors `Endpoint.ResetHealth()` in the source. Response (any method other than `POST` returns 405):

```json
{"reset": true, "endpoints_reenabled": 3}
```

`/debug/reset-pairing` and `/debug/reset-scores` remain available for targeted cleanup.

For tests that only need a clean response cache, **`POST /debug/reset-cache`** runs `reset-all`'s cache flush, empties the in-flight merge's table, and does nothing else. It answers `{"reset": true, "cleared": ["cache-be"]}` after a flush, `"cleared": []` when there was nothing it could flush (no cache backend, a disconnected `--cache-be` pod, or a pod without the flush call), and 500 when the flush fails. What a flush empties, shared-state entries included, is in [docs/RESP-CACHE.md](docs/RESP-CACHE.md#flush-semantics).

Provider capability verification runs independently of session epochs. Boot verifies
once. With the defaults, each chain's first refresh starts 2–17 minutes later,
spread across a full 15-minute interval even when every router starts together.
Subsequent passes wait 15–17 minutes from completion. The interval is set by
`--verifications-interval` (default `15m`) and the additional jitter by
`--verifications-jitter` (default `2m`). The first refresh waits the smaller
of those durations plus an offset inside the interval. Zero jitter disables
all staggering and waits exactly the interval on every pass. Each router's random startup identifier and the chain key spread the checks even
when replicas have identical hostnames and configuration. A slow
pass never overlaps itself or triggers catch-up work.

The synchronized epoch boundary rotates session objects without probing upstreams
or resetting endpoint health. A completed full pass applies each verdict once;
providers it genuinely failed keep their disabled URLs, and providers it verified
can recover their health budget. The ordinary endpoint health prober and failing
checks' existing retry/backoff schedules continue independently. A held-off URL keeps its health while a sibling is verified. A check that started
before a URL was disabled cannot re-enable it. A recovered provider joins the
epoch its chain is serving, even when a wall-clock boundary has just passed.
An unchanged pairing keeps its session manager state. Context cancellation
or a concurrent manual pairing reset discards the pass's verdicts.

**`GET /debug/verification`** shows, per chain and configured provider, what it is failing (`scope`, `service`, `check`, `severity`, and `since`, the start `smartrouter_provider_verification_failed` publishes), whether it is in the pairing, and when each check it is failing is next retried (`retries`, one entry per check, earliest due first: `check`, `addon`, `extension`, or `wholePass` for a provider whose pass gave no verdicts to read, with `attempts`, `pendingSince` and `nextRetryAt`; a url that could not be dialed, or that a pass did not ask because it is held off after a rate limit, has the entry `check: connect`, and its retry dials that url alone), with the retry delays in force (MAG-3950). A test can shorten those with `--verification-retry-delay` and `--verification-retry-max-delay` instead of waiting 30s to 15m between retries. While a chain serves nothing (its serving tier reads 0), its entry also has `dark`, the cadence its providers out of the pairing, and those in it served only by urls held for checks that decided nothing (MAG-6424), are verified whole on (2s, doubling to 3m after each pass ends): `since` the chain went dark, the `passes` started since, `passInProgress`, and `nextPassAt` when none is (MAG-5728); `nextPassAt` can be past while each of those providers has its own retry in flight, and the pass starts once one ends. A dark pass counts as no attempt, so those providers' `nextRetryAt` does not move meanwhile, unless a rate limit kept the pass from answering, which pushes that provider's checks past the hold-off.

A retry entry also has `failedAs` when its check's failure was charged to another check's name than the one the retry re-runs: `latest-block`, for a check that measures from the node's head when the head read failed (MAG-5729). That is the `check` the failing list and `smartrouter_provider_verification_failed` give the failure when it is the one they publish. It describes the check, not the url: a url refused first under an earlier check (`chain-id`, say) is published under that check, and a url or provider still within its grace is not published yet. A head read a rate limit refused, or a check the deadline cut off, gives no `failedAs`: neither is published as a failure.

## Releases

Releases are cut by pushing a semver tag matching `vX.Y.Z` (pre-release suffixes like `v1.2.0-rc1` are allowed). The tag push triggers `.github/workflows/release.yml`, which builds the release artifacts.

```bash
git checkout main
git pull
git tag v1.2.0
git push origin v1.2.0
```

The release is created as a **draft**. After CI completes, open the [Releases page](https://github.com/Magma-Devs/smart-router/releases), find the draft, and click **Publish release** to make it visible. Whether the release is marked as a **pre-release** is derived from the tag suffix: `vX.Y.Z` is a final release, `vX.Y.Z-rc1` / `-beta.2` / etc. are pre-releases. The draft gate is deliberate; flip the `draft` flag in `.goreleaser.yaml` to automate.

The `:latest` Docker tag only moves on final releases — RC and beta tags publish their per-version images but do not overwrite `ghcr.io/magma-devs/smart-router:latest`.

To re-run the release for an existing tag, go to GitHub → Actions → **Publish Smart Router Release** → **Run workflow**, passing the tag name as `release_tag`.

### Artifacts

A release publishes:

- **Four statically-linked binaries** attached to the GitHub Release: `smartrouter-vX.Y.Z-{linux,darwin}-{amd64,arm64}`, plus a `sha256sum.txt` checksum file.
- **A multi-arch Docker image** at `ghcr.io/magma-devs/smart-router:vX.Y.Z` for `linux/amd64` and `linux/arm64`.

The standalone Linux binaries and the binaries inside the Docker image are produced by the same `go build` invocation — same toolchain, same flags, byte-identical. GoReleaser owns the entire release-time build via the `dockers_v2:` block in `.goreleaser.yaml`.

#### Docker image tags

| Tag                   | Source                 | Stability                                                                |
| --------------------- | ---------------------- | ------------------------------------------------------------------------ |
| `:vX.Y.Z`             | release tag            | immutable, byte-identical to the standalone binary at that version       |
| `:latest`             | release tag            | floating — points at the most recent **final** release (not RC/beta)     |
| `:main`               | push to `main` branch  | floating — most recent dev build from `main`, **not** a release artifact |
| `:<branch>-<version>` | push to other branches | per-branch build for testing                                             |

Customers should pin to `:vX.Y.Z`. `:latest` is for non-production "just give me the newest stable" use; `:main` is for previewing unreleased work from `main`.

The version string is injected at build time from the git tag — `smartrouter version` prints the tag verbatim, including the `v` prefix. Builds from non-tagged commits carry `git describe` output (e.g. `v1.2.0-3-gabc1234`), so a dev binary cannot masquerade as a release.

#### Identifying a build

`smartrouter version` prints two lines: the version, then `commit <sha>`. The router also logs both at startup (`smart-router Binary Version: ... commit ...`), so `kubectl logs` on a running pod names the build it is serving.

- A **release or CI build** carries the version and commit the `-ldflags -X` flags stamped in.
- A **plain `go build ./cmd/smartrouter` from a git checkout** carries no stamp, but the Go toolchain still records the checkout's revision in the binary. The router reads that record and reports it: the commit is the checkout's HEAD, the version is the toolchain-derived pseudo-version, `+dirty` when the tree had uncommitted changes. Read a pseudo-version as "after the nearest tag": `v1.6.8-0.20261108131709-22176166ebdc` is commit `22176166` somewhere after `v1.6.7`, not a 1.6.8 build.
- A build with **neither** (`-buildvcs=false`, or a source tree without `.git`, such as a Docker build context) reports `dev` / `commit none`. Nothing in such a binary says which commit it is; the only fix is to pass the `-X` flags at build time.
- A plain `go build` from a **`git worktree`** gets the record wrong or not at all. A worktree's `.git` is a file, and the toolchain only takes a `.git` directory for a checkout. Outside any other checkout, the binary gets no record and reports `dev` / `commit none`. Inside another checkout, such as `.claude/worktrees/<name>`, it gets the enclosing checkout's record and reports that checkout's commit, not the one it was built from. In a worktree, build with `make build`, which stamps the worktree's own commit with `-X`.

`go version -m <binary>` prints the same toolchain record (`vcs.revision`, `vcs.time`, `vcs.modified`) without running the binary. Searching the file for a bare 40-hex commit (`strings <binary> | grep -E '^[0-9a-f]{40}$'`) only finds an `-ldflags`-stamped commit, because the toolchain record stores the revision as `vcs.revision=<sha>`, not on a line of its own.

#### Pulling the image

Smart Router Docker images are published to GHCR:

```bash
docker pull ghcr.io/magma-devs/smart-router:vX.Y.Z
```

### Tag conventions

- Trigger pattern: `v[0-9]+.[0-9]+.[0-9]+*`. A tag like `1.2.0` (without the leading `v`) does _not_ fire the workflow.
- Follow [semver](https://semver.org/) `MAJOR.MINOR.PATCH`. For smart-router specifically:
  - **MAJOR** — breaking change to the wire surface customers integrate with: HTTP metadata headers (e.g. `Router-Version`, `Router-Provider-Address`), JSON-RPC envelope shape, removed/renamed CLI flags, removed/renamed config fields.
  - **MINOR** — new capabilities: additional supported chains in `specs/`, new CLI flags, new metrics, new config fields with safe defaults, new HTTP metadata headers.
  - **PATCH** — internal-only changes: bug fixes, performance improvements, refactors, dependency bumps, docs.

## Security

For vulnerability reporting, see [SECURITY.md](SECURITY.md). Do **not** open public issues for security concerns.

## License

Smart Router is **dual-licensed**. Noncommercial use is free under the [PolyForm Noncommercial License 1.0.0](LICENSE.md), including personal, educational, research, evaluation, development, and testing use. Commercial use requires a separate written Enterprise License from Magma Devs. See [LICENSING.md](LICENSING.md) for the dual-license summary and the full commercial terms.

Any commercial use, production use by or for a commercial entity, hosted/SaaS or managed-service use offered to customers or other third parties as part of a commercial product or service, resale, redistribution as part of a commercial offering, use as part of a paid product, or use of premium/enterprise features requires a separate written Enterprise License from Magma Devs. For Enterprise licensing, contact Magma Devs at [sales@magmadevs.com](mailto:sales@magmadevs.com).

**Enterprise** — production support, SLAs, and custom features beyond the open edition are available under that license. [Talk to us](https://magmadevs.com/contact).

## Community

- [Issues](https://github.com/Magma-Devs/smart-router/issues)
