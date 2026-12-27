package common

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// ---------------------------------------------------------------------------
// Core types
// ---------------------------------------------------------------------------

// ErrorCategory — top-level grouping: internal (router-introduced) vs external (pass-through)
type ErrorCategory int

const (
	CategoryInternal ErrorCategory = iota // Errors introduced by the router — user would never see these without it
	CategoryExternal                      // Pass-through errors — user would get the same error talking to the node directly
)

func (c ErrorCategory) String() string {
	switch c {
	case CategoryInternal:
		return "internal"
	case CategoryExternal:
		return "external"
	default:
		return "unknown"
	}
}

// ErrorSubCategory — finer classification within each category.
// Subcategories carry behavioral implications that the consumer hot path
// branches on (retries, CU charging, caching).
type ErrorSubCategory int

const (
	SubCategoryNone              ErrorSubCategory = iota
	SubCategoryUnsupportedMethod                  // zero retries, zero CU, cached response, no provider scoring; no registered code carries it since MAG-2771
	SubCategoryRateLimit                          // rate-limit signal: endpoint is healthy but busy, apply backoff, do not mark unhealthy
	SubCategoryDataScope                          // endpoint does not hold the data: retry elsewhere may help, but it is not unhealthy
	SubCategoryNodeCapability                     // endpoint does not offer this capability: retry elsewhere may help, but it is not unhealthy
)

func (sc ErrorSubCategory) String() string {
	switch sc {
	case SubCategoryUnsupportedMethod:
		return "unsupported_method"
	case SubCategoryRateLimit:
		return "rate_limit"
	case SubCategoryDataScope:
		return "data_scope"
	case SubCategoryNodeCapability:
		return "node_capability"
	default:
		return "none"
	}
}

func (sc ErrorSubCategory) IsUnsupportedMethod() bool {
	return sc == SubCategoryUnsupportedMethod
}

// IsRateLimit reports whether this subcategory represents a "slow down"
// signal from the endpoint. Health-tracking callers should apply backoff
// but NOT mark the endpoint unhealthy — it's working, just busy.
func (sc ErrorSubCategory) IsRateLimit() bool {
	return sc == SubCategoryRateLimit
}

// IsDataScope reports whether this subcategory represents "the endpoint answered
// authoritatively that it does not hold the requested data" — pruned history, an
// object that was never created, a height outside its retained range.
//
// It is a third fault axis, independent of the other two, and it exists because
// neither of them can express this case:
//
//   - Retryable stays TRUE. A pruned node and an archive node genuinely disagree,
//     so another endpoint can still answer. Marking these non-retryable to keep
//     them out of the availability signal would buy the exemption by killing the
//     archive fallback.
//   - The endpoint is nonetheless HEALTHY. It did its job and reported the truth
//     about its own data scope, so charging it an availability failure demotes it
//     for the shape of the request rather than for anything it did wrong.
//
// Health-tracking callers should therefore keep retrying elsewhere but leave the
// endpoint's availability score untouched.
func (sc ErrorSubCategory) IsDataScope() bool {
	return sc == SubCategoryDataScope
}

// IsNodeCapability reports whether this subcategory represents "the endpoint answered
// authoritatively that it does not offer this capability" — a method, route, verb or credential
// this particular node will not serve (provider tier, policy, admin config, gateway). The codes
// are NODE_METHOD_NOT_SUPPORTED (2002), NODE_ACCESS_DENIED (2018) and, since MAG-2771,
// NODE_METHOD_NOT_FOUND (2001), NODE_UNIMPLEMENTED (2008), NODE_ENDPOINT_NOT_FOUND (2009),
// NODE_METHOD_NOT_ALLOWED (2010) and NODE_UNAUTHORIZED (2016).
//
// It is the same fault axis as IsDataScope, one level up: data scope is "I do not hold
// that", capability is "I do not serve that". Both mean the endpoint did its job and told
// us the truth about itself, and both keep Retryable TRUE so the request reaches a node
// that can serve it — the full-node-primary / archive-backup shape.
//
// Deliberately NOT SubCategoryUnsupportedMethod, even though the wording is close.
// ShouldRetryErrorWithContext hard-stops on that subcategory REGARDLESS of the Retryable
// flag, so reusing it would kill the retry this classification exists to allow. 2001 used to
// sit there on the reading that "method not found" means the method exists nowhere. On the
// wire it cannot be told apart from "not here" — one provider's plan switches off what its
// peer serves — so MAG-2771 moved it, and the other node refusals, to this axis.
//
// Health-tracking callers should therefore keep retrying elsewhere but leave the
// endpoint's availability score untouched.
func (sc ErrorSubCategory) IsNodeCapability() bool {
	return sc == SubCategoryNodeCapability
}

// EndpointAtFault reports whether this classification is POSITIVE evidence that the endpoint
// itself is broken or unable to serve — the one question the endpoint-health counter asks
// (FAILOVER-TASKS section 2, decision 4).
//
// It is deliberately NOT Retryable. Retryable answers "would asking someone else help", which is a
// routing question; this answers "is this endpoint at fault", which is a health question. They
// diverge in both directions: a data-scope or capability answer is retryable and blameless, while a
// caller-fault rejection is non-retryable and equally blameless.
//
// Absence of information is not fault. An unclassified error returns false, so an endpoint failing
// in a way the registry has never seen is demoted by QoS but never disabled by the counter. That is
// accepted: disabling a URL is a hard action and warrants evidence, and the fix per occurrence is
// one registry line — which TestFaultAxis_EveryRegisteredCodeIsAccountedFor forces to be a
// deliberate choice.
//
// Defined here rather than at the call sites so the endpoint counter, the relay result's
// IsNodeAtFault flag and anything added later cannot drift apart.
func (le *RouterError) EndpointAtFault() bool {
	if le == nil || le == RouterErrorUnknown {
		return false
	}
	// The four "not the endpoint's fault" axes: it answered truthfully about what it serves,
	// what it holds, or how busy it is.
	if le.SubCategory.IsUnsupportedMethod() || le.SubCategory.IsNodeCapability() ||
		le.SubCategory.IsDataScope() || le.SubCategory.IsRateLimit() {
		return false
	}
	if le.Category == CategoryInternal {
		return true // could not reach it, or the transport broke
	}
	// CategoryExternal + Retryable is the node saying it is broken or not ready (internal error,
	// bad gateway, syncing). Non-retryable external errors are the caller's fault.
	return le.Category == CategoryExternal && le.Retryable
}

// RouterError is the central error definition — a classification struct, not a Go error.
// It is metadata *about* an error, used for logging, metrics, and retry decisions.
// The original error always passes through unchanged to the user (transparent hop).
type RouterError struct {
	Code        uint32
	Name        string
	Category    ErrorCategory
	SubCategory ErrorSubCategory
	Description string
	Retryable   bool // retrying same relay with same params to a different provider has a chance of succeeding

	// MayHaveReachedNode reports that the failure does not prove the request stayed inside this
	// process. Connect-phase failures (refused, DNS, TLS, unreachable) do prove it; a deadline,
	// reset or EOF leaves the upstream possibly holding the request. Matters for writes, where a
	// transaction we cannot prove undelivered may already be broadcast.
	MayHaveReachedNode bool

	// WriteAnswerForwarded reports that a write copy's JSON-RPC reply under a status other than a
	// 2xx, 401, 402, 403 and 429 with this verdict is the node's answer, which goes back as it came
	// when no copy may have run (rpcsmartrouter's forwardsWriteAnswer, MAG-5232): the caller's
	// mistake, the node's word on a method, or the chain's own verdict. A verdict without it leaves
	// that copy one that may have run, a verdict added later included until it is flagged: a throttle, a
	// verdict that may have reached the node, EIP-1474's generic -32001 and -32002, what the registry
	// cannot read, and the transaction already known.
	WriteAnswerForwarded bool

	// RequestOrDataAnswer reports that the verdict is an answer about the request or the data it
	// names: a method or a feature the node does not serve, the request as sent, data the node does
	// not hold, a reply too large for the request, the chain's answer about a transaction or a call,
	// and the caller's mistake. A JSON-RPC 5xx whose body is released as such a verdict counts as the
	// same body inside a 2xx (rpcsmartrouter's servedAnswerInsideStatusError). A verdict
	// without it counts as before inside a 5xx, a verdict added later included until it is flagged:
	// the node's capacity or timeout, the node refusing the router, the node's own state, and a
	// verdict that cannot tell which it is. It is set where the verdict is registered, so a chain's
	// own verdict stays named by its family's table alone (TestFamilyOnlyVerdictsDeclareTheirClass).
	RequestOrDataAnswer bool

	// Class and Reason are a chain's own verdict's rulebook class and, on C3, its reason (PRD §2.3,
	// §4.1, §7 Step 1): set where the verdict is registered, on a verdict that one family's table
	// names and no other router code does, and the class this verdict's flags give (C2 not
	// retryable, C3 data scope, C5 the node at fault). A spec row naming the verdict gives exactly
	// these. Empty on a verdict the router itself relies on, which a row names without a class.
	// TestFamilyOnlyVerdictsDeclareTheirClass holds both to the router's code.
	Class  string
	Reason string

	// chainOwn marks a chain's own verdict, defined in its spec (ChainErrorPolicy, PRD §7 Step 1):
	// it has no code, so it is itself only under errors.Is, never UNKNOWN_ERROR (code 0) and never
	// another chain's own verdict.
	chainOwn bool
}

// ChainOwn reports whether the verdict is a chain's own, defined in its spec rather than the registry.
func (le *RouterError) ChainOwn() bool { return le != nil && le.chainOwn }

func (le *RouterError) String() string {
	return fmt.Sprintf("[%d] %s", le.Code, le.Name)
}

// Error implements the error interface so RouterError can be used directly as an error
// and checked with errors.Is().
func (le *RouterError) Error() string {
	return fmt.Sprintf("%s: %s", le.Name, le.Description)
}

// Is implements errors.Is matching by error code.
// This allows errors.Is(err, RouterErrorSomething) to work when err wraps a RouterError.
// A chain's own verdict has no code: it matches itself only (chainOwn).
func (le *RouterError) Is(target error) bool {
	if t, ok := target.(*RouterError); ok {
		if le.chainOwn || t.chainOwn {
			return le == t
		}
		return le.Code == t.Code
	}
	return false
}

// ABCICode returns the error code for gRPC wire protocol compatibility.
// This replaces the sdkerrors.ABCICode() method so RouterError can be used
// in status.Error(codes.Code(err.ABCICode()), ...) calls.
func (le *RouterError) ABCICode() uint32 {
	return le.Code
}

// IsRateLimited reports whether this classification represents a rate-limit
// signal from any layer (protocol, node, or node-specific limit exceeded).
// Driven by SubCategoryRateLimit rather than a hardcoded code comparison so
// new rate-limit codes only need to be tagged at registration time.
func (le *RouterError) IsRateLimited() bool {
	return le != nil && le.SubCategory.IsRateLimit()
}

// ---------------------------------------------------------------------------
// Chain families — grouping chains by their error system
// ---------------------------------------------------------------------------

type ChainFamily int

// ChainFamilyUnknown is a sentinel returned for chains with no chain family (GetChainFamily).
// Tier-2 lookups against this value intentionally miss so classification falls through
// to transport-scoped Tier-1 matchers instead of inheriting another family's semantics.
// The REST chain rows are the exception: a chain with no family reads every node software's
// (chainInterfaceErrorMappings), as every chain did before MAG-5253.
// Defined explicitly as -1 to avoid colliding with the iota-numbered real families below.
const ChainFamilyUnknown ChainFamily = -1

const (
	ChainFamilyEVM ChainFamily = iota
	ChainFamilySolana
	ChainFamilyBitcoin
	ChainFamilyCosmosSDK
	ChainFamilyStarknet
	ChainFamilyAptos
	ChainFamilyNEAR
	ChainFamilyXRP
	ChainFamilyStellar
	ChainFamilyTON
	ChainFamilyPolygonZkEVM
	ChainFamilyCardano
	ChainFamilyTron
	ChainFamilySui
	ChainFamilyTezos
	// Substrate: Polkadot, Kusama, their parachains and other chains built on the Substrate
	// framework, which answer the same JSON-RPC methods and Sidecar REST routes.
	ChainFamilySubstrate
	// One chain each: a root spec with its own node software and no rows yet. Each is its own
	// family so a row written for one never reaches another chain.
	ChainFamilyAleo
	ChainFamilyAlgorand
	ChainFamilyArweave
	ChainFamilyAvalancheP
	ChainFamilyCanton
	ChainFamilyCasper
	ChainFamilyConcordium
	ChainFamilyDecred
	ChainFamilyFuel
	ChainFamilyICP
	ChainFamilyION
	ChainFamilyIOTA
	ChainFamilyKaspa
	ChainFamilyMina
	ChainFamilyMonero
	ChainFamilyMoralis
	ChainFamilyMultiversX
	ChainFamilyQuai
	ChainFamilySia
	ChainFamilyStacks
	ChainFamilySubsquid
	ChainFamilyVeChain
)

func (cf ChainFamily) String() string {
	switch cf {
	case ChainFamilyUnknown:
		return "Unknown"
	case ChainFamilyEVM:
		return "EVM"
	case ChainFamilySolana:
		return "Solana"
	case ChainFamilyBitcoin:
		return "Bitcoin"
	case ChainFamilyCosmosSDK:
		return "CosmosSDK"
	case ChainFamilyStarknet:
		return "Starknet"
	case ChainFamilyAptos:
		return "Aptos"
	case ChainFamilyNEAR:
		return "NEAR"
	case ChainFamilyXRP:
		return "XRP"
	case ChainFamilyStellar:
		return "Stellar"
	case ChainFamilyTON:
		return "TON"
	case ChainFamilyPolygonZkEVM:
		return "PolygonZkEVM"
	case ChainFamilyCardano:
		return "Cardano"
	case ChainFamilyTron:
		return "Tron"
	case ChainFamilySui:
		return "Sui"
	case ChainFamilyTezos:
		return "Tezos"
	case ChainFamilySubstrate:
		return "Substrate"
	case ChainFamilyAleo:
		return "Aleo"
	case ChainFamilyAlgorand:
		return "Algorand"
	case ChainFamilyArweave:
		return "Arweave"
	case ChainFamilyAvalancheP:
		return "AvalancheP"
	case ChainFamilyCanton:
		return "Canton"
	case ChainFamilyCasper:
		return "Casper"
	case ChainFamilyConcordium:
		return "Concordium"
	case ChainFamilyDecred:
		return "Decred"
	case ChainFamilyFuel:
		return "Fuel"
	case ChainFamilyICP:
		return "ICP"
	case ChainFamilyION:
		return "ION"
	case ChainFamilyIOTA:
		return "IOTA"
	case ChainFamilyKaspa:
		return "Kaspa"
	case ChainFamilyMina:
		return "Mina"
	case ChainFamilyMonero:
		return "Monero"
	case ChainFamilyMoralis:
		return "Moralis"
	case ChainFamilyMultiversX:
		return "MultiversX"
	case ChainFamilyQuai:
		return "Quai"
	case ChainFamilySia:
		return "Sia"
	case ChainFamilyStacks:
		return "Stacks"
	case ChainFamilySubsquid:
		return "Subsquid"
	case ChainFamilyVeChain:
		return "VeChain"
	default:
		return fmt.Sprintf("ChainFamily(%d)", int(cf))
	}
}

// rootChainFamilies names the family of each spec that imports nothing, and so has no parent to
// take one from. Every other spec takes its family from its imports when the router loads its
// catalog (RegisterChainFamilies): HOD1 and AVALANCHEC import ETH1, so they are EVM; PEP imports
// DOGE, which imports BTC, so it is Bitcoin. A spec with imports is never listed here, so its family
// cannot disagree with them: AGR and MOVEMENT once sat here as EVM while importing Cosmos SDK and
// Aptos, and three hand-kept lists drifted from lava-specs (MAG-3077, Sui mainnet, MAG-5246).
// TestEveryLavaSpecHasAChainFamily holds lava-specs to both rules.
var rootChainFamilies = map[string]ChainFamily{
	// EVM — all jsonrpc chains with EVM execution semantics
	"ETH1": ChainFamilyEVM, "HYPERLIQUID": ChainFamilyEVM, "ETHBEACON": ChainFamilyEVM,

	// Solana
	"SOLANA": ChainFamilySolana,

	// Bitcoin/UTXO
	"BTC": ChainFamilyBitcoin,

	// Cosmos SDK — the base specs every Cosmos chain imports
	"IBC": ChainFamilyCosmosSDK, "TENDERMINT": ChainFamilyCosmosSDK, "ETHERMINT": ChainFamilyCosmosSDK,
	"COSMOSWASM": ChainFamilyCosmosSDK, "COSMOSSDK45DEP": ChainFamilyCosmosSDK,

	// Starknet — STRKS imports STRK, so it is Starknet through its import
	"STRK": ChainFamilyStarknet,

	// Aptos
	"APT1": ChainFamilyAptos,

	// Sui — shares Move heritage with Aptos but has a distinct JSON-RPC surface
	// and error taxonomy, so it gets its own family.
	"SUI": ChainFamilySui,

	// NEAR
	"NEAR": ChainFamilyNEAR,

	// XRP
	"XRP": ChainFamilyXRP,

	// Stellar
	"XLM": ChainFamilyStellar,

	// TON
	"TON": ChainFamilyTON,

	// Tron — REST-based with own error format (string enums like CONTRACT_EXE_ERROR)
	"TRX": ChainFamilyTron,

	// Cardano
	"CARDANO": ChainFamilyCardano,

	// Tezos — REST (Octez RPC)
	"TEZOS": ChainFamilyTezos,

	// Substrate — relay chains, asset hubs and parachains, each its own spec
	"POLKADOT": ChainFamilySubstrate, "POLKADOTASSETHUB": ChainFamilySubstrate,
	"KUSAMA": ChainFamilySubstrate, "KUSAMAASSETHUB": ChainFamilySubstrate,
	"POLYMESH": ChainFamilySubstrate, "ACA": ChainFamilySubstrate, "AVT": ChainFamilySubstrate,
	"BITTENSOR": ChainFamilySubstrate, "BSX": ChainFamilySubstrate, "ENJ": ChainFamilySubstrate,
	"ENJIN": ChainFamilySubstrate, "HYDRATION": ChainFamilySubstrate, "LIT": ChainFamilySubstrate,
	"TRAC": ChainFamilySubstrate, "XRT": ChainFamilySubstrate,

	// One chain each
	"ALEO": ChainFamilyAleo, "ALGORAND": ChainFamilyAlgorand, "ARWEAVE": ChainFamilyArweave,
	"CANTON": ChainFamilyCanton, "CASPER": ChainFamilyCasper, "CONCORDIUM": ChainFamilyConcordium,
	"DCR": ChainFamilyDecred, "FUELNETWORK": ChainFamilyFuel, "ICP": ChainFamilyICP,
	"ION": ChainFamilyION, "IOTA": ChainFamilyIOTA, "KASPA": ChainFamilyKaspa,
	"MINA": ChainFamilyMina, "MORALIS": ChainFamilyMoralis, "MULTIVERSX": ChainFamilyMultiversX,
	"QUAI": ChainFamilyQuai, "SC": ChainFamilySia, "SQDSUBGRAPH": ChainFamilySubsquid,
	"STACKS": ChainFamilyStacks, "VECHAIN": ChainFamilyVeChain,
	// The P-Chain's platform.* API; the EVM C-Chain is AVALANCHEC, which imports ETH1.
	"AVALANCHEP": ChainFamilyAvalancheP,
	// A chain's second REST service, each its own root spec: Algorand's indexer and the MultiversX API
	// service. Some of their routes are also the node's, the same verb on the same path, and nothing in
	// the router's key for a REST api names the service, so one entry would replace the other: neither
	// imports the node's spec. Each takes the node's family here.
	"ALGORANDIDX": ChainFamilyAlgorand, "MULTIVERSXAPI": ChainFamilyMultiversX,
	// monero.json imports nothing and monerod speaks JSON-RPC 2.0: not a Bitcoin Core derivative.
	"MONERO": ChainFamilyMonero,
}

// chainFamilies is the family of every chain id the router can classify: rootChainFamilies, plus
// every spec of each catalog the router has loaded. It is nil until the first catalog loads, and
// GetChainFamily reads rootChainFamilies until then.
//
// Thread safety: readers load the map without a lock on the classification path, so a published
// map is never written. RegisterChainFamilies builds a new map and swaps it in, and
// chainFamiliesWriteMu keeps two registrations from losing each other's chains.
var (
	chainFamilies        atomic.Pointer[map[string]ChainFamily]
	chainFamiliesWriteMu sync.Mutex
)

// RegisterChainFamilies gives every spec in specs its family, so a chain is classified by its
// family's rows from the moment its spec loads, with no list to update when lava-specs adds one. A
// spec in rootChainFamilies keeps that family. Any other takes the family of its first import that
// has one, following the imports' own imports: CANTO imports ETH1 first and is EVM, EVMOS imports
// COSMOSSDK50 first and is Cosmos SDK. A spec none of whose ancestors has a family is left out and
// reads as ChainFamilyUnknown, as an unlisted chain always has. The same catalog registered twice
// changes nothing, so every endpoint registers the catalog it loaded.
func RegisterChainFamilies(specs map[string]spectypes.Spec) {
	resolved := make(map[string]ChainFamily, len(specs))
	for index := range specs {
		if family, ok := resolveChainFamily(index, specs, map[string]bool{}); ok {
			resolved[index] = family
		}
	}

	chainFamiliesWriteMu.Lock()
	defer chainFamiliesWriteMu.Unlock()
	var families map[string]ChainFamily
	if registered := chainFamilies.Load(); registered != nil {
		families = maps.Clone(*registered)
	} else {
		families = maps.Clone(rootChainFamilies)
	}
	maps.Copy(families, resolved)
	chainFamilies.Store(&families)
}

// resolveChainFamily is index's family: its rootChainFamilies entry, else the family of the first of
// its imports that resolves to one. visiting holds the specs being followed, so an import loop, which
// spec expansion refuses anyway, ends here instead of recursing forever.
func resolveChainFamily(index string, specs map[string]spectypes.Spec, visiting map[string]bool) (ChainFamily, bool) {
	if family, ok := rootChainFamilies[index]; ok {
		return family, true
	}
	spec, ok := specs[index]
	if !ok || visiting[index] {
		return ChainFamilyUnknown, false
	}
	visiting[index] = true
	defer delete(visiting, index)
	for _, parent := range spec.Imports {
		if family, ok := resolveChainFamily(parent, specs, visiting); ok {
			return family, true
		}
	}
	return ChainFamilyUnknown, false
}

// GetChainFamily returns the chain family for a given chain ID.
// Returns ok=false for unknown chains; the caller is responsible for handling that case.
func GetChainFamily(chainID string) (ChainFamily, bool) {
	families := rootChainFamilies
	if registered := chainFamilies.Load(); registered != nil {
		families = *registered
	}
	family, ok := families[chainID]
	return family, ok
}

// GetChainFamilyOrDefault returns the chain family for a given chain ID,
// or ChainFamilyUnknown if the chain is not registered. Defaulting to a concrete
// family (e.g. EVM) would silently inherit that family's Tier-2 matchers for
// unregistered chains — the sentinel ensures Tier-2 lookups miss and classification
// falls back to transport-scoped Tier-1 matchers instead. On REST the sentinel reads every
// node software's REST chain rows first (chainInterfaceErrorMappings).
func GetChainFamilyOrDefault(chainID string) ChainFamily {
	if family, ok := GetChainFamily(chainID); ok {
		return family
	}
	return ChainFamilyUnknown
}

// ChainScope is what the classifier knows about the chain a reply came from (ClassifyErrorIn): its
// family, and whether it serves EVM JSON-RPC.
type ChainScope struct {
	// Family picks the chain rows read first, and the generic rows scoped to families (onlyOn).
	Family ChainFamily
	// ServesEVMJSONRPC picks the generic rows in the EVM node software's words (onlyWhereEVMJSONRPC).
	// It holds on a chain of the EVM or Quai family, and on any chain whose spec enables
	// eth_sendRawTransaction (RegisterEVMJSONRPCChain): such a chain's node writes those words,
	// whatever its family. Sei's node, on a chain of the Cosmos SDK family, answers a duplicate with
	// geth's -32000 "already known".
	ServesEVMJSONRPC bool
}

// FamilyScope is the scope of a chain known by its family alone: it serves EVM JSON-RPC when the
// family is EVM or Quai.
func FamilyScope(family ChainFamily) ChainScope {
	return ChainScope{Family: family, ServesEVMJSONRPC: family == ChainFamilyEVM || family == ChainFamilyQuai}
}

// ChainScopeOf is chainID's scope: its family, and whether it serves EVM JSON-RPC by its family or by
// its spec. A chain whose spec has not loaded is scoped by its family alone.
func ChainScopeOf(chainID string) ChainScope {
	scope := FamilyScope(GetChainFamilyOrDefault(chainID))
	if registered := evmJSONRPCChains.Load(); registered != nil && (*registered)[chainID] {
		scope.ServesEVMJSONRPC = true
	}
	return scope
}

// evmJSONRPCWriteMethod is the method whose place in a chain's spec says the chain serves EVM
// JSON-RPC.
const evmJSONRPCWriteMethod = "eth_sendRawTransaction"

// evmJSONRPCChains says, for each chain whose spec the router has loaded, whether that spec enables
// eth_sendRawTransaction. Readers load it without a lock on the classification path, as they do
// chainFamilies, so a published map is never written.
var (
	evmJSONRPCChains        atomic.Pointer[map[string]bool]
	evmJSONRPCChainsWriteMu sync.Mutex
)

// RegisterEVMJSONRPCChain records whether spec, expanded with its imports as the chain parser reads
// it, enables eth_sendRawTransaction in an enabled JSON-RPC collection. The router registers each
// spec it loads, so a chain that adds EVM JSON-RPC in lava-specs reads the EVM node software's rows
// from then on, with no list to update.
func RegisterEVMJSONRPCChain(spec spectypes.Spec) {
	serves := servesEVMJSONRPC(spec)

	evmJSONRPCChainsWriteMu.Lock()
	defer evmJSONRPCChainsWriteMu.Unlock()
	chains := map[string]bool{}
	if registered := evmJSONRPCChains.Load(); registered != nil {
		chains = maps.Clone(*registered)
	}
	chains[spec.Index] = serves
	evmJSONRPCChains.Store(&chains)
}

// servesEVMJSONRPC is whether spec enables eth_sendRawTransaction in an enabled JSON-RPC collection:
// what RegisterEVMJSONRPCChain records for the chain.
func servesEVMJSONRPC(spec spectypes.Spec) bool {
	for _, collection := range spec.ApiCollections {
		if !collection.Enabled || collection.CollectionData.ApiInterface != spectypes.APIInterfaceJsonRPC {
			continue
		}
		for _, api := range collection.Apis {
			if api.Enabled && api.Name == evmJSONRPCWriteMethod {
				return true
			}
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Transport types — determines which generic matchers to evaluate
// ---------------------------------------------------------------------------

type TransportType int

const (
	TransportJsonRPC TransportType = iota // EVM, Solana, Bitcoin, etc. (includes WebSocket subscriptions)
	TransportREST                         // Aptos, Stellar, some Cosmos endpoints
	TransportGRPC                         // Cosmos SDK chains
)

func (t TransportType) String() string {
	switch t {
	case TransportJsonRPC:
		return "JsonRPC"
	case TransportREST:
		return "REST"
	case TransportGRPC:
		return "gRPC"
	default:
		return fmt.Sprintf("TransportType(%d)", int(t))
	}
}

// ---------------------------------------------------------------------------
// Error Matchers
// ---------------------------------------------------------------------------

// ErrorMatcher classifies errors by matching error codes and/or messages.
type ErrorMatcher interface {
	Matches(errorCode int, errorMessage string) bool
}

// loweredMessageMatcher is an optional fast-path interface used by ClassifyError
// to avoid re-lowercasing the error message for every matcher. Matchers that do
// case-insensitive substring matching implement this; ClassifyError lowers the
// input message once per classification and feeds it here. Matchers that do not
// implement it continue to go through the standard Matches path.
type loweredMessageMatcher interface {
	matchesLowered(errorCode int, loweredMessage string) bool
}

// CodeEquals matches an exact error code (e.g., JSON-RPC -32601).
type codeEqualsMatcher struct {
	code int
}

func (m codeEqualsMatcher) Matches(errorCode int, _ string) bool {
	return errorCode == m.code
}

func CodeEquals(code int) ErrorMatcher {
	return codeEqualsMatcher{code: code}
}

// CodeInRange matches an error code from low to high, both included (e.g., any HTTP 5xx).
type codeInRangeMatcher struct {
	low, high int
}

func (m codeInRangeMatcher) Matches(errorCode int, _ string) bool {
	return errorCode >= m.low && errorCode <= m.high
}

func CodeInRange(low, high int) ErrorMatcher {
	return codeInRangeMatcher{low: low, high: high}
}

// MessageContains matches a case-insensitive substring in the error message.
type messageContainsMatcher struct {
	substring string // pre-lowercased at construction time
}

func (m messageContainsMatcher) Matches(_ int, errorMessage string) bool {
	return strings.Contains(strings.ToLower(errorMessage), m.substring)
}

// matchesLowered implements the loweredMessageMatcher fast path: the caller
// already lowered the message, so we skip the per-call strings.ToLower.
func (m messageContainsMatcher) matchesLowered(_ int, loweredMessage string) bool {
	return strings.Contains(loweredMessage, m.substring)
}

func MessageContains(substring string) ErrorMatcher {
	return messageContainsMatcher{substring: strings.ToLower(substring)}
}

// MessageRegex matches the error message against a regex pattern.
type messageRegexMatcher struct {
	re *regexp.Regexp
}

func (m messageRegexMatcher) Matches(_ int, errorMessage string) bool {
	return m.re.MatchString(errorMessage)
}

func MessageRegex(pattern string) ErrorMatcher {
	return messageRegexMatcher{re: regexp.MustCompile(pattern)}
}

// CodeAndMessage matches only when BOTH the error code and a case-insensitive
// message substring match. It exists for rows whose message alone is too broad to
// stand on its own: the Sidecar says "unable to retrieve header and parent" in a 500,
// but the same words under another status are not its, and on REST the raw response
// body is what reaches the matcher as the message (extractErrorMessage's fallback), so
// a bare substring row is matched against whatever the upstream happened to print.
type codeAndMessageMatcher struct {
	code      int
	substring string // pre-lowercased at construction time
}

func (m codeAndMessageMatcher) Matches(errorCode int, errorMessage string) bool {
	return errorCode == m.code && strings.Contains(strings.ToLower(errorMessage), m.substring)
}

// matchesLowered keeps this matcher on ClassifyError's fast path, so adding rows of
// this kind costs no extra strings.ToLower per classification.
func (m codeAndMessageMatcher) matchesLowered(errorCode int, loweredMessage string) bool {
	return errorCode == m.code && strings.Contains(loweredMessage, m.substring)
}

func CodeAndMessage(code int, substring string) ErrorMatcher {
	return codeAndMessageMatcher{code: code, substring: strings.ToLower(substring)}
}

// codeAndMessageRegex matches only when BOTH the error code and the regex on the message match: a
// node's own sentence (MessageRegex) that it writes under one status only, or a row in a node
// software's own shape, its code and a sentence that needs a pattern, such as geth's -32000 and an
// rlp error that names a transaction type (MAG-5268). Unlike CodeAndMessage, the match is
// case-sensitive, as MessageRegex's is: the pattern is matched against the message as the node wrote
// it. A row that must also take another casing says so in its pattern, with (?i).
type codeAndMessageRegexMatcher struct {
	code int
	re   *regexp.Regexp
}

func (m codeAndMessageRegexMatcher) Matches(errorCode int, errorMessage string) bool {
	return errorCode == m.code && m.re.MatchString(errorMessage)
}

func codeAndMessageRegex(code int, pattern string) ErrorMatcher {
	return codeAndMessageRegexMatcher{code: code, re: regexp.MustCompile(pattern)}
}

// HTTPStatusContains matches an HTTP status in an error message where the router wrote it, and
// nowhere else. A number inside the node's own text is not a status: a Cosmos log's "500uatom" or
// "channel-429", a sequence number or a height read as one blamed the endpoint or held every
// provider off (MAG-5324). Prefer structured status codes (CodeEquals) when the HTTP status is
// available as an int.
//
// The status must follow one of httpStatusLeads at the start of the message, and end at a character
// that is neither a letter nor a digit. A status anywhere else is not read, not even one in
// parentheses: a node's text can say "(HTTP 503)" as well, and read there it blamed the endpoint as
// "500uatom" did. The router writes one only in a refused WebSocket upgrade's text ("websocket: bad
// handshake (HTTP status 503)") and in the reasons it releases a session with ("upstream returned a
// node error (HTTP 503)"). The reasons reach only UsedProviders.RemoveUsed, which decides the same
// either way, and the upgrade's text only relay_end's record of a subscription attempt, which keeps
// a 429 by its "Too Many Requests" and records a refused 5xx as UNKNOWN_ERROR.
type httpStatusMatcher struct {
	status string
}

// httpStatusLeads are what the router writes right before a status at the start of a message,
// lowercase:
//   - "http " and "http status ": the prefix the JSON-RPC sender and ExtractNodeErrorDetails put on
//     the message of a non-2xx reply ("HTTP 503: …"), and routersession.HTTPStatusError's own text
//     ("HTTP 503 Service Unavailable");
//   - GRPCGatewayStatusText: grpc-go's status for a gateway's plain HTTP reply;
//   - StatusCodeError429's and StatusCodeError504's text, which RateLimited puts in front of the
//     error it types;
//   - nothing: the status line Go's HTTP client reads, as rpcclient.HTTPError prints it ("503
//     Service Unavailable: <body>").
var httpStatusLeads = []string{"http status ", "http ", GRPCGatewayStatusText + ": ", "disallowed status code error (", ""}

// grpcNodeErrorRecordLead opens the JSON the direct gRPC sender keeps as the reply to a node's status
// (routersession.GRPCNodeErrorResponse), lowercase. The results manager classifies that JSON as the
// reply's text, since a gRPC node error carries no message of its own. The status message follows
// it, so the leads above apply after it as they do at the start of the message the sender
// classifies: a gateway's HTTP 500 is read as a 500 in the record too, not only by the sender.
const grpcNodeErrorRecordLead = `{"error_message":"`

func (m httpStatusMatcher) Matches(errorCode int, errorMessage string) bool {
	return m.matchesLowered(errorCode, strings.ToLower(errorMessage))
}

func (m httpStatusMatcher) matchesLowered(_ int, loweredMessage string) bool {
	start := strings.TrimPrefix(loweredMessage, grpcNodeErrorRecordLead)
	for _, lead := range httpStatusLeads {
		if rest, ok := strings.CutPrefix(start, lead); ok && m.startsWithStatus(rest) {
			return true
		}
	}
	return false
}

// startsWithStatus reports whether text opens with the status as a whole word: "503", "503:" or
// "503 Service Unavailable", never "5030" or "500uatom".
func (m httpStatusMatcher) startsWithStatus(text string) bool {
	rest, ok := strings.CutPrefix(text, m.status)
	if !ok || rest == "" {
		return ok
	}
	c := rest[0]
	return !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z')
}

func HTTPStatusContains(status int) ErrorMatcher {
	return httpStatusMatcher{status: fmt.Sprintf("%d", status)}
}

// HTTPStatusInRange matches an HTTP status from low to high, both included, where the router wrote
// it, by HTTPStatusContains' rule: after one of httpStatusLeads at the start of the message, as a
// whole word. It is a row for every status of a class the rows above it do not name (MAG-5248 item
// 6: a JSON-RPC 4xx or 5xx that carries no JSON-RPC error a row reads is decided by its status).
type httpStatusRangeMatcher struct {
	low, high int
}

func (m httpStatusRangeMatcher) Matches(errorCode int, errorMessage string) bool {
	return m.matchesLowered(errorCode, strings.ToLower(errorMessage))
}

func (m httpStatusRangeMatcher) matchesLowered(_ int, loweredMessage string) bool {
	start := strings.TrimPrefix(loweredMessage, grpcNodeErrorRecordLead)
	for _, lead := range httpStatusLeads {
		rest, ok := strings.CutPrefix(start, lead)
		if !ok || len(rest) < 3 || !isASCIIDigits(rest[:3]) {
			continue
		}
		status, err := strconv.Atoi(rest[:3])
		if err != nil || status < m.low || status > m.high {
			continue
		}
		if len(rest) == 3 {
			return true
		}
		if c := rest[3]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z') {
			return true
		}
	}
	return false
}

// isASCIIDigits reports whether text is made of the digits 0 to 9 only.
func isASCIIDigits(text string) bool {
	for i := 0; i < len(text); i++ {
		if text[i] < '0' || text[i] > '9' {
			return false
		}
	}
	return true
}

// HTTPStatusInRange returns a matcher for an HTTP status from low to high, both included, where the
// router wrote the status at the start of the message (httpStatusRangeMatcher). It is the last row of
// a status table, for every status of a class the rows above it do not name.
func HTTPStatusInRange(low, high int) ErrorMatcher {
	return httpStatusRangeMatcher{low: low, high: high}
}

// GRPCCodeEquals matches a gRPC status code.
type grpcCodeMatcher struct {
	code uint32
}

func (m grpcCodeMatcher) Matches(errorCode int, _ string) bool {
	if errorCode < 0 || errorCode > math.MaxUint32 {
		return false
	}
	return uint32(errorCode) == m.code
}

func GRPCCodeEquals(code uint32) ErrorMatcher {
	return grpcCodeMatcher{code: code}
}

// GRPCGatewayStatusText is the text grpc-go writes into a status it made up itself, for a reply that
// was not gRPC at all: a gateway's plain HTTP error in front of the node (grpc-go
// internal/transport/http2_client.go, the branch for a non-gRPC reply). The code of such a status is
// grpc-go's reading of the HTTP status (a 400 becomes INTERNAL), not one the node sent. Lowercase.
const GRPCGatewayStatusText = "unexpected http status code received from server"

// GRPCRequestDecodeTexts are the texts a node's gRPC server writes into the INTERNAL it answers when
// it cannot decode the request message:
//   - grpc-go: "grpc: error unmarshalling request" up to v1.82 (server.go), and "grpc: failed to
//     unmarshal the received message" from v1.82 on (rpc_util.go, recv).
//   - tonic, the Rust server Sui and Concordium nodes run: prost's decode error, "failed to decode
//     Protobuf message: <reason>". Read from a Sui fullnode and a Concordium node on 19 Nov 2026,
//     for a cut-off field ("buffer underflow") and a wire type that does not exist ("invalid wire
//     type value: 7").
//
// The router's own gRPC client never decodes a reply (it carries the wire bytes), so on the direct
// relay path each text is the node's server refusing the request's bytes. Lowercase.
var GRPCRequestDecodeTexts = []string{
	"grpc: error unmarshalling request",
	"grpc: failed to unmarshal the received message",
	"failed to decode protobuf message",
}

// GRPCNodeCodeEquals matches a gRPC status code the node sent: GRPCCodeEquals, except for a status
// grpc-go made up from a gateway's HTTP reply (GRPCGatewayStatusText). No node answered that reply.
type grpcNodeCodeMatcher struct {
	code uint32
}

func (m grpcNodeCodeMatcher) Matches(errorCode int, errorMessage string) bool {
	return m.matchesLowered(errorCode, strings.ToLower(errorMessage))
}

func (m grpcNodeCodeMatcher) matchesLowered(errorCode int, loweredMessage string) bool {
	return grpcCodeMatcher(m).Matches(errorCode, "") && !strings.Contains(loweredMessage, GRPCGatewayStatusText)
}

func GRPCNodeCodeEquals(code uint32) ErrorMatcher {
	return grpcNodeCodeMatcher{code: code}
}

// ---------------------------------------------------------------------------
// Error mapping entry
// ---------------------------------------------------------------------------

type errorMapping struct {
	Matcher     ErrorMatcher
	RouterError *RouterError
}

// ---------------------------------------------------------------------------
// Reserved error codes
// ---------------------------------------------------------------------------

// RouterErrorUnknown is the fallback for unclassified errors.
// Category is External because unmatched errors are node pass-throughs.
//
// Retryable is intentionally TRUE: retrying unknowns is the deliberate
// fail-open policy. The rationale is that the registry cannot possibly
// enumerate every transient node/proxy error shape in the wild, so any
// unrecognised failure is *more likely* to be a one-off hiccup worth
// retrying on a different provider than a permanent condition. Failing
// closed (Retryable: false) would silently starve real transient errors
// — a brand-new 5xx variant from a CDN, an unrecognised proxy error
// body, etc. — the moment they started appearing in production.
//
// The retry amplification concern (a struggling provider repeatedly hit
// by retries) is handled independently:
//   - The relay retry limit caps per-request attempts (RelayRetryLimit).
//   - classifyEndpointHealth marks providers unhealthy on CategoryInternal
//     failures, which removes them from rotation.
//   - The relay-race design sends one attempt per provider per retry, not
//     a tight loop against a single struggling provider.
//
// If a new unknown-error class starts dominating smartrouter_errors_total in
// production, the right response is to add a matcher for it in
// error_classifier.go (demoting it from Unknown to a specific code with
// the appropriate Retryable flag), not to flip this default.
var RouterErrorUnknown = &RouterError{
	Code: 0, Name: "UNKNOWN_ERROR", Category: CategoryExternal,
	Description: "Unclassified error — no matcher matched", Retryable: true,
	// An error nobody matched proves nothing about whether the request left this process, and for
	// a write the unprovable direction is the safe one: "unclear" is recoverable, a false
	// "definitely failed" invites a resubmit of a transaction that may already be on chain.
	MayHaveReachedNode: true,
}

// ---------------------------------------------------------------------------
// Registry — unexported, access via lookup helpers
// ---------------------------------------------------------------------------

// INVARIANT: errorRegistry and errorRegistryName are populated exclusively at
// package-init time via registerError() calls from the var declarations in
// error_codes.go. After init, they are read-only — getRouterError() and
// getRouterErrorByName() access them without locking and rely on this invariant.
// Do NOT introduce runtime mutations without adding explicit synchronisation.
var (
	errorRegistry     = map[uint32]*RouterError{RouterErrorUnknown.Code: RouterErrorUnknown}
	errorRegistryName = map[string]*RouterError{RouterErrorUnknown.Name: RouterErrorUnknown}
)

func registerError(le *RouterError) *RouterError {
	// Code 0 is reserved for RouterErrorUnknown, which is wired into the registry
	// directly (not via registerError). Rejecting Code 0 here with an explicit
	// message avoids a confusing "duplicate error code: 0 (UNKNOWN_ERROR)" panic
	// when a new error is accidentally declared with Code: 0.
	if le.Code == 0 {
		panic(fmt.Sprintf("error code 0 is reserved for RouterErrorUnknown; %s must use a non-zero code", le.Name))
	}
	if existing, exists := errorRegistry[le.Code]; exists {
		panic(fmt.Sprintf("duplicate error code: %d — %s conflicts with existing %s", le.Code, le.Name, existing.Name))
	}
	if existing, exists := errorRegistryName[le.Name]; exists {
		panic(fmt.Sprintf("duplicate error name: %s — new code %d conflicts with existing code %d", le.Name, le.Code, existing.Code))
	}
	errorRegistry[le.Code] = le
	errorRegistryName[le.Name] = le
	return le
}

// RouterErrorByName is the registry's error of that name ("NODE_RATE_LIMITED"), which a spec row's
// `error` names (PRD §2.2; MAG-5597). ok is false for a name the registry does not have. Lock-free:
// the registry is read-only after package init (see the INVARIANT above).
func RouterErrorByName(name string) (*RouterError, bool) {
	routerError, ok := errorRegistryName[name]
	return routerError, ok
}

// RouterWrappedError wraps a RouterError with context, supporting errors.Is matching.
type RouterWrappedError struct {
	RouterErr *RouterError
	Context   string
	// cause is the error this classification was derived from, retained so sentinel
	// checks (errors.Is(err, context.Canceled), net.Error, syscall errnos) still work
	// on the far side of classification. Constructing with NewRouterError leaves it nil
	// and only the Context string survives — which is exactly how the relay-race
	// cancellation carve-out silently died (MAG-2648). Prefer NewRouterErrorWrapping
	// whenever the original error is in hand.
	cause error
	// bySender says RouterErr is the verdict a relay's sender gave the attempt's error
	// (NewSenderRouterErrorWrapping), which the attempt is recorded under (SenderRouterError).
	bySender bool
}

// Every method below guards e.RouterErr. The constructors always set it today, so these are
// latent — but a nil there fails in three different ways (Error panics inside a logging
// call, Is silently mismatches, As hands back a nil AND halts the walk), and this type's
// whole reason for existing is that a quietly unreachable resolution path is expensive.

func (e *RouterWrappedError) Error() string {
	if e == nil {
		return ""
	}
	if e.RouterErr == nil {
		return e.Context
	}
	if e.Context != "" {
		return fmt.Sprintf("%s: %s", e.Context, e.RouterErr.Description)
	}
	return e.RouterErr.Error()
}

func (e *RouterWrappedError) Is(target error) bool {
	if e == nil || e.RouterErr == nil {
		return false
	}
	if t, ok := target.(*RouterError); ok {
		return e.RouterErr.Is(t)
	}
	return false
}

// Unwrap returns the original cause when one was retained, else the classification.
//
// Returning e.RouterErr unconditionally was the MAG-2648 bug: the cause's sentinel
// (context.Canceled) became unreachable, so the relay-race carve-out could never fire.
//
// The multi-error form (Unwrap() []error) looks like the tidier fix and is NOT used
// here on purpose: errors.Unwrap — the singular one — is documented to return nil for
// multi-unwrap types, which would silently break every caller walking a chain with it,
// including the sentinel walker in utils/score/score_errors.go. Keeping the singular
// form preserves that traversal; the RouterErr branch it displaces stays reachable
// through Is and As below, so nothing loses a path.
func (e *RouterWrappedError) Unwrap() error {
	if e == nil {
		return nil
	}
	if e.cause != nil {
		return e.cause
	}
	if e.RouterErr == nil {
		// Returning a typed nil here would hand back a non-nil error interface holding a
		// nil *RouterError, and the next errors.Is would call RouterError.Is on a nil receiver.
		return nil
	}
	return e.RouterErr
}

// As keeps the *RouterError reachable via errors.As even when Unwrap yields the cause
// instead. Without this, retaining a cause would quietly remove a resolution path that
// worked before — the same species of silent reachability loss this fix exists to undo.
// Guarding on nil is load-bearing, not defensive noise: returning true with a nil
// *RouterError would both hand the caller a nil AND stop errors.As walking to a real one
// deeper in the chain — strictly worse than never matching.
func (e *RouterWrappedError) As(target any) bool {
	if e == nil || e.RouterErr == nil {
		return false
	}
	if t, ok := target.(**RouterError); ok {
		*t = e.RouterErr
		return true
	}
	return false
}

// NewRouterError creates an error that wraps a RouterError with optional context.
// Supports errors.Is(err, RouterErrorSomething) matching by code.
//
// This constructor keeps no cause, so sentinel checks against the underlying error
// will NOT match. Use NewRouterErrorWrapping when the original error is available.
func NewRouterError(routerErr *RouterError, context string) error {
	return &RouterWrappedError{RouterErr: routerErr, Context: context}
}

// NewRouterErrorWrapping is NewRouterError that retains the original error, so both
// errors.Is(err, RouterErrorSomething) and errors.Is(err, <sentinel of the cause>)
// resolve. The Context string is derived from the cause, preserving the message
// shape NewRouterError(classified, err.Error()) produced.
func NewRouterErrorWrapping(routerErr *RouterError, cause error) error {
	if cause == nil {
		return &RouterWrappedError{RouterErr: routerErr}
	}
	return &RouterWrappedError{RouterErr: routerErr, Context: cause.Error(), cause: cause}
}

// NewSenderRouterErrorWrapping is NewRouterErrorWrapping for a relay's sender: routerErr is the
// verdict the sender gave cause, the one that decides the attempt's retry, failover and client
// reply. A failed attempt is recorded under it (SenderRouterError), not under its error's text.
func NewSenderRouterErrorWrapping(routerErr *RouterError, cause error) error {
	wrapped, _ := NewRouterErrorWrapping(routerErr, cause).(*RouterWrappedError)
	wrapped.bySender = true
	return wrapped
}

// SenderRouterError is the verdict a relay's sender gave err (NewSenderRouterErrorWrapping), read
// from the first RouterWrappedError in err's chain, or nil when no sender gave it one.
func SenderRouterError(err error) *RouterError {
	var wrapped *RouterWrappedError
	if errors.As(err, &wrapped) && wrapped.bySender {
		return wrapped.RouterErr
	}
	return nil
}

// AsRouterError extracts the *RouterError from the first RouterWrappedError in err's chain, or
// returns nil if there is none. A bare *RouterError in the chain does not count.
func AsRouterError(err error) *RouterError {
	var wrapped *RouterWrappedError
	if errors.As(err, &wrapped) {
		return wrapped.RouterErr
	}
	return nil
}
