package specvalidate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

const pinnedSource = "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"

func findingsWithRule(findings []Finding, rule string) []Finding {
	var out []Finding
	for _, finding := range findings {
		if finding.Rule == rule {
			out = append(out, finding)
		}
	}
	return out
}

func rowsSection(rows ...string) string {
	return `{"schema_version": 1, "rows": [` + strings.Join(rows, ", ") + `]}`
}

// PRD §4.4: a row's or shape's source is the node software's definition, on the router's allowlist
// of origins, pinned to a tag or commit (MAG-5848).
func TestSourceMustBeAPinnedDefinitionOnTheAllowlist(t *testing.T) {
	for source, problem := range map[string]string{
		pinnedSource: "",
		"https://github.com/bitcoin/bitcoin/blob/v28.1/src/rpc/protocol.h#L41":                            "",
		"https://github.com/XRPLF/rippled/blob/3.4.1/src/libxrpl/protocol/TER.cpp":                        "",
		"https://github.com/cosmos/cosmos-sdk/tree/0123456789abcdef0123456789abcdef01234567/types/errors": "",
		"https://github.com/Anza-XYZ/Agave/blob/v2.1.0/x.rs":                                              "", // GitHub names are case-insensitive
		"https://github.com/blockfrost/openapi/blob/v0.1.93/src/responses/errors/404.yaml":                "",
		"https://github.com/blockfrost/openapi/tree/v0.1.93/src/responses/errors":                         "",
		"https://github.com/blockfrost/openapi/blob/master/src/responses/errors/404.yaml":                 "not a tag or commit",
		"https://blockfrost.dev/start-building/errors":                                                    "not on the router's allowlist",
		"https://github.com/paritytech/polkadot-sdk/blob/ab6dc25243abd566abec27f3024e80b104759edc/x.rs":   "",
		"https://github.com/paritytech/substrate-api-sidecar/tree/v20.14.1/src/services/transaction":      "",
		"https://github.com/paritytech/polkadot-sdk/blob/polkadot-v1.26.0/x.rs":                           "",                    // the version tag on the same commit as polkadot-stable2611
		"https://github.com/paritytech/polkadot-sdk/tree/polkadot-stable2506/substrate/client/rpc-api":    "not a tag or commit", // no version number in the name: cite its polkadot-vX.Y.Z tag or commit
		"https://github.com/paritytech/substrate-api-sidecar/tree/master/src/services/transaction":        "not a tag or commit",
		"https://github.com/IntersectMBO/cardano-ledger/blob/cardano-ledger-conway-1.20.0.0/x.hs":         "",
		"https://github.com/IntersectMBO/cardano-ledger/tree/master/eras/conway":                          "not a tag or commit",
		"https://github.com/stellar/stellar-horizon/blob/v30.0.1/internal/codes/main.go#L65-L66":          "",
		"https://github.com/stellar/stellar-horizon/tree/master/internal/codes":                           "not a tag or commit",
		"https://github.com/tezos/tezos-mirror/blob/39d08eeeb69828966bfa4eba86d7c9aa6bf759a6/src/x.ml":    "", // octez-v26.0's commit
		"https://github.com/tezos/tezos-mirror/blob/master/src/x.ml":                                      "is not a commit",
		"https://github.com/tezos/tezos-mirror/blob/v2222.2/src/x.ml":                                     "is not a commit",               // one of the test mirror's tags: a version number, no release
		"https://github.com/tezos/tezos-mirror/blob/octez-v26.0/src/x.ml":                                 "is not a commit",               // a release's tag, but the mirror's tags are not trusted: cite its commit
		"https://github.com/Tezos/Tezos-Mirror/blob/39d08ee/src/x.ml":                                     "",                              // a short commit, the origin in any case
		"https://gitlab.com/tezos/tezos/-/blob/octez-v26.0/src/x.ml":                                      "not on the router's allowlist", // Octez's own GitLab: cite the mirror
		"https://github.com/ethereum/go-ethereum/blob/v1.17.11/core/txpool/validation.go#L262":            "",
		"https://github.com/ethereum/go-ethereum/blob/8f1cb1550562e2066276b9b815af025758e03926/x.go":      "", // v1.17.11's commit
		"https://github.com/ethereum/go-ethereum/blob/master/core/txpool/validation.go":                   "not a tag or commit",
		"https://github.com/0xPolygon/bor/blob/v2.11.2/core/txpool/validation.go#L146":                    "",
		"https://github.com/maticnetwork/bor/blob/v2.11.2/core/txpool/validation.go":                      "not on the router's allowlist", // bor's former organisation: cite 0xPolygon
		"https://github.com/bnb-chain/bsc/blob/v1.8.2/core/txpool/validation.go":                          "",
		"https://github.com/ethereum-optimism/op-geth/blob/v1.101702.3/core/txpool/validation.go":         "",
		"https://github.com/erigontech/erigon/blob/v3.8.3/rpc/jsonrpc/send_transaction.go#L60":            "",
		"https://github.com/ledgerwatch/erigon/blob/v2.60.10/x.go":                                        "not on the router's allowlist", // Erigon's former organisation: cite erigontech
		"https://github.com/tronprotocol/java-tron/blob/GreatVoyage-v4.8.2.4/x.java":                      "",                              // java-tron's release tags carry the version
		"https://github.com/tronprotocol/java-tron/tree/develop/framework":                                "not a tag or commit",
		"https://github.com/ava-labs/avalanchego/blob/v1.15.3/vms/platformvm/service.go":                  "",
		"https://github.com/filecoin-project/lotus/blob/v1.39.1/api/api_errors.go#L22-L33":                "",
		"https://github.com/filecoin-project/lotus/blob/miner/v1.39.1/api/api_errors.go":                  "not a tag or commit", // the miner's tags hold a slash: cite the node's v1.39.1
		"https://github.com/stellar/stellar-rpc/blob/v30.0.1/x.go":                                        "",
		"https://github.com/stellar/soroban-rpc/blob/v21.0.0/x.go":                                        "not on the router's allowlist", // stellar-rpc's former name
		"https://github.com/aptos-labs/aptos-core/blob/aptos-node-v1.50.1/api/types/src/error.rs":         "",
		"https://github.com/AntelopeIO/spring/blob/v1.2.2/x.hpp":                                          "", // nodeos
		"https://github.com/multiversx/mx-chain-proxy-go/blob/v1.5.4/api/errors/errors.go":                "",
		"https://github.com/multiversx/mx-chain-go/blob/v2.1.11/process/dataValidators/txValidator.go":    "",                              // the node behind the gateway
		"https://github.com/ElrondNetwork/elrond-go/blob/v1.3.0/process/x.go":                             "not on the router's allowlist", // mx-chain-go's former name
		"https://github.com/multiversx/mx-chain-go/tree/master/process":                                   "not a tag or commit",
		"https://github.com/NethermindEth/nethermind/blob/1.37.2/src/Nethermind/x.cs":                     "", // Nethermind's tags carry no v
		"https://github.com/NethermindEth/nethermind/tree/master/src/Nethermind":                          "not a tag or commit",
		"https://github.com/dominant-strategies/go-quai/blob/v0.57.1/core/error.go#L95":                   "", // Quai's node, geth's words
		"https://github.com/onflow/flow-evm-gateway/blob/v1.5.8/storage/pebble/storage.go#L36-L48":        "", // Flow's EVM JSON-RPC server
		"https://github.com/aleo-labs-protocol/snarkOS/blob/v5.1.1/node/rest/src/routes.rs#L525":          "",
		"https://github.com/aleo-labs-protocol/snarkVM/blob/v5.1.0/ledger/src/get.rs#L245-L277":           "",
		"https://github.com/ProvableHQ/snarkOS/blob/v5.1.1/node/rest/src/routes.rs":                       "not on the router's allowlist", // snarkOS's former organisation
		"https://github.com/LFDT-Lineth/lineth-monorepo/blob/v4.0-rc17.0/x.kt":                            "",
		"https://github.com/Consensys/linea-monorepo/blob/v4.0-rc17.0/x.kt":                               "not on the router's allowlist", // the monorepo's former name
		"https://github.com/wemixarchive/go-wemix/blob/w0.11.0/core/types/transaction_signing.go#L34":     "",
		"https://github.com/stacks-network/stacks-core/blob/4.1.0/stackslib/src/x.rs":                     "",
		"https://github.com/blockstack/stacks-blockchain/blob/2.5.0.0.7/x.rs":                             "not on the router's allowlist", // stacks-core's former name
		"https://github.com/hirosystems/stacks-blockchain-api/blob/v9.10.2/src/errors.ts#L10-L40":         "",
		"https://github.com/flare-foundation/go-flare/blob/v1.15.1/avalanchego/x.go":                      "",
		"https://github.com/okx/reth/blob/f60420aaac6457295a38b66bd544bab28ab6ec5d/crates/x.rs":           "", // the commit okx/xlayer-reth pins
		"https://github.com/berachain/reth/blob/862aeff14861aaebd72c74602c9d85b32ff96d33/crates/x.rs":     "", // the commit berachain/bera-reth pins
		"https://github.com/monero-project/monero/blob/v0.18.5.5/src/rpc/core_rpc_server.cpp#L2637":       "",
		"https://github.com/XinFinOrg/XDPoSChain/blob/v2.7.1/core/txpool/txpool.go#L85":                   "",                              // XDC's node, a go-ethereum fork
		"https://github.com/0xsoniclabs/sonic/blob/v2.2.8/evmcore/tx_validation.go#L148-L154":             "",                              // Sonic's node
		"https://github.com/0gfoundation/0g-reth/blob/aristotle-v1.0.8/crates/x.rs":                       "",                              // 0G's EVM node: its mainnet tags carry the version
		"https://github.com/0glabs/0g-reth/blob/aristotle-v1.0.8/crates/x.rs":                             "not on the router's allowlist", // 0g-reth's former organisation
		"https://github.com/OffchainLabs/nitro/blob/v3.13.0/execution/gethexec/sequencer.go":              "",                              // Arbitrum's node
		"https://github.com/OffchainLabs/go-ethereum/blob/282af63b9086edbad2ec015ab27dfac48b1ac483/x.go":  "",                              // the go-ethereum submodule nitro v3.13.0 pins
		"https://github.com/OffchainLabs/go-ethereum/blob/v3.13.x-release/x.go":                           "is not a commit",               // the branch that commit is on: it moves
		"https://github.com/OffchainLabs/go-ethereum/blob/v3.5.5-rc.3/x.go":                               "is not a commit",               // not the commit nitro v3.5.5-rc.3 takes: cite the submodule's
		"https://github.com/celo-org/celo-kona/blob/f7ffac934cb9a40e767a8861cf990234d304a8f8/x.rs":        "",                              // celo-reth, Celo's execution client
		"https://github.com/celo-org/celo-kona/blob/celo/reth-v1.0.11/x.rs":                               "is not a commit",               // its release tags hold a slash: cite the release's commit
		"https://github.com/paradigmxyz/reth/blob/v2.10.0/crates/rpc/rpc-eth-types/src/error/mod.rs":      "",                              // upstream reth, which Plasma's nodes run
		"https://github.com/PlasmaLaboratories/reth/blob/v2.9.0.1/crates/x.rs":                            "not on the router's allowlist", // a fork Plasma's nodes don't run: cite upstream
		"https://github.com/CosmosContracts/juno/blob/v31.1.0/x/feemarket/types/errors.go#L8":             "",                              // Juno's node
		"https://github.com/CosmWasm/wasmd/blob/v0.61.15/x/wasm/types/errors.go#L16":                      "",                              // the CosmWasm module Juno and Fetch.ai run
		"https://github.com/fetchai/cosmos-sdk-account-blacklisting/blob/v0.1.0/x/blacklist/x.go":         "",                              // the module Fetch.ai's node requires
		"https://github.com/lfdt-ibc/ibc-go/blob/v10.6.0/modules/apps/transfer/keeper/relay.go":           "",                              // IBC's Go implementation
		"https://github.com/cosmos/ibc-go/blob/v10.6.0/modules/apps/transfer/keeper/relay.go":             "not on the router's allowlist", // ibc-go's former organisation: cite lfdt-ibc
		"https://github.com/solva-solutions/neutron/blob/v11.5.0/x/x.go":                                  "",                              // Neutron's node
		"https://github.com/neutron-org/neutron/blob/fe2818f988d66a80f75a28f89ed693730f6e3b6c/x/x.go":     "not on the router's allowlist", // archived: v11.5.0 is solva-solutions/neutron's
		"https://github.com/solva-solutions/neutron-cosmos-sdk/blob/v0.53.4-neutron/x.go":                 "",                              // the cosmos-sdk Neutron's go.mod replaces upstream's with
		"https://github.com/solva-solutions/neutron-wasmd/blob/v0.61.17-neutron/x.go":                     "",                              // and its wasmd
		"https://github.com/anza-xyz/agave/blob/master/rpc-client-api/src/custom_error.rs":                "not a tag or commit",
		"https://github.com/anza-xyz/agave/blob/main/x.rs":                                                "not a tag or commit",
		"https://github.com/anza-xyz/agave":                                                               "cites a file or folder at a tag or commit",
		"http://github.com/anza-xyz/agave/blob/v2.1.0/x.rs":                                               "an https URL",
		"https://docs.alchemy.com/reference/error-reference":                                              "not on the router's allowlist",
		"https://github.com/alchemyplatform/alchemy-sdk-js/blob/v3.0.0/src/errors.ts":                     "not on the router's allowlist",
		"s": "an https URL",
	} {
		got := sourceProblem(source)
		if problem == "" {
			require.Empty(t, got, source)
			continue
		}
		require.Contains(t, got, problem, source)
	}

	specs := catalog(t, chainSpec("BRANCH", "", rowsSection(
		`{"id": "solana.branch", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C2", "source": "https://github.com/anza-xyz/agave/blob/master/x.rs"}`)))
	result := Chain(specs, "BRANCH")
	require.Equal(t, ReasonRuleViolation, result.Reason)
	require.Equal(t, []string{"4.4/source"}, rules(result.Findings))

	shape := catalog(t, chainSpec("SHAPESOURCE", "", `{"schema_version": 1, "shapes": [
		{"id": "x.s", "interface": "jsonrpc", "code": "/error/code", "source": "https://example.com/vendor-docs"}]}`))
	require.Equal(t, []string{"4.4/source"}, rules(Chain(shape, "SHAPESOURCE").Findings), "a shape's source too")
}

// PRD §4.1: a gRPC shape names its methods, each one whose definition the router bundles; none is
// bundled until MAG-5128, so every gRPC shape fails today.
func TestAGRPCShapeNamesBundledMethodsOnly(t *testing.T) {
	require.Empty(t, common.BundledGRPCMethods(), "update this test when MAG-5128 bundles definitions")
	grpcParent := `{"index": "GRPCSERVED", "enabled": true,
		"api_collections": [{"enabled": true, "collection_data": {"api_interface": "grpc"}}]}`
	for name, shape := range map[string]string{
		"a method the router doesn't bundle": `{"id": "x.s", "interface": "grpc", "methods": ["cosmos.tx.v1beta1.Service/BroadcastTx"], "code": "/tx_response/code", "source": "` + pinnedSource + `"}`,
		"no method, so every one":            `{"id": "x.s", "interface": "grpc", "code": "/tx_response/code", "source": "` + pinnedSource + `"}`,
	} {
		specs := catalog(t, grpcParent, chainSpec("GRPCSHAPE", `"GRPCSERVED"`, `{"schema_version": 1, "shapes": [`+shape+`]}`))
		result := Chain(specs, "GRPCSHAPE")
		require.Equal(t, ReasonRuleViolation, result.Reason, name)
		require.Equal(t, []string{"4.1/shape_grpc_method"}, rules(result.Findings), name)
	}
}

// PRD §4.1: a migrated verdict is checked against the router's flags while the router carries it. A
// verdict whose flags give another class than it declares can't be named by any row.
func TestAMigratedVerdictIsCheckedAgainstTheRoutersFlags(t *testing.T) {
	real := routerErrorByName
	t.Cleanup(func() { routerErrorByName = real })
	broken := &common.RouterError{
		Name: "CHAIN_SOLANA_BROKEN_DECLARATION", Category: common.CategoryExternal, Retryable: true,
		SubCategory: common.SubCategoryDataScope, Class: spectypes.ErrorClassC2,
	}
	routerErrorByName = func(name string) (*common.RouterError, bool) {
		if name == broken.Name {
			return broken, true
		}
		return real(name)
	}
	specs := catalog(t, chainSpec("FLAGS", "", rowsSection(
		`{"id": "solana.broken", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_BROKEN_DECLARATION", "class": "C2", "source": "`+pinnedSource+`"}`)))
	result := Chain(specs, "FLAGS")
	require.Equal(t, ReasonRuleViolation, result.Reason)
	require.Equal(t, []string{"4.1/migrated_flags"}, rules(result.Findings))
	require.Contains(t, result.Findings[0].Detail, `give "C3"`)

	// Every verdict the router declares a class for passes against its own flags.
	for _, routerError := range common.RegisteredRouterErrors() {
		if routerError.Class == "" {
			continue
		}
		class, ok := common.ClassOfFlags(routerError)
		require.True(t, ok, routerError.Name)
		require.Equal(t, routerError.Class, class, routerError.Name)
	}
}

// PRD §4.4's write-safety replay: the router's evidence through a chain's effective rows as write
// copies, its write rows on. Each kind refuses a verdict it doesn't allow, and allows the ones it does.
func TestTheWriteSafetyReplayRefusesAVerdictTheEvidenceDoesntAllow(t *testing.T) {
	row := func(id, matcher, errorName, class, write string) string {
		fields := `"id": "` + id + `", "interface": "jsonrpc", ` + matcher + `, "error": "` + errorName + `", "write": "` + write + `", "source": "` + pinnedSource + `"`
		if class != "" {
			fields += `, "class": "` + class + `"`
		}
		return "{" + fields + "}"
	}
	for name, tc := range map[string]struct {
		index, row, evidence string
	}{
		"a duplicate row that reads a 429's body as the write landing": {
			"DUPBAD", row("evm.dup_bad", `"contains": "rate limit"`, "CHAIN_TX_ALREADY_KNOWN", "", "took_it"), "jsonrpc HTTP 429",
		},
		"a refusal on a slot-already-used answer": {
			"NONCEBAD", row("evm.nonce_bad", `"contains": "nonce too low"`, "CHAIN_SOLANA_NONCE_REFUSED", "C2", "refused_it"), "slot signature 0",
		},
		"a refusal on an already-known answer": {
			"ETH1", row("evm.known_bad", `"contains": "already known"`, "CHAIN_SOLANA_KNOWN_REFUSED", "C2", "refused_it"), "geth already known",
		},
		"the write landing on a rate limit inside a 2xx": {
			"QUOTABAD", row("evm.quota_bad", `"code": -32090`, "CHAIN_TX_ALREADY_KNOWN", "", "took_it"), "jsonrpc json-rpc -32090 too many requests",
		},
	} {
		specs := catalog(t, chainSpec(tc.index, "", rowsSection(tc.row)))
		result := Chain(specs, tc.index)
		require.Equal(t, ReasonRuleViolation, result.Reason, name)
		replayed := findingsWithRule(result.Findings, "4.4/write_safety")
		require.NotEmpty(t, replayed, "%s: %v", name, result.Findings)
		evidence := false
		for _, finding := range replayed {
			evidence = evidence || strings.Contains(finding.Detail, tc.evidence)
		}
		require.True(t, evidence, "%s: %v", name, replayed)
	}

	// Allowed: a quota row refuses a rate limit inside a 2xx; a row without write may have run on a
	// slot-already-used answer; a duplicate row on an already-known answer took it.
	specs := catalog(t, chainSpec("ETH1", "", rowsSection(
		row("evm.quota", `"contains": "rate limit"`, "NODE_SOLANA_QUOTA", "C4", "refused_it"),
		`{"id": "evm.nonce", "interface": "jsonrpc", "contains": "nonce too low", "error": "CHAIN_NONCE_TOO_LOW", "source": "`+pinnedSource+`"}`,
		row("evm.duplicate", `"contains": "already known"`, "CHAIN_TX_ALREADY_KNOWN", "", "took_it"),
	)))
	require.Empty(t, Chain(specs, "ETH1").Findings)
}

// The replay's finding is the spec whose row it is: its dependants fall back with it.
func TestAReplayFindingIsTheDeclaringSpecs(t *testing.T) {
	bad := `{"id": "evm.dup_bad", "interface": "jsonrpc", "contains": "rate limit", "error": "CHAIN_TX_ALREADY_KNOWN", "write": "took_it", "source": "` + pinnedSource + `"}`
	specs := catalog(t, chainSpec("PARENTBAD", "", rowsSection(bad)), chainSpec("KIDOFBAD", `"PARENTBAD"`, ""))
	require.Equal(t, ReasonRuleViolation, Chain(specs, "PARENTBAD").Reason)
	kid := Chain(specs, "KIDOFBAD")
	require.Equal(t, ReasonDependencyInvalid, kid.Reason)
	require.Equal(t, "PARENTBAD", kid.Findings[0].Spec)
}

// PRD §4.4, §8.1: a parent's row that decides a write copy's verdict reaches only the writes its own
// spec has, whose verdicts product approved. One reaching a write only a descendant has is refused
// there, until the descendant restates the row or disables it.
func TestAnInheritedWriteVerdictReachingADescendantsOwnWriteIsRefused(t *testing.T) {
	writeSpec := func(index, imports, apis, errors string) string {
		raw := `{"index": "` + index + `", "enabled": true, "imports": [` + imports + `],
			"api_collections": [{"enabled": true, "collection_data": {"api_interface": "jsonrpc", "type": "POST"}, "apis": [` + apis + `]}]`
		if errors != "" {
			raw += `, "errors": ` + errors
		}
		return raw + `}`
	}
	api := func(name string) string {
		return `{"name": "` + name + `", "enabled": true, "category": {"stateful": 1}}`
	}
	refusal := `{"id": "solana.refused", "interface": "jsonrpc", "scope": "write", "code": -32003, "error": "CHAIN_SOLANA_SIGNATURE_REFUSED", "class": "C2", "write": "refused_it", "source": "` + pinnedSource + `"}`
	parent := writeSpec("WPARENT", "", api("sendTransaction"), rowsSection(refusal))

	same := catalog(t, parent, writeSpec("WSAME", `"WPARENT"`, api("sendTransaction"), ""))
	require.Empty(t, Chain(same, "WSAME").Findings, "the parent's own write: approved with its row")

	specs := catalog(t, parent, writeSpec("WKID", `"WPARENT"`, api("sendBundle"), ""))
	result := Chain(specs, "WKID")
	require.Equal(t, ReasonRuleViolation, result.Reason)
	require.Equal(t, []string{"4.4/inherited_write"}, rules(result.Findings))
	require.Contains(t, result.Findings[0].Detail, "jsonrpc sendBundle")
	require.Empty(t, Chain(specs, "WPARENT").Findings, "the parent is fine in its own place")

	restated := catalog(t, parent, writeSpec("WKID", `"WPARENT"`, api("sendBundle"), rowsSection(refusal)))
	require.Empty(t, Chain(restated, "WKID").Findings, "restated in the child's own file, its own approval")

	scoped := strings.Replace(refusal, `"scope": "write",`, `"scope": "write", "methods": ["sendTransaction"],`, 1)
	narrow := catalog(t, writeSpec("WPARENT", "", api("sendTransaction"), rowsSection(scoped)), writeSpec("WKID", `"WPARENT"`, api("sendBundle"), ""))
	require.Empty(t, Chain(narrow, "WKID").Findings, "a row naming its own writes doesn't reach the child's")
}

// The replay reads a reply as the router does on the chain: a Cosmos SDK chain that serves EVM
// JSON-RPC (EVMOS, SEI, TSC) gets the EVM node software's words there (common.ChainScope), so the EVM
// already-known evidence replays through its jsonrpc rows as it does on ETH1. A row refusing an
// "already known" write fails there too; the same row on a Cosmos SDK chain without EVM JSON-RPC
// meets no EVM evidence.
func TestTheWriteSafetyReplayReadsEVMWordsOnAChainThatServesEVMJSONRPC(t *testing.T) {
	refusesKnown := rowsSection(`{"id": "evm.known_bad", "interface": "jsonrpc", "contains": "already known", "error": "CHAIN_COSMOS_KNOWN_REFUSED", "class": "C2", "write": "refused_it", "source": "` + pinnedSource + `"}`)
	cosmosChain := func(apis string) string {
		return `{"index": "EVMCOSMOS", "enabled": true, "imports": ["IBC"],
			"api_collections": [{"enabled": true, "collection_data": {"api_interface": "jsonrpc", "type": "POST"}, "apis": [` + apis + `]}],
			"errors": ` + refusesKnown + `}`
	}
	sendRaw := `{"name": "eth_sendRawTransaction", "enabled": true, "category": {"stateful": 1}}`

	evm := catalog(t, chainSpec("IBC", "", ""), cosmosChain(sendRaw))
	result := Chain(evm, "EVMCOSMOS")
	require.Equal(t, ReasonRuleViolation, result.Reason, "%v", result.Findings)
	replayed := findingsWithRule(result.Findings, "4.4/write_safety")
	require.NotEmpty(t, replayed)
	require.Contains(t, replayed[0].Detail, "geth already known")

	plain := catalog(t, chainSpec("IBC", "", ""), cosmosChain(`{"name": "abci_query", "enabled": true, "category": {"stateful": 0}}`))
	require.Empty(t, Chain(plain, "EVMCOSMOS").Findings, "no EVM JSON-RPC: no EVM evidence")
}
