package specvalidate

import (
	"net/url"
	"regexp"
	"strings"
)

// A row's or shape's source (PRD §4.4; MAG-5848): the node software's official definition, on the
// router's allowlist of node-software and protocol-spec origins, pinned to a tag or commit; never one
// vendor's codes, wording or fields (rulebook R-0.2). The router checks what it can without a network:
// the origin and the pin. lava-specs CI fetches the source at that commit and asks for the evidence.

// SourceOrigins are the repositories a source may cite: each node software's own and each protocol's
// specification. Seeded with the origins the Step 1 rows cite (lava-specs ad845f2, MAG-5607); MAG-4898
// adds each node software it researches, in the router, so a release carries the list it validates.
// Blockfrost's API definition is Cardano's REST node software's (MAG-5345): its error bodies and the
// not-found reply the Cardano spec's row reads. polkadot-sdk is the Substrate node's, whose author RPC
// answers a JSON-RPC submit, and substrate-api-sidecar is the REST service in front of it, which wraps
// the same refusal in its own error body (MAG-4898): the rows the Polkadot Asset Hub spec reads.
// stellar-horizon is Stellar's REST node software: the problem body it answers a refused POST
// /transactions with, and the transaction's result code in it (MAG-6248). tezos-mirror is the tezos
// organisation's GitHub copy of Octez, which is developed on GitLab: the injection refusal the Tezos
// spec's row reads (MAG-6249). The mirror's tags are not Octez releases (v2222.2), so a source on it
// cites a commit (commitPinnedOrigins), the one GitLab tags octez-vX.Y: its reviewer checks that the
// commit is that release's. cardano-ledger holds Cardano's ledger rules: the Conway
// MEMPOOL rule's refusal of a transaction whose inputs are all spent, which the Cardano spec's write
// row reads in cardano-submit-api's error (MAG-6250).
//
// PRD revision 20 puts every node software's rows in the specs before `reads`, so their origins
// join here (MAG-6397): go-ethereum, bor, bsc, op-geth, Erigon and Nethermind, the EVM node
// software whose own words for the same refusal the geth-family rows read (MAG-5268); go-quai,
// Quai's node, which keeps geth's words for its pool's refusals, read by the QUAI spec's own rows,
// as QUAI does not import ETH1; java-tron, Tron's node, behind both its JSON-RPC and its HTTP API;
// avalanchego, whose P-Chain API the AVALANCHEP spec reads; lotus, Filecoin's node, whose Ethereum
// API the FVM spec reads; stellar-rpc, whose sendTransaction status the Stellar rows read;
// aptos-core, the Aptos node's REST API and its error codes; spring, the Antelope node software
// (nodeos) behind EOS's REST interface; and mx-chain-proxy-go, the MultiversX gateway, whose error
// body the MultiversX REST rows read.
//
// The update runs of MAG-5904 wrote rows for chains whose node software is not above, so their
// origins join here: flow-evm-gateway, Flow's EVM JSON-RPC server; snarkOS, Aleo's node, and
// snarkVM, the ledger and VM library it runs; lineth-monorepo, Linea's monorepo
// (Consensys/linea-monorepo before its rename); go-wemix, WEMIX's node; stacks-core, the Stacks
// node, and stacks-blockchain-api, Hiro's REST API in front of it; go-flare, Flare's avalanchego
// and coreth; and okx/reth and berachain/reth, the reth forks that X Layer's node
// (okx/xlayer-reth) and Berachain's (berachain/bera-reth) pin by commit, so a row reads the fork
// the chain runs, not upstream reth.
//
// mx-chain-go is MultiversX's node, the observers behind mx-chain-proxy-go. The gateway relays
// their own words when they refuse a transaction (insufficient funds, a nonce too low or too far
// ahead) or have no block for a lookup, so the MultiversX rows that read those cite the node
// (MAG-6397).
//
// The update runs of MAG-6709 wrote rows for chains whose node software is not above either, so
// their origins join here: reth itself, upstream's, which Plasma's nodes run (they report
// reth/v2.10.0, upstream's release; the PlasmaLaboratories fork has no such tag); nitro,
// Arbitrum's node, and OffchainLabs/go-ethereum, the geth it builds in as a submodule pinned by
// commit; celo-kona, which holds celo-reth, Celo's execution client; 0g-reth, 0G's EVM node
// (0gfoundation, formerly 0glabs); sonic, Sonic's node; XDPoSChain, XDC's; monero, Monero's
// (monerod); juno, Juno's node; wasmd, the CosmWasm module that Juno and Fetch.ai run; ibc-go,
// which moved from the cosmos organisation to lfdt-ibc (its Go module keeps the cosmos path);
// cosmos-sdk-account-blacklisting, the blacklist module that Fetch.ai's node (fetchd) requires;
// and solva-solutions/neutron, where Neutron's releases are cut since neutron-org/neutron was
// archived, with neutron-cosmos-sdk and neutron-wasmd, the cosmos-sdk and wasmd that its go.mod
// replaces upstream's with.
var SourceOrigins = []string{
	"github.com/0gfoundation/0g-reth",
	"github.com/0xPolygon/bor",
	"github.com/0xsoniclabs/sonic",
	"github.com/AntelopeIO/spring",
	"github.com/CosmWasm/wasmd",
	"github.com/CosmosContracts/juno",
	"github.com/IntersectMBO/cardano-ledger",
	"github.com/LFDT-Lineth/lineth-monorepo",
	"github.com/NethermindEth/nethermind",
	"github.com/OffchainLabs/go-ethereum",
	"github.com/OffchainLabs/nitro",
	"github.com/XRPLF/rippled",
	"github.com/XinFinOrg/XDPoSChain",
	"github.com/aleo-labs-protocol/snarkOS",
	"github.com/aleo-labs-protocol/snarkVM",
	"github.com/anza-xyz/agave",
	"github.com/aptos-labs/aptos-core",
	"github.com/ava-labs/avalanchego",
	"github.com/berachain/reth",
	"github.com/bitcoin/bitcoin",
	"github.com/blockfrost/openapi",
	"github.com/bnb-chain/bsc",
	"github.com/celo-org/celo-kona",
	"github.com/cometbft/cometbft",
	"github.com/cosmos/cosmos-sdk",
	"github.com/dominant-strategies/go-quai",
	"github.com/erigontech/erigon",
	"github.com/ethereum-optimism/op-geth",
	"github.com/ethereum/go-ethereum",
	"github.com/fetchai/cosmos-sdk-account-blacklisting",
	"github.com/filecoin-project/lotus",
	"github.com/flare-foundation/go-flare",
	"github.com/hirosystems/stacks-blockchain-api",
	"github.com/lfdt-ibc/ibc-go",
	"github.com/monero-project/monero",
	"github.com/multiversx/mx-chain-go",
	"github.com/multiversx/mx-chain-proxy-go",
	"github.com/near/nearcore",
	"github.com/okx/reth",
	"github.com/onflow/flow-evm-gateway",
	"github.com/paradigmxyz/reth",
	"github.com/paritytech/polkadot-sdk",
	"github.com/paritytech/substrate-api-sidecar",
	"github.com/solva-solutions/neutron",
	"github.com/solva-solutions/neutron-cosmos-sdk",
	"github.com/solva-solutions/neutron-wasmd",
	"github.com/stacks-network/stacks-core",
	"github.com/starkware-libs/starknet-specs",
	"github.com/stellar/stellar-horizon",
	"github.com/stellar/stellar-rpc",
	"github.com/tezos/tezos-mirror",
	"github.com/tronprotocol/java-tron",
	"github.com/wemixarchive/go-wemix",
}

var (
	// commitRef is a commit: 7 to 40 hexadecimal digits.
	commitRef = regexp.MustCompile(`^[0-9a-f]{7,40}$`)
	// versionRef is a release tag: a version number, with whatever the project puts around it
	// ("v28.1", "3.4.1", "v0.50.10", "agave-v2.1.0"). A branch (main, master, develop) has none.
	versionRef = regexp.MustCompile(`\d+\.\d+`)
	// sourceRefKinds are the GitHub path kinds that name a ref: a file, a folder or a raw file at it.
	sourceRefKinds = map[string]bool{"blob": true, "tree": true, "raw": true}
	// commitPinnedOrigins are the origins, lower case, whose tags can't pin a source, so a source on
	// one cites a commit. tezos-mirror is a test mirror whose tags include v2222.2, v1234.15 and
	// v10999.1 beside Octez's, and each of them would pass versionRef. OffchainLabs/go-ethereum is
	// nitro's submodule, pinned by commit: it has no tag for most nitro releases (v3.13.0), its
	// v3.5.5-rc.3 is not the commit nitro's v3.5.5-rc.3 takes, and its release branches
	// (v3.13.x-release) would pass versionRef. celo-kona's release tags hold a slash
	// (celo/reth-v1.0.11), so only their first segment, celo, would be read as the ref.
	commitPinnedOrigins = map[string]bool{
		"github.com/celo-org/celo-kona":       true,
		"github.com/offchainlabs/go-ethereum": true,
		"github.com/tezos/tezos-mirror":       true,
	}
)

// sourceProblem is why source is not a pinned definition on the allowlist, "" when it is.
func sourceProblem(source string) string {
	parsed, err := url.Parse(source)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return "a source is an https URL of the node software's definition"
	}
	segments := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	if len(segments) < 2 {
		return "a source names the repository it cites"
	}
	origin := strings.ToLower(parsed.Host + "/" + segments[0] + "/" + segments[1])
	allowed := false
	for _, candidate := range SourceOrigins {
		allowed = allowed || strings.ToLower(candidate) == origin
	}
	if !allowed {
		return origin + " is not on the router's allowlist of node-software and protocol-spec origins (specvalidate.SourceOrigins)"
	}
	if len(segments) < 4 || !sourceRefKinds[segments[2]] {
		return "a source cites a file or folder at a tag or commit (" + origin + "/blob/<tag>/…)"
	}
	ref := segments[3]
	if commitPinnedOrigins[origin] && !commitRef.MatchString(ref) {
		return ref + " is not a commit: a source on " + origin + " cites a commit, never a tag or branch"
	}
	if !commitRef.MatchString(ref) && !versionRef.MatchString(ref) {
		return ref + " is not a tag or commit: a source is pinned, never a branch"
	}
	return ""
}
