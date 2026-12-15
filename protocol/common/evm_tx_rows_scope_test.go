package common

import (
	"testing"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/assert"
)

// evmTxRowReply is a reply in the EVM node software's words that one of the generic transaction rows
// reads, as the node writes it.
type evmTxRowReply struct {
	name    string
	message string
	want    *RouterError
}

// evmTxRowReplies has one reply for each generic transaction row scoped to the chains that serve EVM
// JSON-RPC (MAG-5854): geth's, Erigon's and Nethermind's wordings.
var evmTxRowReplies = []evmTxRowReply{
	{"geth nonce too low", "nonce too low: next nonce 7, tx nonce 5", RouterErrorChainNonceTooLow},
	{"Nethermind nonce is too low", "nonce is too low", RouterErrorChainNonceTooLow},
	{"geth nonce too high", "nonce too high: tx nonce 9, gapped nonce 7", RouterErrorChainNonceTooHigh},
	{"Nethermind nonce is too high", "nonce is too high", RouterErrorChainNonceTooHigh},
	{"Nethermind InsufficientFunds", "InsufficientFunds, Account balance: 0, cumulative cost: 21000", RouterErrorChainInsufficientFunds},
	{"Nethermind insufficient MaxFeePerGas", "insufficient MaxFeePerGas for sender balance", RouterErrorChainInsufficientFunds},
	{"Nethermind insufficient sender balance", "insufficient sender balance", RouterErrorChainInsufficientFunds},
	{"geth intrinsic gas too low", "intrinsic gas too low: gas 1000, minimum needed 21000", RouterErrorChainGasTooLow},
	{"Erigon IntrinsicGas", "IntrinsicGas: have 1000, want 21000", RouterErrorChainGasTooLow},
	{"Nethermind gas limit below intrinsic gas", "gas limit below intrinsic gas", RouterErrorChainGasTooLow},
	{"geth exceeds block gas limit", "exceeds block gas limit", RouterErrorChainGasLimitExceeded},
	{"geth replacement underpriced", "replacement transaction underpriced", RouterErrorChainTxReplacementUnderpriced},
	{"Erigon could not replace existing tx", "could not replace existing tx", RouterErrorChainTxReplacementUnderpriced},
	{"geth transaction underpriced", "transaction underpriced: tip needed 1000000000, tip permitted 1", RouterErrorChainTxUnderpriced},
	{"Erigon underpriced", "underpriced", RouterErrorChainTxUnderpriced},
	{"Erigon fee too low", "fee too low", RouterErrorChainTxUnderpriced},
	{"geth txpool is full", "txpool is full", RouterErrorChainMempoolFull},
	{"geth max fee below base fee", "max fee per gas less than block base fee: address 0x1111111111111111111111111111111111111111, maxFeePerGas: 1, baseFee: 7", RouterErrorChainMaxFeeBelowBase},
}

// TestEVMTransactionRowsAreReadWhereTheChainServesEVMJSONRPC_MAG5854: the generic rows in the EVM node
// software's transaction words are read on a chain that serves EVM JSON-RPC (rulebook R-0.2): one of
// the EVM or Quai family, or one of any family whose spec enables eth_sendRawTransaction (Sei and
// Evmos on the Cosmos SDK, the Substrate chains with an EVM, a chain no family covers). On any other
// chain no row reads these words: the reply is unknown under a 2xx, retried and not blamed, and read
// by its status under any other. Read on every chain, each was the EVM verdict, which ends the
// request on the first node: a read whose error happened to carry the words was never asked again.
func TestEVMTransactionRowsAreReadWhereTheChainServesEVMJSONRPC_MAG5854(t *testing.T) {
	servesEVMJSONRPC := []ChainScope{
		FamilyScope(ChainFamilyEVM),
		FamilyScope(ChainFamilyQuai),
		{Family: ChainFamilyCosmosSDK, ServesEVMJSONRPC: true},
		{Family: ChainFamilySubstrate, ServesEVMJSONRPC: true},
		{Family: ChainFamilyVeChain, ServesEVMJSONRPC: true},
		{Family: ChainFamilyUnknown, ServesEVMJSONRPC: true},
	}
	elsewhere := []ChainFamily{
		ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyCosmosSDK, ChainFamilyStarknet, ChainFamilyNEAR,
		ChainFamilyXRP, ChainFamilyStellar, ChainFamilySubstrate, ChainFamilyTron, ChainFamilySui,
		ChainFamilyAvalancheP, ChainFamilyCasper, ChainFamilyDecred, ChainFamilyIOTA, ChainFamilyMonero,
		ChainFamilyUnknown,
	}
	for _, tc := range evmTxRowReplies {
		for _, scope := range servesEVMJSONRPC {
			assert.Same(t, tc.want, ClassifyErrorIn(nil, scope, TransportJsonRPC, 0, tc.message), "%s on %+v", tc.name, scope)
			assert.Same(t, tc.want, ClassifyErrorIn(nil, scope, TransportJsonRPC, -32000, tc.message), "%s under -32000 on %+v", tc.name, scope)
		}
		for _, family := range elsewhere {
			assert.Same(t, RouterErrorUnknown, ClassifyError(nil, family, TransportJsonRPC, 0, tc.message), "%s on %s", tc.name, family)
			assert.Same(t, RouterErrorUnknown, ClassifyError(nil, family, TransportJsonRPC, -32000, tc.message), "%s under -32000 on %s", tc.name, family)
			assert.Same(t, ClassifyError(nil, family, TransportJsonRPC, 503, "HTTP 503: "), ClassifyError(nil, family, TransportJsonRPC, 503, "HTTP 503: "+tc.message),
				"%s under a 503 on %s: the status decides", tc.name, family)
		}
	}
	// Where the rows are read they keep their place: a revert is still read first.
	assert.Same(t, RouterErrorChainExecutionReverted, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 3, "execution reverted: nonce too low"))
	// The REST and gRPC tables never had these rows.
	assert.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyEVM, TransportGRPC, 0, "nonce too low"))
}

// Every generic JSON-RPC row that gives one of the verdicts above for words anywhere in a message is
// scoped to the chains that serve EVM JSON-RPC, but "insufficient funds". A row in another node
// software's own shape (CometBFT's anchored mempool row) is that software's, and stays.
func TestEVMTransactionRowsAreAllScoped_MAG5854(t *testing.T) {
	verdicts := map[*RouterError]bool{}
	for _, tc := range evmTxRowReplies {
		verdicts[tc.want] = true
	}
	words := 0
	for _, mapping := range genericErrorMappings[TransportJsonRPC] {
		if !verdicts[mapping.RouterError] {
			continue
		}
		if scoped, ok := mapping.Matcher.(evmJSONRPCScopedMatcher); ok {
			if _, anywhere := scoped.ErrorMatcher.(messageContainsMatcher); anywhere {
				words++
			}
			continue
		}
		if _, anywhere := mapping.Matcher.(messageContainsMatcher); anywhere {
			assert.Equal(t, MessageContains("insufficient funds"), mapping.Matcher,
				"%s: only the \"insufficient funds\" row is read on every chain", mapping.RouterError.Name)
		}
	}
	assert.Equal(t, len(evmTxRowReplies), words, "one reply above for each scoped row")
}

// TestInsufficientFundsIsReadOnEveryChain_MAG5854: "insufficient funds" is not the EVM node software's
// words alone, so its row stays generic: the Cosmos SDK writes it (x/bank's ErrInsufficientFunds, in
// a failed abci_query's log, such as a simulation's), bitcoind's wallet calls do (-4 "Insufficient
// funds" from fundrawtransaction), and Solana's own sentences carry it, which a batch reads without
// the -32002 that decides them alone.
func TestInsufficientFundsIsReadOnEveryChain_MAG5854(t *testing.T) {
	cosmosSimulation := ABCIQueryFailureMessage("sdk", 5, "failed to execute message; message index: 0: spendable balance 0uatom is smaller than 100uatom: insufficient funds")
	cases := []struct {
		name    string
		family  ChainFamily
		code    int
		message string
	}{
		{"geth, eth_estimateGas", ChainFamilyEVM, -32000, "insufficient funds for gas * price + value: balance 0, tx cost 21000, overshot 21000"},
		{"Cosmos SDK, a failed simulation", ChainFamilyCosmosSDK, 0, cosmosSimulation},
		{"bitcoind wallet", ChainFamilyBitcoin, -4, "Insufficient funds"},
		{"Solana, in a batch", ChainFamilySolana, 0, "Transaction simulation failed: Insufficient funds for fee"},
		{"a chain with no family", ChainFamilyUnknown, 0, "insufficient funds"},
	}
	for _, tc := range cases {
		assert.Same(t, RouterErrorChainInsufficientFunds, ClassifyError(nil, tc.family, TransportJsonRPC, tc.code, tc.message), tc.name)
	}
	assert.Same(t, RouterErrorChainSolanaSimulationFailed, ClassifyError(nil, ChainFamilySolana, TransportJsonRPC, -32002, "Transaction simulation failed: Insufficient funds for fee"),
		"Solana's own code decides first")
}

// The slot-already-used signatures are read beside the rows, not from them (slotAlreadyUsedSignatures):
// a write answered "nonce too low" is still never sent again on any chain, whether or not a row reads
// the words there.
func TestSlotAlreadyUsedSignaturesDoNotFollowTheRowsScope_MAG5854(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyEVM, ChainFamilySolana, ChainFamilyCosmosSDK, ChainFamilyUnknown} {
		assert.True(t, IsSlotAlreadyUsed(family, spectypes.APIInterfaceJsonRPC, SlotWrite{}, -32000, "nonce too low: next nonce 7, tx nonce 5"), "%s", family)
		assert.True(t, IsSlotAlreadyUsed(family, spectypes.APIInterfaceJsonRPC, SlotWrite{}, 0, "nonce is too low"), "%s", family)
	}
}
