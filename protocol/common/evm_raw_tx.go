package common

// EVMRawTxMethods are the EVM submits whose first parameter is the signed transaction itself, so its
// hash is keccak-256 of those bytes: eth_sendRawTransaction and the variants chains add beside it
// (a synchronous one, a conditional one, a private one, MegaETH's realtime one, Filecoin's EVM one).
// The router reads such a submit's transaction for its hash (Router-Tx-Hash), for its acceptance and
// for a blob send's funds refusal (IsBlobSendSlotAlreadyUsed), all from this one list, so the three
// readings cover the same methods. Read only.
var EVMRawTxMethods = map[string]struct{}{
	evmJSONRPCWriteMethod:               {},
	"eth_sendRawTransactionSync":        {},
	"eth_sendRawTransactionConditional": {},
	"eth_sendPrivateRawTransaction":     {},
	"realtime_sendRawTransaction":       {},
	"Filecoin.EthSendRawTransaction":    {},
}

// evmBlobTxTypeHex is EIP-4844's transaction type, 0x03, as the two hex digits a blob transaction's
// signed bytes open with, in its network form (its blobs, commitments and proofs after it) as in its
// canonical one.
const evmBlobTxTypeHex = "03"

// isEVMBlobTx reports whether rawTxHex, an EVM raw-transaction submit's first parameter, is a blob
// (type-3) transaction: 0x-prefixed hex whose first byte is EIP-4844's type. Only that byte is read.
// A blob send carries its blobs, a quarter of a megabyte of hex each, and a node that answers about
// the sender's funds has decoded the bytes already: geth refuses bytes that do not decode before it
// reads any funds.
func isEVMBlobTx(rawTxHex string) bool {
	return len(rawTxHex) >= 4 && rawTxHex[0] == '0' && (rawTxHex[1] == 'x' || rawTxHex[1] == 'X') &&
		rawTxHex[2:4] == evmBlobTxTypeHex
}
