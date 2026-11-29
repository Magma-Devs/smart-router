package common

// bitcoinRPCInvalidAddressOrKey is bitcoind's RPC_INVALID_ADDRESS_OR_KEY (-5), the code its
// transaction and block not-found replies carry.
const bitcoinRPCInvalidAddressOrKey = -5

// IsNotFoundAnswer reports whether a node's error reply to a single read is a not-found that the
// rulebook's not-found rule (R-F) treats as the answer (MAG-4448): the router asks one more
// provider, then gives the client the node's reply and counts the request as a success. code is the
// reply's JSON-RPC error code and verdict the registry's classification of it. The caller checks
// that the request is a single read: a write is a stateful broadcast with its own rules, and a batch
// is read element by element.
//
// Only bitcoind's -5 not-found rows are, on the Bitcoin family: "No such mempool or blockchain
// transaction" and "Transaction not in mempool" (CHAIN_TX_NOT_FOUND), "Block not found" and "Block
// hash not found" (CHAIN_BLOCK_NOT_FOUND). The same verdicts under another code are not: bitcoind's
// -8 for a height past the node's tip is the behind row (rulebook Reference Q146), asked of other
// providers up to the error limit. Other chains' not-found replies keep failing over as before.
func IsNotFoundAnswer(family ChainFamily, code int, verdict *RouterError) bool {
	if family != ChainFamilyBitcoin || code != bitcoinRPCInvalidAddressOrKey {
		return false
	}
	return verdict == RouterErrorChainTxNotFound || verdict == RouterErrorChainBlockNotFound
}
