package common

import spectypes "github.com/magma-Devs/smart-router/types/spec"

// bitcoinRPCInvalidAddressOrKey is bitcoind's RPC_INVALID_ADDRESS_OR_KEY (-5), the code its
// transaction and block not-found replies carry.
const bitcoinRPCInvalidAddressOrKey = -5

// IsNotFoundAnswer reports whether a node's error reply to a single read is one of bitcoind's -5
// not-founds, which the rulebook's not-found rule (R-F) treats as the answer (MAG-4448): the router
// asks one more provider, then gives the client the node's reply and counts the request as a
// success. code is the reply's JSON-RPC error code and verdict the registry's classification of it.
// The caller checks that the request is a single read: a write is a stateful broadcast with its own
// rules, and a batch is read element by element. bitcoind answers a JSON-RPC 1.0 request's not-found
// with HTTP 500, so it is read inside a 5xx too (rpcsmartrouter's notFoundAnswerInStatusError), as is
// every not-found row whose JSON-RPC error a 5xx carries (IsNotFoundRow): a well-formed error is read
// by its code whatever the status.
//
// Only bitcoind's -5 not-found rows are, on the Bitcoin family: "No such mempool or blockchain
// transaction" and "Transaction not in mempool" (CHAIN_TX_NOT_FOUND), "Block not found" and "Block
// hash not found" (CHAIN_BLOCK_NOT_FOUND). The same verdicts under another code are not: bitcoind's
// -8 for a height past the node's tip is the behind row (rulebook Reference Q146), asked of other
// providers up to the error limit.
func IsNotFoundAnswer(family ChainFamily, code int, verdict *RouterError) bool {
	if family != ChainFamilyBitcoin || code != bitcoinRPCInvalidAddressOrKey {
		return false
	}
	return verdict == RouterErrorChainTxNotFound || verdict == RouterErrorChainBlockNotFound
}

// IsNotFoundRow reports whether verdict is a not-found row (rulebook Part I R-F, Part IV section
// 3.4; MAG-5279): class C3 with reason not_found, as a chain's spec row or the registry declares it
// (Solana's -32009). Every provider gives the same answer for a record that is not there, so the
// router asks one more provider and then gives the client the node's reply. A C3 of any other reason
// (behind, pruned, method_off, limit, version) is a provider that cannot serve the request, which
// another may: NEAR's UNKNOWN_BLOCK and UNKNOWN_CHUNK are pruned rows and Starknet's codes 24 and 29
// behind rows (R&D ruling 12-09), and bitcoind's other -5 is a pruned row until the product question
// on it is answered.
//
// The router's own CHAIN_BLOCK_NOT_FOUND, CHAIN_TX_NOT_FOUND, CHAIN_RECEIPT_NOT_FOUND and
// NODE_DATA_NOT_HELD declare no reason: their rows also read a node that is behind ("height must be
// less than or equal to the current blockchain height", Solana's -32004 "block not available for
// slot") or one that pruned the data, which another provider may still hold. They keep failing over
// as before, except bitcoind's -5 ones (IsNotFoundAnswer).
func IsNotFoundRow(verdict *RouterError) bool {
	return verdict != nil && verdict.Class == spectypes.ErrorClassC3 && verdict.Reason == spectypes.ErrorReasonNotFound
}
