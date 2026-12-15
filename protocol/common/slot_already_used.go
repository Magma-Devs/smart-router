package common

import (
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The slot-already-used signatures (PRD PER-CHAIN-ERROR-CLASSIFICATION §5.2; rulebook R-L, Q45;
// MAG-5593). A node that answers a write with "nonce too low", "account sequence mismatch" or their
// kin says the transaction's slot is taken, and the transaction that took it may be this very one,
// landed through another provider's copy or an earlier send: the EVM node that saw it by gossip
// answers the second copy exactly so. The router therefore never treats such a copy as refused, and
// never sends the write again, whatever the row the reply is classified by says (a refusal row, a
// rate limit). The signatures are read beside the rows, not from them, so a spec row cannot switch
// them off; MAG-4898 completes the table per node software, each addition a write-safety change.
//
// A match by itself never makes the router speak, as PRD §5.2 says. On JSON-RPC and Tendermint RPC
// (MAG-5232) a write's outcome is unknown when a copy of it may have run: this copy or another under a
// 429 or a status the registry reads as may have reached the node (502, 504, 522, 524 and every 5xx no
// status row names), read by its status whatever its words; another copy still silent or cut off;
// another under a status whose reply the registry does not flag as the node's answer (a gateway's own
// error, an unflagged verdict, a body it cannot read); or a 2xx that is not JSON-RPC. A copy refused
// by status (401, 402, 403), or one with a flagged answer under another status, leaves the reply as
// it came. On a read the same words keep their verdict and the signatures are not consulted.

// slotSignature is one row of the table: the family and interface it applies to, and what it reads
// in the reply's code and text.
type slotSignature struct {
	family       ChainFamily // ChainFamilyUnknown: every family
	apiInterface string      // "": every interface
	matcher      ErrorMatcher
}

// slotAlreadyUsedSignatures is PRD §5.2's table. The text rows read the reply's text wherever the
// words sit, so a gateway's 503 wrapping the node's error, a direct sender's "HTTP 503: " prefix and
// a REST body all match; XRP's tefPAST_SEQ is read as a token so a raw body carrying
// "engine_result":"tefPAST_SEQ" matches as the engine-result reader's "tefPAST_SEQ: ..." does.
var slotAlreadyUsedSignatures = []slotSignature{
	{ChainFamilyUnknown, "", MessageContains("nonce too low")},                                       // geth and its kin: CHAIN_NONCE_TOO_LOW
	{ChainFamilyUnknown, "", MessageContains("nonce is too low")},                                    // Nethermind: CHAIN_NONCE_TOO_LOW
	{ChainFamilyUnknown, "", MessageContains("account sequence mismatch")},                           // Cosmos SDK x/auth: CHAIN_INVALID_SEQUENCE
	{ChainFamilyXRP, spectypes.APIInterfaceJsonRPC, MessageRegex(`\btefPAST_SEQ\b`)},                 // rippled: CHAIN_NONCE_TOO_LOW
	{ChainFamilyBitcoin, spectypes.APIInterfaceJsonRPC, CodeAndMessage(-26, "txn-mempool-conflict")}, // bitcoind RPC_VERIFY_REJECTED: CHAIN_BITCOIN_VERIFY_REJECTED
	{ChainFamilyBitcoin, spectypes.APIInterfaceJsonRPC, CodeAndMessage(-25, "missingorspent")},       // bitcoind RPC_VERIFY_ERROR: CHAIN_BITCOIN_VERIFY_ERROR
	{ChainFamilyBitcoin, spectypes.APIInterfaceJsonRPC, CodeAndMessage(-25, "missing inputs")},       // bitcoind RPC_VERIFY_ERROR: CHAIN_BITCOIN_VERIFY_ERROR
	{ChainFamilyBitcoin, "", MessageContains("already spent")},                                       // bitcoind: CHAIN_DOUBLE_SPEND
	{ChainFamilyBitcoin, "", MessageContains("double spend")},                                        // bitcoind: CHAIN_DOUBLE_SPEND
	{ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC, CodeEquals(52)},                             // Starknet INVALID_TRANSACTION_NONCE: CHAIN_STARKNET_INVALID_NONCE
}

// IsSlotAlreadyUsed reports whether a reply from a chain of family on apiInterface, with the code and
// text the reader found (a JSON-RPC error's code and message, a REST body, a gRPC status message),
// carries a slot-already-used signature. apiInterface "" is unknown and leaves the interface rows in;
// the family tells the chains apart on its own.
func IsSlotAlreadyUsed(family ChainFamily, apiInterface string, code int, text string) bool {
	lowered := strings.ToLower(text)
	for _, signature := range slotAlreadyUsedSignatures {
		if signature.family != ChainFamilyUnknown && signature.family != family {
			continue
		}
		if signature.apiInterface != "" && apiInterface != "" && signature.apiInterface != apiInterface {
			continue
		}
		if matchMapping(signature.matcher, code, text, lowered) {
			return true
		}
	}
	return false
}

// A blob send's "insufficient funds" may have run too (MAG-5268 decision 3; PRD §7 Step 2 item 1).
// geth's blob pool reads the sender's funds before it asks whether it already holds this very
// transaction (core/txpool/blobpool/blobpool.go: ValidateTransactionWithState at L1728, the
// already-known test at L1743-L1745). A copy of a blob transaction the pool already holds, through
// another copy, is answered "insufficient funds" whenever the funds fall short of what the pool counts
// against the sender, that held copy included: in core/txpool/validation.go L277's sentence (the
// transaction's own cost) or in L286's with "tx bumped 0" (the pool counts the held copy at the same
// cost, blobpool.go L359). The pool of every other type answers "already known" first
// (core/txpool/legacypool/legacypool.go L666, before validateTx at L670). That is R-L's
// slot-already-used reasoning. The words are the same on every type, so only the signed transaction's
// type byte tells the two apart, which no spec row and no signature above can read: the rule sits
// beside the table, not in it, and every other "insufficient funds" keeps its verdict, the node's
// refusal (CHAIN_INSUFFICIENT_FUNDS). The rule reads every form, as decision 3 does, so a blob send
// that node refused for its funds alone reads as may have run too, the safe side: L291's sentence,
// which says the pool holds nothing at that nonce, and L286's with a bump other than 0, which says it
// holds another transaction there.
// Sources are geth v1.17.11, commit 8f1cb155.

// blobSendInsufficientFunds reads geth's core.ErrInsufficientFunds ("insufficient funds for gas *
// price + value", core/error.go L71) in each form ValidateTransactionWithState wraps it in
// (core/txpool/validation.go L277, L286 and L291), wherever the words sit, as the text signatures do.
// Its bare form (L128) is a value over 256 bits, which a blob transaction cannot carry.
var blobSendInsufficientFunds = MessageContains("insufficient funds")

// IsBlobSendSlotAlreadyUsed reports whether a reply to an EVM raw-transaction submit (EVMRawTxMethods)
// named method, whose first parameter is rawTxHex, with the code and text the reader found, is
// "insufficient funds" for a blob (type-3) transaction: a reply this very transaction may have
// caused, which the router reads as it reads a slot-already-used signature
// (RelayResult.IsSlotAlreadyUsed).
func IsBlobSendSlotAlreadyUsed(method, rawTxHex string, code int, text string) bool {
	if _, rawTx := EVMRawTxMethods[method]; !rawTx || !isEVMBlobTx(rawTxHex) {
		return false
	}
	return matchMapping(blobSendInsufficientFunds, code, text, strings.ToLower(text))
}
