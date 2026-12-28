package common

import (
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc/status"
)

// ---------------------------------------------------------------------------
// Tier 2: Chain-specific error mappings (checked first, overrides generic)
// ---------------------------------------------------------------------------

// tronServletErrorClass matches java-tron's servlet error for one of the exception classes given:
// "class <name> : " at the start of the message, where services/http/Util.java printErrorMsg writes
// it, with or without the direct-RPC sender's "HTTP <status>: " prefix (MAG-5449).
func tronServletErrorClass(classes ...string) ErrorMatcher {
	quoted := make([]string, len(classes))
	for i, class := range classes {
		quoted[i] = regexp.QuoteMeta(class)
	}
	return MessageRegex(`^(?:HTTP \d+: )?class (?:` + strings.Join(quoted, "|") + `) : `)
}

// tronRateLimiterMessage is the message java-tron's RateLimiterServlet answers a request it has no
// capacity for, inside {"Error": ...} with HTTP 200: Util.printErrorMsg of an IllegalAccessException
// (MAG-5449).
const tronRateLimiterMessage = "class java.lang.IllegalAccessException : lack of computing resources"

// INVARIANT: chainErrorMappings is populated exclusively at package-init time
// via this literal declaration. It is never mutated at runtime, which is what
// lets ClassifyError read it lock-free on the hot classification path. If you
// need to support dynamic registration, add explicit synchronisation — do NOT
// silently mutate this map from elsewhere.
var chainErrorMappings = map[ChainFamily][]errorMapping{
	// Aptos's own errors under a 5xx no status row names (server_error_reply.go).
	ChainFamilyAptos: aptosServerErrorRows,
	ChainFamilySolana: {
		// Source: Solana RPC custom error codes (agave rpc-client-api/src/custom_error.rs)
		{CodeEquals(-32001), RouterErrorChainStatePruned},                 // "Block cleaned up, does not exist on node"
		{CodeEquals(-32002), RouterErrorChainSolanaSimulationFailed},      // "Transaction simulation failed"
		{CodeEquals(-32003), RouterErrorChainSolanaSignatureVerifyFailed}, // "Signature verification failure"
		{CodeEquals(-32004), RouterErrorChainBlockNotFound},               // "Block not available for slot N"
		{CodeEquals(-32005), RouterErrorNodeSolanaUnhealthy},              // "Node is unhealthy" / "Node is behind by N slots"
		{CodeEquals(-32007), RouterErrorChainSolanaLedgerJump},            // "Slot skipped or missing"
		{CodeEquals(-32009), RouterErrorChainSolanaMissingLongTerm},       // "Slot missing in long-term storage"
		// The words of -32009 under a JSON-RPC request error are the request's, not the node's: that
		// message describes the request, and may quote it. agave serves JSON-RPC with jsonrpc-core 18,
		// which answers a parameter it cannot parse with -32602 "Invalid params: invalid type: string
		// \"<the parameter>\", expected u64." (core/src/types/params.rs:28). Each row gives the verdict
		// the generic row for its code gives (MAG-6412). Only a text that also carries "blockhash not
		// found" reads otherwise than it would without them: the row after these reads those words,
		// and it gets the code's verdict here.
		{CodeAndMessage(-32700, "missing in long-term storage"), RouterErrorNodeParseError},
		{CodeAndMessage(-32600, "missing in long-term storage"), RouterErrorNodeRefusedRequest},
		{CodeAndMessage(-32602, "missing in long-term storage"), RouterErrorUserInvalidParams},
		{MessageContains("missing in long-term storage"), RouterErrorChainSolanaMissingLongTerm}, // message-based fallback
		{CodeEquals(-32010), RouterErrorChainSolanaExcludedFromIndex},                            // "Excluded from account secondary indexes"
		{CodeEquals(-32013), RouterErrorChainSolanaSignatureLengthMismatch},                      // "Signature length mismatch"
		{CodeEquals(-32014), RouterErrorChainSolanaBlockStatusUnavailable},                       // "Block status unavailable"
		{CodeEquals(-32015), RouterErrorChainSolanaTxVersionUnsupported},                         // "Transaction version not supported"
		{CodeEquals(-32016), RouterErrorChainSolanaMinContextSlotNotReached},                     // "Minimum context slot not reached"
		// Blockhash expiry — extremely common under load when clients submit tx
		// with a recent blockhash that has since rolled off the 150-slot window.
		// Placed before generic Tier-1 matchers would see it; case-insensitive
		// via the matcher pre-lowering.
		{MessageContains("blockhash not found"), RouterErrorChainSolanaBlockhashNotFound},
	},
	ChainFamilyBitcoin: {
		// Source: Bitcoin Core src/rpc/protocol.h
		{CodeEquals(-28), RouterErrorNodeBitcoinWarmup},                  // RPC_IN_WARMUP: "Loading block index..."
		{CodeEquals(-10), RouterErrorNodeBitcoinInitialDownload},         // RPC_CLIENT_IN_INITIAL_DOWNLOAD
		{CodeEquals(-9), RouterErrorNodeBitcoinNotConnected},             // RPC_CLIENT_NOT_CONNECTED: "Shutting down"
		{CodeEquals(-25), RouterErrorChainBitcoinVerifyError},            // RPC_VERIFY_ERROR
		{CodeEquals(-26), RouterErrorChainBitcoinVerifyRejected},         // RPC_VERIFY_REJECTED
		{CodeEquals(-27), RouterErrorChainBitcoinAlreadyInChain},         // RPC_VERIFY_ALREADY_IN_CHAIN
		{CodeEquals(-6), RouterErrorChainBitcoinWalletInsufficientFunds}, // RPC_WALLET_INSUFFICIENT_FUNDS
		// The request's own bytes and types (MAG-5674). bitcoind answers a JSON-RPC 1.0 request's error
		// with HTTP 500, and without these rows the 500 decided them: NODE_INTERNAL_ERROR, a strike on
		// every endpoint asked. Matched by code, so a fork's wording lands on the same row, and above
		// the double-spend text rows below, so a message that names a double spend does too.
		{CodeEquals(-22), RouterErrorChainBitcoinDeserializationError}, // RPC_DESERIALIZATION_ERROR: "TX decode failed"
		{CodeEquals(-3), RouterErrorChainBitcoinTypeError},             // RPC_TYPE_ERROR: "JSON value of type string is not of expected type number"
		// RPC_INVALID_PARAMETER (-8) and RPC_INVALID_ADDRESS_OR_KEY (-5) each carry several meanings
		// (MAG-4448; bitcoind src/rpc/blockchain.cpp, rawtransaction.cpp, mempool.cpp). None of these
		// rows makes either the caller's: another provider is asked and the endpoint is not blamed,
		// whatever the HTTP status (bitcoind answers a JSON-RPC 1.0 request's error with 500). A row
		// that makes one of their messages the caller's needs a production example (rulebook Q229).
		//
		// A height this node does not have: the "behind" row (rulebook Reference Q146). A node that
		// is behind says it, and so does every node for a height past the chain's tip. getblockhash
		// gives the same message to a negative height, which every node refuses, so the ticket's
		// getblockhash -1 reaches each provider up to the error limit; no endpoint is blamed for it.
		{CodeAndMessage(-8, "block height out of range"), RouterErrorChainBlockNotFound}, // getblockhash
		{CodeAndMessage(-8, "after current tip"), RouterErrorChainBlockNotFound},         // the hash_or_height RPCs
		// Zebra (Zcash) answers getblock and getblockhash for a block it does not have with -8. The
		// generic "block not found" row labelled it so before the catch-all below existed.
		{CodeAndMessage(-8, "block not found"), RouterErrorChainBlockNotFound},
		{CodeEquals(-8), RouterErrorChainBitcoinInvalidParameter},
		// The -5 rows from here to "invalid address" read bitcoind's own sentence, which opens its
		// message (bitcoindSentence): a -5 that quotes the request after words of its own is none of them.
		//
		// A transaction this node cannot look up because it keeps no transaction index, or has not
		// finished building it: a node started with -txindex may answer. getrawtransaction's "No such
		// mempool transaction. Use -txindex ..." and "... Blockchain transactions are still in the
		// process of being indexed" (bitcoind v32.1 src/rpc/rawtransaction.cpp:340, :342).
		{bitcoindSentence("No such", "use -txindex"), RouterErrorNodeDataNotHeld},
		{bitcoindSentence("No such", "still in the process of being indexed"), RouterErrorNodeDataNotHeld},
		// "Block not found": among others src/rpc/blockchain.cpp:187 (a hash_or_height argument), :695
		// (getblockheader), :895 (getblock), :3038 (getblockfilter) and src/rpc/txoutproof.cpp:81
		// (gettxoutproof); "Block not found in chain" (txoutproof.cpp:177, verifytxoutproof); Zebra's
		// "block not found" (v8.0.0 zebra-rpc/src/methods.rs:2494, getrawtransaction with a block hash).
		{bitcoindSentence("Block not found"), RouterErrorChainBlockNotFound},
		// getrawtransaction with a block hash it does not know (rawtransaction.cpp:320).
		{bitcoindSentence("Block hash not found"), RouterErrorChainBlockNotFound},
		// getrawtransaction: "No such mempool or blockchain transaction", "No such transaction found
		// in the provided block" (rawtransaction.cpp:338, :344, ". Use gettransaction for wallet
		// transactions." after it at :346).
		{bitcoindSentence("No such"), RouterErrorChainTxNotFound},
		// getmempoolentry, getmempoolancestors, getmempooldescendants, getmempoolcluster
		// (src/rpc/mempool.cpp:955, :807, :868, :920).
		{bitcoindSentence("Transaction not in mempool"), RouterErrorChainTxNotFound},
		// Zebra (Zcash) getrawtransaction: "Transaction not found in mempool or best chain" (v8.0.0
		// zebra-rpc/src/methods.rs:1472, :2604). The generic "transaction not found" row labelled it
		// so before the catch-all below existed.
		{bitcoindSentence("Transaction not found"), RouterErrorChainTxNotFound},
		// The one -5 the generic table already read as the caller's ("invalid address", e.g.
		// verifymessage), kept as it was so this row changes nothing for it.
		{CodeAndMessage(-5, "invalid address"), RouterErrorUserInvalidAddress},
		{CodeEquals(-5), RouterErrorChainBitcoinInvalidAddressOrKey},
		// Message-based: UTXO already spent / double-spend detection.
		// Bitcoin Core returns these through sendrawtransaction rejections.
		{MessageContains("already spent"), RouterErrorChainDoubleSpend},
		{MessageContains("double spend"), RouterErrorChainDoubleSpend},
		{MessageContains("txn-mempool-conflict"), RouterErrorChainDoubleSpend}, // Bitcoin Core specific
	},
	// A refused broadcast's code decides first (cosmosTxRefusalRows): its log is free text, and the
	// rows below would otherwise read it.
	ChainFamilyCosmosSDK: slices.Concat(cosmosTxRefusalRows, []errorMapping{
		// Cosmos SDK transaction errors. These must be Tier-2 (not Tier-1)
		// because "insufficient fee" also collides with Starknet's dedicated
		// CHAIN_STARKNET_INSUFFICIENT_FEE (code 53) which is handled in the
		// Starknet block below — Tier-2 scoping keeps each chain's semantics
		// from bleeding into the other.
		{MessageContains("account sequence mismatch"), RouterErrorChainInvalidSequence}, // Cosmos SDK x/auth
		{MessageContains("insufficient fees"), RouterErrorChainInsufficientFee},         // Cosmos SDK x/auth plural
		{MessageContains("insufficient fee"), RouterErrorChainInsufficientFee},          // Singular variant
		// "account not found" anywhere in a message: a module's own error can carry it.
		// Celestia's Fibre module (celestia-app v11) refuses a message whose signer has no
		// escrow account with "escrow account not found for signer", which a simulate returns
		// under Unknown, the gateway's 500 (reply_fixtures.json). x/auth's own words never
		// match: a query for a missing account is "account <address> not found" under
		// NotFound (NODE_DATA_NOT_HELD), and a signer with no account is refused with code 9,
		// which cosmosTxRefusalRows read first (MAG-6429).
		// Generic Tier-1 doesn't carry this matcher because EVM uses different
		// phrasing and would false-match contract calls against unfunded addresses.
		{MessageContains("account not found"), RouterErrorChainAccountNotFound},
	}),
	ChainFamilyStarknet: {
		// Source: Starknet JSON-RPC spec error codes
		{CodeEquals(1), RouterErrorChainStarknetFailedToReceiveTx},
		{CodeEquals(20), RouterErrorChainStarknetContractNotFound},
		{CodeEquals(24), RouterErrorChainStarknetBlockNotFound},
		{CodeEquals(28), RouterErrorChainStarknetClassNotFound},
		{CodeEquals(29), RouterErrorChainStarknetTxHashNotFound},
		{CodeEquals(40), RouterErrorChainStarknetContractError},
		{CodeEquals(41), RouterErrorChainStarknetTxExecError},
		{CodeEquals(51), RouterErrorChainStarknetClassAlreadyDeclared},
		{CodeEquals(52), RouterErrorChainStarknetInvalidNonce},
		{CodeEquals(53), RouterErrorChainStarknetInsufficientFee},
		{CodeEquals(54), RouterErrorChainStarknetInsufficientBalance},
		{CodeEquals(55), RouterErrorChainStarknetValidationFailure},
		{CodeEquals(56), RouterErrorChainStarknetCompilationFailed},
		{CodeEquals(59), RouterErrorChainStarknetDuplicateTx},
		{CodeEquals(61), RouterErrorChainStarknetTxVersionUnsupported},
		{CodeEquals(63), RouterErrorChainStarknetUnexpectedError},
	},
	// Source: java-tron services/http/Util.java and RateLimiterServlet (MAG-5449). A servlet
	// exception is a 2xx {"Error": "<class> : <message>"}; checkTronServletError flags it. The
	// first row names the one message that is capacity, not a fault: RateLimiterServlet's own
	// IllegalAccessException. It matches that whole message, as the broadcast refusal rows match
	// theirs, so another exception whose message holds the same words is not read as a rate limit.
	//
	// The rows after it read the exception class, which printErrorMsg writes first, and never the
	// message after it: java-tron copies the request into many of its messages. A class that says
	// the request is wrong is answered the same by every node, so it ends at the first one and
	// blames none. A contract that fails validation is the chain's answer about the transaction.
	// Any other servlet error is NODE_UNRECOGNIZED_ERROR: another provider is asked and none is
	// blamed or scored, since the router cannot tell whether the request or the node is wrong.
	// These rows stay family-wide for now. Only the REST reader (checkTronServletError) writes a
	// servlet error today, but java-tron answers TRX's JSON-RPC interface too, and whether it can do
	// so in the servlet shape is not probed; keyed to REST (chainInterfaceErrorMappings), they would
	// stop reading such a reply there. java-tron is the software behind both interfaces, so
	// TestFamilyWideRowsLeaveAnotherNodeSoftwaresRESTReplies has no Tron replies to guard.
	ChainFamilyTron: {
		{MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(tronRateLimiterMessage) + `$`), RouterErrorNodeRateLimited},
		// The request's body does not parse: JsonFormat.merge (services/http/JsonFormat.java), and
		// JSON.parseObject, java-tron's own JSON since #6701 (org.tron.json) and fastjson before it.
		{tronServletErrorClass("org.tron.core.services.http.JsonFormat$ParseException", "org.tron.json.JSONException", "com.alibaba.fastjson.JSONException"), RouterErrorUserParseError},
		// A parameter is not what it must be: a transaction's bytes that are not a protobuf
		// message, a number that does not parse (Long.parseLong in the GET servlets), hex that does
		// not decode (ByteArray.fromHexString), a field Util requires and the request lacks, and an
		// argument Util refuses (rejectIfEventsPresent).
		{tronServletErrorClass("com.google.protobuf.InvalidProtocolBufferException", "java.lang.NumberFormatException", "org.bouncycastle.util.encoders.DecoderException", "java.security.InvalidParameterException", "java.lang.IllegalArgumentException"), RouterErrorUserInvalidParams},
		// The transaction a servlet builds fails its contract's validation (Wallet.createTransactionCapsule,
		// CreateCommonTransactionServlet).
		{tronServletErrorClass("org.tron.core.exception.ContractValidateException"), RouterErrorChainTxRejected},
		// GetBlockServlet writes its IllegalArgumentException's message alone, with no class
		// (fillResponse): Wallet.getBlock's two fixed sentences, matched whole. "num must be
		// non-positive number." is a negative block number, the request's mistake. "id must be legal
		// block hash." is an id that is not a block hash, or a well-formed hash whose block number
		// (its first 8 bytes, BlockId) is above this node's head: a node behind the others, asked for
		// a new block. The router cannot tell which, so another provider is asked and none is blamed.
		// The row recognises the reply, so it has its own verdict, CHAIN_TRON_BLOCK_HASH_NOT_HELD, with
		// the flags NODE_UNRECOGNIZED_ERROR gave it: counted C3 ("behind") in the success rate, never
		// R-G's unknown, which only an error no row recognises is.
		{MessageRegex(`^(?:HTTP \d+: )?num must be non-positive number\.$`), RouterErrorUserInvalidParams},
		{MessageRegex(`^(?:HTTP \d+: )?id must be legal block hash\.$`), RouterErrorChainTronBlockHashNotHeld},
		{MessageRegex(`^(?:HTTP \d+: )?class [\w.$]+ : `), RouterErrorNodeUnrecognizedError},
	},
	ChainFamilyNEAR: {
		// Source: NEAR RPC docs. nearcore names the error in error.cause.name and writes only
		// "Server error" in error.message; rpcInterfaceMessages.CheckNEARResponseError adds the name
		// to the text these rows read: "Server error: UNKNOWN_BLOCK" (MAG-4253). It adds only the
		// names these rows read, listed there, so a new row's name goes there too. The error record
		// carries every name the same way (ReadJSONRPCReply, MAG-6509): the NEAR spec rows, and
		// these rows where a record is read, see the name whatever it is.
		{MessageContains("UNKNOWN_BLOCK"), RouterErrorChainNEARUnknownBlock},
		{MessageContains("UNKNOWN_CHUNK"), RouterErrorChainNEARUnknownChunk},
		{MessageContains("INVALID_SHARD_ID"), RouterErrorChainNEARInvalidShardID},
		{MessageContains("NOT_SYNCED_YET"), RouterErrorChainNEARNotSyncedYet},
	},
	// Source: Stellar RPC's sendTransaction result.status (stellar-rpc methods/send_transaction.go,
	// stellar-core TransactionQueue::canAdd), read by rpcInterfaceMessages.CheckStellarResponseError
	// (MAG-5448), which writes StellarSendTransactionVerdict. Each row matches that whole message,
	// so a Stellar node's own error text ("internal error", "duplicate key") never reaches them.
	ChainFamilyStellar: {
		// DUPLICATE is a success and never reaches these rows: the transaction is in the network.
		//
		// TRY_AGAIN_LATER: stellar-core's queue declined this transaction now (its account already
		// has one pending, a full queue's fee floor, or a hash applied within the last ten ledgers).
		// That is the network's state, shared by every node, not this node's health or a limit on
		// the router's requests: not at fault, not held off, and not retried, since a broadcast
		// already asks every node.
		{stellarVerdictIs("TRY_AGAIN_LATER"), RouterErrorChainMempoolFull},
		// ERROR, errorResultXdr decoding as txBAD_SEQ: the one result code MAG-5448 names explicitly.
		{stellarVerdictIs("ERROR txBAD_SEQ"), RouterErrorChainInvalidSequence},
		// ERROR, any other or undecodable result code: a generic chain-rules rejection.
		{stellarVerdictIs("ERROR"), RouterErrorChainTxRejected},
	},
	// Source: rippled (src/libxrpl/protocol/ErrorCodes.cpp, transaction results in TER.cpp).
	// rippled reports a failed call inside an ordinary HTTP 200 result, as an API error in
	// result.error beside "status":"error", on every method; a submit also says what happened to
	// the transaction in result.engine_result. rpcInterfaceMessages.CheckXRPLResponseError flags
	// both and starts the message with the name or the code; the direct-RPC sender adds an
	// "HTTP <status>: " prefix to a non-2xx reply. Matched as the message's first token,
	// case-sensitive, as rippled writes them. An API error not listed here is UNKNOWN_ERROR.
	// Three rows (tefALREADY, tooBusy/slowDown, noPermission/forbidden) are xrpFirstRows, run ahead
	// of this table and of the chain's spec rows (PRD §5.5).
	ChainFamilyXRP: {
		// Engine results (submit, submit_multisigned): what happened to the transaction, never that
		// the node is broken, so each is a non-retryable chain error that keeps the availability gate
		// off the node. The catch-all row also matches terQUEUED, which IsXRPLRejection carves out so
		// the classifier never flags it; one reaching here some other way (a router-identified-node-error
		// hint, a provider-supplied body) is better labelled a rejection, non-retryable and not at
		// fault, than left UNKNOWN_ERROR, which is retryable and scored
		// (TestXRPLTerQueuedRowKeepsTheGateOff).
		{xrplMessageStartsWith("tefPAST_SEQ"), RouterErrorChainNonceTooLow}, // sequence used, often by this very transaction arriving by gossip
		{xrplMessageStartsWith("terPRE_SEQ"), RouterErrorChainNonceTooHigh}, // an earlier sequence has not been applied yet
		{xrplMessageStartsWith(xrplRejectionCode), RouterErrorChainTxRejected},
		// API errors, by what each says about the node.
		// The node cannot serve yet; another can. That is the node's own state.
		{xrplMessageStartsWith("noNetwork", "noCurrent", "noClosed", "notSynced", "notReady"), RouterErrorNodeSyncing},
		// The node runs a version the network has amended past, or holds an expired validator list
		// (unlBlocked): this node cannot serve now; another can.
		{xrplMessageStartsWith("amendmentBlocked", "unlBlocked"), RouterErrorNodeServiceUnavailable},
		// The node failed on its side: dbDeserialization is tx unable to read its own stored copy;
		// json_rpc is rippled's transport error.
		{xrplMessageStartsWith("internal", "internalJson", "internalSubmit", "internalTransaction", "dbDeserialization", "json_rpc"), RouterErrorNodeInternalError},
		// This node does not hold the ledger or the transaction; another may (MAG-4817). lgrNotFound
		// is a ledger outside the node's history, one it is still acquiring, or one not closed yet;
		// lgrNotValidated is account_tx asking for a ledger the node has not validated; txnNotFound is
		// a transaction outside the node's stored history. Retried, and the node keeps its score.
		{xrplMessageStartsWith("lgrNotFound", "lgrNotValidated"), RouterErrorChainBlockNotFound},
		{xrplMessageStartsWith("txnNotFound"), RouterErrorChainTxNotFound},
		// The account, ledger object or credential is not in the ledger this node read (MAG-4817).
		// A request without a ledger number is answered from the node's own current ledger, so a node
		// a ledger behind says not found for what a synced node already holds. Retried like the rows
		// above, and the node keeps its score. badCredentials is deposit_authorized finding the
		// on-ledger Credential missing, unaccepted or expired, a ledger read like the others.
		{xrplMessageStartsWith("actNotFound", "srcActNotFound", "dstActNotFound", "delegateActNotFound", "entryNotFound", "objectNotFound", "badCredentials"), RouterErrorNodeResourceNotFound},
		// The node does not know the command; another may serve it.
		{xrplMessageStartsWith("unknownCmd"), RouterErrorNodeMethodNotFound},
		// The node has the command switched off (notEnabled: no transaction tables) or its version
		// does not implement the request (notImpl: simulate of a Batch); another node may serve it.
		{xrplMessageStartsWith("notEnabled", "notImpl"), RouterErrorNodeUnimplemented},
		// The request itself, which every node answers the same way. notSupported is how a public
		// node answers a sign-and-submit; wrongNetwork is tx given a CTID from another network;
		// badFeature is feature given an unknown amendment name.
		{xrplMessageStartsWith(
			"invalidParams", "invalidTransaction", "badSyntax", "notSupported", "highFee", "badSecret",
			"actMalformed", "badIssuer", "badKeyType", "channelAmtMalformed", "channelMalformed", "commandMissing",
			"domainMalformed", "dstActMalformed", "dstActMissing", "dstAmtMalformed", "dstAmtMissing", "dstIsrMalformed",
			"excessiveLgrRange", "invalidLgrRange", "issueMalformed", "lgrIdxMalformed", "lgrIdxsInvalid",
			"malformedStream", "oracleMalformed", "publicMalformed", "sendMaxMalformed", "signingMalformed",
			"srcActMalformed", "srcActMissing", "srcCurMalformed", "srcIsrMalformed", "transactionSigned",
			"unexpectedLedgerType",
			"wrongNetwork", "badFeature", "noEvents", "badMarket", "noPathRequest", "deprecated", "invalidHotWallet",
			"badSeed", "masterDisabled", "alreadyMultisig", "alreadySingleSig",
		), RouterErrorUserInvalidParams},
	},
}

// stellarSendTransactionVerdictPrefix keeps the Stellar rows off any text a node writes itself.
const stellarSendTransactionVerdictPrefix = "stellar sendTransaction: "

// StellarSendTransactionVerdict is the message rpcInterfaceMessages.CheckStellarResponseError
// writes for a sendTransaction reply that did not queue the transaction: TRY_AGAIN_LATER,
// "ERROR txBAD_SEQ" or ERROR. The Stellar rows above match exactly these.
func StellarSendTransactionVerdict(verdict string) string {
	return stellarSendTransactionVerdictPrefix + verdict
}

// stellarVerdictIs matches StellarSendTransactionVerdict(verdict) as the whole message, with or
// without the direct-RPC sender's "HTTP <status>: " prefix.
func stellarVerdictIs(verdict string) ErrorMatcher {
	return MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(StellarSendTransactionVerdict(verdict)) + `$`)
}

// xrpFirstRows are the XRP rows that run ahead of the family table and of the chain's spec rows
// (PRD §5.5, §3.2 step 4.1; MAG-5597): the rulebook decides a rate limit, a duplicate and an access
// refusal before any chain row, and XRPL says these inside a 200 result, where no status can. The
// te[fmlr] catch-all stays in the table above and runs after the spec rows, where tefPAST_SEQ and
// terPRE_SEQ move with the XRP chapter. Each row's first token is its own, so running them first
// changes no verdict the table gave. ClassifyError runs them for the XRP family; ClassifyInOrder runs
// them at their stage.
var xrpFirstRows = []errorMapping{
	// This exact transaction is already in the ledger: a duplicate, took it.
	{xrplMessageStartsWith("tefALREADY"), RouterErrorChainTxAlreadyKnown},
	// Healthy but busy, and nothing was executed: the hold-off applies and the score does not move.
	{xrplMessageStartsWith("tooBusy", "slowDown"), RouterErrorNodeRateLimited},
	// This node refuses the caller: an admin-only command or option (noPermission), or the
	// router's address is barred (forbidden). Another node may allow it; it says nothing about
	// this node's health.
	{xrplMessageStartsWith("noPermission", "forbidden"), RouterErrorNodeAccessDenied},
}

// xrplRejectionCode is the shape of an XRPL engine result that refuses the transaction: tef
// (failed), tem (malformed), tel (refused locally) or ter (not applied now).
const xrplRejectionCode = `te[fmlr][A-Z][A-Z0-9_]*`

var xrplRejectionCodeExact = regexp.MustCompile(`^` + xrplRejectionCode + `$`)

// IsXRPLRejection reports whether an XRPL engine result refuses the transaction. terQUEUED is the
// one code of that shape that does not: the node queued the transaction for a later ledger.
// tesSUCCESS and tec* (applied, with the fee claimed) are outside the shape, and so is anything
// that is not a ledger code at all. rpcInterfaceMessages.CheckXRPLResponseError flags a submit by
// it, and the XRP rows above classify every code it accepts.
func IsXRPLRejection(engineResult string) bool {
	return engineResult != "terQUEUED" && xrplRejectionCodeExact.MatchString(engineResult)
}

// xrplMessageStartsWith matches a message whose first token is one of the given XRPL names or
// codes, with or without the direct-RPC sender's "HTTP <status>: " prefix.
func xrplMessageStartsWith(alternatives ...string) ErrorMatcher {
	return MessageRegex(`^(?:HTTP \d+: )?(?:` + strings.Join(alternatives, "|") + `)\b`)
}

// chainInterfaceErrorMappings holds the chain rows that are true on one of a family's interfaces
// only: what the node software behind a REST interface writes in its error body. Keyed by family,
// then transport, so a Sidecar phrase never classifies a Cosmos reply and a REST body's phrase never
// classifies the same family's JSON-RPC error. ClassifyError checks them after the family's own rows
// and before the generic table. Until MAG-5253 they sat in the generic REST table, where every
// chain's REST reply was matched against every node software's wording. So a chain of a family
// reads its own node software's REST rows only, and loses the other node softwares' rows it read
// before.
//
// A refused broadcast's message carries the node's log, which is free text, so it is read by its code
// before any row here reads it: chainInterfaceVerdict runs the broadcast-refusal rows
// (restRefusalRows) ahead of a family's list, as the generic REST table opens with them. A row here
// can then read words anywhere in a message without misreading a refusal.
// TestRESTChainRowsLeaveARefusedBroadcastToItsCode checks it for every row of every list.
//
// The tier is REST's only (REST and GraphQL, which ApiInterfaceToTransport reads as REST):
// chainInterfaceVerdict reads no other transport. A JSON-RPC or gRPC row here would run ahead of
// every generic row of its transport, the code rows and the refusal rows included. A row written for
// one node software's JSON-RPC or gRPC replies belongs in the generic table of that transport, scoped
// to the chains that run it, where it keeps its place after that table's refusal and code rows:
// onlyOn for its families, or onlyWhereEVMJSONRPC for the EVM node software's words. The JSON-RPC
// table also reads Tendermint RPC replies (ApiInterfaceToTransport folds tendermintrpc into
// JSON-RPC), so such a row reads those of its chains too, CANTO's for an EVM row: write it in its
// node software's own shape (anchored, or gated on the node's code) so no Tendermint reply matches.
//
// A chain with no family keeps every node software's REST rows (ChainFamilyUnknown below), as every
// chain had them before MAG-5253. Its node software is not known, so no row can be ruled out, and a
// root spec missing from rootChainFamilies or a custom static spec would otherwise lose them.
//
// Evidence for every row is recorded in MAG-3972, MAG-3974 and MAG-3976 (twelve families probed
// live 2026-09-27). Two kinds of body are here:
//   - "The block you asked for is beyond my head". A lagging node says this while a synced node has
//     the block: retryable elsewhere, and not the node's fault.
//   - A 500 that is really the CALLER's answer. Cosmos, nodeos, MultiversX, the Sidecar and toncenter
//     answer a caller's mistake, or "I do not hold that", with a 500 (research doc finding 3). Left to
//     the generic 500 row these are NODE_INTERNAL_ERROR, at fault, so a customer polling for an unmined
//     transaction or asking for a pruned height walks the endpoint's refusal counter to the disable
//     threshold. Each row is gated on the 500, so a genuinely broken node answering 500 with
//     anything else STAYS at fault.
//
// INVARIANT: populated exclusively at package-init time via this literal and never mutated, like
// chainErrorMappings, so ClassifyError reads it lock-free.
var chainInterfaceErrorMappings = map[ChainFamily]map[TransportType][]errorMapping{
	ChainFamilySubstrate: {TransportREST: sidecarRESTRows},
	ChainFamilyCosmosSDK: {TransportREST: slices.Concat(cometBFTRelayedRequestRESTRows, cosmosGatewayRESTRows)},
	// EOS imports ETH1 for its EVM and serves nodeos on REST. CANTO imports ETH1 first, so it is EVM
	// too, and its REST interface is the Cosmos gRPC-gateway it takes from COSMOSSDK.
	ChainFamilyEVM:        {TransportREST: slices.Concat(cometBFTRelayedRequestRESTRows, nodeosRESTRows, cosmosGatewayRESTRows)},
	ChainFamilyMultiversX: {TransportREST: multiversXRESTRows},
	ChainFamilyTON:        {TransportREST: tonRESTRows},
	ChainFamilyUnknown:    {TransportREST: slices.Concat(cometBFTRelayedRequestRESTRows, sidecarRESTRows, cosmosGatewayRESTRows, nodeosRESTRows, multiversXRESTRows, tonRESTRows)},
}

// sidecarRESTRows is what the Substrate API Sidecar writes in its error body. Its beyond-head
// sentence is read at the start of the message, where the sidecar writes it (restNodeSentence).
var sidecarRESTRows = []errorMapping{
	{restNodeSentence("Specified block number is larger than the current largest block"), RouterErrorChainBlockNotFound}, // 400
	{CodeAndMessage(500, "unable to retrieve header and parent"), RouterErrorChainBlockNotFound},                         // unknown block hash
}

// nodeosRESTRows is what nodeos writes in its error body:
//
//	{"code":400,"message":"Unknown Block","error":{"code":3100002,"name":"unknown_block_exception",...}}
//
// "unknown block" is two common English words, so the row reads nodeos's message where restNodeSentence
// reads a node's sentence, with nothing after it, and under the 400 nodeos sends with it. nodeos writes
// one fixed message per exception, so the same words inside any other text are not nodeos's. Ungated by
// the status, the row fired on any status: a 500 saying "unknown blockchain id" classified as
// block-not-found and the endpoint was never scored for it. A 400 whose message quotes the request, as
// the Cosmos gateway's for a path parameter does, keeps the verdict the later rows give it.
var nodeosRESTRows = []errorMapping{
	{codeAndMessageRegex(400, restNodeSentencePattern("Unknown Block")+`$`), RouterErrorChainBlockNotFound}, // nodeos unknown_block_exception
}

// multiversXRESTRows is what the MultiversX gateway writes in its error body.
var multiversXRESTRows = []errorMapping{
	{CodeAndMessage(500, "transaction not found"), RouterErrorChainTxNotFound},
}

// tonRESTRows is what toncenter, TON's HTTP API, writes in its error body (MAG-6272):
//
//	{"ok":false,"error":"LITE_SERVER_NOTREADY: cannot find block (-1,8000000000000000) seqno=999999999: ltdb: block not found (last known masterchain block: 107225627)","code":500}
//
// and on v3's /message the same text in {"error":"..."}. It answers every error of the node behind it
// with a 500: LITE_SERVER_, the node's error code in words, and the node's text (tonlib's
// TonlibError::LiteServer). So a 500 says nothing about the node by itself, and each row reads one text
// a healthy node writes about the request. Any other text under a 500 stays the endpoint's fault: a
// node that did not answer (LITE_SERVER_NETWORK), timed out, or is not ready for another reason.
//
// The bodies were captured on toncenter's testnet and mainnet on 2026-12-28, except the duplicate's,
// which is written from ton-blockchain/ton 0488cdb7 (validator/impl/liteserver-cache.hpp and
// liteserver.cpp).
//
// A write holds every row here from the node's answer (restWriteAnswersHeldUnderAStatus): a wallet
// refuses a message that already ran with the same text as one that never did.
var tonRESTRows = []errorMapping{
	// A block the node does not hold: past its head, or of a shard or a time it has no block for.
	// getTransactions says it of its transaction's block, behind words of its own.
	{tonError(`LITE_SERVER_[A-Z]+: (?:cannot compute block with specified transaction: )?cannot find block [^:]*: (?:ltdb: block not found|(?:lt|ts|seqno) not in db)`), RouterErrorChainBlockNotFound},
	// getTransactions, for a logical time and an account that name no transaction.
	{tonError(`LITE_SERVER_[A-Z]+: cannot locate transaction in block with specified logical time$`), RouterErrorChainTxNotFound},
	// A message its destination does not accept: a stale seqno, one that expired, a bad signature, an
	// account with no contract. The exit code that follows is the contract's own (a stale seqno is 33
	// on wallet v3 and v4, 133 on v5), so it is not read.
	{tonError(`LITE_SERVER_[A-Z]+: cannot apply external message to current state : (?:inbound external message rejected by |Failed to unpack account state$)`), RouterErrorChainTxRejected},
	// The node was sent the same message a moment ago, and took it or is still checking it.
	{tonError(`LITE_SERVER_[A-Z]+: cannot send external message : duplicate message$`), RouterErrorChainTxAlreadyKnown},
	// Bytes that are no bag of cells, or whose cells are no message. Read before any node is asked.
	{tonError(`INVALID_BAG_OF_CELLS: `), RouterErrorUserInvalidParams},
	{tonError(`Failed to unpack Message$`), RouterErrorUserInvalidParams},
}

// tonError matches a toncenter error under a 500 whose text opens with pattern, with or without the
// direct-RPC sender's "HTTP <status>: " prefix. It reads the start of the text only: a refused
// message's text goes on with the log of the contract that refused it.
func tonError(pattern string) ErrorMatcher {
	return codeAndMessageRegex(500, `^(?:HTTP \d+: )?`+pattern)
}

// cosmosGatewayRESTRows is what the Cosmos SDK's gRPC-gateway, a Cosmos chain's REST interface,
// writes in its error body. Its beyond-head sentence is read at the start of the message, where the
// gateway writes it (restNodeSentence). CometBFT's answer to a query GetTxsEvent hands on is read
// ahead of this list (cometBFTRelayedRequestRESTRows): it may quote the query, which these rows could
// read.
var cosmosGatewayRESTRows = slices.Concat([]errorMapping{
	{restNodeSentence("requested block height is bigger then the chain length"), RouterErrorChainBlockNotFound}, // 400
	{CodeAndMessage(500, "is not available, lowest height"), RouterErrorChainStatePruned},                       // pruned height
	{CodeAndMessage(500, "decoding bech32 failed"), RouterErrorUserInvalidParams},                               // malformed address
}, cometBFTRelayedRESTRows) // CometBFT's answers about the node's own configuration, under the gateway's 500

// cosmosGatewayTxDecodeRefusalStatus is the Cosmos SDK's refusal of bytes that do not decode as a
// transaction (ErrTxDecode, sdk 2, "tx parse error") as the gRPC-gateway writes it in its error body's
// message: the status the SDK's error builds itself ("codespace sdk code 2: tx parse error"), then the
// decoder's error, if any, after a colon. The submatch is the refusal's log, from "tx parse error" on.
// It is read at the start of the message, where the gateway writes it, as the gRPC list reads the same
// status (rpcInterfaceMessages, cosmosGRPCRows; MAG-6471).
//
// The gateway answers it under HTTP 500, as it answers every UNKNOWN, and not only to a broadcast
// (tx "AAAA", 2026-12-17): celestia-app's broadcast, whose CheckTx returns the decoder's error rather
// than a coded tx_response, and the decode api (POST /cosmos/tx/v1beta1/decode) on every Cosmos SDK
// chain probed, Celestia's and cosmoshub's, answer
//
//	{"code":2, "message":"codespace sdk code 2: tx parse error: invalid length; proto: invalid field number", "details":[]}
//
// and a GET of a stored transaction the node's binary cannot decode can answer the same (x/auth/tx's
// GetTx returns the decoder's error). The simulate api answers the same bytes with another message,
// the SDK's error text with its source and the gas it used ("...: tx parse error [...] with gas used:
// '1180'"), which is not read.
var cosmosGatewayTxDecodeRefusalStatus = regexp.MustCompile(`(?s)^(?:rpc error: code = [A-Za-z]+ desc = )?codespace sdk code 2: (tx parse error(?::.*)?)$`)

// CosmosGatewayTxDecodeRefusalMessage reads message, the message in the Cosmos SDK gRPC-gateway's
// error body, as the SDK's decode refusal (cosmosGatewayTxDecodeRefusalStatus) and writes it as the
// broadcast checker writes a refusal (CosmosTxRefusalMessage, code 2 of the sdk codespace):
//
//	cosmos tx refused: code 2, codespace sdk: tx parse error: invalid length; proto: invalid field number
//
// That is cosmoshub's 200 for the same bytes, a tx_response with code 2, as the checker reads it, and
// the refusal rows read both alike: CHAIN_TX_REJECTED, the endpoint not at fault. Only the REST reader
// of a broadcast write asks it (rpcInterfaceMessages.RestMessage.CheckResponseError): on any other
// request the same 500 keeps the reading of the rows (NODE_INTERNAL_ERROR), so a read is asked of
// another node, which may run another binary.
func CosmosGatewayTxDecodeRefusalMessage(message string) (string, bool) {
	match := cosmosGatewayTxDecodeRefusalStatus.FindStringSubmatch(message)
	if match == nil {
		return "", false
	}
	return CosmosTxRefusalMessage("sdk", 2, match[1]), true
}

// cosmosBroadcastTxDecodeRefusalPattern is the message CosmosGatewayTxDecodeRefusalMessage writes,
// with or without the direct-RPC sender's "HTTP <status>: " prefix. REST has no batch, so it is read
// at the start of the text only.
var cosmosBroadcastTxDecodeRefusalPattern = `^(?:HTTP \d+: )?` + regexp.QuoteMeta(CosmosTxRefusalMessage("sdk", 2, "tx parse error")) + `(?::|$)`

// cosmosBroadcastTxDecodeRefusal is a broadcast write's decode refusal under the gateway's 500, as
// the REST reader writes it (CosmosGatewayTxDecodeRefusalMessage): a row of the REST hold list
// (restWriteAnswersHeldUnderAStatus). The refusal rows give it its verdict (cosmosTxRefusalRows).
var cosmosBroadcastTxDecodeRefusal = codeAndMessageRegex(500, cosmosBroadcastTxDecodeRefusalPattern)

// cosmosBroadcastTxDecodeRefusalText reads the decode refusal where cosmosBroadcastTxDecodeRefusal
// reads it, whatever the status. The decoder's error can quote the transaction as it was sent (a
// message's type URL, in "unable to resolve type URL <url>"), so a reply's text that opens with the
// refusal is not read for a connection fault (DetectConnectionErrorInReplyText).
var cosmosBroadcastTxDecodeRefusalText = regexp.MustCompile(cosmosBroadcastTxDecodeRefusalPattern)

// restRefusalRows are the broadcast-refusal rows the REST reader's messages can carry, Cosmos's and
// Tron's. They open the generic REST table (init), and chainInterfaceVerdict runs them ahead of a
// family's REST chain rows.
var restRefusalRows = slices.Concat(cosmosTxRefusalRows, tronTxRefusalRows)

// chainInterfaceVerdict is the first row of table's family and transport that matches the error,
// or nil when none does. Only REST is read (see chainInterfaceErrorMappings), so a row keyed by
// another transport never decides anything. When the family has a list, the broadcast-refusal rows
// run first (restRefusalRows), so a refusal's log is read by its code and not by a chain row;
// refusalsRead reports that they ran, so ClassifyErrorIn reads the generic REST table from past
// them. For an application's text (fromApplication) it skips the rows that speak for the node, as
// ClassifyError's other tiers do.
func chainInterfaceVerdict(table map[ChainFamily]map[TransportType][]errorMapping, family ChainFamily, transport TransportType, errorCode int, errorMessage, loweredMessage string, fromApplication bool) (verdict *RouterError, refusalsRead bool) {
	if transport != TransportREST {
		return nil, false
	}
	rows := table[family][transport]
	if len(rows) == 0 {
		return nil, false
	}
	for _, list := range [2][]errorMapping{restRefusalRows, rows} {
		for _, mapping := range list {
			if fromApplication && speaksForTheNode(mapping.RouterError) {
				continue
			}
			if matchMapping(mapping.Matcher, errorCode, errorMessage, loweredMessage) {
				return mapping.RouterError, true
			}
		}
	}
	return nil, true
}

// restNodeSentence matches a REST node's own sentence at the start of the message, where the node
// writes it, with or without the direct-RPC sender's "HTTP <status>: " prefix. A node that quotes
// the request in an error, as the gRPC gateway's 400 for a path parameter does, writes the quote
// after its own words, so the sentence inside a quote is not read as the node's.
//
// A Cosmos gateway that reaches its gRPC service through an ABCI query (Cosmos SDK v0.45, and a
// later node with its gRPC server off) writes the service's status as grpc-go renders it, so its
// message opens with "rpc error: code = InvalidArgument desc = " ahead of the sentence. That lead
// is the node's own, and the sentence after it is read too.
func restNodeSentence(sentence string) ErrorMatcher {
	return MessageRegex(restNodeSentencePattern(sentence))
}

// restNodeSentencePattern is the regular expression restNodeSentence reads sentence with.
func restNodeSentencePattern(sentence string) string {
	return `(?i)^(?:HTTP \d+: )?(?:rpc error: code = [A-Za-z]+ desc = )?` + regexp.QuoteMeta(sentence)
}

// bitcoindSentence matches one of bitcoind's own sentences under -5 (RPC_INVALID_ADDRESS_OR_KEY):
// the message opens with sentence, in any case, behind the "HTTP <status>: " the router writes ahead
// of a non-2xx reply's text or without it (bitcoind answers a JSON-RPC 1.0 request's error with 500),
// and then holds each of words in turn. bitcoind writes these sentences as fixed text that opens the
// message. Its other errors under -5 quote the request after words of their own ("Invalid Bitcoin
// address: <output>", "'<expression>' is not a valid descriptor function", `Pubkey "<key>" must be a
// hex string`: bitcoind v32.1 src/rpc/rawtransaction_util.cpp:135, src/script/descriptor.cpp:2794,
// src/rpc/util.cpp:227), so a sentence inside such a quote is not read as the node's (MAG-6412), as
// restNodeSentence reads a REST node's.
func bitcoindSentence(sentence string, words ...string) ErrorMatcher {
	pattern := `(?i)^(?:HTTP \d+: )?` + regexp.QuoteMeta(sentence)
	for _, word := range words {
		pattern += `.*` + regexp.QuoteMeta(word)
	}
	return codeAndMessageRegex(bitcoinRPCInvalidAddressOrKey, pattern)
}

// familyScopedMatcher is a generic row read only on the chains of some families: one node
// software's wording, kept in the generic table so it keeps its place in the match order.
// ClassifyError skips it on a chain of any other family.
type familyScopedMatcher struct {
	ErrorMatcher
	families []ChainFamily
}

// onlyOn scopes a generic row to the chains of families.
func onlyOn(m ErrorMatcher, families ...ChainFamily) ErrorMatcher {
	return familyScopedMatcher{ErrorMatcher: m, families: families}
}

// ---------------------------------------------------------------------------
// A node's refusal of a broadcast transaction, inside an ordinary reply (MAG-5323, MAG-5451)
// ---------------------------------------------------------------------------
//
// Tendermint RPC's broadcast_tx_sync and broadcast_tx_commit, Cosmos gRPC's BroadcastTx, Cosmos
// REST's POST /cosmos/tx/v1beta1/txs, and Tron's /wallet/broadcasttransaction and
// /wallet/broadcasthex answer a refused transaction with HTTP 200 or gRPC OK. rpcInterfaceMessages
// flags those replies and writes a message that starts with what the node said, through
// CosmosTxRefusalMessage and TronTxRefusalMessage, and the rows below classify that message. Each
// set ends in a catch-all, so a flagged refusal is never UNKNOWN_ERROR: that is retryable and
// scored by the availability gate, which would blame a node for a client's re-sent transaction.
//
// The readers are chosen by the request (the method, the path), not by the chain, so the rows are
// Tier-1 on the transports those readers run on: CANTO serves Cosmos interfaces and is an EVM
// chain. The Cosmos rows also open the CosmosSDK Tier-2 list, where they must come before the rows
// that read a log's words. Anchored on a prefix no node writes, they match nothing else.

// cosmosTxRefusalPrefix starts every message CosmosTxRefusalMessage writes.
const cosmosTxRefusalPrefix = "cosmos tx refused: code "

// CosmosTxRefusalMessage is the message a Cosmos node's refusal of a broadcast transaction is
// classified by: its ABCI code, its codespace, and its log, which a refusal the SDK converts from a
// CometBFT error (tx already in mempool, mempool is full, tx too large) does not have.
//
//	cosmos tx refused: code 32, codespace sdk: account sequence mismatch, expected 7, got 6: incorrect account sequence
func CosmosTxRefusalMessage(codespace string, code uint32, log string) string {
	message := cosmosTxRefusalPrefix + strconv.FormatUint(uint64(code), 10)
	if codespace != "" {
		message += ", codespace " + codespace
	}
	if log != "" {
		message += ": " + log
	}
	return message
}

// cosmosTxDecodeRefusalData is ErrTxDecode's text as an error's own string writes it, the data of
// CometBFT's internal error for it (a regular expression, for cometBFTInternalError): the decoder's
// error, if any, then the SDK's description, then the error's source in brackets on some builds, up
// to the end of the text or of a batch element. The decoder's error can hold commas, never a batch's
// ",-," separator, so the row reads one element's data. The source is read as any bracketed text
// without a comma: a write reads a copy's 5xx body after the router withheld what looks like a secret
// in it (utils.RedactSecrets), which turns "[cosmos/cosmos-sdk@v0.50.13/x/auth/tx/decoder.go:23]"
// into "[cosmos/cosmos-sdk@v0.50.13/[redacted]]".
const cosmosTxDecodeRefusalData = `(?:(?:[^,]|,[^-])*: )?tx parse error(?: \[[^,]*\])?(?:$|,-,)`

// cosmosTxDecodeRefusal is CometBFT's internal error for the SDK's decode refusal
// (cosmosTxDecodeRefusalData): a row of the JSON-RPC table, and one a write does not take as the
// node's answer under a non-2xx status (writeAnswersHeldUnderAStatus).
var cosmosTxDecodeRefusal = cometBFTInternalError(cosmosTxDecodeRefusalData)

// cosmosTxDecodeRefusalQuote reads the decode refusal where cosmosTxDecodeRefusal reads it, whatever
// the code. The decoder's error ahead of the SDK's description can quote the transaction as it was sent
// (a message's type URL, in "unable to resolve type URL <url>"), so a reply's text that holds the
// refusal is not read for a connection fault (DetectConnectionErrorInReplyText).
var cosmosTxDecodeRefusalQuote = regexp.MustCompile(cometBFTInternalErrorLead + cosmosTxDecodeRefusalData)

// writeAnswersHeldUnderAStatus are the JSON-RPC rows whose verdict the registry flags as the node's
// answer to a write (RouterError.WriteAnswerForwarded), but which a write does not take from a copy's
// reply under a non-2xx status (WriteAnswerHeldUnderAStatus). Such a copy stays one that may have
// run, as a non-2xx copy other than a 401, 402, 403 or 429 is under rulebook R-L, and as it was
// before the row read it.
//
// CometBFT answers a GET request's failure under HTTP 500. Read as NODE_INTERNAL_ERROR, the decode
// refusal there gave a write OUTCOME_UNKNOWN, and it still does (MAG-6471): a row that is new to a
// write's answer under a status does not join the rows that forwarded such a copy before it. Under a
// 2xx the reply is forwarded as it always was. The endpoint's health and the session's score read
// the row's verdict under every status.
var writeAnswersHeldUnderAStatus = []errorMapping{
	{cosmosTxDecodeRefusal, RouterErrorChainTxRejected},
}

// WriteAnswerHeldUnderAStatus reports whether verdict, the reading of a write copy's JSON-RPC error
// with errorCode and errorMessage under a non-2xx status, is a held row's
// (writeAnswersHeldUnderAStatus). An earlier row that reads the same text to the same verdict is held
// with it: a held copy is unknown, which never tells a client to sign again.
func WriteAnswerHeldUnderAStatus(verdict *RouterError, errorCode int, errorMessage string) bool {
	return heldIn(writeAnswersHeldUnderAStatus, verdict, errorCode, errorMessage)
}

// restWriteAnswersHeldUnderAStatus are the REST rows whose verdict the registry flags as the node's
// answer to a write, but which a write does not take from a copy's reply under its status
// (RESTWriteAnswerHeldUnderAStatus), as writeAnswersHeldUnderAStatus are on JSON-RPC.
//
// A JSON 500 whose verdict excuses the endpoint is claimed as the node's answer
// (ChainClaimsServerErrorReply), and a write forwards a claimed reply whose verdict the registry
// flags. The gateway's decode refusal of a broadcast was NODE_INTERNAL_ERROR before the REST reader
// wrote it as a refusal (CosmosGatewayTxDecodeRefusalMessage, MAG-6471): a write read its copy as one
// that may have run, and the client got OUTCOME_UNKNOWN. It still does: whether a REST write's copy
// refused it is the chain's REST write rows' to say (rulebook R-L), and those rows act only where they
// are on; they read the copy's body as the node wrote it. The endpoint's health and the session's
// score read the refusal's verdict.
//
// TON's rows are held for the same reason, and a stronger one (MAG-6272): a wallet answers a message
// that already ran as it answers any stale one, so the refusal does not say the write did not run.
var restWriteAnswersHeldUnderAStatus = slices.Concat([]errorMapping{
	{cosmosBroadcastTxDecodeRefusal, RouterErrorChainTxRejected},
}, tonRESTRows)

// RESTWriteAnswerHeldUnderAStatus reports whether verdict, the reading of a REST write copy's reply
// under status, with errorMessage as the REST reader reads it from the body, is a held row's
// (restWriteAnswersHeldUnderAStatus). An earlier row that reads the same text to the same verdict is
// held with it, as on JSON-RPC.
func RESTWriteAnswerHeldUnderAStatus(verdict *RouterError, status int, errorMessage string) bool {
	return heldIn(restWriteAnswersHeldUnderAStatus, verdict, status, errorMessage)
}

// heldIn reports whether one of rows reads errorCode and errorMessage to verdict.
func heldIn(rows []errorMapping, verdict *RouterError, errorCode int, errorMessage string) bool {
	loweredMessage := strings.ToLower(errorMessage)
	for _, held := range rows {
		if held.RouterError == verdict && matchMapping(held.Matcher, errorCode, errorMessage, loweredMessage) {
			return true
		}
	}
	return false
}

// sdkTxRefused matches CosmosTxRefusalMessage's message for one code of the Cosmos SDK's own
// codespace, sdk, with or without the direct-RPC sender's "HTTP <status>: " prefix.
func sdkTxRefused(code uint32) ErrorMatcher {
	return MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(cosmosTxRefusalPrefix+strconv.FormatUint(uint64(code), 10)+", codespace sdk") + `(?::|$)`)
}

// cosmosTxRefusalRows classify a refused Cosmos transaction by its code (cosmos-sdk
// types/errors/errors.go). A broadcast's code is CheckTx's, so it comes from the ante handler, or
// from the SDK's conversion of a CometBFT error. Each is about the transaction or the chain, never
// the node's health, so every row is a non-retryable chain error that keeps the availability gate
// off the node. Some are the node's own view of the transaction: a lagging node's sequence (32),
// its minimum gas price (13), its mempool (19, 20); the registry already answers "mempool is full"
// with CHAIN_MEMPOOL_FULL, not at fault.
var cosmosTxRefusalRows = []errorMapping{
	{sdkTxRefused(32), RouterErrorChainInvalidSequence},  // ErrWrongSequence: account sequence mismatch
	{sdkTxRefused(19), RouterErrorChainTxAlreadyKnown},   // ErrTxInMempoolCache: tx already in mempool
	{sdkTxRefused(13), RouterErrorChainInsufficientFee},  // ErrInsufficientFee
	{sdkTxRefused(5), RouterErrorChainInsufficientFunds}, // ErrInsufficientFunds
	{sdkTxRefused(4), RouterErrorChainInvalidSignature},  // ErrUnauthorized: signature verification failed
	{sdkTxRefused(9), RouterErrorChainAccountNotFound},   // ErrUnknownAddress: the signer's account does not exist
	{sdkTxRefused(11), RouterErrorChainOutOfGas},         // ErrOutOfGas, in the ante handler
	{sdkTxRefused(20), RouterErrorChainMempoolFull},      // ErrMempoolIsFull
	{sdkTxRefused(21), RouterErrorChainTxTooLarge},       // ErrTxTooLarge
	// Any other code, of any codespace: a module's own refusal, a timeout height, a bad memo.
	{MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(cosmosTxRefusalPrefix) + `\d`), RouterErrorChainTxRejected},
}

// tronTxRefusalPrefix starts every message TronTxRefusalMessage writes.
const tronTxRefusalPrefix = "tron tx refused: "

// TronTxRefusalMessage is the message a Tron node's refusal of a broadcast transaction is classified
// by: its response code (java-tron's Return.response_code) and its message.
//
//	tron tx refused: SIGERROR: Validate signature error: miss sig or contract
func TronTxRefusalMessage(code, message string) string {
	if message == "" {
		return tronTxRefusalPrefix + code
	}
	return tronTxRefusalPrefix + code + ": " + message
}

// tronTxRefused matches TronTxRefusalMessage's message for any of the given response codes, with or
// without the direct-RPC sender's "HTTP <status>: " prefix.
func tronTxRefused(codes ...string) ErrorMatcher {
	return MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(tronTxRefusalPrefix) + `(?:` + strings.Join(codes, "|") + `)(?::|$)`)
}

// tronTxRefusedSaying matches TronTxRefusalMessage's message for one response code and one exact
// message, with or without the direct-RPC sender's "HTTP <status>: " prefix.
func tronTxRefusedSaying(code, message string) ErrorMatcher {
	return MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(TronTxRefusalMessage(code, message)) + `$`)
}

// tronTxRefusalRows classify a refused Tron transaction by its response code. java-tron checks the
// node before the transaction:
//   - NO_CONNECTION, NOT_ENOUGH_EFFECTIVE_CONNECTION: the node has too few peers to broadcast
//     anything. That is the node's health, as XRPL's noNetwork is: retried elsewhere, and at fault.
//   - SERVER_BUSY: too many transactions pending. Healthy but busy, as XRPL's tooBusy: held off,
//     not scored, and nothing was broadcast.
//
// One NOT_ENOUGH_EFFECTIVE_CONNECTION comes after the transaction instead: "P2P broadcast failed."
// java-tron sends it once pushTransaction has taken the transaction into the node's pending pool,
// when no peer still needed it from this node, because each had already announced it
// (Wallet.broadcastTransaction, AdvService.fastBroadcastTransaction). The node and its peers hold
// the transaction, which is what a node sees when another node of the same broadcast spread it
// first. That is neither the node's health nor a refusal: it is read as a transaction already known.
//
// Every other code is about the transaction, the same from every node, and keeps the availability
// gate off the node: a bad signature, a transaction already known, one too big, an account that
// cannot pay for its bandwidth, and, through the catch-all, CONTRACT_VALIDATE_ERROR,
// CONTRACT_EXE_ERROR, TAPOS_ERROR, TRANSACTION_EXPIRATION_ERROR, BLOCK_UNSOLIDIFIED and OTHER_ERROR.
var tronTxRefusalRows = []errorMapping{
	{tronTxRefusedSaying("NOT_ENOUGH_EFFECTIVE_CONNECTION", "P2P broadcast failed."), RouterErrorChainTxAlreadyKnown},
	{tronTxRefused("NO_CONNECTION", "NOT_ENOUGH_EFFECTIVE_CONNECTION"), RouterErrorNodeServiceUnavailable},
	{tronTxRefused("SERVER_BUSY"), RouterErrorNodeRateLimited},
	{tronTxRefused("SIGERROR"), RouterErrorChainInvalidSignature},
	{tronTxRefused("DUP_TRANSACTION_ERROR"), RouterErrorChainTxAlreadyKnown},
	{tronTxRefused("TOO_BIG_TRANSACTION_ERROR"), RouterErrorChainTxTooLarge},
	{tronTxRefused("BANDWITH_ERROR"), RouterErrorChainInsufficientFunds}, //nolint:misspell // java-tron's spelling
	{MessageRegex(`^(?:HTTP \d+: )?` + regexp.QuoteMeta(tronTxRefusalPrefix)), RouterErrorChainTxRejected},
}

// ---------------------------------------------------------------------------
// Tier 1: Generic error mappings, partitioned by transport type.
// Evaluated in declaration order — first match wins.
// Matchers MUST be ordered most-specific first.
// A row in one node software's words is read only on the chains whose nodes write them:
// onlyOn scopes it to families, onlyWhereEVMJSONRPC to the chains that serve EVM JSON-RPC.
// ---------------------------------------------------------------------------

// evmJSONRPCScopedMatcher is a generic row in the EVM node software's words (geth and its forks,
// Erigon, Nethermind, Besu), read only on a chain that serves EVM JSON-RPC
// (ChainScope.ServesEVMJSONRPC), where it keeps its place in the match order. The scope is the
// chain's, not its family's: Sei's node writes geth's words on a chain of the Cosmos SDK family.
type evmJSONRPCScopedMatcher struct {
	ErrorMatcher
}

// onlyWhereEVMJSONRPC scopes a generic row to the chains that serve EVM JSON-RPC.
func onlyWhereEVMJSONRPC(m ErrorMatcher) ErrorMatcher {
	return evmJSONRPCScopedMatcher{ErrorMatcher: m}
}

// INVARIANT: genericErrorMappings is populated at package-init time — first by
// this literal, then extended by the init() function below which appends
// shared HTTP status matchers per transport. After init returns it is never
// mutated, so ClassifyError can read it lock-free on the hot path. Any future
// dynamic registration must add explicit synchronisation.
var genericErrorMappings = map[TransportType][]errorMapping{
	TransportJsonRPC: slices.Concat([]errorMapping{
		// --- Code-based matchers first (more precise than substring matching) ---

		// Standard JSON-RPC 2.0 codes
		{CodeEquals(-32601), RouterErrorNodeMethodNotFound},
		// -32700 and -32600 from a node are not the caller's mistake (rulebook Part IV, Appendix C row
		// 13; MAG-5248 item 4). The router parsed the request and checked its shape before sending
		// it. Parsers differ, so a node that cannot parse it, like one that calls it invalid, cannot
		// serve it here (C3): another provider is asked, and neither node is blamed. A vendor's -32600
		// for a method it does not serve (Alchemy's "Unsupported method: <m> on <NETWORK>") needs no
		// row of its own any more: every -32600 is now what that row made it, a node's refusal
		// another provider may not share.
		{CodeEquals(-32700), RouterErrorNodeParseError},
		{CodeEquals(-32600), RouterErrorNodeRefusedRequest},
		{CodeEquals(-32602), RouterErrorUserInvalidParams},
		// CometBFT's -32603 "Internal error", by the reason in its data (MAG-5325; cometbft v0.38
		// mempool/errors.go, rpc/core). None is the endpoint failing: the transaction is a
		// duplicate, too big, or met a full mempool; the height or transaction is outside what
		// this node holds, and another node may hold it; or the transaction passed CheckTx and was
		// not committed within the node's timeout, which says nothing of the node and leaves the
		// transaction able to land (NODE_ABORTED, as Sui's answer of the same kind). Any other
		// data stays NODE_INTERNAL_ERROR below.
		{cometBFTInternalError(`tx already exists in cache`), RouterErrorChainTxAlreadyKnown},
		{cometBFTInternalError(`mempool is (?:full|still rechecking)`), RouterErrorChainMempoolFull},
		{cometBFTInternalError(`Tx too large\. Max size is`), RouterErrorChainTxTooLarge},
		// The mempool's pre-check against the block's data size (mempool.PreCheckMaxBytes, set from the
		// consensus params, so every node of the chain says the same).
		{cometBFTInternalError(`tx pre check: tx size is too big`), RouterErrorChainTxTooLarge},
		// The Cosmos SDK's refusal of bytes that do not decode as a transaction (ErrTxDecode, sdk 2),
		// from an application whose CheckTx returns the decoder's error rather than a coded response,
		// as celestia-app's does (MAG-6471). CometBFT answers it as its internal error, which some
		// builds end with the error's source:
		//   Internal error: invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/x/auth/tx/decoder.go:23]
		// Not the node failing: the node refused the bytes before the SDK's CheckTx ran, so they did
		// not run there. Nodes on the chain's binary decode alike; a node on another binary may not, as
		// the decoder resolves each message's type in the node's own registry. The client gets the
		// node's answer, as before. A write under a non-2xx status keeps main's answer, that the copy
		// may have run (writeAnswersHeldUnderAStatus). The SDK's own sentence, the same on every Cosmos
		// SDK chain, as abciQueryHeightRefusal's are (cosmosTxDecodeRefusalData).
		{cosmosTxDecodeRefusal, RouterErrorChainTxRejected},
		{cometBFTInternalError(`height \d+ is not available, lowest height is`), RouterErrorChainStatePruned},
		{cometBFTInternalError(`height \d+ must be less than or equal to the current blockchain height`), RouterErrorChainBlockNotFound},
		// Cosmos SDK's answer to an abci_query for a height this node does not hold, inside an
		// ordinary reply (baseapp CreateQueryContext, v0.47 to v0.53): its state for the height is
		// pruned, a pruned row; or the height is past its own, a behind row. An abci_query that
		// failed is the application's answer (MAG-5248 item 10) unless a row marks it so (rulebook
		// Part I, Tendermint RPC: "unless a chain row marks its code as a not-found or behind row",
		// C3): another node, an archive node or one further on, is asked and none is blamed. The
		// SDK's own sentence under its own code, in codespace sdk, the same on every Cosmos SDK
		// chain, as CometBFT's rows above are on every CometBFT chain (abciQueryHeightRefusal).
		{abciQueryHeightRefusal(`18|38`, `failed to load state at height \d+; `), RouterErrorChainStatePruned},
		{abciQueryHeightRefusal(`26`, `cannot query with height in the future`), RouterErrorChainBlockNotFound},
		{cometBFTInternalError(`tx \([0-9A-Fa-f]*\) not found`), RouterErrorChainTxNotFound},
		{cometBFTInternalError(`timed out waiting for tx to be included in a block`), RouterErrorNodeAborted},
		// CometBFT's refusals of a WebSocket subscribe (rpc/core/events.go, libs/pubsub): the
		// connection already holds as many subscriptions as the node allows one client, or already
		// holds this one; or the node already serves as many subscribing clients as it allows. The
		// router puts many clients' subscriptions on one upstream connection and CometBFT allows a
		// client 5 by default, so the first is routine. None is the endpoint failing: the first two
		// are neither scored nor held off, and the last holds the url off for subscriptions.
		// Each is read as a whole reply (cometBFTSubscribeRefusal). broadcast_tx_commit checks the two
		// limits before it sends the transaction, and refuses in the same words: a relay refused so is
		// neither scored nor held off, since only the WebSocket manager acts on the last.
		{cometBFTSubscribeRefusal(`max_subscriptions_per_client \d+ reached`), RouterErrorNodeSubscriptionLimit},
		{cometBFTSubscribeRefusal(`already subscribed`), RouterErrorNodeSubscriptionLimit},
		{cometBFTSubscribeRefusal(`max_subscription_clients \d+ reached`), RouterErrorNodeSubscriptionCapacity},
		// A request CometBFT cannot serve as asked: wrong on every node, the caller's mistake, answered
		// by the first node and blamed on none (cometBFTRequestRows; DetectConnectionErrorInReplyText
		// reads the sentences that can quote the request). Evidence the node could not store stays
		// NODE_INTERNAL_ERROR below.
	}, cometBFTRequestRows, []errorMapping{
		// A blockchain range is clamped to this node's base and height before its bounds are compared,
		// and a page is counted from this node's own index, so another node may serve either: data
		// scope, asked elsewhere and blamed on none.
		{cometBFTInternalError(`min height \d+ can't be greater than max height \d+`), RouterErrorChainDataNotAvailable},
		{cometBFTInternalError(`page should be within \[1, \d+\] range, given \d+`), RouterErrorChainDataNotAvailable},
		// A node's answer about its own configuration or what it keeps (rpc/core and state, the same
		// sentences in v0.34, v0.37, v0.38 and v1.0); none is the node failing.
		//   - A capability its config leaves out, which another node may have: asked elsewhere,
		//     blamed on none. Indexing switched off (tx_index.indexer = "null"); the psql indexer,
		//     which writes to Postgres and serves no lookup or search (state/indexer/sink/psql); and
		//     ABCI results it is configured not to keep (storage.discard_abci_responses: "abci
		//     responses" up to v0.37, "finalize block responses" from v0.38).
		//   - A genesis it keeps in chunks, which genesis does not serve, only genesis_chunked. Every
		//     node of the chain answers it alike, since the chunk size is fixed (16 MiB): the request
		//     ends with the first node's answer, and none is blamed.
		//   - ABCI results, a validator set or consensus params it does not hold for a height inside
		//     its block range (state it pruned, or never had after a state sync) are data scope, as a
		//     pruned height is. v0.34 to v1.0 write the database's error after the consensus params'.
		{cometBFTInternalError(`(?:transaction|block) indexing is disabled`), RouterErrorNodeMethodNotSupported},
		{cometBFTInternalError(`the (?:TxIndexer\.(?:Get|Search)|BlockIndexer\.Search) method is not supported`), RouterErrorNodeMethodNotSupported},
		{cometBFTInternalError(`node is not persisting (?:abci|finalize block) responses`), RouterErrorNodeMethodNotSupported},
		{cometBFTInternalError(`genesis response is large, please use the genesis_chunked API instead`), RouterErrorChainResponseTooLarge},
		{cometBFTInternalError(`could not find (?:results|validator set|consensus params) for height #\d+`), RouterErrorChainDataNotAvailable},
		// A batch is classified with its HTTP status for a code, so the -32603 row below never
		// reaches an element, and on main a batch's internal error was UNKNOWN_ERROR: retried, and
		// not the endpoint's fault. An element's internal error whose data no row above reads keeps
		// that verdict, and its data reaches no message row after this one. Not NODE_INTERNAL_ERROR:
		// a batch joins its elements' texts, and an element that echoes what the caller sent can
		// write this row's words, so the row must not blame anyone. Anchored on an element's start,
		// so a 4xx's status pass ("HTTP 413: ...") still reaches its status row; a single reply's
		// own JSON-RPC code skips it, and so does a revert, which the revert row below reads first
		// (batchElementInternalError).
		{batchElementInternalError(), RouterErrorUnknown},
		{CodeEquals(-32603), RouterErrorNodeInternalError},

		// EIP-1474 server error codes
		{CodeEquals(-32001), RouterErrorNodeResourceNotFound},    // "Resource not found"
		{CodeEquals(-32002), RouterErrorNodeResourceUnavailable}, // "Resource unavailable"
		{CodeEquals(-32003), RouterErrorChainTxRejected},         // "Transaction rejected"
		{CodeEquals(-32004), RouterErrorNodeMethodNotSupported},  // "Method not supported"
		{CodeEquals(-32005), RouterErrorNodeLimitExceeded},       // "Limit exceeded"

		// --- Message-based matchers (for -32000 catch-all and codeless errors) ---

		// A revert first. Its message carries the contract's own reason string ("execution reverted:
		// <reason>"), and that reason can say anything: "rate limit exceeded", "method not found",
		// "node is syncing". Read by any row below, the contract's words became the node's verdict:
		// a revert whose reason mentioned a rate limit was filed as the provider rate-limiting us,
		// so a healthy provider was held off and the request retried elsewhere (MAG-5385). The code
		// rows above still decide first: a node that answers with one of those codes said so itself.
		{MessageContains("execution reverted"), RouterErrorChainExecutionReverted},

		// Unsupported methods (message-based fallback for nodes that use -32000).
		// Matchers here must be tightly scoped: NodeMethodNotFound is a node
		// refusal, retried on another provider and kept off the endpoint's score
		// (MAG-2771), so a false positive sends a caller's mistake or a revert to a
		// peer instead of returning it. When in doubt, require the literal word
		// "method" to appear alongside the trigger phrase.
		{MessageContains("method not found"), RouterErrorNodeMethodNotFound},
		{MessageContains("method not supported"), RouterErrorNodeMethodNotSupported},
		// A vendor's own wording decides nothing outside a chain row (MAG-5248, decided 12 Nov). Two
		// rows were removed here once an error no row reads stopped counting against the provider
		// (items 2 and 3): Tatum's "pending state is not supported" (MAG-5021) and the generic
		// "<method|rpc|endpoint|api> ... is not available". Without a row each is unknown: asked of
		// another provider and not held against this one, which is what the rows were for.
		{MessageContains("unknown method"), RouterErrorNodeMethodNotFound},
		{MessageContains("method does not exist"), RouterErrorNodeMethodNotFound},
		{MessageRegex(`(?i)method .* does not exist`), RouterErrorNodeMethodNotFound},
		// "invalid method" — match only when the phrase is terminal, quoted, or
		// followed by "name"/colon. This rejects "invalid method argument",
		// "invalid method parameters", "invalid method signature", etc., which
		// would otherwise send a user-input error to another provider.
		{MessageRegex(`(?i)invalid method(?:\s*$|\s*[:'"]|\s+name\b)`), RouterErrorNodeMethodNotFound},
		// QuickNode's "blocked method" row is gone with the -32000 catch-all (MAG-5248 vendor rows,
		// item 2): its words fall to unknown, retried and not blamed.

		// --- User input validation (Layer D) ---
		// These must be ordered BEFORE the broader chain-transaction matchers so
		// "invalid address" / "invalid block number" don't leak into -32000 catch-all.
		// Matchers are deliberately tight: false positives would silently
		// classify real chain errors as user input errors (Retryable=false),
		// stopping retries that could have succeeded on another provider.
		//
		// Block format: "hex string without 0x prefix" is Geth's exact phrase;
		// "invalid block number" and "invalid block hash" are generic.
		{MessageContains("hex string without 0x prefix"), RouterErrorUserInvalidBlockFormat}, // Geth
		{MessageContains("invalid block number"), RouterErrorUserInvalidBlockFormat},
		{MessageContains("invalid block hash"), RouterErrorUserInvalidBlockFormat},
		// Address format: "bad address checksum" is Geth; bare "invalid address"
		// covers most EVM variants.
		{MessageContains("bad address checksum"), RouterErrorUserInvalidAddress},
		{MessageContains("invalid address"), RouterErrorUserInvalidAddress},
		// Hex encoding: "hex string has odd length" is Geth's exact phrase; bare
		// "invalid hex" is a common catch-all but placed last so the more
		// specific phrases (block, address) win first.
		{MessageContains("hex string has odd length"), RouterErrorUserInvalidHex}, // Geth
		{MessageContains("invalid hex"), RouterErrorUserInvalidHex},

		// Rate limiting. A rate limit is read by the HTTP status (429, the prefix ahead of every row)
		// and by a provider's own code and sentence together (the rows below). The wording rows,
		// "rate limit" and "too many requests" anywhere in a node's message on every chain, and the
		// 429 a gateway mirrors into a body's code (MAG-4165), are gone (MAG-5248 vendor rows, decided
		// 12 Nov; Part I R-0.2): a vendor's words decide nothing outside a chain row, and since items 2
		// and 3 an error no row reads is unknown, retried on another provider, not held against this
		// one and not paused. Tatum's -16429 "Too many requests to upstream" under HTTP 200 is such an
		// error (Omer, 15 Nov). A node's "enhance_your_calm" is no rate limit: that HTTP/2 signal is
		// the transport's, read by the connection rows (stringConnectionFallbacks).
		//
		// proxyd, the gateway in front of many public OP-stack and Base endpoints, refuses a caller
		// over its limit with -32016 "over rate limit" or -32017 "sender is over rate limit" inside
		// an HTTP 200, also as a batch element or a WebSocket message, where no code reaches the
		// classifier. Its own sentence, anchored at the start and read on EVM chains only, since
		// Solana owns -32016 (MAG-5487). With the wording rows gone (MAG-5248), this row and Ankr's
		// below decide.
		{onlyOn(MessageRegex(`^(?:HTTP \d+: )?(?:sender is )?over rate limit\b`), ChainFamilyEVM), RouterErrorNodeRateLimited},
		// Providers that refuse a caller over its limit inside an HTTP 200 under a code of their own,
		// read by the code and the provider's own sentence together, so neither decides alone
		// (MAG-5487). Ankr answers -32090 "Too many requests"; the code alone would also read the
		// router's own -32090..-32099 replies (MAG-5247) from a router in front of another. QuickNode
		// answers -32007 "<n>/second request limit reached"; Solana's own -32007 is decided by its
		// family's rows, which run first.
		{CodeAndMessage(-32090, "too many requests"), RouterErrorNodeRateLimited},
		{CodeAndMessage(-32007, "request limit reached"), RouterErrorNodeRateLimited},

		// Chain transaction errors, in the EVM node software's words (Geth, Erigon, Nethermind), so read
		// on a chain that serves EVM JSON-RPC (rulebook R-0.2), as the duplicate rows below are. Each
		// verdict ends the request on the first node, and none blames it: read on every chain, any
		// chain's error that happened to say "nonce too low" or "underpriced", a read's included, was
		// the EVM verdict (MAG-5854). Another chain's own words for the same refusals are its rows:
		// XRPL tefPAST_SEQ and terPRE_SEQ, Starknet 52 to 54, the Cosmos SDK's sequence and fee rows
		// and its broadcast codes, bitcoind's -6, -25 and -26, Stellar's TRY_AGAIN_LATER.
		{onlyWhereEVMJSONRPC(MessageContains("nonce too low")), RouterErrorChainNonceTooLow},
		{onlyWhereEVMJSONRPC(MessageContains("nonce is too low")), RouterErrorChainNonceTooLow}, // Nethermind processor
		{onlyWhereEVMJSONRPC(MessageContains("nonce too high")), RouterErrorChainNonceTooHigh},
		{onlyWhereEVMJSONRPC(MessageContains("nonce is too high")), RouterErrorChainNonceTooHigh}, // Nethermind processor
		// "insufficient funds" is not the EVM node software's alone, so it is read on every chain: the
		// Cosmos SDK writes it (x/bank's ErrInsufficientFunds, in a failed abci_query's log, such as a
		// simulation's), and so do bitcoind's wallet calls (-4 "Insufficient funds", fundrawtransaction)
		// and Solana's own sentences ("Insufficient funds for fee", "... with insufficient funds for
		// rent", which its -32002 row reads first unless a batch hides the code).
		{MessageContains("insufficient funds"), RouterErrorChainInsufficientFunds},                               // Geth + Erigon, and others
		{onlyWhereEVMJSONRPC(MessageContains("insufficientfunds")), RouterErrorChainInsufficientFunds},           // Nethermind PascalCase
		{onlyWhereEVMJSONRPC(MessageContains("insufficient maxfeeper")), RouterErrorChainInsufficientFunds},      // Nethermind: "insufficient MaxFeePerGas..."
		{onlyWhereEVMJSONRPC(MessageContains("insufficient sender balance")), RouterErrorChainInsufficientFunds}, // Nethermind
		{onlyWhereEVMJSONRPC(MessageContains("intrinsic gas too low")), RouterErrorChainGasTooLow},               // Geth
		{onlyWhereEVMJSONRPC(MessageContains("intrinsicgas")), RouterErrorChainGasTooLow},                        // Erigon: "IntrinsicGas"
		{onlyWhereEVMJSONRPC(MessageContains("gas limit below intrinsic gas")), RouterErrorChainGasTooLow},       // Nethermind
		{onlyWhereEVMJSONRPC(MessageContains("exceeds block gas limit")), RouterErrorChainGasLimitExceeded},
		{onlyWhereEVMJSONRPC(MessageContains("replacement transaction underpriced")), RouterErrorChainTxReplacementUnderpriced},
		{onlyWhereEVMJSONRPC(MessageContains("could not replace existing tx")), RouterErrorChainTxReplacementUnderpriced}, // Erigon
		{onlyWhereEVMJSONRPC(MessageContains("transaction underpriced")), RouterErrorChainTxUnderpriced},                  // Geth
		{onlyWhereEVMJSONRPC(MessageContains("underpriced")), RouterErrorChainTxUnderpriced},                              // Erigon: bare "underpriced"
		{onlyWhereEVMJSONRPC(MessageContains("fee too low")), RouterErrorChainTxUnderpriced},                              // Erigon: "fee too low"
		// A duplicate submission, in the EVM node software's words, so read on a chain that serves EVM
		// JSON-RPC (rulebook R-0.2, R-L): an EVM chain, Quai (go-quai keeps geth's ErrAlreadyKnown at
		// -32000), and a chain of another family whose spec enables eth_sendRawTransaction, such as
		// Sei, whose node sends geth's -32000 "already known". Read on every chain, any chain's error
		// that said "already known" was a duplicate: a read ended on the first node and the node was
		// never blamed (MAG-5489). Another chain's duplicate is its own row (XRPL tefALREADY, Bitcoin
		// -27, Starknet 59).
		{onlyWhereEVMJSONRPC(MessageContains("already known")), RouterErrorChainTxAlreadyKnown}, // Geth + Erigon, go-quai, Sei
		{onlyWhereEVMJSONRPC(MessageContains("alreadyknown")), RouterErrorChainTxAlreadyKnown},  // Nethermind PascalCase
		// Besu answers a duplicate submission with -32000 "Known transaction", which otherwise falls
		// to the -32000 code as a retryable NODE_SERVER_ERROR and blames a healthy node for every
		// broadcast it loses (MAG-4032). Word-bounded, so "unknown transaction ..." is not read as a
		// duplicate.
		{onlyWhereEVMJSONRPC(MessageRegex(`(?i)\bknown transaction\b`)), RouterErrorChainTxAlreadyKnown},
		{onlyWhereEVMJSONRPC(MessageContains("txpool is full")), RouterErrorChainMempoolFull},
		{onlyWhereEVMJSONRPC(MessageContains("max fee per gas less than block base fee")), RouterErrorChainMaxFeeBelowBase},
		// Node is still catching up to the chain head. NEAR carries its own
		// Tier-2 matcher (CHAIN_NEAR_NOT_SYNCED_YET), so this Tier-1 matcher
		// only fires for chains that surface a generic string message. The
		// phrase is tightly bounded to avoid matching unrelated "syncing"
		// contexts (e.g. a smart contract whose name contains "sync").
		{MessageContains("node is syncing"), RouterErrorNodeSyncing},
		{MessageContains("node is still syncing"), RouterErrorNodeSyncing},
		{MessageContains("catching up to the chain"), RouterErrorNodeSyncing},

		// Tx size limits — Geth/Erigon variants
		{MessageContains("oversized data"), RouterErrorChainTxTooLarge},           // Geth
		{MessageContains("transaction size exceeds"), RouterErrorChainTxTooLarge}, // Erigon
		{MessageContains("tx too large"), RouterErrorChainTxTooLarge},
		// Invalid signature — Tier-2 Solana (code 3306) runs first and wins
		// for the Solana family, so this generic matcher only fires for
		// non-Solana chains that use a free-form error message.
		{MessageContains("invalid signature"), RouterErrorChainInvalidSignature},
		{MessageContains("signature verification failed"), RouterErrorChainInvalidSignature},

		// Chain execution errors ("execution reverted" is read first, above the other message rows)
		{MessageContains("out of gas"), RouterErrorChainOutOfGas},
		{MessageContains("stack limit reached"), RouterErrorChainStackOverflow},
		{MessageContains("invalid opcode"), RouterErrorChainInvalidOpcode},
		{MessageContains("write protection"), RouterErrorChainWriteProtection},
		// EIP-170 contract bytecode size limit. Geth/Erigon emit this as
		// "max code size exceeded" during contract creation.
		{MessageContains("max code size exceeded"), RouterErrorChainContractSizeExceeded},
		// Polygon zkEVM prover exceeded the circuit counter budget
		// (arithmetic, keccak, storage, etc.). zkEVMs speak EVM JSON-RPC
		// so this matcher sits in the generic Tier-1 block rather than a
		// family-scoped Tier-2 entry.
		{MessageContains("out of counters"), RouterErrorChainZkEVMOutOfCounters},

		// Chain state/data errors
		{MessageContains("missing trie node"), RouterErrorChainStatePruned},
		{MessageContains("historical state"), RouterErrorChainStatePruned},
		{MessageContains("block not found"), RouterErrorChainBlockNotFound},
		{MessageRegex(`(?i)block #?\w+ not found`), RouterErrorChainBlockNotFound},
		{MessageContains("transaction not found"), RouterErrorChainTxNotFound},  // some nodes return an error instead of null
		{MessageContains("receipt not found"), RouterErrorChainReceiptNotFound}, // Cosmos-EVM variant
		{MessageContains("response is too big"), RouterErrorChainLogResponseTooLarge},
		{MessageContains("exceeded max limit"), RouterErrorChainLogResponseTooLarge},

		// Truncated node responses — historically mapped to NODE_INTERNAL_ERROR
		// but this is a transport-layer symptom (connection closed mid-body /
		// reset by proxy) rather than the node signaling an application error.
		// Classifying it alongside PROTOCOL_CONNECTION_RESET lets endpoint-
		// health tracking treat it as a retryable connection failure, which
		// matches the production traces observed in commit 3136d4f35.
		{MessageContains("unexpected end of JSON input"), RouterErrorConnectionReset},

		// geth's refusals of the transaction itself, in geth's own words (MAG-5268). Every geth node
		// at the same head refuses the same transaction, and the call added nothing to the pool.
		// Without these rows each fell to -32000's NODE_SERVER_ERROR: another node was asked the same
		// thing, and the endpoint was blamed for the caller's transaction. Each row reads geth's code,
		// -32000 (rpc/json.go L149-L156: no pool or core error carries a code of its own), so neither
		// a Tendermint RPC reply on a chain that also serves EVM JSON-RPC (see
		// chainInterfaceErrorMappings) nor a gateway's own code is read as geth's. eth_call and
		// eth_estimateGas wrap some of the same sentences ("err: %w (supplied gas %d)", "failed with
		// %d gas: %w"), and are the call's own fault there too.
		//
		// Sources are geth v1.17.11, commit 8f1cb155. Before v1.17.11 the pool words two of these
		// refusals as bor, bsc and op-geth still do: the floor as "gas %v, minimum needed %v", and the
		// empty auth list as "set code tx must have at least one authorization tuple". Those forms wait
		// on a decision in MAG-5268 and are not read. Neither are refusals that come from the node's
		// settings (the fee cap, EIP-155, the minimum tip), other clients' and vendors' wordings, and
		// replies that depend on the node's version, pool or load (a transaction type or a sidecar
		// version it does not take, a sidecar conversion, the account limit, a reserved address, the
		// conversion queue).
		//
		// The three patterns that open with a short prefix (rlp:, invalid sender:, blob N:) are anchored
		// at the reply's start, after the router's optional "HTTP <status>: ". The send path returns
		// those sentences as they are (SendRawTransaction's decode error, ValidateTransaction's
		// ErrInvalidSender, and validateBlobSidecar's ValidateBlobCommitmentHashes error), so the anchor
		// costs no geth reply, and it keeps the prefix from being read inside a longer message. The
		// other rows match anywhere: eth_call's and eth_estimateGas's wrappers put some of their
		// sentences after text of their own.
		//
		// The bytes are not a transaction (core/types/transaction.go L40-L41, rlp/decode.go). An rlp
		// error is read only when it names a transaction type.
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "typed transaction too short")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(codeAndMessageRegex(-32000, `^(?:HTTP \d+: )?rlp: .*\btypes\.\w*Tx`)), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "transaction chain id or signature value exceeds 256 bits")), RouterErrorChainTxRejected},
		// The sender cannot be recovered from the signature, or the signature is for another chain id
		// (core/types/transaction_signing.go L470-L512, wrapped by core/txpool/validation.go L119).
		// "invalid sender: transaction type not supported" is the node's version, and is not read.
		{onlyWhereEVMJSONRPC(codeAndMessageRegex(-32000, `^(?:HTTP \d+: )?invalid sender: (?:invalid chain id for signer|invalid transaction v, r, s values|invalid public key|recovery failed)`)), RouterErrorChainInvalidSignature},
		// Protocol limits and sanity checks (core/error.go; core/txpool/validation.go L103-L123;
		// core/state_transition.go L340-L352, L589, L614, L706-L720 and L837-L844; core/vm/common.go).
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "transaction gas limit too high (cap: ")), RouterErrorChainGasLimitExceeded}, // EIP-7825
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "max initcode size exceeded")), RouterErrorChainTxRejected},                  // EIP-3860
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "max fee per gas higher than 2^256-1")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "max priority fee per gas higher than 2^256-1")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "max priority fee per gas higher than max fee per gas")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "nonce has max value")), RouterErrorChainTxRejected}, // EIP-2681
		// EIP-7623's floor (core.ErrFloorDataGas) in the two sentences v1.17.11 words it with: the gas
		// limit under the floor, and from Amsterdam the intrinsic cost or the floor above the
		// per-transaction cap.
		{onlyWhereEVMJSONRPC(codeAndMessageRegex(-32000, `insufficient gas for floor data gas cost: (?:have \d+, want \d+|intrinsic cost \d+, floor: \d+)`)), RouterErrorChainGasTooLow},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "EIP-7702 transaction with empty auth list")), RouterErrorChainTxRejected},
		// Blob transactions (core/txpool/validation.go L150-L218, core/types/tx_blob.go L158-L164).
		// The blob fee's minimum is the protocol's (params.BlobTxMinBlobGasprice). The tip's minimum
		// is the node's --txpool.pricelimit: its "gas tip cap" form shares the sentence's start and
		// is not read.
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "transaction gas price below minimum: blob fee cap ")), RouterErrorChainTxUnderpriced},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "missing sidecar in blob transaction")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "blobless blob transaction")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(codeAndMessageRegex(-32000, `invalid number of \d+ blob commitments compared to \d+ blob hashes`)), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(codeAndMessageRegex(-32000, `^(?:HTTP \d+: )?blob \d+: computed hash 0x[0-9a-f]+ mismatches transaction one`)), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "transaction blob limit exceeded")), RouterErrorChainTxRejected},
		{onlyWhereEVMJSONRPC(CodeAndMessage(-32000, "KZG verification error")), RouterErrorChainTxRejected},

		// Node server/generic errors — broadest matchers last
		{MessageContains("all attempts exhausted"), RouterErrorNodeServerError},
		// -32000 has no row of its own (MAG-5248 item 2, MAG-5489): it is the EVM node software's
		// catch-all and other chains' nodes give it meanings of their own, which a chain's rows read.
		// One no row reads is unknown: under a 2xx, asked of another provider and not held against
		// this one (JSONRPCReplyVerdict); under any other status, decided by the status rows below.

		// HTTP status matchers are appended by init() via httpStatusMessageMappings()
	}),

	TransportREST: {
		// ORDER IS THE CONTRACT HERE. First match wins, so the rows are arranged
		// specific-to-general: what the node SAID, then what status it used. A status code is
		// the fallback, never the specialisation.
		//
		// Evidence for every row is recorded in MAG-3972, MAG-3974 and MAG-3976 (twelve families
		// probed live 2026-09-27).
		//
		// A body that names a missing route or a disallowed method ("route not found", "method not
		// allowed") has no row of its own: the status decides it, a 404 as data this node does not
		// hold, a 405 as a method this node does not allow, a 400 as the caller's.

		// What one node software says (the Substrate sidecar, the Cosmos gRPC-gateway, nodeos,
		// MultiversX) is not here: those rows are chain rows, keyed by family and interface in
		// chainInterfaceErrorMappings, and run before this table (MAG-5253).

		// --- The status, as the fallback: 4xx that describe the request. ---
		// Non-retryable and never the endpoint's fault, so a read returns the answer as-is
		// without a second attempt and nothing is scored.
		{CodeEquals(400), RouterErrorUserInvalidRequest},
		{CodeEquals(406), RouterErrorUserInvalidRequest},
		{CodeEquals(411), RouterErrorUserInvalidRequest},
		{CodeEquals(412), RouterErrorUserInvalidRequest},
		{CodeEquals(414), RouterErrorUserInvalidRequest},
		{CodeEquals(415), RouterErrorUserInvalidRequest},
		{CodeEquals(416), RouterErrorUserInvalidRequest},
		{CodeEquals(417), RouterErrorUserInvalidRequest},
		{CodeEquals(428), RouterErrorUserInvalidRequest},
		{CodeEquals(431), RouterErrorUserInvalidRequest},
		{CodeEquals(422), RouterErrorUserInvalidParams},
		// The endpoint refused the router (credentials, plan, WAF, proxy, protocol, region):
		// another provider can serve it, and the refusing endpoint is NOT at fault — it answered
		// truthfully about its own configuration. See RouterErrorNodeAccessDenied for why blaming it
		// disabled whole URLs. 401 is in httpStatusCodeMappings, appended to REST only.
		{CodeEquals(402), RouterErrorNodeAccessDenied},
		{CodeEquals(403), RouterErrorNodeAccessDenied},
		{CodeEquals(407), RouterErrorNodeAccessDenied},
		{CodeEquals(426), RouterErrorNodeAccessDenied},
		{CodeEquals(451), RouterErrorNodeAccessDenied},
		// 408: the endpoint gave up waiting for the request. Retry elsewhere; at fault, like a 503.
		{CodeEquals(408), RouterErrorNodeServiceUnavailable},
		// 404 is in httpStatusCodeMappings (REST only), mapped to data-scope.
		{CodeEquals(410), RouterErrorChainStatePruned},
		// 409 is "I already have this transaction": Horizon answers a re-submitted transaction
		// with 409 {"tx_status":"DUPLICATE"}. Non-retryable and never the endpoint's fault. On a
		// write broadcast it is a node error, so a sibling's 201 with the transaction hash wins
		// over it; when every node answers 409 (a client re-sending), the caller gets the 409.
		{CodeEquals(409), RouterErrorChainTxAlreadyKnown},
		// CodeEquals and HTTPStatusContains matchers are appended by init()
		// via httpStatusCodeMappings() and httpStatusMessageMappings()
	},

	TransportGRPC: grpcErrorMappings(),
}

// grpcErrorMappings is the gRPC transport's generic table, in match order.
func grpcErrorMappings() []errorMapping {
	mappings := []errorMapping{
		// gRPC status code matchers (codes from google.golang.org/grpc/codes)
		//
		// A code earns a row here only when its verdict is the SAME at every
		// endpoint. Rows are what let the direct-RPC availability gate
		// (rpcsmartrouter.shouldFailSessionForResult) exempt a status from
		// demoting the endpoint, and an unregistered code scores — which is the
		// right default for "we have not catalogued this failure".
		//
		// codes.InvalidArgument is the one caller-fault code in the set: gRPC
		// defines it as arguments "problematic regardless of the state of the
		// system", so every endpoint rejects the same malformed request
		// identically. Left unregistered it classified UNKNOWN_ERROR, and a burst
		// of malformed client requests demoted the whole healthy pairing toward
		// the selection floor — blocklisting on the 16th consecutive one
		// (MAG-2549). USER_INVALID_PARAMS is Retryable=false, which both stops the
		// pointless retry and keeps the gate off the endpoint.
		//
		// Reach: this table is keyed by TRANSPORT, not by relay path, so the row also
		// applies on the provider-based gRPC path via chainlib.GrpcErrorHandler
		// .HandleNodeError — an INVALID_ARGUMENT becomes non-retryable there too. That
		// is intended and follows from gRPC's own definition of the code, but it is
		// wider than "direct RPC only" and should be read as such.
		{GRPCCodeEquals(3), RouterErrorUserInvalidParams}, // codes.InvalidArgument
		// codes.NotFound and codes.OutOfRange are the ordinary "I do not have this"
		// outcomes of a Cosmos or Sui gRPC query — a missing object, an account that
		// was never funded, a height below the node's pruning window. They are the
		// most COMMON non-OK codes on those chains, not a failure mode.
		//
		// They need a row for a reason the other two do not: sendGRPCRelay marks every
		// non-OK status IsNodeError, so without one they fall through to UNKNOWN_ERROR
		// and the availability gate scores them — one demotion per retry, on every
		// endpoint asked, for a query whose answer is simply "no". NODE_DATA_NOT_HELD
		// is Retryable=true so the pruned-node-to-archive-node retry survives, and
		// SubCategoryDataScope is what keeps the gate off an endpoint that answered
		// truthfully about its own data scope.
		{GRPCCodeEquals(5), RouterErrorNodeDataNotHeld},    // codes.NotFound
		{GRPCCodeEquals(11), RouterErrorNodeDataNotHeld},   // codes.OutOfRange
		{GRPCCodeEquals(12), RouterErrorNodeUnimplemented}, // codes.Unimplemented
		// codes.Aborted (MAG-3995): on Sui, the one node that sends it, it is the validators'
		// answer to a submitted transaction, relayed by the fullnode, and Sui's own message calls
		// it retriable with another submission. Not evidence against the endpoint, and the
		// resubmission is the client's call, so non-retryable; see RouterErrorNodeAborted.
		{GRPCCodeEquals(10), RouterErrorNodeAborted}, // codes.Aborted
	}

	// The rate-limit texts come next, one row per GRPCRateLimitTexts entry, the list
	// RateLimitFromGRPC reads, so the transport's typed rate limit and this verdict agree. They
	// precede codes.Unavailable: a vendor's HTTP edge leaves "429 (Too Many Requests)" inside it,
	// and with the code row first that reply was NODE_SERVICE_UNAVAILABLE and marked the endpoint
	// unhealthy while the transport held it off as a rate limit (MAG-4278 item 5). They follow the
	// five code rows above, whose verdicts a rate-limit text does not override; see
	// TestGRPCRateLimitTexts_TheCodeRowsAboveStillDecide.
	for _, text := range GRPCRateLimitTexts {
		mappings = append(mappings, errorMapping{MessageContains(text), RouterErrorNodeRateLimited})
	}

	mappings = append(mappings, []errorMapping{
		{GRPCCodeEquals(14), RouterErrorNodeServiceUnavailable}, // codes.Unavailable
		// 1, 4, 13 and 15 are provider faults too; their rows are grpcProviderFaultMappings,
		// which init appends after every text row. Deliberately NOT registered, each for its
		// own reason — do not add them as a block, which is how `Code >= 13` went wrong in
		// the first place (MAG-5132 decides them):
		//   7  PermissionDenied  - credentials are configured per endpoint, so one
		//   16 Unauthenticated     rejecting ours is unusable to us and should demote.
		//   8  ResourceExhausted - ambiguous in the gRPC spec (per-user quota vs.
		//                          out of disk). The rate-limit text rows (see above)
		//                          catch the quota case without asserting the code
		//                          alone means "healthy but busy".
		// Message-based matchers for gRPC errors conveyed without status codes
		{MessageContains("unimplemented"), RouterErrorNodeUnimplemented},
		{MessageContains("not implemented"), RouterErrorNodeUnimplemented},
		{MessageContains("service not found"), RouterErrorNodeUnimplemented},
	}...)
	return append(mappings, cometBFTRelayedGRPCRows...)
}

// grpcProviderFaultMappings are the statuses the rulebook's gRPC status table calls a provider
// fault besides UNAVAILABLE ("4, 13, 14, 15, and 1 sent by the node"). Each counts toward
// --bench-after, as UNAVAILABLE does. Without a row they classified UNKNOWN_ERROR, which
// EndpointAtFault never blames, so a node answering INTERNAL to every request was never switched
// off (MAG-3564).
//
// init appends them after every other gRPC row, the HTTP status texts included. A reply a text row
// decides today (a rate limit, "not implemented", an HTTP status in the message) keeps that
// verdict; only one that ended UNKNOWN_ERROR changes. Whether the status should outrank the text is
// MAG-5132's call.
//
// Only a status the node sent reaches here on the direct relay path. handleGRPCError turns the
// router's own cancel, its deadline and the node's echo of that deadline into errors before any
// table is read (MAG-2687, MAG-4925). chainlib's gRPC proxy, which runs only the verification
// queries, has no such check, and a verification fails either way. GRPCNodeCodeEquals leaves out
// the status grpc-go makes up for a gateway's HTTP reply: an HTTP 400 arrives as INTERNAL, and no
// node sent it.
//
// The rows for GRPCRequestDecodeTexts come first. INTERNAL is also a gRPC server's answer to a
// request message it cannot decode (gRPC's status-code table: "Error parsing request proto",
// INTERNAL, sent by the server). That answer is about the request's bytes, which every provider
// refuses the same way, so it is the caller's: not retried and not counted, as INVALID_ARGUMENT is.
func grpcProviderFaultMappings() []errorMapping {
	mappings := make([]errorMapping, 0, len(GRPCRequestDecodeTexts)+4)
	for _, text := range GRPCRequestDecodeTexts {
		mappings = append(mappings, errorMapping{CodeAndMessage(13, text), RouterErrorUserInvalidRequest}) // codes.Internal
	}
	return append(mappings, []errorMapping{
		{GRPCNodeCodeEquals(13), RouterErrorNodeInternalError}, // codes.Internal
		{GRPCNodeCodeEquals(15), RouterErrorNodeInternalError}, // codes.DataLoss
		// The node's own deadline: the work may still have run, as behind a gateway's 504.
		{GRPCNodeCodeEquals(4), RouterErrorNodeGatewayTimeout}, // codes.DeadlineExceeded
		{GRPCNodeCodeEquals(1), RouterErrorNodeServerError},    // codes.Canceled
	}...)
}

// ---------------------------------------------------------------------------
// Shared HTTP status mappings — appended to JSON-RPC and REST at init time
// ---------------------------------------------------------------------------

// httpStatusRows is the one list of HTTP error statuses the registry knows, with the verdict each
// row form gives it. byCode is the CodeEquals verdict, appended to the REST table only (see init),
// where the error code is the HTTP status itself. byMessage is the HTTPStatusContains verdict,
// for a status the router wrote into the message (e.g. "HTTP 429: …"), never one in the node's own
// text (MAG-5324); every transport gets it. The two agree except on 401 and 404, which split on purpose.
var httpStatusRows = []struct {
	status    int
	byCode    *RouterError
	byMessage *RouterError
}{
	// 401: the endpoint rejected the router's credentials. Each provider has its own, so
	// another provider can serve the request: retryable, and NOT the endpoint's fault — it
	// answered truthfully about its own configuration (node-capability; see
	// RouterErrorNodeAccessDenied for what blaming it cost). The message row keeps NODE_UNAUTHORIZED.
	{401, RouterErrorNodeAccessDenied, RouterErrorNodeUnauthorized},
	// 404: "not here". Either the data does not exist on this node (yet), or the gateway in
	// front of it does not route the path. Both mean "try another node", as JSON-RPC's
	// transaction / block not-found rows already do: retryable, data-scope, not scored.
	// The message row keeps NODE_ENDPOINT_NOT_FOUND.
	{404, RouterErrorNodeDataNotHeld, RouterErrorNodeEndpointNotFound},
	{405, RouterErrorNodeMethodNotAllowed, RouterErrorNodeMethodNotAllowed},
	{413, RouterErrorUserRequestTooLarge, RouterErrorUserRequestTooLarge},
	{429, RouterErrorNodeRateLimited, RouterErrorNodeRateLimited},
	{500, RouterErrorNodeInternalError, RouterErrorNodeInternalError},
	// 501 Not Implemented: node lacks this method/endpoint (e.g. Cosmos REST
	// gRPC-gateway). A node refusal, not a transient server failure: retried on
	// another provider, the endpoint unblamed (MAG-2771).
	{501, RouterErrorNodeUnimplemented, RouterErrorNodeUnimplemented},
	{502, RouterErrorNodeBadGateway, RouterErrorNodeBadGateway},
	{503, RouterErrorNodeServiceUnavailable, RouterErrorNodeServiceUnavailable},
	{504, RouterErrorNodeGatewayTimeout, RouterErrorNodeGatewayTimeout},
	// Cloudflare custom 5xx errors
	{520, RouterErrorNodeServerError, RouterErrorNodeServerError},       // Web server returned unknown error
	{521, RouterErrorNodeServerError, RouterErrorNodeServerError},       // Web server is down
	{522, RouterErrorNodeGatewayTimeout, RouterErrorNodeGatewayTimeout}, // Connection timed out
	{523, RouterErrorNodeServerError, RouterErrorNodeServerError},       // Origin is unreachable
	{524, RouterErrorNodeGatewayTimeout, RouterErrorNodeGatewayTimeout}, // A timeout occurred
	{525, RouterErrorNodeServerError, RouterErrorNodeServerError},       // SSL handshake failed
	{526, RouterErrorNodeServerError, RouterErrorNodeServerError},       // Invalid SSL certificate
	{527, RouterErrorNodeServerError, RouterErrorNodeServerError},       // Railgun error
	{530, RouterErrorNodeServerError, RouterErrorNodeServerError},       // Origin DNS error
}

// jsonRPCStatusMessageMappings are the JSON-RPC table's status rows, read after every code and text
// row, so a status decides a reply that carries no JSON-RPC error a row reads (rulebook Part IV,
// 3.1 and Appendix C row 15; MAG-5248 item 6):
//   - 401, 402 and 403: the provider refuses the router (C6), as on REST. JSONRPCReplyVerdict
//     applies the same verdict whatever the body says (item 1);
//   - 408: the provider gave up waiting for the request (C5), as on REST;
//   - 409 with no chain row, and a bare 413 (the node's own size limit): cannot serve here (C3),
//     NODE_UNRECOGNIZED_ERROR and NODE_REFUSED_REQUEST;
//   - the shared rows (404, 405, 429, 500 to 504), as before. The Cloudflare 520 to 530 rows are not
//     read on JSON-RPC (MAG-5248 vendor rows): every 5xx is read by its class below;
//   - any other 4xx: cannot serve here (C3), retried and not blamed (NODE_UNRECOGNIZED_ERROR);
//   - any other 5xx: a provider fault (C5), retried and blamed (NODE_UNLISTED_SERVER_ERROR).
//
// REST and gRPC keep the shared rows as they are.
func jsonRPCStatusMessageMappings() []errorMapping {
	mappings := []errorMapping{
		{HTTPStatusContains(402), RouterErrorNodeAccessDenied},
		{HTTPStatusContains(403), RouterErrorNodeAccessDenied},
		{HTTPStatusContains(408), RouterErrorNodeServiceUnavailable},
		{HTTPStatusContains(409), RouterErrorNodeUnrecognizedError},
		{HTTPStatusContains(413), RouterErrorNodeRefusedRequest},
	}
	for _, row := range httpStatusRows {
		if row.status >= 520 && row.status <= 530 {
			continue
		}
		mappings = append(mappings, errorMapping{HTTPStatusContains(row.status), row.byMessage})
	}
	return append(mappings,
		errorMapping{HTTPStatusInRange(400, 499), RouterErrorNodeUnrecognizedError},
		errorMapping{HTTPStatusInRange(500, 599), RouterErrorNodeUnlistedServerError},
	)
}

// httpStatusCodeMappings returns CodeEquals matchers for common HTTP error status codes.
// These are used for REST transport where the error code is the HTTP status code itself.
func httpStatusCodeMappings() []errorMapping {
	mappings := make([]errorMapping, 0, len(httpStatusRows))
	for _, row := range httpStatusRows {
		mappings = append(mappings, errorMapping{CodeEquals(row.status), row.byCode})
	}
	return mappings
}

// httpStatusMessageMappings returns HTTPStatusContains matchers for common HTTP error status codes.
// These match a status the router wrote into an error message (e.g., "HTTP 429: …").
func httpStatusMessageMappings() []errorMapping {
	mappings := make([]errorMapping, 0, len(httpStatusRows))
	for _, row := range httpStatusRows {
		mappings = append(mappings, errorMapping{HTTPStatusContains(row.status), row.byMessage})
	}
	return mappings
}

// init is the ONLY place allowed to mutate genericErrorMappings. It runs before
// any reader can observe the map, so the runtime invariant ("read-only after
// package init") holds. Do not add mutations outside this function.
func init() {
	// A broadcast's refusal opens the table of each transport its reader runs on: Tendermint RPC
	// (JSON-RPC) and gRPC for Cosmos, REST for Cosmos and Tron. Their messages start with a prefix no
	// node writes, so they shadow no row below, and first, no row below reads the node's free text.
	// The REST chain rows run before this table, behind the same refusal rows (chainInterfaceVerdict).
	genericErrorMappings[TransportJsonRPC] = slices.Concat(cosmosTxRefusalRows, genericErrorMappings[TransportJsonRPC])
	genericErrorMappings[TransportGRPC] = slices.Concat(cosmosTxRefusalRows, genericErrorMappings[TransportGRPC])
	genericErrorMappings[TransportREST] = slices.Concat(restRefusalRows, genericErrorMappings[TransportREST])

	// JSON-RPC's status rows: a status the JSON-RPC sender wrote ahead of a reply's text ("HTTP 403:
	// …") decides what no code or text row above read (jsonRPCStatusMessageMappings, MAG-5248).
	genericErrorMappings[TransportJsonRPC] = append(genericErrorMappings[TransportJsonRPC], jsonRPCStatusMessageMappings()...)

	// Append both CodeEquals and HTTPStatusContains matchers to REST transport, with a 5xx no
	// status row names between them: every 5xx but 501 is a provider fault (rulebook Part V 3.1 P8),
	// and a 505 or a 599 was UNKNOWN_ERROR, recorded as nobody's fault (MAG-5490). It follows the
	// CodeEquals rows, so a listed 5xx keeps its own verdict.
	genericErrorMappings[TransportREST] = append(genericErrorMappings[TransportREST], httpStatusCodeMappings()...)
	genericErrorMappings[TransportREST] = append(genericErrorMappings[TransportREST], errorMapping{CodeInRange(500, 599), RouterErrorNodeUnlistedServerError})
	genericErrorMappings[TransportREST] = append(genericErrorMappings[TransportREST], httpStatusMessageMappings()...)

	// Append HTTPStatusContains matchers to gRPC transport — HTTP status codes can appear
	// in gRPC error messages when the underlying transport is HTTP (e.g. provider relay errors)
	genericErrorMappings[TransportGRPC] = append(genericErrorMappings[TransportGRPC], httpStatusMessageMappings()...)
	// Last, so no text row above changes its verdict; see grpcProviderFaultMappings.
	genericErrorMappings[TransportGRPC] = append(genericErrorMappings[TransportGRPC], grpcProviderFaultMappings()...)

	// Once every row is in: the generic table as each chain reads it (genericErrorMappingsFor).
	genericErrorMappingsWhereEVMJSONRPC, genericErrorMappingsElsewhere = splitEVMJSONRPCRows(genericErrorMappings)
}

// genericErrorMappingsWhereEVMJSONRPC and genericErrorMappingsElsewhere are genericErrorMappings as a
// chain that serves EVM JSON-RPC reads it and as any other chain does. init builds both, so
// ClassifyErrorIn picks a table by the chain's scope and checks no onlyWhereEVMJSONRPC row on the
// classification path. Like genericErrorMappings, they are never written after init.
var genericErrorMappingsWhereEVMJSONRPC, genericErrorMappingsElsewhere map[TransportType][]errorMapping

// splitEVMJSONRPCRows returns tables as a chain that serves EVM JSON-RPC reads them, each
// onlyWhereEVMJSONRPC row its own matcher in its place, and as any other chain does, without those
// rows.
func splitEVMJSONRPCRows(tables map[TransportType][]errorMapping) (whereEVMJSONRPC, elsewhere map[TransportType][]errorMapping) {
	whereEVMJSONRPC = make(map[TransportType][]errorMapping, len(tables))
	elsewhere = make(map[TransportType][]errorMapping, len(tables))
	for transport, mappings := range tables {
		for _, mapping := range mappings {
			if scoped, ok := mapping.Matcher.(evmJSONRPCScopedMatcher); ok {
				whereEVMJSONRPC[transport] = append(whereEVMJSONRPC[transport], errorMapping{Matcher: scoped.ErrorMatcher, RouterError: mapping.RouterError})
				continue
			}
			whereEVMJSONRPC[transport] = append(whereEVMJSONRPC[transport], mapping)
			elsewhere[transport] = append(elsewhere[transport], mapping)
		}
	}
	return whereEVMJSONRPC, elsewhere
}

// genericErrorMappingsFor is the generic table a chain of scope reads.
func genericErrorMappingsFor(scope ChainScope) map[TransportType][]errorMapping {
	if scope.ServesEVMJSONRPC {
		return genericErrorMappingsWhereEVMJSONRPC
	}
	return genericErrorMappingsElsewhere
}

// ---------------------------------------------------------------------------
// ClassifyError — the central classification function
// ---------------------------------------------------------------------------

// classifySubCategoryAcrossTransports tries every transport, returns the
// SubCategory of the first non-Unknown classification, or SubCategoryNone.
// Used by IsUnsupportedMethodError and IsUserInputError below.
//
// TRANSPORT ORDER IS SEMANTICALLY SIGNIFICANT. We try JSON-RPC first because
// it is the most common transport in production, then REST, then gRPC. The
// function returns on the first non-Unknown match — it does NOT aggregate
// across transports. Callers that know their transport exactly should call
// ClassifyError directly and avoid this helper; it is intended only for the
// narrow case where the transport is genuinely unknown.
//
// Edge case: a chain that returns gRPC status codes inside HTTP response
// bodies (e.g. grpc-web proxies) may match under the JSON-RPC bucket first
// with a subtly wrong classification. If that becomes a production issue,
// prefer threading the real transport through from the call site over
// changing the iteration order here.
func classifySubCategoryAcrossTransports(chainID string, statusCode int, message string) ErrorSubCategory {
	scope := ChainScopeOf(chainID)
	for _, transport := range []TransportType{TransportJsonRPC, TransportREST, TransportGRPC} {
		if c := ClassifyErrorIn(nil, scope, transport, statusCode, message); c != RouterErrorUnknown {
			return c.SubCategory
		}
	}
	return SubCategoryNone
}

// IsUnsupportedMethodError returns true when the error identified by statusCode and
// message is classified as an unsupported method (the node does not recognise the
// method at all).
//
// chainID is used to consult chain-specific Tier-2 matchers first, so chain-native
// messages like Solana's "Block is not available for slot N" don't accidentally
// match a broad Tier-1 substring rule (e.g. "is not available") and get pinned as
// unsupported-method — which would skip retries and zero out CU charging.
// Pass "" when the chain is genuinely unknown: no family's own rows apply, and the REST pass reads
// every node software's REST chain rows, as a chain with no family does (chainInterfaceErrorMappings).
func IsUnsupportedMethodError(chainID string, statusCode int, message string) bool {
	return classifySubCategoryAcrossTransports(chainID, statusCode, message).IsUnsupportedMethod()
}

// IsNonRetryableNodeError returns true when the classified RouterError for the
// given node-error response has Retryable=false.
func IsNonRetryableNodeError(chainID string, statusCode int, message string) bool {
	scope := ChainScopeOf(chainID)
	for _, transport := range []TransportType{TransportJsonRPC, TransportREST, TransportGRPC} {
		c := ClassifyErrorIn(nil, scope, transport, statusCode, message)
		if c == nil || c == RouterErrorUnknown {
			continue
		}
		return !c.Retryable
	}
	return false
}

// IsNonRetryableNodeErrorWithContext is the variant of IsNonRetryableNodeError
// for call sites that already know the chain family and transport exactly.
func IsNonRetryableNodeErrorWithContext(family ChainFamily, transport TransportType, statusCode int, message string) bool {
	c := ClassifyError(nil, family, transport, statusCode, message)
	if c == nil || c == RouterErrorUnknown {
		return false
	}
	return !c.Retryable
}

// NodeErrorClassification aggregates the policy flags derived from a
// single registry lookup on a node-error response:
//   - IsNonRetryable: registry entry is Retryable=false (hard stop for retries).
//   - IsUnsupportedMethod: SubCategory-based predicate used by the consumer
//     to apply the zero-CU carve-out and response caching.
//   - IsRateLimited: SubCategoryRateLimit, i.e. "the endpoint is healthy but
//     busy". Health- and QoS-tracking callers must apply backoff but must NOT
//     mark the endpoint unhealthy — see ErrorSubCategory's declaration.
//
// The three are orthogonal axes, not a hierarchy. IsNonRetryable answers
// "would retrying elsewhere help", the SubCategory flags answer "whose fault
// is this". NODE_RATE_LIMITED (2005) is retryable AND rate-limited;
// NODE_LIMIT_EXCEEDED (2011) is non-retryable AND rate-limited. A caller that
// needs "is this the node's fault" must read the fault axis, not infer it from
// retryability.
type NodeErrorClassification struct {
	IsNonRetryable      bool
	IsUnsupportedMethod bool
	IsRateLimited       bool
	// IsDataScope is the third fault axis: the endpoint does not hold the
	// requested data. Independent of IsNonRetryable — these errors ARE retryable
	// (an archive node may answer) but must not demote the endpoint that told us
	// the truth. See ErrorSubCategory.IsDataScope.
	IsDataScope bool
	// IsNodeCapability is the fourth fault axis, and the same shape as IsDataScope
	// one level up: the endpoint does not OFFER this capability, rather than not
	// holding this data. Retryable — a node on a different tier may serve it — but
	// the endpoint answered truthfully about itself and must not be demoted for it.
	// See ErrorSubCategory.IsNodeCapability.
	IsNodeCapability bool
	// IsNodeAtFault is the resolved verdict of the four axes above plus category and
	// retryability — positive evidence that the endpoint is broken or unable to serve.
	// See RouterError.EndpointAtFault; callers read this rather than re-deriving it.
	IsNodeAtFault bool
	// Unscored says why the reply leaves its provider's score untouched, or ScoredAsBefore
	// (RouterError.Unscored, MAG-5248 round 3).
	Unscored UnscoredReply
}

// ClassifyNodeErrorForRetry runs ClassifyError exactly once and derives the
// policy flags consumed by the consumer's retry decision, its CU/caching
// carve-outs, and the direct-RPC availability-scoring gate.
//
// An unmatched error yields the zero value — every flag false. That is a
// deliberate absence of information, not a positive "retryable, node's fault"
// verdict: retrying unknowns is the documented default (see error_codes.go),
// and callers that treat a false flag as an affirmative classification will
// misread every novel error body.
func ClassifyNodeErrorForRetry(family ChainFamily, transport TransportType, errorCode int, message string) NodeErrorClassification {
	return ClassifyNodeErrorForRetryIn(FamilyScope(family), transport, errorCode, message)
}

// ClassifyNodeErrorForRetryIn is ClassifyNodeErrorForRetry for a chain known by its scope
// (ChainScopeOf), as ClassifyErrorIn is ClassifyError's.
func ClassifyNodeErrorForRetryIn(scope ChainScope, transport TransportType, errorCode int, message string) NodeErrorClassification {
	return nodeErrorClassificationOf(ClassifyErrorIn(nil, scope, transport, errorCode, message))
}

// nodeErrorClassificationOf derives the policy flags of one registry verdict.
func nodeErrorClassificationOf(c *RouterError) NodeErrorClassification {
	if c == nil || c == RouterErrorUnknown {
		return NodeErrorClassification{}
	}
	return NodeErrorClassification{
		IsNonRetryable:      !c.Retryable,
		IsUnsupportedMethod: c.SubCategory.IsUnsupportedMethod(),
		IsRateLimited:       c.SubCategory.IsRateLimit(),
		IsDataScope:         c.SubCategory.IsDataScope(),
		IsNodeCapability:    c.SubCategory.IsNodeCapability(),
		IsNodeAtFault:       c.EndpointAtFault(),
		Unscored:            c.Unscored(),
	}
}

// ApiInterfaceToTransport maps a spec API interface string (jsonrpc,
// tendermintrpc, rest, grpc) to the TransportType used by the error registry.
func ApiInterfaceToTransport(apiInterface string) TransportType {
	switch apiInterface {
	case spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL:
		return TransportREST
	case spectypes.APIInterfaceGrpc:
		return TransportGRPC
	default:
		return TransportJsonRPC
	}
}

// ClassifyError is ClassifyErrorIn for a chain known by its family alone (FamilyScope). A caller that
// knows the chain classifies with ChainScopeOf instead, so a chain of another family that serves EVM
// JSON-RPC reads the EVM node software's rows.
func ClassifyError(connectionError *RouterError, chainFamily ChainFamily, transport TransportType, errorCode int, errorMessage string) *RouterError {
	return ClassifyErrorIn(connectionError, FamilyScope(chainFamily), transport, errorCode, errorMessage)
}

// ChainRowVerdictIn is the verdict the chain's own family rows give an error's code and message (the
// XRP rows that come first, then the family's Tier-2 table, as ClassifyErrorIn reads them), or nil
// when none of them reads it. A verdict a chain row gave decides a JSON-RPC 5xx's retry by its body
// (MAG-5248 item 5), where a generic row's verdict read from the body does not.
func ChainRowVerdictIn(scope ChainScope, errorCode int, errorMessage string) *RouterError {
	loweredMessage := strings.ToLower(errorMessage)
	if scope.Family == ChainFamilyXRP {
		for _, mapping := range xrpFirstRows {
			if matchMapping(mapping.Matcher, errorCode, errorMessage, loweredMessage) {
				return mapping.RouterError
			}
		}
	}
	fromApplication := applicationText(errorMessage)
	for _, mapping := range chainErrorMappings[scope.Family] {
		if fromApplication && speaksForTheNode(mapping.RouterError) {
			continue
		}
		if matchMapping(mapping.Matcher, errorCode, errorMessage, loweredMessage) {
			return mapping.RouterError
		}
	}
	return nil
}

// rowsPendingInsideA5xx are the chain rows whose reading inside a JSON-RPC 5xx still waits
// (ChainRowPendingInsideA5xx), each named by its family table's own matcher: Solana's -32010, waiting
// for a ruling, a node that excludes the key from its account secondary indexes, where a provider that
// indexes it may answer. Solana's -32009 is no longer held: since MAG-5279 its row is a retryable
// not-found row, so inside a 5xx it fails over by its own verdict.
var rowsPendingInsideA5xx = map[ChainFamily][]ErrorMatcher{
	ChainFamilySolana: {
		CodeEquals(-32010),
	},
}

// ChainRowPendingInsideA5xx reports whether the chain's row for an error's code and message is one
// whose reading inside a JSON-RPC 5xx waits (rowsPendingInsideA5xx, MAG-5248): there the status
// decides the retry, as on main, so the relay fails over. Under a 2xx the row decides, as on main. A
// held row is named by its family table's own matcher, so the verdict stays the chain's own, and it
// holds a reply only where it is the row that reads it: a held row that matches gives the verdict the
// family rows give the reply (ChainRowVerdictIn).
func ChainRowPendingInsideA5xx(scope ChainScope, errorCode int, errorMessage string) bool {
	held := rowsPendingInsideA5xx[scope.Family]
	if len(held) == 0 {
		return false
	}
	verdict := ChainRowVerdictIn(scope, errorCode, errorMessage)
	if verdict == nil {
		return false
	}
	loweredMessage := strings.ToLower(errorMessage)
	for _, mapping := range chainErrorMappings[scope.Family] {
		if mapping.RouterError == verdict && slices.ContainsFunc(held, sameErrorMatcher(mapping.Matcher)) &&
			matchMapping(mapping.Matcher, errorCode, errorMessage, loweredMessage) {
			return true
		}
	}
	return false
}

// sameErrorMatcher reports, for a matcher, whether another is the same row's matcher: of the same
// type with the same fields.
func sameErrorMatcher(matcher ErrorMatcher) func(ErrorMatcher) bool {
	return func(other ErrorMatcher) bool { return reflect.DeepEqual(matcher, other) }
}

// ClassifyErrorIn classifies an error into a RouterError for internal use (logging, metrics, endpoint health).
// The original error always passes through unchanged to the user (transparent hop).
//
// Parameters:
//   - connectionError: pre-detected connection-level error (timeout, refused, etc.), or nil
//   - scope: the chain the error came from. Its family picks the chain rows (Tier 2) and the generic
//     rows scoped to families (onlyOn), ChainFamilyUnknown if unknown; whether it serves EVM JSON-RPC
//     picks the generic rows in the EVM node software's words (onlyWhereEVMJSONRPC)
//   - transport: the transport type for Tier 1 generic matcher partitioning
//   - errorCode: the numeric error code (e.g., JSON-RPC error code), or 0 if not applicable
//   - errorMessage: the error message string for substring/regex matching
func ClassifyErrorIn(connectionError *RouterError, scope ChainScope, transport TransportType, errorCode int, errorMessage string) *RouterError {
	chainFamily := scope.Family

	// Step 0: If caller already identified a connection-level error, use it
	if connectionError != nil {
		return connectionError
	}

	// Lower the message once per classification. Tier-1 has ~60 case-insensitive
	// substring matchers; re-lowering for each one allocates a fresh KB-scale copy
	// on the hot retry path. The loweredMessageMatcher fast path lets matchers
	// consume the pre-lowered form directly.
	loweredMessage := strings.ToLower(errorMessage)

	// The XRP rows that come first (xrpFirstRows, PRD §5.5): ahead of the family table here, and of
	// the chain's spec rows in ClassifyInOrder.
	if chainFamily == ChainFamilyXRP {
		for _, mapping := range xrpFirstRows {
			if matchMapping(mapping.Matcher, errorCode, errorMessage, loweredMessage) {
				return mapping.RouterError
			}
		}
	}

	// An application's own text, such as a failed abci_query's log, never takes a verdict about the
	// node: it can say anything (applicationText).
	fromApplication := applicationText(errorMessage)

	// Step 1: Check chain-specific mappings (Tier 2)
	if chainMappings, ok := chainErrorMappings[chainFamily]; ok {
		for _, mapping := range chainMappings {
			if fromApplication && speaksForTheNode(mapping.RouterError) {
				continue
			}
			if matchMapping(mapping.Matcher, errorCode, errorMessage, loweredMessage) {
				return mapping.RouterError
			}
		}
	}

	// Step 1b: the family's REST chain rows, what the node software behind its REST interface says,
	// behind the broadcast-refusal rows. REST replies only (chainInterfaceErrorMappings). An
	// application's text skips the same rows here.
	mapped, refusalsRead := chainInterfaceVerdict(chainInterfaceErrorMappings, chainFamily, transport, errorCode, errorMessage, loweredMessage, fromApplication)
	if mapped != nil {
		return mapped
	}

	// Step 2: Fall back to generic semantic mappings (Tier 1), scoped by transport. The generic REST
	// table opens with the refusal rows step 1b just ran, so it is read from past them.
	from := 0
	if refusalsRead {
		from = len(restRefusalRows)
	}
	if mapped := genericVerdictIn(scope, transport, from, errorCode, errorMessage, loweredMessage, fromApplication); mapped != nil {
		return mapped
	}

	// Step 3: Unknown
	return RouterErrorUnknown
}

// genericVerdictIn is the first generic row of transport, from the row at index from on, that a chain
// of scope reads and that matches the error, or nil when none does: ClassifyErrorIn's step 2. A row
// scoped to families (onlyOn) is read on their chains only, a row in the EVM node software's words on
// the chains that serve EVM JSON-RPC only (genericErrorMappingsFor), and for an application's text
// (fromApplication) the rows that speak for the node are skipped.
func genericVerdictIn(scope ChainScope, transport TransportType, from, errorCode int, errorMessage, loweredMessage string, fromApplication bool) *RouterError {
	for _, mapping := range genericErrorMappingsFor(scope)[transport][from:] {
		matcher := mapping.Matcher
		if scoped, ok := matcher.(familyScopedMatcher); ok {
			if !slices.Contains(scoped.families, scope.Family) {
				continue
			}
			matcher = scoped.ErrorMatcher
		}
		if fromApplication && speaksForTheNode(mapping.RouterError) {
			continue
		}
		if matchMapping(matcher, errorCode, errorMessage, loweredMessage) {
			return mapping.RouterError
		}
	}
	return nil
}

// matchMapping dispatches to the loweredMessageMatcher fast path when available,
// falling back to the standard ErrorMatcher interface otherwise.
func matchMapping(m ErrorMatcher, errorCode int, errorMessage, loweredMessage string) bool {
	if fast, ok := m.(loweredMessageMatcher); ok {
		return fast.matchesLowered(errorCode, loweredMessage)
	}
	return m.Matches(errorCode, errorMessage)
}

// DetectConnectionError inspects err for connection-level failures and returns the
// corresponding RouterError, or nil if the error is not connection-related.
// This is the single place for connection detection — callers pass the result as the
// connectionError argument to ClassifyError.
//
// Detection happens in three ordered layers:
//  1. Structured checks via errors.Is / errors.As (context, net.Error timeouts).
//  2. String-fallback table (detectConnectionErrorFromString) for wrapped errors
//     that lose their sentinel chain (e.g. fmt.Errorf without %w).
//  3. net.OpError unwrap for raw syscall errno codes.
//
// The string fallback is deliberately second, so structured detection wins when
// it can. Within the string fallback, the match order is explicit in the
// stringConnectionFallbacks data table to make precedence easy to audit.
func DetectConnectionError(err error) *RouterError {
	if err == nil {
		return nil
	}
	// Layer 1: structured sentinel checks
	if errors.Is(err, context.Canceled) {
		return RouterErrorContextCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return RouterErrorContextDeadline
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return RouterErrorConnectionTimeout
	}
	// A DNS failure that is not a timeout (no such host, server misbehaving) is a connect-phase
	// fault of the endpoint's name, and an EOF is the socket closing under the request. Both used
	// to fall through to the generic matchers, land on UNKNOWN_ERROR and count as nobody's fault,
	// while the sibling connection reset was internal and at fault (MAG-4242).
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return RouterErrorDNSFailure
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return RouterErrorConnectionClosed
	}
	// A gRPC call whose connection ended after the request went out and before the node's status
	// came back (MAG-5130). Read before the string table: the request may have reached the node,
	// so only a row that says so may name it, never one for a connection that never opened.
	var lost *GRPCReplyLostError
	if errors.As(err, &lost) {
		msg := withoutGRPCGoAwayDebugData(strings.ToLower(err.Error()))
		if grpcSlowDownOnATakenStream(msg) {
			return RouterErrorNodeHTTP2RateLimited
		}
		if strings.Contains(msg, "rst_stream") {
			return RouterErrorConnectionReset
		}
		if le := detectConnectionErrorFromString(msg); le != nil && le.MayHaveReachedNode {
			return le
		}
		return RouterErrorConnectionClosed
	}

	// Layer 2: string fallback for errors wrapped without %w.
	if le := detectConnectionErrorFromString(strings.ToLower(err.Error())); le != nil {
		return le
	}

	// Layer 3: net.OpError with a raw syscall errno.
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		var syscallErr *syscall.Errno
		if errors.As(opErr.Err, &syscallErr) {
			switch *syscallErr {
			case syscall.ECONNREFUSED:
				return RouterErrorConnectionRefused
			case syscall.ECONNRESET:
				return RouterErrorConnectionReset
			case syscall.ENETUNREACH, syscall.EHOSTUNREACH:
				return RouterErrorNetworkUnreachable
			}
		}
	}

	// Layer 4: a gRPC call the router's own client never delivered (MAG-4355). The layers
	// above read its text first, so a refused dial keeps PROTOCOL_CONNECTION_REFUSED and a
	// name that does not resolve keeps PROTOCOL_DNS_FAILURE; a text no row names (a failed
	// TLS handshake, a resolver that produced no address) is still a connection fault, never
	// the node's answer, so it lands on the registry's code for the client's UNAVAILABLE.
	var undelivered *GRPCCallUndeliveredError
	if errors.As(err, &undelivered) {
		return RouterErrorProviderUnavailable
	}
	return nil
}

// GRPCCallUndeliveredError marks a gRPC status the router's own client produced for a call it
// never delivered: no stream to the node was opened, so no node saw the request and none
// answered (MAG-4355). grpc-go words every such failure as UNAVAILABLE, the code a node also
// sends when it is shutting down, so the code alone cannot tell the two apart; the stream can,
// and routersession.GRPCDirectRPCConnection wraps the status in this type when there was none
// (grpc.Peer stays unset on a call that opened no stream).
//
// DetectConnectionError reads it as a connection fault, which is what makes a refused gRPC
// dial disable its endpoint as `unreachable`, as a refused JSON-RPC dial does, rather than as
// `node-error` through the registry's row for a node-sent UNAVAILABLE.
type GRPCCallUndeliveredError struct {
	// Err is the status grpc-go returned, or the error that kept the connection from being set
	// up, kept for logs and for the text rows above. NewGRPCCallUndeliveredError replaces the
	// node's address in its text.
	Err error
}

// NewGRPCCallUndeliveredError wraps the error of a call that never reached the node at nodeURL.
// Its text has the node's address replaced (WithoutNodeAddress), as GRPCReplyLostError's has the
// socket's, so neither relay_end nor a log line built from the error carries it.
func NewGRPCCallUndeliveredError(err error, nodeURL string) *GRPCCallUndeliveredError {
	return &GRPCCallUndeliveredError{Err: WithoutNodeAddress(err, nodeURL)}
}

func (e *GRPCCallUndeliveredError) Error() string {
	return "gRPC call not delivered to the node: " + e.Err.Error()
}

// Unwrap keeps the gRPC status reachable, so status.FromError and errors.Is still see it.
func (e *GRPCCallUndeliveredError) Unwrap() error { return e.Err }

// grpcSlowDownTexts are grpc-go's words for a server asking the router to slow down on a stream it
// took (internal/transport/http2_client.go): a stream reset with ENHANCE_YOUR_CALM (handleRSTStream),
// and a call still open when the server, having sent a GOAWAY with that code, closed the connection
// (Close). A GOAWAY closes every stream above its last stream id at once with grpc-go's own draining
// status, which names no code, and grpc-go sends that call again by itself, so a stream still open
// at the close is one the server took (RFC 9113 section 6.8). Each names the frame's code, not its
// debug data, which the server writes. Lowercase, as the reader lowers the text first.
var grpcSlowDownTexts = []string{
	"stream terminated by rst_stream with error code: enhance_your_calm",
	"received prior goaway: code: enhance_your_calm",
}

// grpcGoAwayDebugData is where grpc-go's text for a call ended after a GOAWAY puts the frame's debug
// data: last, quoted (internal/transport/http2_client.go, "code: %s, debug data: %q").
const grpcGoAwayDebugData = ", debug data: "

// withoutGRPCGoAwayDebugData is msg, grpc-go's lowered text for a call whose node sent no status,
// cut where a GOAWAY's debug data begins. The server writes the debug data, so the reply-lost
// reading reads grpc-go's own words and the frame's code, and never the debug data (MAG-5865).
func withoutGRPCGoAwayDebugData(msg string) string {
	if i := strings.Index(msg, grpcGoAwayDebugData); i >= 0 {
		return msg[:i]
	}
	return msg
}

// grpcSlowDownOnATakenStream reports whether msg, a gRPC status's lowered text for a call whose node
// sent no status, is the server asking the router to slow down on a stream it took: the HTTP/2
// rate limit that may have reached the node, as net/http's words for the same frames are read
// (MAG-5865, MAG-5487).
func grpcSlowDownOnATakenStream(msg string) bool {
	for _, text := range grpcSlowDownTexts {
		if strings.Contains(msg, text) {
			return true
		}
	}
	return false
}

// GRPCReplyLostError marks a gRPC status the router's own client produced after the call reached
// the node: the stream was open, then the connection or the stream ended before the node's status
// arrived (MAG-5130). No node answered, so it is "no reply", a connection fault like a reset on
// JSON-RPC, never the node's answer. The request may have reached the node, so a write it carried
// may have run.
//
// grpc-go words such a status with the socket's addresses ("read tcp <router>-><node>: ..."). They
// are replaced before the status is kept, so neither the client nor a log line built from the error
// gets them.
type GRPCReplyLostError struct {
	// Err is grpc-go's status, its message without addresses.
	Err error
}

// NewGRPCReplyLostError wraps grpc-go's status for a call the node never answered.
func NewGRPCReplyLostError(err error) *GRPCReplyLostError {
	st := status.Convert(err)
	return &GRPCReplyLostError{Err: status.Error(st.Code(), RedactSocketAddresses(st.Message()))}
}

func (e *GRPCReplyLostError) Error() string {
	return "gRPC call ended before the node answered: " + e.Err.Error()
}

// Unwrap keeps the gRPC status reachable, so status.FromError still sees it.
func (e *GRPCReplyLostError) Unwrap() error { return e.Err }

// socketAddressInText is an IP address in a socket error, with its port when it has one: IPv4,
// or IPv6 in brackets, with its zone when it has one, the way Go's net package writes a
// connection's two ends. An IPv6 address written without brackets, as in a certificate's names, is
// not matched: without them it cannot be told from other text with colons.
var socketAddressInText = regexp.MustCompile(`\[[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*(?:%[0-9A-Za-z._~%-]*)?\](?::\d+)?|\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b`)

// RedactSocketAddresses replaces each IP address in text, and its port, with "[address]".
func RedactSocketAddresses(text string) string {
	return socketAddressInText.ReplaceAllString(text, "[address]")
}

// hostsNamedInText are the places where Go's own errors name a host on its own, with no scheme in
// front of it, so neither a url nor an IP address pattern finds it. Each is replaced whole, the
// words around the host kept:
//   - the certificate's name check (x509.HostnameError): "certificate is valid for <names>, not
//     <host>", "…but wanted to match <host>", "…valid for <n> names, but none matched <host>" (a
//     certificate with 100 names or more), and "cannot validate certificate for <ip> because …".
//     The certificate's own names go too: they name the vendor. The names are matched as Go
//     lists them, joined by ", ", so the pattern never reaches past them into other text.
//   - a DNS lookup (net.DNSError): "lookup <host> on <server>: …", or "lookup <host>: …".
//
// Unlike nodeHostInText, these need no configured host: the reply's text is read without knowing
// which node it came from.
var hostsNamedInText = []struct {
	pattern     *regexp.Regexp
	replacement string
}{
	{regexp.MustCompile(`\blookup [^\s"',;:()]+( on |: )`), "lookup [address]${1}"},
	{regexp.MustCompile(`certificate is valid for [^\s,"]+(?:, [^\s,"]+)*, not [^\s"',;()]+`), "certificate is valid for [address], not [address]"},
	{regexp.MustCompile(`but wanted to match [^\s"',;()]+`), "but wanted to match [address]"},
	{regexp.MustCompile(`but none matched [^\s"',;()]+`), "but none matched [address]"},
	{regexp.MustCompile(`cannot validate certificate for [^\s"',;()]+ because`), "cannot validate certificate for [address] because"},
}

// RedactAddresses is the text of an error the router writes into its own reply: each url, its host
// included, each host Go's errors name on its own (hostsNamedInText), and each IP address with its
// port, the node's and the router's own, become "[address]", and every other secret is withheld
// (utils.RedactSecrets). The reply names no address at all (MAG-5200): Router-Provider-Address
// names the providers that were tried, and the router's log keeps the full text under Router-Guid.
// The urls go first, whole, so a key in one goes with it.
func RedactAddresses(text string) string {
	text = utils.RedactSecrets(utils.ReplaceURLs(text, "[address]"))
	for _, host := range hostsNamedInText {
		text = host.pattern.ReplaceAllString(text, host.replacement)
	}
	return RedactSocketAddresses(text)
}

// RedactNodeAddress replaces the address of the node at nodeURL in text with "[address]": the url's
// host where text names the node by it (nodeHostInText), with its port when one follows, and each
// IP address with its port (RedactSocketAddresses), which is how a dial names the address a host
// resolved to. A url's path, query and user info are
// withheld first (utils.RedactSecrets). A host is matched with or without the dot that ends a fully
// qualified name, since a dial writes the name as it was configured.
func RedactNodeAddress(text, nodeURL string) string {
	return RedactNodeAddressAs(text, nodeURL, "[address]")
}

// RedactNodeAddressAs is RedactNodeAddress with the node's host written as name, the name the
// caller gives the node elsewhere. An IP address is still written "[address]": a dial names the
// router's own end of the connection the same way. A name that holds the host, such as the
// redacted url `smart-router health` names an inline provider by, leaves the host as it stands:
// written for the host, it would hold the host again for the next pass to replace.
func RedactNodeAddressAs(text, nodeURL, name string) string {
	text = utils.RedactSecrets(text)
	if host := nodeHostName(nodeURL); host != "" && !nodeHostInText(host).MatchString(name) {
		// "$" in a template names a group, so a name's own "$" is written "$$".
		text = nodeHostInText(host).ReplaceAllString(text, "${1}"+strings.ReplaceAll(name, "$", "$$"))
	}
	return RedactSocketAddresses(text)
}

// nodeHostInText matches host where text names the node by it; group 1 is the text kept in front of
// it. A host with a dot in its name is matched wherever it stands as a whole word. A single-label
// host, such as a compose service's name, is a word other text may use too: a gRPC package in the
// caller's method name, or a word the error rows read, such as "host" in "no such host". It is
// matched only where a dial or a TLS check names a host: after "lookup " or "://", in front of its
// port, and where Go's certificate check names the host it wanted ("…, not <host>", "…wanted to
// match <host>", "…but none matched <host>"). A certificate's own names, which that check lists
// ("valid for a, b"), are the certificate's and are kept here; the router's own reply drops them
// too (RedactAddresses), since it names no address at all.
//
// Each host's pattern is compiled once: the hosts are the configured node urls', so the cache is as
// small as the configuration.
func nodeHostInText(host string) *regexp.Regexp {
	if cached, found := nodeHostPatterns.Load(host); found {
		if pattern, isPattern := cached.(*regexp.Regexp); isPattern {
			return pattern
		}
	}
	quoted := regexp.QuoteMeta(host)
	var pattern *regexp.Regexp
	if strings.Contains(host, ".") {
		pattern = regexp.MustCompile(`(?i)()\b` + quoted + `\b(?:\.?:\d+\b)?`)
	} else {
		pattern = regexp.MustCompile(`(?i)(\blookup |://|, not |wanted to match |none matched )` + quoted + `\b\.?(?::\d+\b)?|\b` + quoted + `\.?:\d+\b`)
	}
	stored, _ := nodeHostPatterns.LoadOrStore(host, pattern)
	if storedPattern, isPattern := stored.(*regexp.Regexp); isPattern {
		return storedPattern
	}
	return pattern
}

// nodeHostPatterns holds nodeHostInText's pattern for each host.
var nodeHostPatterns sync.Map

// nodeHostName is the host nodeURL names, read as utils.RedactURL reads it, with or without a
// scheme, and without the dot that ends a fully qualified name. It is "" for an IP address, which
// RedactSocketAddresses replaces wherever it appears.
func nodeHostName(nodeURL string) string {
	host := nodeURL
	if i := strings.Index(host, "://"); i >= 0 {
		host = host[i+3:]
	}
	if i := strings.IndexAny(host, "/?#"); i >= 0 {
		host = host[:i]
	}
	if i := strings.LastIndex(host, "@"); i >= 0 {
		host = host[i+1:]
	}
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	if net.ParseIP(strings.Trim(host, "[]")) != nil {
		return ""
	}
	return strings.TrimSuffix(host, ".")
}

// WithoutNodeAddress returns err with its text passed through RedactNodeAddress, or err itself when
// there is nothing to replace. errors.Is and errors.As still reach err, and status.FromError its gRPC
// code, with the replaced text as the message.
func WithoutNodeAddress(err error, nodeURL string) error {
	return WithNodeAddressAs(err, nodeURL, "[address]")
}

// WithNodeAddressAs is WithoutNodeAddress with the node's host written as name (RedactNodeAddressAs).
func WithNodeAddressAs(err error, nodeURL, name string) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	if redacted := RedactNodeAddressAs(text, nodeURL, name); redacted != text {
		return &nodeAddressRedactedError{text: redacted, cause: err, nodeURL: nodeURL, name: name}
	}
	return err
}

// NodeAddressAsIn writes text as the first error in err's chain that WithNodeAddressAs or
// WithoutNodeAddress replaced names its node: the host as that error's name, an IP address as
// "[address]". text is returned as is when err's chain holds no such error. A text read from
// deeper in err's chain, past that error, gets the same names this way.
func NodeAddressAsIn(err error, text string) string {
	var named *nodeAddressRedactedError
	if errors.As(err, &named) {
		return RedactNodeAddressAs(text, named.nodeURL, named.name)
	}
	return text
}

// NodeNameIn is the name the first error in err's chain that WithNodeAddressAs replaced gives its
// node, or "" when there is none or it names the node "[address]" (WithoutNodeAddress).
func NodeNameIn(err error) string {
	var named *nodeAddressRedactedError
	if errors.As(err, &named) && named.name != "[address]" {
		return named.name
	}
	return ""
}

// nodeAddressRedactedError is an error whose text WithNodeAddressAs replaced, naming the node at
// nodeURL as name.
type nodeAddressRedactedError struct {
	text          string
	cause         error
	nodeURL, name string
}

func (e *nodeAddressRedactedError) Error() string { return e.text }

func (e *nodeAddressRedactedError) Unwrap() error { return e.cause }

// stringConnectionFallback is one row of the string-fallback table used by
// detectConnectionErrorFromString. The first matching row wins, so ordering
// matters and is audited in-place.
type stringConnectionFallback struct {
	// substrings that must all appear in the lowered message for the row to match.
	mustContain []string
	// substrings that, if any are present, disqualify the row. Used to carve
	// exceptions out of a broad match (e.g. GOAWAY except ENHANCE_YOUR_CALM).
	mustNotContain []string
	// router error returned when the row matches.
	result *RouterError
	// transportOnly marks a row that only describes how Go's net, net/http and io word a failed
	// connection. DetectConnectionErrorInReplyText skips it: a node's reply proves the connection
	// worked, whatever its text says.
	transportOnly bool
}

func (r stringConnectionFallback) matches(msg string) bool {
	for _, sub := range r.mustContain {
		if !strings.Contains(msg, sub) {
			return false
		}
	}
	for _, sub := range r.mustNotContain {
		if strings.Contains(msg, sub) {
			return false
		}
	}
	return true
}

// stringConnectionFallbacks is the precedence-ordered table used when the
// structured errors.Is/errors.As checks did not identify a connection error.
//
// Ordering rules:
//  1. Context cancel/deadline rows come first but are guarded so remote gRPC
//     status errors ("rpc error: code = DeadlineExceeded desc = ...") do NOT
//     match here — those carry a *remote* deadline and must fall through to
//     transport-scoped Tier-1 classification.
//  2. ENHANCE_YOUR_CALM is read first among the HTTP/2 rows, ahead of GOAWAY and "stream
//     error", which read a reset, and a GOAWAY for a stream the server never received ahead of
//     any other ENHANCE_YOUR_CALM. GOAWAY is checked before the broader "connection reset"
//     catch, and leaves ENHANCE_YOUR_CALM out, so a reply that quotes it is no connection fault.
//  3. Refused / unreachable / reset / termination are mutually exclusive in
//     practice — each maps a distinct proxy/sidecar shape — but ordering is
//     preserved explicitly here so a future contributor doesn't have to infer
//     it from control-flow order.
//
// INVARIANT: written at package-init time (declaration), read-only thereafter.
var stringConnectionFallbacks = []stringConnectionFallback{
	// Remote gRPC status errors start with "rpc error"; those carry a *remote*
	// deadline/cancel and must not be classified as a local context error.
	// The guard is encoded as a mustNotContain on the rpc-error prefix marker.
	//
	// The guard is deliberately the BARE substring "rpc error", not the fuller
	// "rpc error: code =" prefix. Widening it to the full prefix was tried and
	// reverted (MAG-2687): routersession.GRPCStatusError renders as
	// "gRPC error 1: context canceled", which lowercased contains "rpc error"
	// inside the word "gRPC" but NOT "rpc error: code =". That wrapper is built
	// for REMOTE statuses — a cancel the *endpoint* reported — so admitting it
	// here labels an upstream fault as local orchestration and, because
	// PROTOCOL_CONTEXT_CANCELED is Retryable=false, silently suppresses the
	// retry that would have reached a healthy endpoint.
	//
	// Nothing is lost by keeping the guard broad. A cancellation the router
	// itself caused never depends on this table: GRPCDirectRPCConnection
	// .handleGRPCError returns a nil response and an error wrapping the real
	// context.Canceled sentinel, which DetectConnectionError resolves in its
	// layer-1 errors.Is check well before the string fallback runs. This table
	// only ever sees errors whose sentinel chain was already lost, and for those
	// "contains an rpc-error marker" is the conservative read.
	{
		mustContain:    []string{"context deadline exceeded"},
		mustNotContain: []string{"rpc error"},
		result:         RouterErrorContextDeadline,
	},
	{
		mustContain:    []string{"context canceled"},
		mustNotContain: []string{"rpc error"},
		result:         RouterErrorContextCanceled,
	},
	// HTTP/2 GOAWAY or RST_STREAM with ENHANCE_YOUR_CALM is the server telling us to slow down: a
	// rate refusal, held off and not scored. These rows read net/http's own three texts for it, so no
	// node reply reaches them (transportOnly), and neither does grpc-go's wording of the same frame
	// ("received prior goaway: code: ENHANCE_YOUR_CALM", "stream terminated by RST_STREAM with error
	// code: ENHANCE_YOUR_CALM"), which the reply-lost reading above takes on a call whose node sent
	// no status (grpcSlowDownTexts, MAG-5865). Ahead of the GOAWAY and "stream error" rows, which
	// read a reset (MAG-5487).
	//
	// "Transport received GOAWAY from server" is what net/http writes for a stream above the GOAWAY's
	// last stream id, one the server never received (http2ClientConn.setGoAway): no node saw the
	// request, so a write refused this way did not run. A stream reset, or a GOAWAY that closed the
	// connection with the stream in flight, arrives on a stream the server took, and its own verdict
	// keeps a reset's MayHaveReachedNode: a write cut off this way may have run, and its outcome is
	// unclear.
	{mustContain: []string{"transport received goaway from server", "errcode:enhance_your_calm"}, result: RouterErrorNodeRateLimited, transportOnly: true},
	{mustContain: []string{"server sent goaway and closed the connection", "errcode=enhance_your_calm"}, result: RouterErrorNodeHTTP2RateLimited, transportOnly: true},
	{mustContain: []string{"stream error: stream id", "; enhance_your_calm"}, result: RouterErrorNodeHTTP2RateLimited, transportOnly: true},
	// HTTP/2 GOAWAY closes the whole connection. ENHANCE_YOUR_CALM is left out: the rows above read
	// it from the transport, and a node's reply that quotes it, which DetectConnectionErrorInReplyText
	// reads without them, names no connection fault.
	{
		mustContain:    []string{"goaway"},
		mustNotContain: []string{"enhance_your_calm"},
		result:         RouterErrorConnectionReset,
	},
	// HTTP/2 RST_STREAM appears as "stream error: stream ID ...; ...".
	// This is a narrow hazard — "stream error" could in principle appear in
	// unrelated messages — but in practice the gRPC/HTTP2 stack is the only
	// known producer, and losing this signal would break retry of RST_STREAM.
	{mustContain: []string{"stream error"}, result: RouterErrorConnectionReset},
	// Proxy / sidecar variants — Envoy wraps upstream failures with verbose
	// bodies that still contain these phrases. Order is not load-bearing here
	// because the phrases are mutually exclusive in practice, but keeping the
	// explicit order avoids accidental churn during future reordering.
	{mustContain: []string{"connection refused"}, result: RouterErrorConnectionRefused},
	{mustContain: []string{"network is unreachable"}, result: RouterErrorNetworkUnreachable},
	{mustContain: []string{"host is unreachable"}, result: RouterErrorNetworkUnreachable},
	{mustContain: []string{"no route to host"}, result: RouterErrorNetworkUnreachable},
	{mustContain: []string{"connection reset"}, result: RouterErrorConnectionReset},
	// Envoy "connection termination" — proxy/sidecar closed an established
	// upstream stream (distinct from "connection refused" which is a connect
	// failure before any stream was established).
	{mustContain: []string{"connection termination"}, result: RouterErrorConnectionReset},
	// DNS, EOF and the http-served-as-https shapes, as the resolver, io and net/http word them and
	// as the node error handler rewords them ("Reason: ..."), so the typed checks above have a
	// string sibling for an error wrapped without %w (MAG-4242). They are transportOnly: a node
	// answering "unexpected EOF" (a body it could not parse) or "no such host" (a lookup of its
	// own) is giving its answer, and the reply-text detector must not read that as our transport.
	{mustContain: []string{"no such host"}, result: RouterErrorDNSFailure, transportOnly: true},
	{mustContain: []string{"server misbehaving"}, result: RouterErrorDNSFailure, transportOnly: true},
	{mustContain: []string{"dns resolution failed"}, result: RouterErrorDNSFailure, transportOnly: true},
	{mustContain: []string{"server gave http response to https client"}, result: RouterErrorTLSMismatch, transportOnly: true},
	{mustContain: []string{"misconfigured http endpoint as https"}, result: RouterErrorTLSMismatch, transportOnly: true},
	{mustContain: []string{"unexpected eof"}, result: RouterErrorConnectionClosed, transportOnly: true},
	{mustContain: []string{"end of input stream reached"}, result: RouterErrorConnectionClosed, transportOnly: true},
}

// detectConnectionErrorFromString walks stringConnectionFallbacks in order and
// returns the first matching result, or nil if no row matches. msg must
// already be lowercased by the caller.
func detectConnectionErrorFromString(msg string) *RouterError {
	msg = withoutHTTP2GoAwayDebugData(msg)
	for _, row := range stringConnectionFallbacks {
		if row.matches(msg) {
			return row.result
		}
	}
	return nil
}

// http2GoAwayDebugData is where net/http's text for a GOAWAY that closed the connection puts the
// frame's debug data: last, quoted (http2.GoAwayError, "ErrCode=%v, debug=%q").
const http2GoAwayDebugData = `, debug="`

// withoutHTTP2GoAwayDebugData is msg, a transport's lowered error text, cut where a GOAWAY's debug
// data begins. The server writes the debug data, so the rows read net/http's own words and the
// frame's code, and never the debug data (MAG-5866).
func withoutHTTP2GoAwayDebugData(msg string) string {
	if i := strings.Index(msg, http2GoAwayDebugData); i >= 0 {
		return msg[:i]
	}
	return msg
}

// DetectConnectionErrorInReplyText reads a node's REPLY text against the string table, without
// the transportOnly rows. The reply arrived, so the connection to the node worked; a reply is
// only ever read as a connection fault through the rows that predate MAG-4242 item 5, exactly
// as the results manager read it before those rows existed.
//
// An application's own text (applicationText) is never read as a connection fault: a failed
// abci_query's log can say anything, and the results manager reads this ahead of ClassifyError, so
// a log that names a connection fault would name the endpoint's connection in relay_end and in the
// node-error log while the sender's verdict blames nobody. Nor is CometBFT's answer to the request as
// the caller sent it in a sentence that can quote the request (cometBFTQuotesTheRequest), as the
// Tendermint RPC rows read it or as a Cosmos SDK node hands it on, nor the Cosmos SDK's decode refusal,
// whose decoder error can quote the transaction (cosmosTxDecodeRefusalQuote): the rows give them their
// verdict. Any of them in a batch keeps the whole batch from being read for a connection fault, its
// other elements included. Nor is the same refusal of a REST broadcast as the REST reader writes it
// (cosmosBroadcastTxDecodeRefusalText), read at the start of the text: REST has no batch.
func DetectConnectionErrorInReplyText(text string) *RouterError {
	if applicationText(text) || cometBFTQuotesTheRequest(text) || cosmosTxDecodeRefusalQuote.MatchString(text) ||
		cosmosBroadcastTxDecodeRefusalText.MatchString(text) {
		return nil
	}
	msg := strings.ToLower(text)
	for _, row := range stringConnectionFallbacks {
		if !row.transportOnly && row.matches(msg) {
			return row.result
		}
	}
	return nil
}

// IsClientCancellation reports whether err represents a request that was
// cancelled by the client / relay orchestration, as opposed to an upstream
// (provider/endpoint) fault. Three scenarios reach this path:
//
//  1. Relay race: multiple goroutines race in parallel. When one wins, the
//     parent context's cancel() fires and the losing goroutines observe
//     context.Canceled as their result — no provider is at fault.
//  2. Client disconnect: the upstream caller closed the connection before we
//     responded, producing context.Canceled on the in-flight request.
//  3. The caller's own deadline: a gRPC client's grpc-timeout ran out while
//     the attempt was still waiting. The call ends with
//     context.DeadlineExceeded, as the router's own timeout does, but nobody
//     is blamed for a deadline the caller chose (rulebook D10). It counts only
//     when that deadline is the one bounding ctx (CallerDeadlinePassed); the
//     router's own, earlier deadline still blames the endpoint.
//
// The rule for the first two: the error must be context.Canceled AND the
// context itself must now carry an error. A standalone context.Canceled
// without ctx.Err() would be suspicious — it should never happen in practice,
// but the conjunction guards against misclassifying a provider-emitted
// "context canceled" string as a client cancellation.
//
// Call this at endpoint-health / refusal-counter decision points instead of
// hand-rolling an errors.Is(err, context.Canceled) check — having one rule in
// one place avoids drift between the consumer session layer, the smart router
// health tracker, and the connection-refusal counter.
func IsClientCancellation(err error, ctx context.Context) bool {
	if err == nil || ctx == nil {
		return false
	}
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded) && CallerDeadlinePassed(ctx, time.Now())
}

// RateLimitWording reports whether message says "rate limit" or "too many requests", in any case:
// the node's words the generic JSON-RPC wording rows read as a rate limit on every chain. Those rows
// go in the release that ships MAG-5248 items 2 and 3 (MAG-5487); the router's own head and
// block-hash reads keep reading the words where no row named the error
// (chainlib.RateLimitedErrorBody), where a hold-off recorded by mistake costs a poll and a rate
// refusal missed refuses the url at verification (MAG-4165).
func RateLimitWording(message string) bool {
	lowered := strings.ToLower(message)
	return strings.Contains(lowered, "rate limit") || strings.Contains(lowered, "too many requests")
}
