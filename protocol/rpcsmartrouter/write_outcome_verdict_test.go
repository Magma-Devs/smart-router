package rpcsmartrouter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// What one copy's failure proves about a write (MAG-5232 Expected 1, 2 and 5): 401, 402 and 403 refuse
// it; a failure before the request was written proves it was not sent; anything else may have run, a
// reset and a timeout above all, which arrive after the request was on the wire, and a 429, which a
// gateway can send after it passed the transaction on.
func TestProtocolErrorEvidence(t *testing.T) {
	wrapped := func(routerError *common.RouterError) relaycore.RelayError {
		return relaycore.RelayError{Err: common.NewRouterErrorWrapping(routerError, errors.New("cause")), RouterError: routerError}
	}
	status := func(code int) relaycore.RelayError {
		return relaycore.RelayError{Err: fmt.Errorf("wrapped: %w", &routersession.HTTPStatusError{StatusCode: code})}
	}
	for _, c := range []struct {
		name  string
		error relaycore.RelayError
		want  copyEvidence
	}{
		{"401", status(http.StatusUnauthorized), copyRefused},
		{"402", status(http.StatusPaymentRequired), copyRefused},
		{"403", status(http.StatusForbidden), copyRefused},
		{"429", status(http.StatusTooManyRequests), copyMayHaveRun},
		{"a typed 429 with no status", relaycore.RelayError{Err: common.RateLimited(errors.New("handshake"), 0)}, copyMayHaveRun},
		{"400", status(http.StatusBadRequest), copyMayHaveRun},
		{"404", status(http.StatusNotFound), copyMayHaveRun},
		{"500", status(http.StatusInternalServerError), copyMayHaveRun},
		{"502", status(http.StatusBadGateway), copyMayHaveRun},
		{"503", status(http.StatusServiceUnavailable), copyMayHaveRun},
		{"refused connection", wrapped(common.RouterErrorConnectionRefused), copyNotSent},
		{"dns failure", wrapped(common.RouterErrorDNSFailure), copyNotSent},
		{"tls mismatch", wrapped(common.RouterErrorTLSMismatch), copyNotSent},
		{"network unreachable", wrapped(common.RouterErrorNetworkUnreachable), copyNotSent},
		{"connection reset", wrapped(common.RouterErrorConnectionReset), copyMayHaveRun},
		{"connection closed", wrapped(common.RouterErrorConnectionClosed), copyMayHaveRun},
		{"timeout", wrapped(common.RouterErrorConnectionTimeout), copyMayHaveRun},
		{"deadline", wrapped(common.RouterErrorContextDeadline), copyMayHaveRun},
		{"unclassified", relaycore.RelayError{Err: errors.New("something")}, copyMayHaveRun},
		// A server's HTTP/2 slow-down (MAG-5487): a stream it reset, or one in flight when its GOAWAY
		// closed the connection, it had received; a stream above the GOAWAY's last id it never did.
		{"ENHANCE_YOUR_CALM stream reset", http2SlowDownCopy("stream error: stream ID 1; ENHANCE_YOUR_CALM; received from peer"), copyMayHaveRun},
		{"ENHANCE_YOUR_CALM GOAWAY, stream received", http2SlowDownCopy(`http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=ENHANCE_YOUR_CALM, debug=""`), copyMayHaveRun},
		{"ENHANCE_YOUR_CALM GOAWAY, stream never received", http2SlowDownCopy("http2: Transport received GOAWAY from server ErrCode:ENHANCE_YOUR_CALM"), copyNotSent},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, protocolErrorEvidence(c.error))
		})
	}
	// Every failure the evidence calls not sent is one the registry says cannot have reached a node.
	for _, routerError := range []*common.RouterError{common.RouterErrorConnectionRefused, common.RouterErrorDNSFailure, common.RouterErrorTLSMismatch, common.RouterErrorNetworkUnreachable} {
		require.False(t, routerError.MayHaveReachedNode, routerError.Name)
	}
}

// A copy's JSON-RPC reply under a 2xx keeps main's handling, and so does one flagged as saying the
// slot is used (MAG-5593) under any other status but 401, 402, 403 and 429, when no copy may have run.
// Under such a status a reply is the node's own answer only when the registry flags its verdict
// (forwardsWriteAnswer, RouterError.WriteAnswerForwarded): the caller's mistake, a method the node
// does not serve (-32601 under a 404 or a 405, -32004), or the chain's own verdict (insufficient
// funds, a nonce too low, bitcoind's errors under its 500, Solana's failed preflight, a transaction
// the node does not hold). Every other reply under such a status is a copy that may have run: a
// gateway's own JSON-RPC error, a throttle in the body, EIP-1474's generic -32001 and -32002,
// CometBFT's commit timeout, the transaction already known, and what the registry cannot read. A
// status the registry reads as one that may have reached the node (502, 504, 522, 524 and every 5xx no
// status row names) is read by its status, whatever the body, as a 429 is.
//
// The rows read with slot=false pin readJSONRPCAnswer alone: in production the results manager flags
// every write copy whose reply carries a slot signature (common.IsSlotAlreadyUsed), and "nonce too
// low" is one on every family, so such a reply is read as slotUsedUnderStatus. bitcoind's -26
// "txn-mempool-conflict" is one too: CHAIN_BITCOIN_VERIFY_REJECTED's flag decides only for -26's
// other texts.
func TestReadJSONRPCAnswer(t *testing.T) {
	const (
		ethNonce        = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"nonce too low"}}`
		ethFunds        = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
		bitcoinError    = `{"result":null,"error":{"code":-26,"message":"txn-mempool-conflict"},"id":1}`
		stringError     = `{"error":"rate limited"}`
		gatewayError    = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"Internal error"}}`
		gatewayObject   = `{"error":{"code":503,"message":"Service Unavailable"}}`
		gatewayTimeout  = `{"jsonrpc":"2.0","id":77,"error":{"code":-32603,"message":"upstream request timeout"}}`
		xrpPastSeq      = `{"result":{"engine_result":"tefPAST_SEQ","engine_result_code":-190,"engine_result_message":"This sequence number has already passed.","status":"success","tx_blob":"1200"}}`
		throttleCode    = `{"jsonrpc":"2.0","id":77,"error":{"code":429,"message":"Too Many Requests"}}`
		throttleText    = `{"jsonrpc":"2.0","id":77,"error":{"code":-32005,"message":"rate limited"}}`
		notFound        = `{"jsonrpc":"2.0","id":77,"error":{"code":-32001,"message":"Request timeout"}}`
		unavailable     = `{"jsonrpc":"2.0","id":77,"error":{"code":-32002,"message":"Resource unavailable"}}`
		notSupported    = `{"jsonrpc":"2.0","id":77,"error":{"code":-32004,"message":"Method not supported"}}`
		noMethod        = `{"jsonrpc":"2.0","id":77,"error":{"code":-32601,"message":"Method not found"}}`
		bitcoinNoTx     = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":1}`
		solanaPreflight = `{"jsonrpc":"2.0","id":1,"error":{"code":-32002,"message":"Transaction simulation failed: Blockhash not found"}}`
		commitTimeout   = `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"timed out waiting for tx to be included in a block"}}`
		inCache         = `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"tx already exists in cache"}}`
		alreadyKnown    = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}`
		bitcoinInChain  = `{"result":null,"error":{"code":-27,"message":"Transaction already in block chain"},"id":1}`
		invalidParams   = `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string has odd length"}}`
		unread          = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"payload refused upstream"}}`
		parseError      = `{"jsonrpc":"2.0","id":1,"error":{"code":-32700,"message":"Parse error"}}`
	)
	cosmos := common.ChainFamilyCosmosSDK
	evm, bitcoin, xrp, solana := common.ChainFamilyEVM, common.ChainFamilyBitcoin, common.ChainFamilyXRP, common.ChainFamilySolana
	under2xx, slotUsed, verdict, not := answerUnder2xx, slotUsedUnderStatus, nodesVerdictUnderStatus, notTheNodesAnswer
	for _, c := range []struct {
		name   string
		family common.ChainFamily
		status int
		body   string
		slot   bool // the results manager flagged the reply as saying the slot is used
		want   jsonRPCAnswer
	}{
		{"a JSON-RPC error under a 200", evm, http.StatusOK, ethNonce, false, under2xx},
		{"a node's method not found under a 200", evm, http.StatusOK, noMethod, false, under2xx},
		{"bitcoind's JSON-RPC 1.0 error under a 500", bitcoin, http.StatusInternalServerError, bitcoinError, false, verdict},
		{"bitcoind's -5 transaction not found under a 500", bitcoin, http.StatusInternalServerError, bitcoinNoTx, false, verdict},
		{"Solana's -32002, its failed preflight, under a 500", solana, http.StatusInternalServerError, solanaPreflight, false, verdict},
		{"a nonce too low under a 503, read with slot=false", evm, http.StatusServiceUnavailable, ethNonce, false, verdict},
		{"a node's insufficient funds under a 503", evm, http.StatusServiceUnavailable, ethFunds, false, verdict},
		{"a node's insufficient funds under a 502, read by its status", evm, http.StatusBadGateway, ethFunds, false, not},
		{"a node's insufficient funds under a 504, read by its status", evm, http.StatusGatewayTimeout, ethFunds, false, not},
		{"a node's insufficient funds under a 522, read by its status", evm, 522, ethFunds, false, not},
		{"a node's insufficient funds under a 524, read by its status", evm, 524, ethFunds, false, not},
		{"a node's insufficient funds under a 507, a 5xx no status row names", evm, http.StatusInsufficientStorage, ethFunds, false, not},
		{"a nonce too low under a 502, flagged slot-already-used, read by its status", evm, http.StatusBadGateway, ethNonce, true, not},
		{"a nonce too low under a 400, read with slot=false", evm, http.StatusBadRequest, ethNonce, false, verdict},
		{"the caller's invalid params under a 400", evm, http.StatusBadRequest, invalidParams, false, verdict},
		{"a nonce too low under a 503, flagged slot-already-used", evm, http.StatusServiceUnavailable, ethNonce, true, slotUsed},
		{"rippled's tefPAST_SEQ under a 503, flagged slot-already-used", xrp, http.StatusServiceUnavailable, xrpPastSeq, true, slotUsed},
		{"rippled's result under a 503, not flagged", xrp, http.StatusServiceUnavailable, xrpPastSeq, false, not},
		{"a gateway's JSON-RPC Internal error under a 503", evm, http.StatusServiceUnavailable, gatewayError, false, not},
		{"a gateway's JSON-RPC Internal error under a 500", evm, http.StatusInternalServerError, gatewayError, false, not},
		{"a gateway's error object under a 503", evm, http.StatusServiceUnavailable, gatewayObject, false, not},
		{"a gateway's upstream request timeout under a 504", evm, http.StatusGatewayTimeout, gatewayTimeout, false, not},
		{"a gateway's text under a 503", evm, http.StatusServiceUnavailable, "no healthy upstream", false, not},
		{"a throttle's code inside a 503", evm, http.StatusServiceUnavailable, throttleCode, false, not},
		{"a throttle's words inside a 503", evm, http.StatusServiceUnavailable, throttleText, false, not},
		{"CometBFT's commit timeout under a 500: it passed CheckTx and may still land", cosmos, http.StatusInternalServerError, commitTimeout, false, not},
		{"CometBFT's tx already in the cache under a 500", cosmos, http.StatusInternalServerError, inCache, false, not},
		{"geth's already known under a 503", evm, http.StatusServiceUnavailable, alreadyKnown, false, not},
		{"bitcoind's -27 already in the chain under a 500", bitcoin, http.StatusInternalServerError, bitcoinInChain, false, not},
		{"-32001 under a 503", evm, http.StatusServiceUnavailable, notFound, false, not},
		{"-32001 under a 500", evm, http.StatusInternalServerError, notFound, false, not},
		{"-32002 under a 503", evm, http.StatusServiceUnavailable, unavailable, false, not},
		{"-32004 under a 503", evm, http.StatusServiceUnavailable, notSupported, false, verdict},
		{"-32601 under a 404", evm, http.StatusNotFound, noMethod, false, verdict},
		{"-32601 under a 405", evm, http.StatusMethodNotAllowed, noMethod, false, verdict},
		{"-32601 under a 503", evm, http.StatusServiceUnavailable, noMethod, false, verdict},
		// A verdict only the status gave is not the node's answer (MAG-5248): -32000 has no row, so a
		// status row named the verdict, and a non-2xx copy other than a 401, 402, 403 or 429 may have
		// run. A row that reads the body still decides under the same statuses.
		{"an error no row reads under a 413", evm, http.StatusRequestEntityTooLarge, unread, false, not},
		{"an error no row reads under a 404", evm, http.StatusNotFound, unread, false, not},
		{"an error no row reads under a 405", evm, http.StatusMethodNotAllowed, unread, false, not},
		{"the caller's invalid params under a 413", evm, http.StatusRequestEntityTooLarge, invalidParams, false, verdict},
		// A node's -32700 (MAG-5248 item 4, C3): the node could not parse the write, so it did not run it.
		{"a node's -32700 under a 400", evm, http.StatusBadRequest, parseError, false, verdict},
		{"a node's -32700 under a 503", evm, http.StatusServiceUnavailable, parseError, false, verdict},
		// A 3xx to a write copy may have run, whatever its body (rulebook R-A).
		{"-32601 under a 307", evm, http.StatusTemporaryRedirect, noMethod, false, not},
		{"a slot-already-used reply under a 308", evm, http.StatusPermanentRedirect, ethNonce, true, not},
		{"a string error under a 200", evm, http.StatusOK, stringError, false, not},
		{"a JSON-RPC error under a 401", evm, http.StatusUnauthorized, ethNonce, false, not},
		{"a JSON-RPC error under a 402", evm, http.StatusPaymentRequired, ethNonce, false, not},
		{"a JSON-RPC error under a 403", evm, http.StatusForbidden, ethNonce, false, not},
		{"a JSON-RPC error under a 429", evm, http.StatusTooManyRequests, ethNonce, false, not},
		{"a slot-already-used reply under a 429 is still read by its status", evm, http.StatusTooManyRequests, ethNonce, true, not},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, readJSONRPCAnswer(c.status, []byte(c.body), common.FamilyScope(c.family), c.slot))
			// The same reply kept on a status error, as the JSON-RPC sender keeps a non-2xx reply, with
			// the flag the results manager sets on a write's copy.
			statusErr := relaycore.RelayError{
				Err:      fmt.Errorf("wrapped: %w", &routersession.HTTPStatusError{StatusCode: c.status, Body: []byte(c.body)}),
				Response: &relaycore.RelayResponse{RelayResult: common.RelayResult{IsSlotAlreadyUsed: c.slot}},
			}
			require.Equal(t, c.want, protocolErrorAnswer(statusErr, common.FamilyScope(c.family)))
		})
	}
	require.Equal(t, notTheNodesAnswer, protocolErrorAnswer(relaycore.RelayError{Err: errors.New("connection reset")}, common.FamilyScope(evm)), "a failure with no status carries no answer")
}

// Solana writes ids in base58, Bitcoin's alphabet: the standard vectors, leading zeros included.
func TestBase58(t *testing.T) {
	for _, c := range []struct {
		data    []byte
		encoded string
	}{
		{[]byte("Hello World!"), "2NEpo7TZRRrLZSi2U"},
		{[]byte("The quick brown fox jumps over the lazy dog."), "USm3fpXnKG5EUBx2ndxBDMPVciP5hGey2Jh4NDv6gmeo1LkMeiKrLJUUBk6Z"},
		{[]byte{0x00, 0x00, 0x28, 0x7f, 0xb4, 0xcd}, "11233QC4"},
		{[]byte{0x00}, "1"},
	} {
		require.Equal(t, c.encoded, base58Encode(c.data))
		decoded, err := base58Decode(c.encoded)
		require.NoError(t, err)
		require.Equal(t, c.data, decoded)
	}
	_, err := base58Decode("0OIl")
	require.ErrorIs(t, err, errNotBase58)
}

// base58Decode reads a text of up to base58MaxTextLength characters, longer than any it is given, and
// refuses a longer one. The longest it is given is a Solana transaction: 1232 bytes take at most 1683
// characters in base58, agave's MAX_BASE58_SIZE (its golden test encodes 1232 bytes of 0xff).
func TestBase58DecodeReadsUpToBase58MaxTextLength(t *testing.T) {
	longestTransaction := base58Encode(bytes.Repeat([]byte{0xff}, 1232))
	require.Len(t, longestTransaction, 1683, "agave's MAX_BASE58_SIZE")
	decoded, err := base58Decode(longestTransaction)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0xff}, 1232), decoded)

	longest := strings.Repeat("z", base58MaxTextLength)
	decoded, err = base58Decode(longest)
	require.NoError(t, err)
	require.Equal(t, longest, base58Encode(decoded))

	_, err = base58Decode(longest + "z")
	require.ErrorIs(t, err, errBase58TooLong)
}

// Solana's compact-u16: seven bits a byte, low bits first, at most three bytes.
func TestDecodeCompactU16(t *testing.T) {
	for _, c := range []struct {
		data        []byte
		value, size int
		ok          bool
	}{
		{[]byte{0x01, 0xff}, 1, 1, true},
		{[]byte{0x7f}, 127, 1, true},
		{[]byte{0x80, 0x01}, 128, 2, true},
		{[]byte{0xff, 0xff, 0x03}, 65535, 3, true},
		{[]byte{0x80}, 0, 0, false},
		{nil, 0, 0, false},
	} {
		value, size, ok := decodeCompactU16(c.data)
		require.Equal(t, c.ok, ok, "%x", c.data)
		require.Equal(t, c.value, value, "%x", c.data)
		require.Equal(t, c.size, size, "%x", c.data)
	}
}

// Part I's sentence names the hash when the router has it, and tells the client how to get it
// otherwise.
func TestUnknownWriteMessage(t *testing.T) {
	require.Equal(t, "Status unknown - this transaction may have been broadcast. Look up 0xabc before signing anything new.", unknownWriteMessage("0xabc"))
	require.Equal(t, "Status unknown - this transaction may have been broadcast. Look up this transaction by the hash of your signed bytes before signing anything new.", unknownWriteMessage(""))
}

// parsedWrite is tc's request as SendParsedRelay gets it.
func parsedWrite(t *testing.T, tc writeInterfaceCase, chainParser chainlib.ChainParser) chainlib.ProtocolMessage {
	t.Helper()
	chainMessage, err := chainParser.ParseMsg(tc.path, []byte(tc.body), tc.method, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(context.Background(), tc.method, tc.path, []byte(tc.body), 0, spectypes.NOT_APPLICABLE, tc.apiInterface, nil, "", nil)
	return chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4")
}

// A batch carries no single transaction, so it has no hash, even when the batch holds a write.
func TestWriteTxHash_BatchHasNone(t *testing.T) {
	tc := jsonRPCBatchWithAWrite(t)
	chainParser := tc.parser(t)
	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: tc.apiInterface}}
	protocolMessage := parsedWrite(t, tc, chainParser)
	require.True(t, protocolMessage.IsBatch())
	require.Empty(t, server.writeTxHash(protocolMessage, nil))

	single := writeInterfaceCases[0]
	require.Equal(t, "0x5fe7f977e71dba2ea1a68e21057beebb9be2ac30c6410aa38d4f3fbe41dcffd2", server.writeTxHash(parsedWrite(t, single, chainParser), nil),
		"keccak-256 of the raw transaction 0x01")
	require.Empty(t, requestGUID(context.Background()))
}

// The router's reply to a write is HTTP 200 on the result itself, not only in the body the listener
// forwards: relay_end and the request metrics read the result's status (MAG-5232 Expected 4 and 5).
func TestSendParsedRelay_WriteReplyResultIsHTTP200(t *testing.T) {
	rand.InitRandomSeed()
	tc := writeInterfaceCases[0]
	for _, c := range []struct {
		name     string
		upstream writeUpstream
		outcome  string
	}{
		{"unknown", writeUpstream{status: http.StatusServiceUnavailable, body: "down"}, writeOutcomeUnknown},
		{"not sent", writeUpstream{refuse: true}, writeOutcomeNotSent},
	} {
		t.Run(c.name, func(t *testing.T) {
			chainParser := tc.parser(t)
			a, b := c.upstream, c.upstream
			a.name, b.name = "a-"+t.Name(), "b-"+t.Name()
			hits := make([]int64, 2)
			server := newWriteServer(t, tc, chainParser, []writeUpstream{a, b}, nil, hits)

			result, err := sendWrite(t, tc, chainParser, server)
			require.Error(t, err)
			require.NotNil(t, result)
			require.Equal(t, http.StatusOK, result.StatusCode)
			require.Equal(t, http.StatusOK, result.GetClientFacing().UpstreamStatus)
			outcome, _ := replyHeader(result.GetReply().GetMetadata(), common.WRITE_OUTCOME_HEADER_NAME)
			require.Equal(t, c.outcome, outcome)
		})
	}
}

// renamedWrite is a write under another method name, the same request otherwise.
type renamedWrite struct {
	chainlib.ProtocolMessage
	name string
}

func (r renamedWrite) GetApi() *spectypes.Api {
	api := *r.ProtocolMessage.GetApi()
	api.Name = r.name
	return &api
}

// Every EVM submit whose first parameter is the signed transaction has its hash computed the same
// way: keccak-256 of the raw transaction. A submit that takes several, or none, has no single hash.
func TestWriteTxHash_EVMRawTransactionVariants(t *testing.T) {
	tc := writeInterfaceCases[0]
	chainParser := tc.parser(t)
	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: tc.apiInterface}}
	write := parsedWrite(t, tc, chainParser)
	const keccakOf01 = "0x5fe7f977e71dba2ea1a68e21057beebb9be2ac30c6410aa38d4f3fbe41dcffd2"
	for name := range evmRawTxMethods {
		require.Equal(t, keccakOf01, server.writeTxHash(renamedWrite{write, name}, nil), name)
	}
	for _, name := range []string{"eth_sendRawTransactions", "eth_sendTransaction", "quai_sendRawTransaction"} {
		require.Empty(t, server.writeTxHash(renamedWrite{write, name}, nil), name)
	}
}

// The hash a write's reply names is the one the nodes report for it, the one relay_end computes
// (evmTxHash): keccak-256 of the signed transaction. A blob transaction is sent in its network form,
// with its blobs, commitments and proofs after it, and its hash leaves them out. Hashing the bytes as
// sent named a hash no node knows, and the client was told to look it up before signing anything new.
func TestWriteTxHash_IsTheHashTheNodesReport(t *testing.T) {
	tc := writeInterfaceCases[0]
	chainParser := tc.parser(t)
	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: tc.apiInterface}}
	hashOf := func(raw string) string {
		write := tc
		write.body = `{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["` + raw + `"],"id":1}`
		return server.writeTxHash(parsedWrite(t, write, chainParser), nil)
	}
	for _, vector := range rywGethVectors {
		require.Equal(t, vector.hash, hashOf(vector.raw), vector.name)
	}
	require.Equal(t, rywCeloCIP64Hash, hashOf(rywCeloCIP64Raw), "a chain type go-ethereum does not know")

	blob := hexutil.MustDecode(rywGethVectors[5].raw)
	require.Equal(t, byte(0x03), blob[0], "precondition: vector 5 is the blob transaction")
	sidecar := []interface{}{[][]byte{make([]byte, 64)}, [][]byte{make([]byte, 48)}, [][]byte{make([]byte, 48)}}
	for name, rest := range map[string][]interface{}{
		"EIP-4844 network form: [transaction, blobs, commitments, proofs]":               sidecar,
		"EIP-7594 network form: [transaction, version, blobs, commitments, cell proofs]": append([]interface{}{uint(1)}, sidecar...),
	} {
		wrapped, err := rlp.EncodeToBytes(append([]interface{}{rlp.RawValue(blob[1:])}, rest...))
		require.NoError(t, err)
		require.Equal(t, rywGethVectors[5].hash, hashOf(hexutil.Encode(append([]byte{0x03}, wrapped...))), name)
	}
}

// Two transactions sent to ZKsync Era mainnet (chain 324), as zks_getRawBlockTransactions returns
// them, and the hash the chain gives each (eth_getTransactionByHash): an EIP-712 transaction (type
// 0x71, block 73147152) and an EIP-1559 one (block 73147159).
const (
	zkSyncEraEIP712Raw   = "0x71f88c83017ede8402b275d08402b275d08302b31094e1e6ea0bb9d542eb548fffc494bf966aaa0b2c160180820144808082014494e1e6ea0bb9d542eb548fffc494bf966aaa0b2c1604c0b8414cb84c475a663c622e615510eb8b784b500a2a8dc8abaa96c025ed6f7461cda74dcb05089f7e1bedef575c6b13984e8ef3658a866b20d888e204a8c8f504bb7f1bc0"
	zkSyncEraEIP712Hash  = "0x1d460c8016d6c5165524fc5926ebcb8682a096a6609f2e4a7f8c2218536caea6"
	zkSyncEraEIP1559Raw  = "0x02f8b38201448201ed838a17908404657d008303b9a0943355df6d4c9c3035724fd0e3914de96a5a83aaf480b844095ea7b30000000000000000000000007c99ced6d8011af8a52488884f7ba2c61b0fa57d00000000000000000000000000000000000000000000000000000000000f67bcc001a0604de7739e331cd95f2f04d856d23eae5294f7710fef46af93b74743afd11ccba069f588c5cd9db836d2b2cfd89619c44eea642d874cbf73132ca45cfe2ab2f876"
	zkSyncEraEIP1559Hash = "0x2f0b626427ccd27bfdb0d06e648a11893af8b3b0245e9e6ae95dab9ac62f98e4"
)

// zkSyncEIP712TxHash is ZKsync's hash of an EIP-712 transaction (zksync-era,
// core/lib/types/src/transaction_request.rs, get_tx_hash_with_signed_message): keccak-256 of the
// transaction's EIP-712 digest, under the domain {name "zkSync", version "2", chainId}, followed by
// keccak-256 of its signature, its custom signature when it carries one. It reads a transaction
// with no factory dependency and no paymaster, as the vector is.
func zkSyncEIP712TxHash(t *testing.T, raw []byte) string {
	t.Helper()
	// nonce, max priority fee, max fee, gas limit, to, value, data, v, r, s, chain id, from, gas per
	// pubdata byte, factory dependencies, custom signature, paymaster
	var items []rlp.RawValue
	require.NoError(t, rlp.DecodeBytes(raw[1:], &items))
	require.Len(t, items, 16)
	field := func(i int) []byte {
		var value []byte
		require.NoError(t, rlp.DecodeBytes(items[i], &value))
		return value
	}
	var factoryDeps, paymaster [][]byte
	require.NoError(t, rlp.DecodeBytes(items[13], &factoryDeps))
	require.NoError(t, rlp.DecodeBytes(items[15], &paymaster))
	require.Empty(t, factoryDeps, "setup: a factory dependency is hashed with ZKsync's bytecode hash, which this does not compute")
	require.Empty(t, paymaster, "setup: no paymaster")
	signature := field(14)
	require.NotEmpty(t, signature, "setup: the vector is signed with a custom signature")

	word := func(value []byte) []byte { return append(make([]byte, 32-len(value)), value...) }
	transaction := crypto.Keccak256(
		crypto.Keccak256([]byte("Transaction(uint256 txType,uint256 from,uint256 to,uint256 gasLimit,uint256 gasPerPubdataByteLimit,uint256 maxFeePerGas,uint256 maxPriorityFeePerGas,uint256 paymaster,uint256 nonce,uint256 value,bytes data,bytes32[] factoryDeps,bytes paymasterInput)")),
		word(raw[:1]), word(field(11)), word(field(4)), word(field(3)), word(field(12)), word(field(2)), word(field(1)),
		word(nil), word(field(0)), word(field(5)), crypto.Keccak256(field(6)), crypto.Keccak256(), crypto.Keccak256(),
	)
	domain := crypto.Keccak256(
		crypto.Keccak256([]byte("EIP712Domain(string name,string version,uint256 chainId)")),
		crypto.Keccak256([]byte("zkSync")), crypto.Keccak256([]byte("2")), word(field(10)),
	)
	digest := crypto.Keccak256([]byte{0x19, 0x01}, domain, transaction)
	return hexutil.Encode(crypto.Keccak256(digest, crypto.Keccak256(signature)))
}

// A ZKsync EIP-712 transaction (type 0x71) gets no hash in the write's reply. ZKsync does not hash its
// bytes but its EIP-712 digest and its signature, the formula zkSyncEIP712TxHash checks against a
// transaction from ZKsync Era mainnet. keccak-256 of the bytes named a transaction no node knows, and
// the client was told to look it up before signing anything new. The chain's Ethereum types keep
// their hash, which is Ethereum's.
func TestWriteTxHash_ZKsyncEIP712TransactionHasNone(t *testing.T) {
	eip712 := hexutil.MustDecode(zkSyncEraEIP712Raw)
	require.Equal(t, zkSyncEraEIP712Hash, zkSyncEIP712TxHash(t, eip712), "ZKsync's formula gives the hash the chain reports")
	require.NotEqual(t, zkSyncEraEIP712Hash, hexutil.Encode(crypto.Keccak256(eip712)), "keccak-256 of the bytes is not that hash")

	tc := writeInterfaceCases[0]
	chainParser := tc.parser(t)
	server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: tc.chainID, ApiInterface: tc.apiInterface}}
	hashOf := func(raw string) string {
		write := tc
		write.body = `{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["` + raw + `"],"id":1}`
		return server.writeTxHash(parsedWrite(t, write, chainParser), nil)
	}
	require.Empty(t, hashOf(zkSyncEraEIP712Raw))
	require.Equal(t, zkSyncEraEIP1559Hash, hashOf(zkSyncEraEIP1559Raw), "an EIP-1559 transaction on ZKsync Era")
}

// http2SlowDownCopy is a write copy the JSON-RPC sender failed with Go's HTTP/2 text, as the results
// manager files it.
func http2SlowDownCopy(text string) relaycore.RelayError {
	err := classifyAndWrap(errors.New(`Post "https://node.example/": `+text), common.ChainFamilyEVM, common.TransportJsonRPC)
	return relaycore.RelayError{Err: err, RouterError: common.ClassifyError(common.DetectConnectionError(err), common.ChainFamilyUnknown, common.TransportGRPC, 0, err.Error())}
}

// A read in a batch that holds a write is told about its own request, never about a transaction: the
// not-sent write's code, or NO_PROVIDER_ANSWER when the write's outcome is unknown.
func TestReadInBatchReply(t *testing.T) {
	notSent, unknown := writeVerdict{outcome: writeOutcomeNotSent}, writeVerdict{outcome: writeOutcomeUnknown}
	for _, c := range []struct {
		name       string
		verdict    writeVerdict
		cause      error
		dispatched int
		code       chainlib.RouterReplyCode
		message    string
	}{
		{"not sent: the named provider cannot be asked", notSent, fmt.Errorf("pin: %w", routersession.SelectedProviderUnavailableError), 0, chainlib.RouterReplyProviderUnavailable, "The selected provider cannot be asked."},
		{"not sent: the named provider is one the request blocks", notSent, fmt.Errorf("pin: %w", routersession.SelectedProviderAlreadyFailedError), 0, chainlib.RouterReplyProviderUnavailable, "The selected provider cannot be asked."},
		{"not sent: no provider serves the request", notSent, fmt.Errorf("pairing: %w", routersession.PairingListEmptyError), 0, chainlib.RouterReplyNoProviders, "No provider can serve this request."},
		{"not sent: every copy failed before it left the router", notSent, errors.New("connection refused"), 2, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request."},
		{"unknown, whatever the cause", unknown, fmt.Errorf("pin: %w", routersession.SelectedProviderUnavailableError), 0, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request."},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, message := readInBatchReply(c.verdict, c.cause, c.dispatched)
			require.Equal(t, c.code, code)
			require.Equal(t, c.message, message)
		})
	}
}
