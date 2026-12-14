package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A JSON-RPC 5xx is read as the node's not-found reply when its body's code gives a not-found row
// (MAG-5279) or one of bitcoind's -5 not-founds (MAG-4448), on a stateless single read; nothing else
// is. A row the verdict came by without a JSON-RPC error code, under a gateway's page, is not.
func TestNotFoundAnswerInStatusError_ReadsTheBodysCode(t *testing.T) {
	btc := common.ChainFamilyBitcoin
	statusErr := func(status int, body string) *routersession.HTTPStatusError {
		return &routersession.HTTPStatusError{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Body: []byte(body)}
	}
	senderErr := func(status int, body string) error {
		return classifyAndWrap(statusErr(status, body), btc, common.TransportJsonRPC)
	}
	// solanaErr is Solana's sender reading its node's reply. The function reads only whether the
	// request is a batch, so Solana's errors are checked against the same parsed Bitcoin requests.
	solanaErr := func(status int, body string) error {
		return classifyAndWrap(statusErr(status, body), common.ChainFamilySolana, common.TransportJsonRPC)
	}
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "BTC", spectypes.APIInterfaceJsonRPC,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	parse := func(body string) chainlib.ChainMessage {
		chainMessage, err := chainParser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, err)
		return chainMessage
	}
	single := parse(bitcoindGetRawTransaction)
	batch := parse(`[` + bitcoindGetRawTransaction + `,` + bitcoindGetBlock + `]`)
	require.True(t, batch.IsBatch())

	for _, tc := range []struct {
		name         string
		err          error
		selection    relaycore.Selection
		chainMessage chainlib.ChainMessage
		read         bool
	}{
		{"a not-found row inside a 500, Solana's -32009", solanaErr(500, solanaSlotLongTerm), relaycore.Stateless, single, true},
		{"bitcoind's transaction not found inside a 500", senderErr(500, bitcoindTxNotFound), relaycore.Stateless, single, true},
		{"a not-found row inside a 503", solanaErr(503, solanaSlotLongTerm), relaycore.Stateless, single, true},

		{"a not-found row's verdict under a gateway's page", common.NewRouterErrorWrapping(common.RouterErrorChainSolanaMissingLongTerm,
			statusErr(500, "<html><body>500 Internal Server Error</body></html>")), relaycore.Stateless, single, false},
		{"bitcoind's -8, a C3 that is not a not-found row", senderErr(500, bitcoindInvalidParameter), relaycore.Stateless, single, false},
		{"bitcoind's -5 without txindex, a node that does not hold the data", senderErr(500, bitcoindNoTxIndex), relaycore.Stateless, single, false},
		// MAG-5279: kept failing over until the product question on it is answered.
		{"bitcoind's other -5 inside a 500, a pruned row", senderErr(500, bitcoindTxNotYetInBlock), relaycore.Stateless, single, false},
		{"a not-found row inside a batch's 500", solanaErr(500, solanaSlotLongTerm), relaycore.Stateless, batch, false},
		{"a not-found row under cross-validation", solanaErr(500, solanaSlotLongTerm), relaycore.CrossValidation, single, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := notFoundAnswerInStatusError(tc.err, btc, tc.selection, tc.chainMessage)
			if tc.read {
				require.NotNil(t, got, "the node's reply is the answer")
				return
			}
			require.Nil(t, got)
		})
	}
}

// An attempt answers its read with a not-found, for the faults held for the read's other providers
// (MAG-6332), on the replies the relay processor counts as not-found answers and on no other: a
// stateless read's not-found inside a 5xx (as the attempt already read it), a node error its sender
// marked a not-found answer, and a JSON-RPC error, or a batch of them, that is a not-found row or one
// of bitcoind's -5 not-founds.
func TestNotFoundAnswered_TheRepliesThatAnswerARead(t *testing.T) {
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "BTC", spectypes.APIInterfaceJsonRPC,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	parse := func(body string) chainlib.ChainMessage {
		chainMessage, err := chainParser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, err)
		return chainMessage
	}
	single := parse(bitcoindGetRawTransactionV2)
	batch := parse(`[` + bitcoindGetRawTransactionV2 + `,` + bitcoindGetBlock + `]`)
	write := parse(`{"jsonrpc":"2.0","id":"rf","method":"sendrawtransaction","params":["0200000001aa"]}`)
	require.True(t, batch.IsBatch())
	require.False(t, isReadRequest(write))

	nodeError := func(status int, body string) *common.RelayResult {
		return &common.RelayResult{IsNodeError: true, StatusCode: status, Reply: &pairingtypes.RelayReply{Data: []byte(body)}}
	}
	flagged := nodeError(http.StatusOK, `{"data":{"transaction":null}}`)
	flagged.IsNotFoundAnswer = true
	inStatusError := &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError, Body: []byte(bitcoindTxNotFound)}
	scope := common.FamilyScope(common.ChainFamilyBitcoin)
	const (
		bitcoindBlockNotFoundV2 = `{"jsonrpc":"2.0","error":{"code":-5,"message":"Block not found"},"id":"b"}`
		bitcoindBehindV2        = `{"jsonrpc":"2.0","error":{"code":-8,"message":"Block height out of range"},"id":"b"}`
	)
	for _, tc := range []struct {
		name          string
		apiInterface  string
		selection     relaycore.Selection
		chainMessage  chainlib.ChainMessage
		err           error
		inStatusError *routersession.HTTPStatusError
		result        *common.RelayResult
		want          bool
	}{
		{"bitcoind's transaction not found inside a 200", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, single, nil, nil, nodeError(http.StatusOK, bitcoindTxNotFoundV2), true},
		{"a not-found inside a 5xx, as the attempt read it", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, single, inStatusError, inStatusError, nil, true},
		{"a node error its sender marked a not-found answer", spectypes.APIInterfaceGraphQL, relaycore.Stateless, single, nil, nil, flagged, true},
		{"a batch of not-founds", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, batch, nil, nil, nodeError(http.StatusOK, "["+bitcoindTxNotFoundV2+","+bitcoindBlockNotFoundV2+"]"), true},
		{"a Tendermint RPC reply reads the same", spectypes.APIInterfaceTendermintRPC, relaycore.Stateless, single, nil, nil, nodeError(http.StatusOK, bitcoindTxNotFoundV2), true},

		{"bitcoind's other -5, a pruned row", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, single, nil, nil, nodeError(http.StatusOK, bitcoindTxNotYetInBlockV2), false},
		{"bitcoind's -8 past its tip", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, single, nil, nil, nodeError(http.StatusOK, bitcoindBehindV2), false},
		{"a batch with an element of another verdict", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, batch, nil, nil, nodeError(http.StatusOK, "["+bitcoindTxNotFoundV2+","+bitcoindBehindV2+"]"), false},
		{"an answer", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, single, nil, nil, &common.RelayResult{StatusCode: http.StatusOK, Reply: &pairingtypes.RelayReply{Data: []byte(bitcoindRawTx)}}, false},
		{"a failed attempt", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, single, inStatusError, nil, nodeError(http.StatusOK, bitcoindTxNotFoundV2), false},
		{"a REST reply in JSON-RPC's words", spectypes.APIInterfaceRest, relaycore.Stateless, single, nil, nil, nodeError(http.StatusOK, bitcoindTxNotFoundV2), false},
		{"under cross-validation", spectypes.APIInterfaceJsonRPC, relaycore.CrossValidation, single, nil, nil, nodeError(http.StatusOK, bitcoindTxNotFoundV2), false},
		{"a write", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, write, nil, nil, nodeError(http.StatusOK, bitcoindTxNotFoundV2), false},
		{"a write's not-found inside a 5xx", spectypes.APIInterfaceJsonRPC, relaycore.Stateless, write, inStatusError, inStatusError, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, notFoundAnswered(scope, tc.apiInterface, tc.selection, tc.chainMessage, tc.err, tc.inStatusError, tc.result))
		})
	}
}
