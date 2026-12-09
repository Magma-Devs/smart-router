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
		{"bitcoind's other -5 inside a 500", senderErr(500, bitcoindUnknownFilterType), relaycore.Stateless, single, true},
		{"bitcoind's transaction not found inside a 500", senderErr(500, bitcoindTxNotFound), relaycore.Stateless, single, true},
		{"a not-found row inside a 503", senderErr(503, bitcoindUnknownFilterType), relaycore.Stateless, single, true},

		{"a not-found row's verdict under a gateway's page", common.NewRouterErrorWrapping(common.RouterErrorChainBitcoinInvalidAddressOrKey,
			statusErr(500, "<html><body>500 Internal Server Error</body></html>")), relaycore.Stateless, single, false},
		{"bitcoind's -8, a C3 that is not a not-found row", senderErr(500, bitcoindInvalidParameter), relaycore.Stateless, single, false},
		{"bitcoind's -5 without txindex, a node that does not hold the data", senderErr(500, bitcoindNoTxIndex), relaycore.Stateless, single, false},
		{"a not-found row inside a batch's 500", senderErr(500, bitcoindUnknownFilterType), relaycore.Stateless, batch, false},
		{"a not-found row under cross-validation", senderErr(500, bitcoindUnknownFilterType), relaycore.CrossValidation, single, false},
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
