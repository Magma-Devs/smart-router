package rpcsmartrouter

import (
	"errors"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// The unclear-write check reads a copy the JSON-RPC sender failed on an upstream's 5xx by its status
// (writeCopyReading), whatever the body the copy is filed by (MAG-6556): whether it may have reached
// the node, and the unclear reason's cut-off, a gateway's timeout or a lost answer. Each copy here
// carries the node's -32603, filed as NODE_INTERNAL_ERROR under every status. An error no sender
// classified keeps the verdict it was filed under.
func TestWriteCopyReading_AStatusErrorIsReadByItsStatus(t *testing.T) {
	internalError := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`)
	for _, c := range []struct {
		status         int
		mayHaveReached bool
		timedOut, lost int
	}{
		{http.StatusBadGateway, true, 0, 1},
		{http.StatusGatewayTimeout, true, 1, 0},
		{522, true, 1, 0},
		{524, true, 1, 0},
		{http.StatusInsufficientStorage, true, 0, 0},
		{http.StatusInternalServerError, false, 0, 0},
		{http.StatusServiceUnavailable, false, 0, 0},
	} {
		t.Run(strconv.Itoa(c.status), func(t *testing.T) {
			_, wrapped := classifyDirectRPCErrorIn(routersession.NewHTTPStatusError(c.status, "", nil, internalError),
				common.ChainScopeOf("ETH1"), common.TransportJsonRPC)
			filed := relaycore.ClassifyAttemptError(wrapped, "ETH1", nil)
			require.Equal(t, common.RouterErrorNodeInternalError, filed, "premise: the copy is filed by its body's verdict")

			read := writeCopyReading(relaycore.RelayError{Err: wrapped, RouterError: filed})
			require.Equal(t, c.mayHaveReached, read.RouterError.MayHaveReachedNode, read.RouterError.Name)
			var cutOffs writeCutOffs
			cutOffs.add(read, false)
			require.Equal(t, c.timedOut, cutOffs.timedOut, read.RouterError.Name)
			require.Equal(t, c.lost, cutOffs.lost, read.RouterError.Name)
		})
	}

	t.Run("an error no sender classified", func(t *testing.T) {
		unmarked := relaycore.RelayError{
			Err:         common.NewRouterErrorWrapping(common.RouterErrorNodeInternalError, routersession.NewHTTPStatusError(http.StatusBadGateway, "", nil, internalError)),
			RouterError: common.RouterErrorNodeInternalError,
		}
		require.Same(t, common.RouterErrorNodeInternalError, writeCopyReading(unmarked).RouterError)
		transport := relaycore.RelayError{Err: errors.New("connection reset by peer"), RouterError: common.RouterErrorConnectionReset}
		require.Same(t, common.RouterErrorConnectionReset, writeCopyReading(transport).RouterError)
	})
}
