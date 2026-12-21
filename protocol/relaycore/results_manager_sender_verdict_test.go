package relaycore

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// An attempt that went out is filed by the verdict its sender gave it, whatever its text names
// (MAG-6556). Each row's text names another fault than the sender's verdict: a status the text rows
// read as the node's fault, a reset connection, a rate limit, an unexpected EOF. Only an error no
// sender classified, or one the sender could not classify, is read by its text.
func TestSetErrorResponse_AnAttemptASenderClassifiedIsFiledByItsVerdict(t *testing.T) {
	status500 := routersession.NewHTTPStatusError(http.StatusInternalServerError, "500 Internal Server Error", http.Header{}, []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid params"}}`))
	cases := []struct {
		name string
		err  error
		// text is what the text rows read the error as: the premise that it names another fault.
		text *common.RouterError
		want *common.RouterError
	}{
		{
			"a caller's mistake inside a 500", common.NewSenderRouterErrorWrapping(common.RouterErrorUserInvalidParams, status500),
			common.RouterErrorNodeInternalError, common.RouterErrorUserInvalidParams,
		},
		{
			"a revert whose text names a reset connection", common.NewSenderRouterErrorWrapping(common.RouterErrorChainExecutionReverted, errors.New("execution reverted: connection reset by peer")),
			common.RouterErrorConnectionReset, common.RouterErrorChainExecutionReverted,
		},
		{
			"a node's parse error whose text names a rate limit", common.NewSenderRouterErrorWrapping(common.RouterErrorNodeParseError, errors.New("parse error: rate limit exceeded")),
			common.RouterErrorNodeRateLimited, common.RouterErrorNodeParseError,
		},
		{
			"an internal error whose text names an unexpected EOF", common.NewSenderRouterErrorWrapping(common.RouterErrorNodeInternalError, errors.New("internal error: unexpected EOF")),
			common.RouterErrorConnectionClosed, common.RouterErrorNodeInternalError,
		},
		// The controls: a verdict no sender gave, and a sender's UNKNOWN_ERROR, leave the text rows to read it.
		{
			"a verdict no sender gave", common.NewRouterErrorWrapping(common.RouterErrorUserInvalidParams, errors.New("connection reset by peer")),
			common.RouterErrorConnectionReset, common.RouterErrorConnectionReset,
		},
		{
			"a sender that could not classify it", common.NewSenderRouterErrorWrapping(common.RouterErrorUnknown, errors.New("connection reset by peer")),
			common.RouterErrorConnectionReset, common.RouterErrorConnectionReset,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			text := common.ClassifyError(common.DetectConnectionError(tc.err), common.ChainFamilyUnknown, common.TransportGRPC, 0, tc.err.Error())
			require.Same(t, tc.text, text, "premise: the text rows read %v", text)

			rm := NewResultsManager(1, "ETH1")
			require.NoError(t, rm.SetResponse(&RelayResponse{Err: tc.err}, nil))
			_, _, protocolErrors := rm.GetResultsData()
			require.Len(t, protocolErrors, 1)
			require.Same(t, tc.want, protocolErrors[0].RouterError, "got %v", protocolErrors[0].RouterError)
			require.Same(t, tc.want, ClassifyAttemptError(tc.err, "ETH1", nil), "the counter's verdict is the record's")
		})
	}
}
