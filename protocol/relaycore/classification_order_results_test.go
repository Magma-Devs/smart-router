package relaycore

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// restProtocolMessage is a REST read (a Cosmos balance query) as the results manager sees it.
func restProtocolMessage(t *testing.T) chainlib.ProtocolMessage {
	t.Helper()
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("/cosmos/bank/v1beta1/balances/cosmos1x", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	return chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
}

// cosmosRESTGetTxsEvent is a Cosmos REST GetTxsEvent as the results manager sees it.
func cosmosRESTGetTxsEvent(t *testing.T) chainlib.ProtocolMessage {
	t.Helper()
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("/cosmos/tx/v1beta1/txs?query=tx.height%3C%27x%27", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	return chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
}

// tendermintTxSearch is a Tendermint RPC tx_search as the results manager sees it.
func tendermintTxSearch(t *testing.T) chainlib.ProtocolMessage {
	t.Helper()
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"tx_search","params":{"query":"tx.height < 'x'"}}`), "", nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	return chainlib.NewProtocolMessage(chainMsg, nil, nil, "", "")
}

// The results manager runs the prefix (PRD §3.2 steps 1 to 3; MAG-5597) on every node error ahead of
// the rows, and leaves the rest to the rows with the inputs they read today.
func TestResultsManagerRunsThePrefixAheadOfTheRows(t *testing.T) {
	fileNodeError := func(t *testing.T, protocolMessage chainlib.ProtocolMessage, status int, body string) *common.RouterError {
		t.Helper()
		rm := NewResultsManager(1, "COSMOSHUB")
		nodeErr := rm.SetResponse(&RelayResponse{
			RelayResult: common.RelayResult{
				Reply:       &pairingtypes.RelayReply{Data: []byte(body)},
				StatusCode:  status,
				IsNodeError: true,
				Finalized:   true,
			},
		}, protocolMessage)
		require.Error(t, nodeErr)
		inst, ok := rm.(*ResultsManagerInst)
		require.True(t, ok)
		require.Len(t, inst.nodeResponseErrors.RelayErrors, 1)
		return inst.nodeResponseErrors.RelayErrors[0].RouterError
	}

	t.Run("a 429 is a rate limit whatever its body says", func(t *testing.T) {
		// A Cosmos row that reads its text under any status.
		const sequence = "account sequence mismatch, expected 5, got 4: incorrect account sequence"
		classified := fileNodeError(t, restProtocolMessage(t), http.StatusTooManyRequests, `{"message":"`+sequence+`"}`)
		require.Equal(t, common.RouterErrorNodeRateLimited.Name, classified.Name)
		require.Equal(t, common.RouterErrorChainInvalidSequence.Name, common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportREST, http.StatusTooManyRequests, sequence).Name,
			"the rows alone read the text first; the prefix decided")
	})
	t.Run("a connection fault in the reply's text is no reply", func(t *testing.T) {
		classified := fileNodeError(t, restProtocolMessage(t), http.StatusBadGateway, `connection reset by peer`)
		require.Equal(t, common.RouterErrorConnectionReset.Name, classified.Name)
	})
	t.Run("a gateway's 429 inside a gRPC status reaches the prefix as a 429 (D12)", func(t *testing.T) {
		body := `{"error_message":"unexpected HTTP status code received from server: 429 (Too Many Requests); transport: received unexpected content-type \"text/html\"","error_code":14}`
		classified := fileNodeError(t, grpcProtocolMessage(), int(codes.Unavailable), body)
		require.Equal(t, common.RouterErrorNodeRateLimited.Name, classified.Name)
	})
	t.Run("the record carries the gateway's 429, read from the node's message in the router's JSON", func(t *testing.T) {
		// The rows give this reply NODE_RATE_LIMITED by its text as well, so the verdict alone does not
		// show the prefix read the record's status.
		rm := NewResultsManager(1, "COSMOSHUB")
		body := `{"error_message":"unexpected HTTP status code received from server: 429 (Too Many Requests); transport: received unexpected content-type \"text/html\"","error_code":14}`
		require.Error(t, rm.SetResponse(&RelayResponse{RelayResult: common.RelayResult{
			Reply: &pairingtypes.RelayReply{Data: []byte(body)}, StatusCode: int(codes.Unavailable), IsNodeError: true, Finalized: true,
		}}, grpcProtocolMessage()))
		inst, ok := rm.(*ResultsManagerInst)
		require.True(t, ok)
		require.Len(t, inst.nodeResponseErrors.RelayErrors, 1)
		records := inst.nodeResponseErrors.RelayErrors[0].Response.RelayResult.ErrorRecords
		require.Len(t, records, 1)
		require.Equal(t, http.StatusTooManyRequests, records[0].Status)
		require.Equal(t, int(codes.Unavailable), records[0].GRPCCode)
	})
	t.Run("a node's own message that quotes grpc-go's gateway words is not a gateway's 429", func(t *testing.T) {
		body := `{"error_message":"invalid denom: unexpected HTTP status code received from server: 429","error_code":3}`
		classified := fileNodeError(t, grpcProtocolMessage(), int(codes.InvalidArgument), body)
		require.Equal(t, common.RouterErrorUserInvalidParams.Name, classified.Name, "the INVALID_ARGUMENT's code row, as on main")
	})
	t.Run("CometBFT's answer to the request as sent keeps the rows' verdict", func(t *testing.T) {
		// The answer may quote the request (common.DetectConnectionErrorInReplyText), so no word in
		// the quote is read as the connection's: the verdict is the rows', as relay_end records it.
		for _, quoted := range []string{"x", "connection refused"} {
			for _, data := range []string{
				`compile tx.height < '` + quoted + `': invalid op/arg combination (<, string)`,
				"invalid order_by: expected `asc`, `desc` or ``, but got " + quoted,
			} {
				body := `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"Internal error","data":"` + data + `"}}`
				classified := fileNodeError(t, tendermintTxSearch(t), http.StatusOK, body)
				require.Equal(t, common.RouterErrorUserInvalidParams.Name, classified.Name, "%q", data)
			}
		}
	})
	t.Run("the same answer as a Cosmos SDK node hands it on keeps the rows' verdict", func(t *testing.T) {
		// GetTxsEvent hands tx_search's answer on behind "failed to search for txs: ", bare or behind the
		// HTTP client's wrapper: the gateway's 500 with the answer as its message, and Internal (13), whose
		// status message the router's JSON carries. No word in the quoted query is read as the
		// connection's, and the record agrees with the sender's verdict.
		const httpClient = "error in json rpc client, with http response metadata: (Status: 200 OK, Protocol HTTP/1.1). RPC error -32603 - Internal error: "
		for _, quoted := range []string{"x", "connection refused"} {
			for _, message := range []string{
				"failed to search for txs: compile tx.height < '" + quoted + "': invalid op/arg combination (<, string)",
				"failed to search for txs: " + httpClient + "compile tx.height < '" + quoted + "': invalid op/arg combination (<, string)",
			} {
				restBody, err := json.Marshal(map[string]any{"code": 13, "message": message, "details": []any{}})
				require.NoError(t, err)
				classified := fileNodeError(t, cosmosRESTGetTxsEvent(t), http.StatusInternalServerError, string(restBody))
				require.Equal(t, common.RouterErrorUserInvalidParams.Name, classified.Name, "REST 500: %q", message)
				require.Equal(t, common.ClassifyErrorIn(nil, common.ChainScopeOf("COSMOSHUB"), common.TransportREST, http.StatusInternalServerError, message).Name, classified.Name, "REST 500, as the sender reads it: %q", message)

				// On gRPC the record is the rows' verdict for the router's JSON for the status, the text the
				// results manager reads, and the sender's verdict for the status message is the same.
				grpcBody, err := json.Marshal(struct {
					ErrorMessage string `json:"error_message"`
					ErrorCode    uint32 `json:"error_code"`
				}{message, uint32(codes.Internal)})
				require.NoError(t, err)
				classified = fileNodeError(t, grpcProtocolMessage(), int(codes.Internal), string(grpcBody))
				scope := common.ChainScopeOf("COSMOSHUB")
				rows := common.ClassifyErrorIn(nil, scope, common.TransportGRPC, int(codes.Internal), string(grpcBody))
				require.Equal(t, rows.Name, classified.Name, "gRPC 13, the record: %q", message)
				require.Equal(t, common.ClassifyErrorIn(nil, scope, common.TransportGRPC, int(codes.Internal), message).Name, classified.Name, "gRPC 13, as the sender reads it: %q", message)
				require.NotEqual(t, common.RouterErrorConnectionRefused.Name, classified.Name, "gRPC 13: %q", message)
			}
		}
	})
	t.Run("any other status is left to the rows, with today's inputs", func(t *testing.T) {
		classified := fileNodeError(t, restProtocolMessage(t), http.StatusBadRequest, `{"message":"account sequence mismatch, expected 5, got 4: incorrect account sequence"}`)
		require.Equal(t, common.RouterErrorChainInvalidSequence.Name, classified.Name, "the text row, ahead of the 400 code row, as on main")
		classified = fileNodeError(t, restProtocolMessage(t), http.StatusBadRequest, `{"message":"route not found"}`)
		require.Equal(t, common.RouterErrorUserInvalidRequest.Name, classified.Name, "the 400 code row: no row reads a route phrase (MAG-5840)")
		classified = fileNodeError(t, restProtocolMessage(t), http.StatusForbidden, `{"message":"forbidden"}`)
		require.Equal(t, common.RouterErrorNodeAccessDenied.Name, classified.Name, "the 403 code row (MAG-5254 item 3 makes it the status's)")
	})
}
