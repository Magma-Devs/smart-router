package chainlib

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// A check reads its answer through FormatResponseForParsing. A Tendermint URI answer that is JSON
// but not an object passes the send's JSON-format check and fails there, and the error and the line
// that report it quote a bounded part of it.
func TestACheckQuotesABoundedPartOfAnAnswerItCannotParse(t *testing.T) {
	answer := "[" + strings.Repeat("1,", 1<<19) + "1]"
	for _, request := range checkRequests() {
		if request.name != "tendermintrpc uri" {
			continue
		}
		reply, err := request.send(t, checkReplyNode(t, http.StatusOK, answer, false))
		require.NoError(t, err, "the send reads the answer")
		require.Len(t, reply.RelayReply.Data, len(answer))
	}

	var logged bytes.Buffer
	t.Cleanup(utils.SetStdLogger(zerolog.New(&logged)))
	spec, _, err := fixture.LoadSpec("../../", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	require.NoError(t, err)
	chainParser, err := NewChainParser(spectypes.APIInterfaceTendermintRPC)
	require.NoError(t, err)
	chainParser.SetSpec(spec)
	msg, err := chainParser.ParseMsg("status", nil, "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)

	_, err = FormatResponseForParsing(&pairingtypes.RelayReply{Data: []byte(answer)}, msg)
	require.ErrorContains(t, err, "failed creating NewParsableRPCInput")
	require.Less(t, len(err.Error()), 8<<10, "%.200s", err)
	requireShortLines(t, logged.String(), 8<<10)
}

// The block tracker's polls quote a bounded part of a node's error, in their error and the lines
// they log: a head read whose error reads as a rate limit, and a block-hash read whose reply is an
// error.
func TestAHeadReadQuotesABoundedPartOfTheNodesError(t *testing.T) {
	filler := strings.Repeat("a", 1<<20)
	for name, tc := range map[string]struct {
		answer string
		read   func(*ChainFetcher) error
	}{
		"a head read refused for rate": {
			`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rate limit exceeded ` + filler + `"}}`,
			func(cf *ChainFetcher) error { _, err := cf.FetchLatestBlockNum(context.Background()); return err },
		},
		"a block-hash read answered with an error": {
			`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"` + filler + `"}}`,
			func(cf *ChainFetcher) error { _, err := cf.FetchBlockHashByNum(context.Background(), 100); return err },
		},
	} {
		t.Run(name, func(t *testing.T) {
			var logged bytes.Buffer
			t.Cleanup(utils.SetStdLogger(zerolog.New(&logged)))
			url := checkReplyNode(t, http.StatusOK, tc.answer, false)
			cf := newEthChainFetcherWithRouterErr(t, nil)
			endpoint := routersession.RPCProviderEndpoint{ChainID: cf.endpoint.ChainID, ApiInterface: cf.endpoint.ApiInterface, NodeUrls: []common.NodeUrl{{Url: url}}}
			router, err := GetChainRouter(context.Background(), 1, &endpoint, cf.chainParser)
			require.NoError(t, err)
			cf.chainRouter, cf.endpoint = router, &endpoint

			err = tc.read(cf)
			require.Error(t, err)
			require.Less(t, len(err.Error()), 8<<10, "%.200s", err)
			requireShortLines(t, logged.String(), 8<<10)
		})
	}
}

// A GraphQL reply that carries an error is not an answer to a head read, and the error quotes a
// bounded part of the node's message.
func TestAGraphQLHeadReadQuotesABoundedPartOfTheError(t *testing.T) {
	chainParser, err := NewChainParser(spectypes.APIInterfaceGraphQL)
	require.NoError(t, err)
	chainParser.SetSpec(loadSuiSpec(t, "SUI"))
	msg, err := chainParser.ParseMsg("", []byte(`{"query":"{ chainIdentifier }"}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)

	reply := []byte(`{"errors":[{"message":"` + strings.Repeat("a", 1<<20) + `"}]}`)
	err = NotAnAnswerReplyError(msg, reply, http.StatusOK)
	require.ErrorContains(t, err, "reply is not an answer")
	require.Less(t, len(err.Error()), 8<<10, "%.200s", err)
}
