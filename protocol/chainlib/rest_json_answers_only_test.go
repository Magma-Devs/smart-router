package chainlib

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The REST parser marks a read or a write JSONAnswersOnly where its chain opted in (MAG-5254 item 2
// for a read, MAG-6260 for a write): the chain's spec declares plain_text, and the list does not name
// the method. The spec rows' stage plays no part. A broadcast the spec does not list as a write never
// is: its reply keeps the rows' reading. A HEAD never is: its reply has no body by protocol.
func TestRestParser_JSONAnswersOnly_FollowsTheChainsList(t *testing.T) {
	const chainID = "JSONONLYCHAIN"
	spec := spectypes.Spec{
		Enabled: true,
		Index:   chainID,
		ApiCollections: []*spectypes.ApiCollection{
			{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet},
				Apis: []*spectypes.Api{
					{Enabled: true, Name: "/blocks/{height}", ComputeUnits: 10},
					{Enabled: true, Name: "/blocks/tip/hash", ComputeUnits: 10},
				},
			},
			{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodHead},
				Apis: []*spectypes.Api{
					{Enabled: true, Name: "/blocks/{height}", ComputeUnits: 10},
				},
			},
			{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodPost},
				Apis: []*spectypes.Api{
					{Enabled: true, Name: "/tx", ComputeUnits: 10, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}},
					{Enabled: true, Name: "/tx/async", ComputeUnits: 10, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}},
					// Cosmos SDK's broadcast, not listed as a write: a broadcast all the same (isRESTBroadcast).
					{Enabled: true, Name: "/cosmos/tx/v1beta1/txs", ComputeUnits: 10},
				},
			},
		},
	}
	parser, err := NewRestChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)

	t.Cleanup(func() {
		common.RegisterChainPlainText(chainID, nil, false)
		common.SetSpecRowsStage(common.SpecRowsStageShadow)
	})

	jsonOnly := func(t *testing.T, method, path string) bool {
		t.Helper()
		message, err := parser.ParseMsg(path, nil, method, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		rest, ok := message.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
		require.True(t, ok)
		return rest.JSONAnswersOnly
	}

	require.False(t, jsonOnly(t, http.MethodGet, "/blocks/17"), "a chain that declared nothing")
	require.False(t, jsonOnly(t, http.MethodPost, "/tx"), "a write of a chain that declared nothing")

	common.RegisterChainPlainText(chainID, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: []string{"GET /blocks/tip/hash", "POST /tx/async"}}, true)
	for _, stage := range common.SpecRowsStages {
		common.SetSpecRowsStage(stage)
		require.True(t, jsonOnly(t, http.MethodGet, "/blocks/17"), "%s: a read plain_text does not name", stage)
		require.False(t, jsonOnly(t, http.MethodGet, "/blocks/tip/hash"), "%s: a plain_text read", stage)
		require.True(t, jsonOnly(t, http.MethodPost, "/tx"), "%s: a write plain_text does not name", stage)
		require.False(t, jsonOnly(t, http.MethodPost, "/tx/async"), "%s: a plain_text write", stage)
		require.False(t, jsonOnly(t, http.MethodPost, "/cosmos/tx/v1beta1/txs"), "%s: a broadcast the spec does not list as a write", stage)
		require.False(t, jsonOnly(t, http.MethodHead, "/blocks/17"), "%s: a HEAD, whose reply has no body by protocol", stage)
	}
}
