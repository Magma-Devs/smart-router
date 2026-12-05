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

// The REST parser marks a read JSONAnswersOnly where the chain's list reads only JSON answers to it
// (MAG-5254 item 2): the chain's spec rows act on reads, and its plain_text does not name the method.
// A write never is: its reply is the write outcome's to read.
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
				CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodPost},
				Apis: []*spectypes.Api{
					{Enabled: true, Name: "/tx", ComputeUnits: 10, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}},
				},
			},
		},
	}
	parser, err := NewRestChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)

	row := &spectypes.ErrorRow{ID: "jsononly.gone", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest}, Contains: "gone", Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound}
	section := &spectypes.ErrorsSection{SchemaVersion: 1, Rows: []*spectypes.ErrorRow{row}, PlainText: []string{"GET /blocks/tip/hash"}}
	common.RegisterChainErrorPolicy(chainID, common.NewChainErrorPolicy(chainID, section, true))
	t.Cleanup(func() {
		common.RegisterChainErrorPolicy(chainID, nil)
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

	common.SetSpecRowsStage(common.SpecRowsStageShadow)
	require.False(t, jsonOnly(t, http.MethodGet, "/blocks/17"), "rows only counted: a non-JSON 2xx is read as today")

	common.SetSpecRowsStage(common.SpecRowsStageReads)
	require.True(t, jsonOnly(t, http.MethodGet, "/blocks/17"), "a read plain_text does not name")
	require.False(t, jsonOnly(t, http.MethodGet, "/blocks/tip/hash"), "a plain_text read")
	require.False(t, jsonOnly(t, http.MethodPost, "/tx"), "a write")
}
