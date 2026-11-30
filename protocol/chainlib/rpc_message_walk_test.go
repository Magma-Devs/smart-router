package chainlib

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// A one-element array remains a batch. Tendermint retains its method directive
// for local control operations; JSON-RPC retains its existing no-directive policy.
func TestRPCBatchRetainsInterfaceDirectivePolicy(t *testing.T) {
	for _, tag := range []spectypes.FUNCTION_TAG{spectypes.FUNCTION_TAG_UNSUBSCRIBE_ALL, spectypes.FUNCTION_TAG_GET_BLOCKNUM} {
		for _, iface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
			t.Run(iface+"/"+tag.String(), func(t *testing.T) {
				api := &spectypes.Api{
					Name: "probe", Enabled: true, ComputeUnits: 7,
					BlockParsing: spectypes.BlockParser{ParserFunc: spectypes.PARSER_FUNC_DEFAULT, ParserArg: []string{"latest"}},
				}
				collection := &spectypes.ApiCollection{
					Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: iface},
					ParseDirectives: []*spectypes.ParseDirective{{ApiName: "probe", FunctionTag: tag}},
				}
				var cp ChainParser
				var base *BaseChainParser
				if iface == spectypes.APIInterfaceJsonRPC {
					p := &JsonRPCChainParser{}
					cp, base = p, &p.BaseChainParser
				} else {
					p := &TendermintChainParser{}
					cp, base = p, &p.BaseChainParser
				}
				base.serverApis = map[ApiKey]ApiContainer{{Name: "probe"}: {api: api, collectionKey: CollectionKey{}}}
				base.apiCollections = map[CollectionKey]*spectypes.ApiCollection{{}: collection}

				single, err := cp.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"probe","params":[]}`), "", nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err)
				require.NotNil(t, single.GetParseDirective(), "standalone calls retain the method directive")
				for _, body := range []string{
					`[{"jsonrpc":"2.0","id":1,"method":"probe","params":[]}]`,
					`[{"jsonrpc":"2.0","id":1,"method":"probe","params":[]},{"jsonrpc":"2.0","id":2,"method":"probe","params":[]}]`,
				} {
					batch, err := cp.ParseMsg("", []byte(body), "", nil, extensionslib.ExtensionInfo{})
					require.NoError(t, err)
					require.True(t, batch.IsBatch())
					if iface == spectypes.APIInterfaceTendermintRPC && batch.GetApi().Name == "probe" {
						require.Equal(t, tag, batch.GetParseDirective().FunctionTag)
					} else {
						require.Nil(t, batch.GetParseDirective())
					}
				}
			})
		}
	}
}
