package staticspec

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The boot is what carries a chain's plain_text into the router (MAG-5254 item 2): a bundled chain
// whose effective section declares it reads its REST reads' 2xx answers as JSON only, except on the
// methods the list names, and so does a child that imports it with "inherit": false (PRD revision
// 15). A chain that declares nothing keeps every 2xx body as its answer.
func TestLoadSpecFromCatalogCarriesTheChainsPlainText_MAG5254(t *testing.T) {
	chains := []string{"PTPARENT", "PTCHILD", "PTBARE"}
	t.Cleanup(func() {
		for _, chainID := range chains {
			common.RegisterChainPlainText(chainID, nil, false)
			common.RegisterChainErrorPolicy(chainID, nil)
		}
	})
	restSpec := func(index, imports, errors string) string {
		raw := `{"index": "` + index + `", "name": "` + strings.ToLower(index) + `", "enabled": true, "imports": [` + imports + `],
			"average_block_time": 2000, "block_distance_for_finalized_data": 1, "blocks_in_finalization_proof": 1, "allowed_block_lag_for_qos_sync": 5,
			"api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest", "internal_path": "", "type": "GET", "add_on": ""},
			"apis": [` + api("/blocks/{height}", 0, true) + `, ` + api("/blocks/tip/hash", 0, true) + `]}]`
		if errors != "" {
			raw += `, "errors": ` + errors
		}
		return raw + `}`
	}
	bundle := specFolder(t, catalogTestCommit, map[string]string{
		"plain_text.json": `{"proposal": {"specs": [` + strings.Join([]string{
			restSpec("PTPARENT", "", `{"schema_version": 1, "plain_text": ["GET /blocks/tip/hash"]}`),
			restSpec("PTCHILD", `"PTPARENT"`, `{"schema_version": 1, "inherit": false}`),
			restSpec("PTBARE", "", ""),
		}, ",") + `]}}`,
		"compatibility.json": `{"schema_versions": {"1": {"min_router": "v1.8.0"}}}`,
	})
	catalog, err := LoadSpecCatalog(context.Background(), bundle, nil, "", "")
	require.NoError(t, err)
	require.True(t, catalog.Bundled)

	// jsonOnly boots chainID's REST endpoint from the bundle and reports whether its parser marks a
	// read of path JSONAnswersOnly.
	jsonOnly := func(t *testing.T, chainID, path string) bool {
		t.Helper()
		parser, err := chainlib.NewChainParser(spectypes.APIInterfaceRest)
		require.NoError(t, err)
		report, err := LoadSpecFromCatalog(parser, catalog, routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceRest})
		require.NoError(t, err)
		require.False(t, report.Policy.Fallback(), "%s: its section passes the boot check", chainID)
		message, err := parser.ParseMsg(path, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		rest, ok := message.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
		require.True(t, ok)
		return rest.JSONAnswersOnly
	}

	require.True(t, jsonOnly(t, "PTPARENT", "/blocks/17"), "a read its plain_text does not name")
	require.False(t, jsonOnly(t, "PTPARENT", "/blocks/tip/hash"), "a read its plain_text names")
	require.True(t, common.ReadsJSONAnswersOnly("PTPARENT", "GET /blocks/{height}"))
	require.True(t, jsonOnly(t, "PTCHILD", "/blocks/17"), `a child with "inherit": false is opted in by its import`)
	require.False(t, jsonOnly(t, "PTCHILD", "/blocks/tip/hash"), "and takes its import's list")
	require.False(t, jsonOnly(t, "PTBARE", "/blocks/17"), "a chain that declares nothing keeps every 2xx body as its answer")
	require.False(t, common.ReadsJSONAnswersOnly("PTBARE", "GET /blocks/{height}"))
}
