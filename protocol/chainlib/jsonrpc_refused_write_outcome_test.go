package chainlib

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// writeAndAddOnCollections is a chain with a write, a read, a switched-off write and a switched-off
// read on its base collection, and a debug and a trace add-on.
func writeAndAddOnCollections(apiInterface, connectionType string) []*spectypes.ApiCollection {
	write := spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}
	collection := func(addon string, apis ...*spectypes.Api) *spectypes.ApiCollection {
		return &spectypes.ApiCollection{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: apiInterface, Type: connectionType, AddOn: addon},
			Apis:           apis,
		}
	}
	return []*spectypes.ApiCollection{
		collection("",
			&spectypes.Api{Name: "send_tx", Enabled: true, Category: write},
			&spectypes.Api{Name: "read_block", Enabled: true},
			&spectypes.Api{Name: "send_tx_off", Enabled: false, Category: write},
			&spectypes.Api{Name: "read_off", Enabled: false},
		),
		collection("debug", &spectypes.Api{Name: "debug_trace", Enabled: true}),
		collection("trace", &spectypes.Api{Name: "trace_block", Enabled: true}),
	}
}

// MAG-5247, Part I R-C: a request the router refuses while it parses it still states its write's
// outcome when it holds one: one error object, write_outcome not_sent in error.data, and
// Router-Write-Outcome with one value per request in the client's order, not_sent for each write and
// "-" for each read (R-O). The parser knows the writes of a batch whose requests need different
// add-ons (refused once a second add-on appears) and of a method the spec switches off. A refusal
// that holds no write states nothing.
func TestJSONRPCRefusal_ARefusedWriteStatesNotSent(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	request := func(id, method string) string {
		return `{"jsonrpc":"2.0","id":` + id + `,"method":"` + method + `","params":[]}`
	}
	cases := []struct {
		name, body, wantID, sentence string
		wantOutcome                  string // "" for no write
	}{
		{
			"a batch of a write, a debug read and a trace read", "[" + request("1", "send_tx") + "," + request("2", "debug_trace") + "," + request("3", "trace_block") + "]", "null",
			"The batch holds requests that need different add-ons: send them in separate requests.", "not_sent, -, -",
		},
		{"a write the spec switches off", request("7", "send_tx_off"), "7", "This API is disabled on this router.", "not_sent"},
		{"a batch with a write the spec switches off", "[" + request("1", "read_block") + "," + request("2", "send_tx_off") + "]", "null", "This API is disabled on this router.", "-, not_sent"},
		{"a read the spec switches off", request("7", "read_off"), "7", "This API is disabled on this router.", ""},
		{
			"a batch of reads across add-ons", "[" + request("1", "read_block") + "," + request("2", "debug_trace") + "," + request("3", "trace_block") + "]", "null",
			"The batch holds requests that need different add-ons: send them in separate requests.", "",
		},
		// A batch refused for an element that is no request still states the outcome of each element
		// that names a method: the router can tell those writes (2b r3 on #955).
		{"a batch of a write and a request with no method", "[" + request("1", "send_tx") + `,{"jsonrpc":"2.0","id":2}]`, "null", "Every request must name a method.", "not_sent, -"},
		{"a batch of a write and null", "[" + request("1", "send_tx") + ",null]", "null", "Every request must name a method.", "not_sent, -"},
		{"a batch of a write and a number", "[" + request("1", "send_tx") + ",5]", "null", "The request body is not a JSON-RPC request object or a batch of them.", "not_sent, -"},
		{"a batch of a read and a number", "[" + request("1", "read_block") + ",5]", "null", "The request body is not a JSON-RPC request object or a batch of them.", ""},
		// A request whose other members the parser cannot read still names its method, as a single
		// body or in a batch: the router can tell the write (2b r4 on #955).
		{"a write whose jsonrpc is a number", `{"jsonrpc":2.0,"id":1,"method":"send_tx","params":[]}`, "1", "The request body is not a JSON-RPC request object or a batch of them.", "not_sent"},
		{"a batch of a write whose jsonrpc is a number", `[{"jsonrpc":2.0,"id":1,"method":"send_tx","params":[]}]`, "null", "The request body is not a JSON-RPC request object or a batch of them.", "not_sent"},
		{"a batch of that write and a request with no method", `[{"jsonrpc":2.0,"id":1,"method":"send_tx","params":[]},{"id":2}]`, "null", "The request body is not a JSON-RPC request object or a batch of them.", "not_sent, -"},
		{"a write with a string error member", `{"jsonrpc":"2.0","id":1,"method":"send_tx","params":[],"error":"x"}`, "1", "The request body is not a JSON-RPC request object or a batch of them.", "not_sent"},
		{"a batch of a write and a read with a string error member", "[" + request("1", "send_tx") + `,{"jsonrpc":"2.0","id":2,"method":"read_block","error":"x"}]`, "null", "The request body is not a JSON-RPC request object or a batch of them.", "not_sent, -"},
		{"a read whose jsonrpc is a number", `{"jsonrpc":2.0,"id":1,"method":"read_block"}`, "1", "The request body is not a JSON-RPC request object or a batch of them.", ""},
	}
	for _, iface := range []struct{ apiInterface, connectionType string }{
		{spectypes.APIInterfaceJsonRPC, http.MethodPost},
		{spectypes.APIInterfaceTendermintRPC, ""},
	} {
		parser := parserFor(t, iface.apiInterface, writeAndAddOnCollections(iface.apiInterface, iface.connectionType))
		for _, tc := range cases {
			t.Run(iface.apiInterface+"/"+tc.name, func(t *testing.T) {
				_, parseErr := parser.ParseMsg("", []byte(tc.body), iface.connectionType, nil, extensionslib.ExtensionInfo{})
				require.Error(t, parseErr)
				var writesErr *RequestWritesError
				require.Equal(t, tc.wantOutcome != "", errors.As(parseErr, &writesErr), "%v", parseErr)

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				relay := &recordingRelaySender{send: parsingWith(parser)}
				addr := serveGoldenListener(t, ctx, iface.apiInterface, relay)
				resp, err := http.Post("http://"+addr+"/", "application/json", strings.NewReader(tc.body))
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())

				require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
				require.Equal(t, tc.wantID, gjson.GetBytes(body, "id").Raw, "one error object: %s", body)
				require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(body, "error.code").Int(), "%s", body)
				require.Equal(t, tc.sentence, gjson.GetBytes(body, "error.message").String(), "%s", body)
				require.Equal(t, resp.Header.Get(common.GUID_HEADER_NAME), gjson.GetBytes(body, "error.data.guid").String())
				if tc.wantOutcome == "" {
					require.False(t, gjson.GetBytes(body, "error.data.write_outcome").Exists(), "%s", body)
					require.Empty(t, resp.Header.Get(common.WRITE_OUTCOME_HEADER_NAME))
					return
				}
				require.Equal(t, "not_sent", gjson.GetBytes(body, "error.data.write_outcome").String(), "%s", body)
				require.Equal(t, tc.wantOutcome, resp.Header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			})
		}
	}
}

// MAG-5247: a refused batch's Router-Write-Outcome lists at most 100 values, then see-log (R-O).
func TestParsedRequestWriteOutcome_CapsTheListAt100(t *testing.T) {
	writes := make([]bool, 150)
	writes[0], writes[149] = true, true
	outcome, holdsWrite := parsedRequestWriteOutcome(&RequestWritesError{Writes: writes, err: ErrBatchRequestSizeExceeded})
	require.True(t, holdsWrite)
	values := strings.Split(outcome, ", ")
	require.Len(t, values, 101)
	require.Equal(t, "not_sent", values[0])
	require.Equal(t, "-", values[99])
	require.Equal(t, "see-log", values[100])
}
