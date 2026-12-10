package rpcInterfaceMessages

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

func TestRestMessage(t *testing.T) {
	// Test GetParams method
	restMessage := RestMessage{
		Path:     "blocks/latest",
		SpecPath: "blocks/latest",
	}

	// Test GetParams method
	params := restMessage.GetParams()
	require.Nil(t, params)

	// Test GetResult method
	result := restMessage.GetResult()
	if result != nil {
		t.Errorf("Expected nil, but got %v", result)
	}
}

// TestRestMessageGetParamsTrailingSlash covers path parameter extraction when the request
// and the spec name disagree about a trailing slash — reachable since the api matcher stopped
// letting the slash decide the match. GetParams zips the two paths by segment index, and the
// slash adds an empty segment on one side, so a misalignment here would hand the block parser
// the wrong path segment and silently change the requested block.
func TestRestMessageGetParamsTrailingSlash(t *testing.T) {
	t.Parallel()

	testTable := []struct {
		name     string
		specPath string
		path     string
		expected map[string]interface{}
	}{
		{
			name:     "request carries a slash the spec name omits",
			specPath: "/chains/main/blocks/{block_id}/header",
			path:     "/chains/main/blocks/9427283/header/",
			expected: map[string]interface{}{"block_id": "9427283"},
		},
		{
			name:     "trailing placeholder with a trailing slash",
			specPath: "/cosmos/base/tendermint/v1beta1/blocks/{height}",
			path:     "/cosmos/base/tendermint/v1beta1/blocks/244590/",
			expected: map[string]interface{}{"height": "244590"},
		},
		{
			// The STACKS direction: the spec name carries the slash, the request does not.
			name:     "spec name carries a slash after the placeholder",
			specPath: "/extended/v1/address/{principal}/balances/",
			path:     "/extended/v1/address/SP2J6ZY48GV1EZ5V2V5RB9MP66SW86PYKKNRV9EJ7/balances",
			expected: map[string]interface{}{"principal": "SP2J6ZY48GV1EZ5V2V5RB9MP66SW86PYKKNRV9EJ7"},
		},
		{
			name:     "several placeholders with a trailing slash",
			specPath: "/cosmos/gov/v1/proposals/{proposal_id}/votes/{voter}",
			path:     "/cosmos/gov/v1/proposals/7/votes/cosmos1abc/",
			expected: map[string]interface{}{"proposal_id": "7", "voter": "cosmos1abc"},
		},
		{
			name:     "a query string survives the trailing slash",
			specPath: "/cosmos/base/tendermint/v1beta1/blocks/{height}",
			path:     "/cosmos/base/tendermint/v1beta1/blocks/244590/?pretty=true",
			expected: map[string]interface{}{"height": "244590", "pretty": "true"},
		},
	}

	for _, testCase := range testTable {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			restMessage := RestMessage{Path: testCase.path, SpecPath: testCase.specPath}
			require.Equal(t, testCase.expected, restMessage.GetParams())
		})
	}
}

// TestRestMessageGetParamsReadsTheBody pins MAG-5307: a method that carries a body names its block
// there (TRX /wallet/getblockbynum {"num": N}), and without the body the block parser saw no
// params at all.
func TestRestMessageGetParamsReadsTheBody(t *testing.T) {
	t.Parallel()

	testTable := []struct {
		name     string
		specPath string
		path     string
		body     string
		expected interface{}
	}{
		{
			name:     "a POST body's fields are the params",
			specPath: "/wallet/getblockbynum",
			path:     "/wallet/getblockbynum",
			body:     `{"num":0}`,
			expected: map[string]interface{}{"num": float64(0)},
		},
		{
			name:     "a nested body stays nested for the parser's path",
			specPath: "/block",
			path:     "/block",
			body:     `{"network_identifier":{"network":"x"},"block_identifier":{"index":12}}`,
			expected: map[string]interface{}{
				"network_identifier": map[string]interface{}{"network": "x"},
				"block_identifier":   map[string]interface{}{"index": float64(12)},
			},
		},
		{
			name:     "a path placeholder wins over a body field of the same name",
			specPath: "/blocks/{height}",
			path:     "/blocks/7",
			body:     `{"height":9,"other":1}`,
			expected: map[string]interface{}{"height": "7", "other": float64(1)},
		},
		{
			name:     "a query value wins over a body field of the same name",
			specPath: "/v1/chain/get_block",
			path:     "/v1/chain/get_block?block_num_or_id=5",
			body:     `{"block_num_or_id":6}`,
			expected: map[string]interface{}{"block_num_or_id": "5"},
		},
		{
			name:     "a body that is not an object is the params when nothing else names any",
			specPath: "/batch",
			path:     "/batch",
			body:     `[1,2]`,
			expected: []interface{}{float64(1), float64(2)},
		},
		{
			name:     "a body that is not an object is dropped beside a placeholder",
			specPath: "/blocks/{height}",
			path:     "/blocks/7",
			body:     `[1,2]`,
			expected: map[string]interface{}{"height": "7"},
		},
		{
			name:     "a body that is not JSON is no params, as before",
			specPath: "/broadcast",
			path:     "/broadcast",
			body:     `tx=0xdead`,
			expected: nil,
		},
		{
			name:     "an empty object is no params",
			specPath: "/wallet/getnowblock",
			path:     "/wallet/getnowblock",
			body:     " {} ",
			expected: nil,
		},
		{
			name:     "a whitespace body is no params",
			specPath: "/wallet/getnowblock",
			path:     "/wallet/getnowblock",
			body:     "  \n",
			expected: nil,
		},
	}

	for _, testCase := range testTable {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			restMessage := RestMessage{Msg: []byte(testCase.body), Path: testCase.path, SpecPath: testCase.specPath}
			require.Equal(t, testCase.expected, restMessage.GetParams())
		})
	}
}

// TestCheckResponseError_CosmosTransaction_Success tests successful Cosmos transaction (code=0)
func TestCheckResponseError_CosmosTransaction_Success(t *testing.T) {
	restMsg := RestMessage{Broadcast: true}

	// Cosmos SDK transaction success response (HTTP 200 + code=0)
	successResponse := `{
		"tx_response": {
			"height": "12345",
			"txhash": "ABC123DEF456789",
			"codespace": "",
			"code": 0,
			"data": "0A1E0A1C2F636F736D6F732E62616E6B2E763162657461312E4D736753656E64",
			"raw_log": "[]",
			"logs": [{"msg_index": 0, "log": "", "events": []}],
			"info": "",
			"gas_wanted": "200000",
			"gas_used": "85123",
			"tx": {},
			"timestamp": "2025-01-15T10:30:00Z",
			"events": []
		}
	}`

	hasError, errorMessage := restMsg.CheckResponseError([]byte(successResponse), 200)

	require.False(t, hasError, "Should not detect error for code=0")
	require.Empty(t, errorMessage, "Error message should be empty for success")
}

// TestCheckResponseError_CosmosTransaction_SequenceMismatch tests sequence mismatch error (code=32)
func TestCheckResponseError_CosmosTransaction_SequenceMismatch(t *testing.T) {
	restMsg := RestMessage{Broadcast: true}

	// Cosmos SDK transaction error (HTTP 200 + code=32)
	errorResponse := `{
		"tx_response": {
			"height": "0",
			"txhash": "CB584A80FE7EA54E4CCEFCA6BE89B4FABCF4B0087766733FB8E1741ACB61EFFE",
			"codespace": "sdk",
			"code": 32,
			"data": "",
			"raw_log": "account sequence mismatch, expected 379, got 392: incorrect account sequence",
			"logs": [],
			"info": "",
			"gas_wanted": "0",
			"gas_used": "0",
			"tx": null,
			"timestamp": "",
			"events": []
		}
	}`

	hasError, errorMessage := restMsg.CheckResponseError([]byte(errorResponse), 200)

	require.True(t, hasError, "Should detect error for code=32")
	require.Contains(t, errorMessage, "account sequence mismatch", "Should return raw_log as error message")
}

// TestCheckResponseError_CosmosTransaction_VariousErrorCodes tests various Cosmos transaction error codes
func TestCheckResponseError_CosmosTransaction_VariousErrorCodes(t *testing.T) {
	requireResponseErrors(t, RestMessage{Broadcast: true}, []responseErrorCase{
		{name: "Success (code=0)", response: cosmosTxReply(0, "[]"), httpStatus: 200, expectedError: false},
		{name: "Invalid Signature (code=4)", response: cosmosTxReply(4, "signature verification failed"), httpStatus: 200, expectedError: true, wantMessage: "signature verification failed"},
		{name: "Out of Gas (code=11)", response: cosmosTxReply(11, "out of gas"), httpStatus: 200, expectedError: true, wantMessage: "out of gas"},
		{name: "Insufficient Fee (code=13)", response: cosmosTxReply(13, "insufficient fees"), httpStatus: 200, expectedError: true, wantMessage: "insufficient fees"},
		{name: "Invalid Transaction (code=18)", response: cosmosTxReply(18, "invalid transaction: must contain at least one message"), httpStatus: 200, expectedError: true, wantMessage: "invalid transaction: must contain at least one message"},
		{name: "TX Already in Cache (code=19)", response: cosmosTxReply(19, "tx already exists in cache"), httpStatus: 200, expectedError: true, wantMessage: "tx already exists in cache"},
		{name: "Sequence Mismatch (code=32)", response: cosmosTxReply(32, "account sequence mismatch"), httpStatus: 200, expectedError: true, wantMessage: "account sequence mismatch"},
	})
}

// cosmosTxReply is a Cosmos transaction reply carrying code and rawLog.
func cosmosTxReply(code int, rawLog string) string {
	return fmt.Sprintf(`{
				"tx_response": {
					"height": "12345",
					"txhash": "ABC123DEF456",
					"code": %d,
					"raw_log": "%s",
					"logs": [],
					"gas_wanted": "200000",
					"gas_used": "150000"
				}
			}`, code, rawLog)
}

// responseErrorCase is one reply CheckResponseError reads: its body and status, whether it is a
// node error, and, when wantMessage is set, the error message it must give.
type responseErrorCase struct {
	name          string
	response      string
	httpStatus    int
	expectedError bool
	wantMessage   string
}

// requireResponseErrors runs each case through restMsg's CheckResponseError: a broadcast's reply
// (Broadcast set) or a read's, which reads a Cosmos transaction's code differently.
func requireResponseErrors(t *testing.T, restMsg RestMessage, cases []responseErrorCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hasError, errorMessage := restMsg.CheckResponseError([]byte(tc.response), tc.httpStatus)
			require.Equal(t, tc.expectedError, hasError, "Error detection mismatch for %s", tc.name)
			if tc.wantMessage != "" {
				require.Equal(t, tc.wantMessage, errorMessage, "Error message should match raw_log for %s", tc.name)
			}
		})
	}
}

// TestCheckResponseError_HTTPStatusCodeVariations tests different HTTP status codes
func TestCheckResponseError_HTTPStatusCodeVariations(t *testing.T) {
	testCases := []struct {
		name          string
		httpStatus    int
		response      string
		expectedError bool
		errorCheck    func(t *testing.T, hasError bool, errorMessage string)
	}{
		{
			name:       "HTTP 200 + code=0 (Success)",
			httpStatus: 200,
			response: `{
				"tx_response": {
					"code": 0,
					"raw_log": "[]"
				}
			}`,
			expectedError: false,
		},
		{
			name:       "HTTP 200 + code=32 (Error)",
			httpStatus: 200,
			response: `{
				"tx_response": {
					"code": 32,
					"raw_log": "sequence mismatch"
				}
			}`,
			expectedError: true,
			errorCheck: func(t *testing.T, hasError bool, errorMessage string) {
				require.Contains(t, errorMessage, "sequence mismatch")
			},
		},
		{
			name:       "HTTP 400 (Bad Request)",
			httpStatus: 400,
			response: `{
				"message": "bad request",
				"code": 400
			}`,
			expectedError: true, // any status outside 2xx is a node error; the body is returned to the caller as-is
		},
		{
			name:       "HTTP 500 (Server Error)",
			httpStatus: 500,
			response: `{
				"message": "internal server error",
				"code": 500
			}`,
			expectedError: true,
			errorCheck: func(t *testing.T, hasError bool, errorMessage string) {
				require.Contains(t, errorMessage, "internal server error")
			},
		},
		{
			name:       "HTTP 404 (Not Found)",
			httpStatus: 404,
			response: `{
				"message": "not found",
				"code": 404
			}`,
			expectedError: true, // any status outside 2xx is a node error; the body is returned to the caller as-is
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			restMsg := RestMessage{Broadcast: true}

			hasError, errorMessage := restMsg.CheckResponseError([]byte(tc.response), tc.httpStatus)

			require.Equal(t, tc.expectedError, hasError, "Error detection mismatch for %s", tc.name)
			if tc.errorCheck != nil {
				tc.errorCheck(t, hasError, errorMessage)
			}
		})
	}
}

// TestCheckResponseError_NonTransactionCalls tests non-transaction REST calls (regression)
func TestCheckResponseError_NonTransactionCalls(t *testing.T) {
	requireResponseErrors(t, RestMessage{}, []responseErrorCase{
		{
			name: "Query Balance - Success",
			response: `{
				"balances": [
					{"denom": "uatom", "amount": "1000000"}
				],
				"pagination": {}
			}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name: "Query TX by Hash - Success",
			response: `{
				"tx": {},
				"tx_response": {
					"code": 0,
					"txhash": "ABC123"
				}
			}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			// MAG-5326: a transaction that was included and failed. The non-zero code is the
			// transaction's record, the same from every provider, not the node refusing the read.
			name: "Query TX by Hash - included but failed (out of gas)",
			response: `{
				"tx": {},
				"tx_response": {
					"height": "17",
					"txhash": "ABC123",
					"codespace": "sdk",
					"code": 11,
					"raw_log": "out of gas in location: WriteFlat; gasWanted: 200000, gasUsed: 200524: out of gas"
				}
			}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name: "Query TX by Hash - Not Found",
			response: `{
				"message": "tx not found",
				"code": 404
			}`,
			httpStatus:    404,
			expectedError: true, // any status outside 2xx is a node error; the body is returned to the caller as-is
		},
		{
			name: "Query Block - Success",
			response: `{
				"block": {
					"header": {
						"height": "12345"
					}
				}
			}`,
			httpStatus:    200,
			expectedError: false,
		},
	})
}

// TestCheckResponseError_EdgeCases tests edge cases and malformed data
func TestCheckResponseError_EdgeCases(t *testing.T) {
	requireResponseErrors(t, RestMessage{Broadcast: true}, []responseErrorCase{
		{
			name:          "Empty Response",
			response:      "",
			httpStatus:    200,
			expectedError: false,
		},
		{
			name:          "Invalid JSON",
			response:      "{invalid json",
			httpStatus:    200,
			expectedError: false,
		},
		{
			name: "Missing tx_response field",
			response: `{
				"height": "12345",
				"txhash": "ABC123"
			}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name: "tx_response with missing code field",
			response: `{
				"tx_response": {
					"txhash": "ABC123",
					"raw_log": "some log"
				}
			}`,
			httpStatus:    200,
			expectedError: false, // code defaults to 0 (success)
		},
		{
			name: "Empty tx_response",
			response: `{
				"tx_response": {}
			}`,
			httpStatus:    200,
			expectedError: false, // code defaults to 0
		},
		{
			name: "tx_response with only code field",
			response: `{
				"tx_response": {
					"code": 19
				}
			}`,
			httpStatus:    200,
			expectedError: true, // code=19 is an error, even without raw_log
		},
		{
			name: "Nested JSON with tx_response",
			response: `{
				"data": {
					"tx_response": {
						"code": 0
					}
				}
			}`,
			httpStatus:    200,
			expectedError: false, // Nested structure won't be parsed as tx_response
		},
	})
}

// TestCheckResponseError_RealWorldScenarios tests real-world response examples
func TestCheckResponseError_RealWorldScenarios(t *testing.T) {
	testCases := []struct {
		name          string
		response      string
		httpStatus    int
		expectedError bool
		errorContains string
	}{
		{
			name: "Real Success Response",
			response: `{
				"tx_response": {
					"height": "8123456",
					"txhash": "5F4A8B9C7D6E1F2A3B4C5D6E7F8A9B0C1D2E3F4A5B6C7D8E9F0A1B2C3D4E5F6A",
					"codespace": "",
					"code": 0,
					"data": "0A1E0A1C2F636F736D6F732E62616E6B2E763162657461312E4D736753656E64",
					"raw_log": "[{\"events\":[{\"type\":\"coin_spent\",\"attributes\":[{\"key\":\"spender\",\"value\":\"cosmos1...\"},{\"key\":\"amount\",\"value\":\"1000uatom\"}]}]}]",
					"logs": [{"msg_index": 0, "log": "", "events": [{"type": "coin_spent"}]}],
					"info": "",
					"gas_wanted": "200000",
					"gas_used": "85123",
					"timestamp": "2025-10-16T14:30:00Z"
				}
			}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name: "Real Sequence Error",
			response: `{
				"tx_response": {
					"height": "0",
					"txhash": "CB584A80FE7EA54E4CCEFCA6BE89B4FABCF4B0087766733FB8E1741ACB61EFFE",
					"codespace": "sdk",
					"code": 32,
					"data": "",
					"raw_log": "account sequence mismatch, expected 379, got 392: incorrect account sequence",
					"logs": [],
					"info": "",
					"gas_wanted": "0",
					"gas_used": "0",
					"timestamp": ""
				}
			}`,
			httpStatus:    200,
			expectedError: true,
			errorContains: "account sequence mismatch",
		},
		{
			name: "Real TX in Mempool Cache Error",
			response: `{
				"tx_response": {
					"height": "0",
					"txhash": "A1B2C3D4E5F6G7H8I9J0K1L2M3N4O5P6Q7R8S9T0U1V2W3X4Y5Z6",
					"codespace": "sdk",
					"code": 19,
					"data": "",
					"raw_log": "tx already exists in cache",
					"logs": [],
					"info": "",
					"gas_wanted": "0",
					"gas_used": "0",
					"timestamp": ""
				}
			}`,
			httpStatus:    200,
			expectedError: true,
			errorContains: "tx already exists in cache",
		},
		{
			name: "Real Invalid Transaction Error",
			response: `{
				"tx_response": {
					"height": "0",
					"txhash": "",
					"codespace": "sdk",
					"code": 18,
					"data": "",
					"raw_log": "invalid transaction: must contain at least one message",
					"logs": [],
					"info": "",
					"gas_wanted": "0",
					"gas_used": "0",
					"timestamp": ""
				}
			}`,
			httpStatus:    200,
			expectedError: true,
			errorContains: "invalid transaction",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			restMsg := RestMessage{Broadcast: true}

			hasError, errorMessage := restMsg.CheckResponseError([]byte(tc.response), tc.httpStatus)

			require.Equal(t, tc.expectedError, hasError, "Error detection mismatch for %s", tc.name)
			if tc.errorContains != "" {
				require.Contains(t, errorMessage, tc.errorContains, "Error message should contain expected text")
			}
		})
	}
}

// TestCheckResponseError_ServerErrors tests 5xx and 429 handling (Phase 4 corrections)
func TestCheckResponseError_ServerErrors(t *testing.T) {
	testCases := []struct {
		name          string
		httpStatus    int
		response      string
		expectedError bool // Should be node error?
		errorCheck    func(t *testing.T, errorMessage string)
	}{
		{
			name:          "503 Service Unavailable with JSON error",
			httpStatus:    503,
			response:      `{"error":"service temporarily unavailable"}`,
			expectedError: true, // Node error - triggers retry
			errorCheck: func(t *testing.T, errorMessage string) {
				require.Contains(t, errorMessage, "service temporarily unavailable")
			},
		},
		{
			name:          "503 with plain text body",
			httpStatus:    503,
			response:      `Service Unavailable`,
			expectedError: true, // Node error even without JSON
			errorCheck: func(t *testing.T, errorMessage string) {
				require.Contains(t, errorMessage, "Service Unavailable")
			},
		},
		{
			name:          "500 Internal Server Error",
			httpStatus:    500,
			response:      `{"message":"internal server error"}`,
			expectedError: true, // Node error
			errorCheck: func(t *testing.T, errorMessage string) {
				require.Contains(t, errorMessage, "internal server error")
			},
		},
		{
			name:          "502 Bad Gateway",
			httpStatus:    502,
			response:      `Bad Gateway`,
			expectedError: true, // Node error
		},
		{
			name:          "429 Rate Limit Exceeded",
			httpStatus:    429,
			response:      `{"error":"rate limit exceeded"}`,
			expectedError: true, // Node error (triggers backoff/retry)
			errorCheck: func(t *testing.T, errorMessage string) {
				require.Contains(t, errorMessage, "rate limit exceeded")
			},
		},
		{
			name:          "429 with empty body",
			httpStatus:    429,
			response:      ``,
			expectedError: true, // Still node error
			errorCheck: func(t *testing.T, errorMessage string) {
				require.Equal(t, "HTTP 429", errorMessage) // Fallback to status
			},
		},
		{
			name:          "501 Not Implemented (treated as node error, not client error)",
			httpStatus:    501,
			response:      `{"error":"method not implemented on this node"}`,
			expectedError: true, // 5xx → node error → try another provider
			errorCheck: func(t *testing.T, errorMessage string) {
				require.Contains(t, errorMessage, "method not implemented")
			},
		},
		{
			name:          "404 Not Found",
			httpStatus:    404,
			response:      `{"code":5,"message":"block not found"}`,
			expectedError: true, // a node error, classified by the registry's 404 row (retryable on another node, data-scope, not the node's fault)
		},
		{
			name:          "400 Bad Request",
			httpStatus:    400,
			response:      `{"error":"invalid request"}`,
			expectedError: true, // a node error, classified by the registry's 400 row (non-retryable, not the node's fault)
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			restMsg := RestMessage{}

			hasError, errorMessage := restMsg.CheckResponseError([]byte(tc.response), tc.httpStatus)

			require.Equal(t, tc.expectedError, hasError,
				"Expected node error=%v for HTTP %d", tc.expectedError, tc.httpStatus)

			if tc.errorCheck != nil {
				tc.errorCheck(t, errorMessage)
			}
		})
	}
}

// TestCheckResponseError_AnyNonSuccessIsANodeError pins the rule: every status outside 2xx is a
// node error whatever the body says, a 2xx is a success unless it answers a broadcast with a Cosmos
// transaction error, and a status of 0 is "not set" and reads as a success. The bodies are what
// real nodes and gateways answered with on 2026-09-27 (docs/ERROR-REGISTRY-DESIGN.md, "REST
// replies"). Every case is read as a broadcast's reply; only the Cosmos one depends on it, and
// TestCheckResponseError_NonTransactionCalls has the same shape answering a read.
func TestCheckResponseError_AnyNonSuccessIsANodeError(t *testing.T) {
	testCases := []struct {
		name          string
		httpStatus    int
		response      string
		expectedError bool
		msgContains   string
	}{
		{"200 JSON", 200, `{"balances":[]}`, false, ""},
		{"200 non-JSON body is still a success (a raw Tezos balance)", 200, `"459159730"`, false, ""},
		{"201 Horizon async submit accepted", 201, `{"tx_status":"PENDING","hash":"1a3b"}`, false, ""},
		{"status 0 is unset and reads as a success", 0, `{"result":"x"}`, false, ""},
		{"Aptos unknown account is a 200 with a fresh account, not an error", 200, `{"sequence_number":"0","authentication_key":"0xdead"}`, false, ""},
		{"Cosmos broadcast rejected inside a 200", 200, `{"tx_response":{"code":2,"raw_log":"invalid length"}}`, true, "invalid length"},
		{"Horizon not_found problem document", 404, `{"type":"https://stellar.org/horizon-errors/not_found","title":"Resource Missing","status":404}`, true, ""},
		{"Horizon transaction_failed (a rejected write)", 400, `{"type":"https://stellar.org/horizon-errors/transaction_failed","status":400,"extras":{"result_codes":{"transaction":"tx_bad_seq"}}}`, true, ""},
		{"Horizon async submit ERROR", 400, `{"tx_status":"ERROR","error_result_xdr":"AAAA","hash":"0367"}`, true, ""},
		{"Horizon before_history (410)", 410, `{"type":"https://stellar.org/horizon-errors/before_history","status":410}`, true, ""},
		{"Aptos resource_not_found", 404, `{"message":"Resource not found","error_code":"resource_not_found","vm_error_code":null}`, true, "Resource not found"},
		{"Aptos version_pruned (410)", 410, `{"error_code":"version_pruned","message":"Ledger version(1) has been pruned"}`, true, "pruned"},
		{"Cosmos tx not found (404, code 5)", 404, `{"code":5,"message":"tx not found: 0000","details":[]}`, true, "tx not found"},
		{"Cosmos pruned height (500 with the gateway envelope)", 500, `{"code":2,"message":"height 1 is not available, lowest height is 25280088","details":[]}`, true, "not available"},
		{"Sidecar unknown block hash (500)", 500, `{"code":500,"message":"Unable to retrieve header and parent from supplied hash"}`, true, "Unable to retrieve"},
		{"nodeos rejected transaction (500)", 500, `{"code":500,"message":"Internal Service Error","error":{"code":3010010,"name":"packed_transaction_type_exception"}}`, true, ""},
		{"Tezos injection failure is a JSON array in a 500", 500, `[{"kind":"temporary","id":"failure","msg":"Can't parse the operation"}]`, true, ""},
		{"Beacon NOT_FOUND", 404, `{"code":404,"message":"NOT_FOUND: beacon block at slot 9","stacktraces":[]}`, true, "NOT_FOUND"},
		{"toncenter ok:false with a 422", 422, `{"ok":false,"error":"failed to parse ton_addr","code":422}`, true, "failed to parse"},
		{"tatum gateway empty 404 (MAG-3974)", 404, ``, true, "HTTP 404"},
		{"nginx HTML 404", 404, `<html><head><title>404 Not Found</title></head></html>`, true, "404 Not Found"},
		{"Horizon's own empty 405", 405, ``, true, "HTTP 405"},
		{"Tezos missing block is an empty 404", 404, ``, true, "HTTP 404"},
		{"Stacks rejects a submit with text/plain 400", 400, `Failed to decode: unrecognized auth flags 103`, true, "Failed to decode"},
		{"Cloudflare HTML 403", 403, `<!DOCTYPE html><html>blocked</html>`, true, ""},
		{"gateway 302 redirect page", 302, `<html><body>302 Found</body></html>`, true, ""},
		{"empty 500", 500, ``, true, "HTTP 500"},
		{"HTML 502", 502, `<html><body>502 Bad Gateway</body></html>`, true, ""},
		{"429 with a body", 429, `{"error":"rate limit exceeded"}`, true, "rate limit"},
		{"429 with an empty body", 429, ``, true, "HTTP 429"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			hasError, errorMessage := RestMessage{Broadcast: true}.CheckResponseError([]byte(tc.response), tc.httpStatus)
			require.Equal(t, tc.expectedError, hasError)
			if tc.msgContains != "" {
				require.Contains(t, errorMessage, tc.msgContains)
			}
		})
	}
}

// TestCheckResponseError_TronServletError pins MAG-5449: java-tron answers an exception its
// servlet could not process with a 2xx and a JSON object whose single member is "Error" — the
// rate limiter's own IllegalAccessException included. That is a node error on reads and writes
// alike, never the chain's answer.
func TestCheckResponseError_TronServletError(t *testing.T) {
	testCases := []struct {
		name          string
		response      string
		httpStatus    int
		expectedError bool
		errorMessage  string
	}{
		{
			name:          "rate limiter's own exception",
			response:      `{"Error":"class java.lang.IllegalAccessException : lack of computing resources"}`,
			httpStatus:    200,
			expectedError: true,
			errorMessage:  "class java.lang.IllegalAccessException : lack of computing resources",
		},
		{
			name:          "a node-local exception on a broadcast",
			response:      `{"Error":"class java.lang.NullPointerException : null"}`,
			httpStatus:    200,
			expectedError: true,
			errorMessage:  "class java.lang.NullPointerException : null",
		},
		{
			name:          "getblockbalance on a node without balance history",
			response:      `{"Error":"... This block does not exist"}`,
			httpStatus:    200,
			expectedError: true,
			errorMessage:  "... This block does not exist",
		},
		{
			name:          "Error beside another member is left alone",
			response:      `{"Error":"x","code":1}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name:          "lowercase error is not java-tron's shape",
			response:      `{"error":"x"}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name:          "a non-string Error member does not match",
			response:      `{"Error":404}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name:          "an ordinary Tron reply with a count",
			response:      `{"count":0}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name:          "empty object",
			response:      `{}`,
			httpStatus:    200,
			expectedError: false,
		},
		{
			name:          "the shape still applies beside a non-2xx status",
			response:      `{"Error":"class java.lang.IllegalAccessException : lack of computing resources"}`,
			httpStatus:    503,
			expectedError: true,
			errorMessage:  `{"Error":"class java.lang.IllegalAccessException : lack of computing resources"}`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			restMsg := RestMessage{Path: "/wallet/getaccount", SpecPath: "/wallet/getaccount"}
			hasError, errorMessage := restMsg.CheckResponseError([]byte(tc.response), tc.httpStatus)
			require.Equal(t, tc.expectedError, hasError)
			if tc.errorMessage != "" {
				require.Equal(t, tc.errorMessage, errorMessage)
			}
		})
	}
}

// TestRestMessage_IsTronServletError pins the sender's narrower question: which 2xx replies are
// java-tron's servlet-error shape, as opposed to any other reply CheckResponseError flags on a 2xx
// (a Cosmos tx_response error keeps its old place at the sender — not this).
func TestRestMessage_IsTronServletError(t *testing.T) {
	testCases := []struct {
		name     string
		response string
		want     bool
	}{
		{"tron servlet error", `{"Error":"class java.lang.IllegalAccessException : lack of computing resources"}`, true},
		{"cosmos tx error is not this shape", `{"tx_response":{"code":32,"raw_log":"account sequence mismatch"}}`, false},
		{"Error beside another member is not this shape", `{"Error":"x","code":1}`, false},
		{"an ordinary success", `{"balances":[]}`, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, RestMessage{Path: "/wallet/getaccount"}.IsTronServletError([]byte(tc.response)))
		})
	}
}

// TestTronServletErrorIsReadOnJavaTronPathsOnly: the shape is java-tron's on java-tron's HTTP API
// paths only. Another chain's 2xx object whose one member is "Error" is that endpoint's answer, as
// any other 2xx is.
func TestTronServletErrorIsReadOnJavaTronPathsOnly(t *testing.T) {
	const reply = `{"Error":"class java.lang.NullPointerException : null"}`
	for _, tc := range []struct {
		name          string
		msg           RestMessage
		wantNodeError bool
	}{
		{name: "full node", msg: RestMessage{Path: "/wallet/getaccount", SpecPath: "/wallet/getaccount"}, wantNodeError: true},
		{name: "full node, with a query", msg: RestMessage{Path: "/wallet/getblockbynum?num=1&visible=true", SpecPath: "/wallet/getblockbynum"}, wantNodeError: true},
		{name: "solidity node", msg: RestMessage{Path: "/walletsolidity/getaccount"}, wantNodeError: true},
		{name: "PBFT interface", msg: RestMessage{Path: "/walletpbft/getnowblock"}, wantNodeError: true},
		{name: "a path the spec does not list", msg: RestMessage{Path: "/wallet/getnewapi", SpecPath: "Default-/wallet/getnewapi"}, wantNodeError: true},
		{name: "built from the spec api only", msg: RestMessage{SpecPath: "/wallet/getaccount"}, wantNodeError: true},
		{name: "another chain's REST path", msg: RestMessage{Path: "/cosmos/bank/v1beta1/balances/cosmos1x", SpecPath: "/cosmos/bank/v1beta1/balances/{address}"}},
		{name: "a path that only starts with wallet", msg: RestMessage{Path: "/walletInformation?address=x", SpecPath: "/walletInformation"}},
		{name: "no path at all", msg: RestMessage{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasError, message := tc.msg.CheckResponseError([]byte(reply), 200)
			require.Equal(t, tc.wantNodeError, hasError)
			require.Equal(t, tc.wantNodeError, tc.msg.IsTronServletError([]byte(reply)))
			if tc.wantNodeError {
				require.Equal(t, "class java.lang.NullPointerException : null", message)
			} else {
				require.Empty(t, message)
			}
		})
	}
}

// TestServerErrorIsNodeReply pins which REST 5xx replies keep their body for the client.
func TestServerErrorIsNodeReply(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"Horizon 503 TRY_AGAIN_LATER", 503, `{"tx_status":"TRY_AGAIN_LATER","hash":"07"}`, true},
		{"Cosmos 500 with the gateway envelope", 500, `{"code":2,"message":"height 1 is not available"}`, true},
		{"sidecar 500", 500, `{"code":500,"message":"Unable to retrieve header and parent from supplied hash"}`, true},
		{"empty 500", 500, ``, false},
		{"HTML 502", 502, `<html><body>502 Bad Gateway</body></html>`, false},
		{"text 503", 503, `Service Unavailable`, false},
		{"JSON 502 — may have forwarded the request", 502, `{"message":"bad gateway"}`, false},
		{"JSON 504 — Horizon timeout, the tx may still apply", 504, `{"type":"https://stellar.org/horizon-errors/timeout","status":504}`, false},
		{"JSON 524 — Cloudflare timeout", 524, `{"message":"timeout"}`, false},
		{"JSON 507 — a 5xx no row names may have forwarded the request (MAG-5490)", 507, `{"message":"insufficient storage"}`, false},
		{"JSON 599", 599, `{"message":"network connect timeout"}`, false},
		{"not a 5xx", 404, `{"message":"not found"}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, ServerErrorIsNodeReply(tc.status, []byte(tc.body)))
		})
	}
}

// TestRestMessage_RefusesTransaction pins MAG-5451's gate: only a refusal on the broadcast path is
// the node refusing the transaction. A GET of an already-broadcast transaction answers the same
// tx_response shape, and stays out (MAG-5326).
func TestRestMessage_RefusesTransaction(t *testing.T) {
	refused := `{"tx_response":{"height":"0","txhash":"5C504ED4","codespace":"sdk","code":19,"raw_log":""}}`
	accepted := `{"tx_response":{"height":"0","txhash":"5C504ED4","codespace":"","code":0,"raw_log":"[]"}}`

	cases := []struct {
		name     string
		specPath string
		path     string
		body     string
		want     bool
	}{
		{"broadcast refused", "/cosmos/tx/v1beta1/txs", "/cosmos/tx/v1beta1/txs", refused, true},
		{"broadcast accepted", "/cosmos/tx/v1beta1/txs", "/cosmos/tx/v1beta1/txs", accepted, false},
		{"broadcast refused, no spec path, query on the url", "", "/cosmos/tx/v1beta1/txs?x=1", refused, true},
		{"GET of a failed transaction (MAG-5326)", "/cosmos/tx/v1beta1/txs/{hash}", "/cosmos/tx/v1beta1/txs/5C504ED4", refused, false},
		{"broadcast path, not a tx_response", "/cosmos/tx/v1beta1/txs", "/cosmos/tx/v1beta1/txs", `{"message":"ok"}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := RestMessage{SpecPath: tc.specPath, Path: tc.path}
			require.Equal(t, tc.want, msg.RefusesTransaction([]byte(tc.body)))
		})
	}
}

// TestCheckResponseError_CosmosRefusal_EmptyLogKeepsCode is the hash case from MAG-5451: an empty
// raw_log used to give an empty message, so the metric fell back to the whole body, where the tx
// hash's digits matched the HTTP status rows. On the broadcast the message now always carries the
// code. A GET of a transaction that was included and failed is no refusal, and no error at all: its
// tx_response is the answer (MAG-5326).
func TestCheckResponseError_CosmosRefusal_EmptyLogKeepsCode(t *testing.T) {
	refused := `{"tx_response":{"height":"0","txhash":"5C504ED4AA429502","codespace":"sdk","code":19,"raw_log":""}}`
	broadcast := RestMessage{SpecPath: "/cosmos/tx/v1beta1/txs", Path: "/cosmos/tx/v1beta1/txs", Broadcast: true}
	hasError, message := broadcast.CheckResponseError([]byte(refused), 200)
	require.True(t, hasError)
	require.Equal(t, "cosmos tx refused: code 19, codespace sdk", message)
	require.NotContains(t, message, "5C504ED4", "the tx hash must never reach the message the registry reads")

	failed := `{"tx_response":{"height":"17","txhash":"5C504ED4AA429502","codespace":"sdk","code":11,"raw_log":"out of gas"}}`
	read := RestMessage{SpecPath: "/cosmos/tx/v1beta1/txs/{hash}", Path: "/cosmos/tx/v1beta1/txs/5C504ED4AA429502"}
	hasError, message = read.CheckResponseError([]byte(failed), 200)
	require.False(t, hasError, "a read's tx_response is the answer")
	require.Empty(t, message)
}

// TestRestMessage_BlockModeOutcomeIsNoRefusal: BROADCAST_MODE_BLOCK, which Cosmos SDK served before
// v0.47, answers the broadcast once the transaction is in a block, with the block's height and the
// execution's code. A non-zero code there is the transaction's outcome, not the node refusing it: it
// keeps its raw_log message and is not flagged. A refusal at CheckTx has height 0, in every mode, and
// still is one. The gateway writes the int64 height as a string; a number is read too.
func TestRestMessage_BlockModeOutcomeIsNoRefusal(t *testing.T) {
	broadcast := RestMessage{SpecPath: "/cosmos/tx/v1beta1/txs", Path: "/cosmos/tx/v1beta1/txs", Broadcast: true}
	const ranAndFailed = "out of gas in location: ReadFlat; gasWanted: 200000, gasUsed: 200345: out of gas"

	for _, height := range []string{`"1234"`, `1234`} {
		ran := `{"tx_response":{"height":` + height + `,"txhash":"5C504ED4","codespace":"sdk","code":11,"raw_log":"` + ranAndFailed + `"}}`
		require.False(t, broadcast.RefusesTransaction([]byte(ran)), "height %s: the transaction ran", height)
		hasError, message := broadcast.CheckResponseError([]byte(ran), 200)
		require.True(t, hasError, "height %s: the outcome keeps its old flag", height)
		require.Equal(t, ranAndFailed, message, "height %s: the outcome keeps its raw_log", height)
	}

	for _, height := range []string{`"0"`, `0`, `null`} {
		refused := `{"tx_response":{"height":` + height + `,"txhash":"5C504ED4","codespace":"sdk","code":32,"raw_log":"account sequence mismatch, expected 7, got 6: incorrect account sequence"}}`
		require.True(t, broadcast.RefusesTransaction([]byte(refused)), "height %s: refused at CheckTx", height)
		_, message := broadcast.CheckResponseError([]byte(refused), 200)
		require.Equal(t, "cosmos tx refused: code 32, codespace sdk: account sequence mismatch, expected 7, got 6: incorrect account sequence", message)
	}
}

// TestCheckResponseError_WriteReplyIsHTMLPage pins MAG-3971: on a write, a 2xx whose body is an HTML
// page is a node error. Every other 2xx body stays a success, a binary one that starts with `<`, an empty one included (the normal
// success of Ethereum Beacon's writes and Algorand's async submit). A read keeps every body as its
// answer, an HTML page included, unless its chain opted in (IsNotTheNodesAnswer, MAG-5254).
func TestCheckResponseError_WriteReplyIsHTMLPage(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      string
		writeErr  bool
		readError bool
	}{
		{"empty 200 (Beacon, Algorand async success)", 200, "", false, false},
		{"empty 201", 201, "", false, false},
		{"empty 202", 202, "", false, false},
		{"whitespace 200", 200, " \n\t ", false, false},
		{"html 200", 200, "<html><body>Please enable cookies.</body></html>", true, false},
		{"doctype 200", 200, "<!DOCTYPE html><title>Just a moment...</title>", true, false},
		{"html after whitespace", 200, "\r\n <html></html>", true, false},
		{"html in capitals", 200, "<HTML><BODY>Service Unavailable</BODY></HTML>", true, false},
		{"head first", 200, "<head><title>Maintenance</title></head>", true, false},
		{"comment first", 200, "<!-- maintenance --><html></html>", true, false},
		{"byte order mark, then html", 200, "\xef\xbb\xbf<html></html>", true, false},
		{"plain text OK (Arweave)", 200, "OK", false, false},
		{"plain text txid (Esplora)", 200, "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b", false, false},
		{"bare JSON string (Stacks, Tezos, Cardano)", 202, `"0x5a3e"`, false, false},
		{"JSON object", 201, `{"tx_status":"PENDING","hash":"ab"}`, false, false},
		{"binary (Aptos BCS)", 202, "\x00\x01\xff", false, false},
		{"binary that starts with '<' (an address byte 0x3c)", 202, "<\x01\xff\x00", false, false},
		{"status 0 empty (not set: cache entry, fixture)", 0, "", false, false},
		{"cosmos code 5: an error on a broadcast, the answer on a read (MAG-5326)", 200, `{"tx_response":{"code":5,"raw_log":"insufficient funds"}}`, true, false},
		{"non-2xx keeps its own rule", 503, "", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			write := RestMessage{IsWrite: true, Broadcast: true}
			hasError, message := write.CheckResponseError([]byte(tc.body), tc.status)
			require.Equal(t, tc.writeErr, hasError, "write")
			if hasError {
				require.NotEmpty(t, message)
			}

			read := RestMessage{}
			hasError, _ = read.CheckResponseError([]byte(tc.body), tc.status)
			require.Equal(t, tc.readError, hasError, "read")
		})
	}
}

// A 5xx on an Aptos transaction submit whose body is an Aptos API error is read with its
// error_code, so the registry reads it by that code. Any other path or body, and an Aptos error
// under a status below 500, keep extractErrorMessage's reading.
func TestRestMessage_CheckResponseError_AptosServerError(t *testing.T) {
	const body = `{"message":"Mempool is full. Mempool size: 2000000, Capacity: 2000000","error_code":"mempool_is_full","vm_error_code":null}`
	for _, path := range []string{"/transactions", "/transactions/batch"} {
		hasError, message := RestMessage{SpecPath: path}.CheckResponseError([]byte(body), 507)
		require.True(t, hasError)
		require.Equal(t, common.AptosErrorMessage("mempool_is_full", "Mempool is full. Mempool size: 2000000, Capacity: 2000000"), message, path)
	}
	_, message := RestMessage{SpecPath: "/accounts/{address}"}.CheckResponseError([]byte(body), 507)
	require.Equal(t, "Mempool is full. Mempool size: 2000000, Capacity: 2000000", message, "the shape is read on the submit paths only")

	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"an Aptos error under a 4xx", 404, `{"message":"Account not found","error_code":"account_not_found","vm_error_code":null}`, "Account not found"},
		{"a body with no error_code", 507, `{"message":"upstream error"}`, "upstream error"},
		{"an error_code that is not a name", 507, `{"message":"m","error_code":"Mempool Is Full"}`, "m"},
		{"a proxy's page", 507, `<html>507</html>`, `<html>507</html>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, message := RestMessage{SpecPath: "/transactions"}.CheckResponseError([]byte(tc.body), tc.status)
			require.Equal(t, tc.want, message)
		})
	}
}

// A 2xx reply to a REST read is not the node's answer when the read's chain reads its answers as
// JSON only (JSONAnswersOnly: the chain declared plain_text and the list does not name the method)
// and the body is not valid JSON (rulebook Part V §3.1, R-D6; MAG-5254 item 2). Any valid JSON value
// is an answer, a bare string included. On any other read every 2xx body is the answer, an HTML page
// included, as a chain that stores documents serves them. A write, a broadcast, a status of 0 and a
// non-2xx keep their own reading.
func TestRestMessage_IsNotTheNodesAnswer_ARead(t *testing.T) {
	cases := []struct {
		name          string
		status        int
		body          string
		notJSONAnswer bool // on a read whose chain reads only JSON answers
	}{
		{"a CDN challenge page", 200, "<!DOCTYPE html><title>Just a moment...</title>", true},
		{"a maintenance page under a 203", 203, "<html><body>maintenance</body></html>", true},
		{"a JSON object", 200, `{"block":{"header":{"height":"17"}}}`, false},
		{"a JSON array", 200, `[1,2]`, false},
		{"a bare JSON string (a txid)", 200, `"5a3e"`, false},
		{"a JSON number", 200, `17`, false},
		{"JSON true", 200, `true`, false},
		{"JSON null", 200, `null`, false},
		{"JSON after a byte order mark", 200, "\xef\xbb\xbf{\"a\":1}", false},
		{"plain text (a block hash)", 200, "000000000000000000025a3e", true},
		{"binary", 200, "\x00\x01\xff", true},
		{"an empty body", 200, "", true},
		{"whitespace", 200, " \n", true},
		{"a 204: empty by protocol", 204, "", false},
		{"a 205: empty by protocol", 205, "", false},
		{"status 0: not set", 0, "<html></html>", false},
		{"a 404 page is the status's to read", 404, "<html>404</html>", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := RestMessage{}
			require.False(t, read.IsNotTheNodesAnswer([]byte(tc.body), tc.status), "a read of a chain that did not opt in keeps the body as its answer")
			if tc.status >= 200 && tc.status < 300 {
				hasError, _ := read.CheckResponseError([]byte(tc.body), tc.status)
				require.False(t, hasError, "CheckResponseError agrees")
			}

			jsonOnly := RestMessage{JSONAnswersOnly: true}
			require.Equal(t, tc.notJSONAnswer, jsonOnly.IsNotTheNodesAnswer([]byte(tc.body), tc.status), "a read whose chain reads only JSON")
			if tc.status >= 200 && tc.status < 300 {
				hasError, message := jsonOnly.CheckResponseError([]byte(tc.body), tc.status)
				require.Equal(t, tc.notJSONAnswer, hasError, "CheckResponseError agrees")
				if hasError {
					require.Contains(t, message, "in place of the node's answer")
				}
			}

			write := RestMessage{IsWrite: true, JSONAnswersOnly: true}
			require.False(t, write.IsNotTheNodesAnswer([]byte(tc.body), tc.status), "a write is IsNotTheNodesWriteAnswer's")
			broadcast := RestMessage{Broadcast: true, JSONAnswersOnly: true}
			require.False(t, broadcast.IsNotTheNodesAnswer([]byte(tc.body), tc.status), "a broadcast is no read")
		})
	}
}

// A 2xx reply to a REST write is not the node's answer when it is an HTML page, on any chain
// (MAG-3971), or, on a chain that reads its writes' answers as JSON only (JSONAnswersOnly: the chain
// declared plain_text and the list does not name the write), when its body is not valid JSON, an
// empty or plain-text one included (rulebook Part V R-D6; MAG-6260, decision 2 of MAG-5256). Any
// valid JSON value is an answer, a bare string included. On any other chain an empty or plain-text
// 2xx stays the answer: the normal success of Ethereum Beacon's and Algorand's writes, Esplora's and
// Arweave's. CheckResponseError agrees, so the sender and the results manager read the reply alike.
// A read and an unlisted broadcast keep their own reading.
func TestRestMessage_IsNotTheNodesWriteAnswer(t *testing.T) {
	const (
		emptyBody = "empty body in place of the node's reply to a write"
		notJSON   = "a body that is not JSON in place of the node's reply to a write"
		htmlPage  = "HTML page in place of the node's reply to a write"
	)
	cases := []struct {
		name         string
		status       int
		body         string
		onAnyChain   bool   // not the node's answer to a write, whatever the chain declared
		whereOptedIn bool   // not the node's answer to a write, on a chain that reads only JSON
		reason       string // CheckResponseError's message for it, on a chain that reads only JSON
	}{
		{"an empty 200 (Beacon, Algorand async)", 200, "", false, true, emptyBody},
		{"an empty 202", 202, "", false, true, emptyBody},
		{"whitespace", 200, " \n\t ", false, true, emptyBody},
		{"plain text OK (Arweave)", 200, "OK", false, true, notJSON},
		{"plain text txid (Esplora)", 200, "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b", false, true, notJSON},
		{"binary (Aptos BCS)", 202, "\x00\x01\xff", false, true, notJSON},
		{"an HTML page", 200, "<html><body>Just a moment...</body></html>", true, true, htmlPage},
		{"a bare JSON string (Stacks, Tezos, Cardano)", 202, `"0x5a3e"`, false, false, ""},
		{"a JSON object", 201, `{"tx_status":"PENDING","hash":"ab"}`, false, false, ""},
		{"JSON after a byte order mark", 200, "\xef\xbb\xbf{\"hash\":\"ab\"}", false, false, ""},
		{"a 204: empty by protocol", 204, "", false, false, ""},
		{"a 205: empty by protocol", 205, "", false, false, ""},
		{"status 0: not set", 0, "", false, false, ""},
		{"a 503 is the status's to read", 503, "", false, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			write := RestMessage{IsWrite: true}
			require.Equal(t, tc.onAnyChain, write.IsNotTheNodesWriteAnswer([]byte(tc.body), tc.status), "a write of a chain that did not opt in")
			if tc.status >= 200 && tc.status < 300 {
				hasError, _ := write.CheckResponseError([]byte(tc.body), tc.status)
				require.Equal(t, tc.onAnyChain, hasError, "CheckResponseError agrees")
			}

			jsonOnly := RestMessage{IsWrite: true, JSONAnswersOnly: true}
			require.Equal(t, tc.whereOptedIn, jsonOnly.IsNotTheNodesWriteAnswer([]byte(tc.body), tc.status), "a write whose chain reads only JSON")
			if tc.status >= 200 && tc.status < 300 {
				hasError, message := jsonOnly.CheckResponseError([]byte(tc.body), tc.status)
				require.Equal(t, tc.whereOptedIn, hasError, "CheckResponseError agrees")
				require.Equal(t, tc.reason, message)
			}

			read := RestMessage{JSONAnswersOnly: true}
			require.False(t, read.IsNotTheNodesWriteAnswer([]byte(tc.body), tc.status), "a read is IsNotTheNodesAnswer's")
			broadcast := RestMessage{Broadcast: true, JSONAnswersOnly: true}
			require.False(t, broadcast.IsNotTheNodesWriteAnswer([]byte(tc.body), tc.status), "a broadcast the spec does not list as a write keeps the rows' reading")
		})
	}
}
