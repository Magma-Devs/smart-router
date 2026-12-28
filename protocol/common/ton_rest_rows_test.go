package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The errors toncenter answers with HTTP 500 for a request a healthy node cannot serve or refuses
// (MAG-6272), as captured from its testnet and mainnet on 2026-12-28, and the verdict each gets. The
// duplicate's was not captured: it is the text ton-blockchain/ton 0488cdb7 writes.
var tonAnswers = []struct {
	name, text string
	want       *RouterError
}{
	{"a masterchain block past the head", "LITE_SERVER_NOTREADY: cannot find block (-1,8000000000000000) seqno=999999999: ltdb: block not found (last known masterchain block: 107225627)", RouterErrorChainBlockNotFound},
	{"a shard block past the head", "LITE_SERVER_NOTREADY: cannot find block (0,8000000000000000) seqno=999999999: ltdb: block not found (possibly out of sync: shard_client_seqno=107225998 ls_seqno=107225998)", RouterErrorChainBlockNotFound},
	{"a block of a workchain there is none of", "LITE_SERVER_NOTREADY: cannot find block (5,8000000000000000) seqno=1: seqno not in db", RouterErrorChainBlockNotFound},
	{"a transaction past the head", "LITE_SERVER_UNKNOWN: cannot compute block with specified transaction: cannot find block (0,0000000000000000) lt=9000000000000003: ltdb: block not found (possibly out of sync: shard_client_seqno=107226109 ls_seqno=107226109)", RouterErrorChainBlockNotFound},
	{"a transaction its block does not hold", "LITE_SERVER_UNKNOWN: cannot locate transaction in block with specified logical time", RouterErrorChainTxNotFound},
	{"a stale seqno, wallet v3", "LITE_SERVER_UNKNOWN: cannot apply external message to current state : inbound external message rejected by transaction BAD34588E8F94565FBD4D30F19C218A1A22EEB72BD1E9A0CB4250D956F55558D:\nexitcode=33, steps=33, gas_used=0\nVM Log (truncated):\n...OW\nexecute XCHG s1,s3\nexecute LEQ\nexecute THROWIF 35\nexecute PUSH c4\n", RouterErrorChainTxRejected},
	{"a stale seqno, wallet v5", "LITE_SERVER_UNKNOWN: cannot apply external message to current state : inbound external message rejected by transaction C1FB195A8BDBDEAE176E4E55FDB4409D7A339AFA041EEEAC3A3A2DC46C7D64CC:\nexitcode=133, steps=49, gas_used=0\nVM Log (truncated):\n...SIGNU\nexecute PUSHCONT x28945F0ADB31E1F2C087\n", RouterErrorChainTxRejected},
	{"an expired message", "LITE_SERVER_UNKNOWN: cannot apply external message to current state : inbound external message rejected by transaction 07EEC4F6BD723D54071E0F82C420C9AE4AC4927D6ADF7F752A4825EC67DCBDC5:\nexitcode=36, steps=13, gas_used=0\nVM Log (truncated):\n...CTPUSHCONST 19 (xC_,1)\nexecute DICTIGETJMPZ\n", RouterErrorChainTxRejected},
	{"a message to an account with no contract", "LITE_SERVER_UNKNOWN: cannot apply external message to current state : Failed to unpack account state", RouterErrorChainTxRejected},
	{"a duplicate message", "LITE_SERVER_UNKNOWN: cannot send external message : duplicate message", RouterErrorChainTxAlreadyKnown},
	{"bytes that are no bag of cells", "INVALID_BAG_OF_CELLS: bodycannot deserialize bag-of-cells: not enough bytes (3 present, 10 required)", RouterErrorUserInvalidParams},
	{"cells that are no message", "Failed to unpack Message", RouterErrorUserInvalidParams},
}

// tonBodies are text as toncenter's v2 and v3 write it in a body.
func tonBodies(t *testing.T, text string) map[string][]byte {
	t.Helper()
	return map[string][]byte{
		"v2": jsonBody(t, map[string]any{"ok": false, "error": text, "code": 500, "@extra": "1798455886:6:5.617"}),
		"v3": jsonBody(t, map[string]any{"error": text}),
	}
}

// Each is claimed as the node's answer, so the session is scored by the verdict, which excuses the
// endpoint, and not by the 500. A chain with no family reads them too, as it does every node
// software's REST rows.
func TestTONRows_ANodesAnswerDoesNotBlameTheEndpoint(t *testing.T) {
	for _, tc := range tonAnswers {
		t.Run(tc.name, func(t *testing.T) {
			for _, family := range []ChainFamily{ChainFamilyTON, ChainFamilyUnknown} {
				for _, message := range []string{tc.text, "HTTP 500: " + tc.text} {
					verdict := ClassifyError(nil, family, TransportREST, 500, message)
					require.Same(t, tc.want, verdict, "%s: got %s", family, verdict.Name)
					require.False(t, verdict.EndpointAtFault())
					for version, body := range tonBodies(t, tc.text) {
						require.True(t, ChainClaimsServerErrorReply(family, 500, body, message), "%s %s", family, version)
					}
				}
			}
		})
	}
}

// A read of data one node does not hold is asked of another; a request every node refuses alike is not.
func TestTONRows_WhatIsRetried(t *testing.T) {
	for _, tc := range tonAnswers {
		dataScope := tc.want == RouterErrorChainBlockNotFound || tc.want == RouterErrorChainTxNotFound
		require.Equal(t, dataScope, tc.want.Retryable, tc.name)
	}
}

// A write takes none of them as the node's answer: a wallet refuses a message that already ran with
// the text it refuses any stale one with, and a duplicate is one the node took. The copy stays one that
// may have run, and the client is not told to sign again.
func TestTONRows_AWriteTakesNoneAsTheNodesAnswer(t *testing.T) {
	for _, tc := range tonAnswers {
		for _, message := range []string{tc.text, "HTTP 500: " + tc.text} {
			require.True(t, RESTWriteAnswerHeldUnderAStatus(tc.want, 500, message), tc.name)
		}
	}
	for _, row := range tonRESTRows {
		require.Contains(t, restWriteAnswersHeldUnderAStatus, row, "a TON row a write does not hold")
	}
}

// What no TON row reads stays the endpoint's fault under a 500.
func TestTONRows_AnyOtherErrorStaysTheEndpointsFault(t *testing.T) {
	const blockNotFound = "LITE_SERVER_NOTREADY: cannot find block (-1,8000000000000000) seqno=999999999: ltdb: block not found"
	for _, tc := range []struct{ name, text string }{
		{"the node did not answer", "LITE_SERVER_NETWORK"},
		{"the node timed out", "LITE_SERVER_UNKNOWN: timeout"},
		{"the node is not ready", "LITE_SERVER_NOTREADY: not ready"},
		{"the lookup itself failed", "LITE_SERVER_UNKNOWN: cannot find block (-1,8000000000000000) seqno=5: IO error: No space left on device"},
		{"the node could not read its configuration", "LITE_SERVER_UNKNOWN: cannot apply external message to current state : External message was not accepted: cannot fetch config params: x"},
		{"the node has no room to check a message", "LITE_SERVER_NOTREADY: cannot apply external message to current state : too many pending external message checks"},
		{"a contract's log that quotes a row's words", "LITE_SERVER_UNKNOWN: something else:\nVM Log (truncated):\n..." + blockNotFound},
		{"a proxy's page that quotes them", "<html><body><pre>" + blockNotFound + "</pre></body></html>"},
		{"nothing", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict := ClassifyError(nil, ChainFamilyTON, TransportREST, 500, tc.text)
			require.Same(t, RouterErrorNodeInternalError, verdict, "got %s", verdict.Name)
			for version, body := range tonBodies(t, tc.text) {
				require.False(t, ChainClaimsServerErrorReply(ChainFamilyTON, 500, body, tc.text), version)
			}
		})
	}
	page := []byte("<html><body><h1>500 Internal Server Error</h1></body></html>")
	require.False(t, ChainClaimsServerErrorReply(ChainFamilyTON, 500, page, string(page)))
	require.False(t, ChainClaimsServerErrorReply(ChainFamilyTON, 500, []byte(blockNotFound), blockNotFound), "a body that is not JSON")
}

// The rows read TON's REST replies under a 500 only: the same text under another status, on another
// family's chain or on another interface gets the verdict it got before.
func TestTONRows_OnlyUnderA500OnTONsREST(t *testing.T) {
	for _, tc := range tonAnswers {
		for _, status := range []int{400, 429, 502, 503, 504} {
			require.Same(t, genericVerdict(ChainFamilyTON, TransportREST, status, tc.text),
				ClassifyError(nil, ChainFamilyTON, TransportREST, status, tc.text), "%s under a %d", tc.name, status)
		}
		require.Same(t, genericVerdict(ChainFamilyAptos, TransportREST, 500, tc.text),
			ClassifyError(nil, ChainFamilyAptos, TransportREST, 500, tc.text), "%s on another family", tc.name)
		require.Same(t, genericVerdict(ChainFamilyTON, TransportJsonRPC, 500, tc.text),
			ClassifyError(nil, ChainFamilyTON, TransportJsonRPC, 500, tc.text), "%s on JSON-RPC", tc.name)
	}
}
