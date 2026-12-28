package parser

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// A reply the parser cannot read is quoted through CapStringLen in the error and the line that
// report it, so a node's long answer to one of the router's own checks stays out of both.
func TestTheParserQuotesABoundedPartOfAReplyItCannotRead(t *testing.T) {
	var logged bytes.Buffer
	t.Cleanup(utils.SetStdLogger(zerolog.New(&logged)))
	long := strings.Repeat("z", 1<<20)

	_, err := parseResponseByEncoding([]byte(long), spectypes.EncodingHex)
	require.ErrorContains(t, err, "tried decoding a hex response")
	require.Less(t, len(err.Error()), 8<<10, "a hash that is not hex")

	require.Nil(t, parseRawResult(json.RawMessage(long)), "a result that is not JSON")

	_, err = ParseBlockHashFromReplyAndDecode(&MockRPCInput{
		result: json.RawMessage(`"` + long + `"`),
		error:  &rpcclient.JsonError{Code: -32000, Message: long},
	}, spectypes.BlockParser{ParserFunc: spectypes.PARSER_FUNC_PARSE_CANONICAL, ParserArg: []string{"0"}}, nil)
	require.ErrorContains(t, err, "failed to parse with legacy block parser")
	require.Less(t, len(err.Error()), 8<<10, "a block hash the reply's error stands in for")

	for line := range strings.Lines(logged.String()) {
		require.Less(t, len(line), 8<<10, "%.200s", line)
	}
	require.NotEmpty(t, logged.String(), "the failures were logged")
}
