package chainlib

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// requireNoLineWithMessage fails when the debug ring holds a line whose message is message.
func requireNoLineWithMessage(t *testing.T, message string) {
	t.Helper()
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
		record := map[string]any{}
		require.NoError(t, json.Unmarshal(line, &record))
		require.NotEqual(t, message, record["message"], "a line was written: %s", line)
	}
}

// infoLevelRing sets --log-level info and an empty debug ring for one test.
func infoLevelRing(t *testing.T) {
	t.Helper()
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()
}

// TestNewParsableRPCInput_ABadReplyIsReturnedNotLogged_MAG6012: a reply that is not JSON comes back
// as "failed unmarshaling JsonrpcMessage" with the text FormatError gave it, and writes no line: the
// caller, FormatResponseForParsing, writes the bad reply's one ERROR line.
func TestNewParsableRPCInput_ABadReplyIsReturnedNotLogged_MAG6012(t *testing.T) {
	infoLevelRing(t)
	_, err := rpcInterfaceMessages.JsonrpcMessage{}.NewParsableRPCInput(json.RawMessage(`not json`))
	require.Error(t, err)
	cause := errors.Unwrap(err)
	require.NotNil(t, cause)
	require.True(t, strings.HasPrefix(cause.Error(), "invalid character"), cause.Error())
	// The input attribute is the raw bytes, printed as a byte slice.
	require.EqualError(t, err, "failed unmarshaling JsonrpcMessage ErrMsg: "+cause.Error()+" {input:[110 111 116 32 106 115 111 110]}")
	requireNoLineWithMessage(t, "failed unmarshaling JsonrpcMessage")
}
