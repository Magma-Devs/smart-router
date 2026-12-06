package common

import (
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLogCodedError_NilRouterError(t *testing.T) {
	// Should not panic and should use RouterErrorUnknown
	err := LogCodedError("test", errors.New("boom"), nil, "", ErrorOrigin{}, 0, "")
	require.NotNil(t, err)
}

func TestLogCodedError_WithRouterError(t *testing.T) {
	err := LogCodedError("test timeout", errors.New("connection timed out"),
		RouterErrorConnectionTimeout, "ETH1", ErrorOrigin{}, 0, "connection timed out")
	require.NotNil(t, err)
}

func TestLogCodedError_WithChainError(t *testing.T) {
	err := LogCodedError("node error", errors.New("nonce too low"),
		RouterErrorChainNonceTooLow, "ETH1", ErrorOrigin{}, -32000, "nonce too low")
	require.NotNil(t, err)
}

func TestLogCodedError_MetricsCallbackInvoked(t *testing.T) {
	var mu sync.Mutex
	var captured struct {
		code     uint32
		name     string
		category string
		retry    bool
		chain    string
		iface    string
		source   ErrorSource
	}

	// Register test callback
	SetErrorMetricsCallback(func(code uint32, name string, category string, retryable bool, chainID string, apiInterface string, source ErrorSource) {
		mu.Lock()
		defer mu.Unlock()
		captured.code = code
		captured.name = name
		captured.category = category
		captured.retry = retryable
		captured.chain = chainID
		captured.iface = apiInterface
		captured.source = source
	})
	defer SetErrorMetricsCallback(nil) // cleanup

	LogCodedError("test", errors.New("nonce too low"),
		RouterErrorChainNonceTooLow, "ETH1", ErrorOrigin{APIInterface: "jsonrpc", Source: ErrorSourceProbe}, -32000, "nonce too low")

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, RouterErrorChainNonceTooLow.Code, captured.code)
	assert.Equal(t, "CHAIN_NONCE_TOO_LOW", captured.name)
	assert.Equal(t, "external", captured.category)
	assert.False(t, captured.retry)
	assert.Equal(t, "ETH1", captured.chain)
	assert.Equal(t, "jsonrpc", captured.iface)
	assert.Equal(t, ErrorSourceProbe, captured.source)
}

func TestLogCodedError_NoCallbackNoPanic(t *testing.T) {
	SetErrorMetricsCallback(nil)
	// Should not panic
	err := LogCodedError("test", errors.New("boom"), RouterErrorUnknown, "", ErrorOrigin{}, 0, "")
	require.NotNil(t, err)
}

// LogCodedErrorLine writes the classified line and counts nothing: the failure it describes is
// counted once elsewhere (MAG-6003).
func TestLogCodedErrorLine_CountsNothing(t *testing.T) {
	calls := 0
	SetErrorMetricsCallback(func(uint32, string, string, bool, string, string, ErrorSource) { calls++ })
	t.Cleanup(func() { SetErrorMetricsCallback(nil) })

	err := LogCodedErrorLine("could not send relay to provider", errors.New("connection refused"), RouterErrorConnectionTimeout, "ETH1", 0, "")
	require.ErrorContains(t, err, "could not send relay to provider")
	require.Zero(t, calls)
	require.NotNil(t, LogCodedErrorLine("no verdict", errors.New("boom"), nil, "", 0, ""))
	require.Zero(t, calls)
}
