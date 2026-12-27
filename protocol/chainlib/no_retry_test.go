package chainlib

import (
	"errors"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestShouldRetryError(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		shouldRetry bool
	}{
		{
			name:        "Nil error should not retry",
			err:         nil,
			shouldRetry: false,
		},
		{
			// MAG-2771: a node's method-not-found is a claim about that node.
			name:        "Wrapped NODE_METHOD_NOT_FOUND retries on another provider",
			err:         common.NewRouterError(common.RouterErrorNodeMethodNotFound, "unsupported method \"eth_test\""),
			shouldRetry: true,
		},
		{
			name:        "Method not found message retries on another provider",
			err:         errors.New("method not found"),
			shouldRetry: true,
		},
		{
			name:        "Generic error should allow retry",
			err:         errors.New("connection timeout"),
			shouldRetry: true,
		},
		{
			name:        "Network error should allow retry",
			err:         errors.New("network unreachable"),
			shouldRetry: true,
		},
		// A wrapped non-retryable verdict is not retried.
		{
			name:        "A wrapped non-retryable verdict should not retry",
			err:         common.NewRouterError(common.RouterErrorUserInvalidParams, "invalid params"),
			shouldRetry: false,
		},
		{
			// Solana's -32009 is a not-found row (MAG-5279): another provider is asked once more.
			name:        "Solana -32009 missing in long-term storage SHOULD retry",
			err:         errors.New("Slot 397535724 was skipped, or missing in long-term storage"),
			shouldRetry: true,
		},
		// Solana retryable errors - these SHOULD retry
		{
			name:        "Solana -32007 ledger jump SHOULD retry (another provider may have data)",
			err:         errors.New("Slot 397535724 was skipped, or missing due to ledger jump to recent snapshot"),
			shouldRetry: true,
		},
		{
			name:        "Solana slot was skipped without storage detail SHOULD retry",
			err:         errors.New("Slot was skipped"),
			shouldRetry: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ShouldRetryError(tt.err)
			require.Equal(t, tt.shouldRetry, result, "ShouldRetryError result mismatch")
		})
	}
}

func TestIsUnsupportedMethodErrorType(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "Nil error",
			err:      nil,
			expected: false,
		},
		{
			// MAG-2771: NODE_METHOD_NOT_FOUND is node-capability, so no node refusal reads as a
			// router-terminal unsupported method any more.
			name:     "Wrapped NODE_METHOD_NOT_FOUND is not an unsupported method",
			err:      common.NewRouterError(common.RouterErrorNodeMethodNotFound, "unsupported method \"eth_test\""),
			expected: false,
		},
		{
			name:     "Generic error",
			err:      errors.New("some other error"),
			expected: false,
		},
		{
			name:     "Wrapped NODE_UNIMPLEMENTED is not an unsupported method",
			err:      common.NewRouterError(common.RouterErrorNodeUnimplemented, "unsupported method"),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsUnsupportedMethodErrorType(tt.err)
			require.Equal(t, tt.expected, result, "IsUnsupportedMethodErrorType result mismatch")
		})
	}
}

func TestIsSolanaNonRetryableErrorType(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "Nil error",
			err:      nil,
			expected: false,
		},
		{
			name:     "A wrapped non-retryable verdict",
			err:      common.NewRouterError(common.RouterErrorUserInvalidParams, "invalid params"),
			expected: true,
		},
		{
			name:     "Generic error",
			err:      errors.New("some other error"),
			expected: false,
		},
		{
			// Solana's -32009 is a not-found row (MAG-5279), retryable: another provider may hold the slot.
			name:     "Wrapped Solana -32009 is retryable",
			err:      common.NewRouterError(common.RouterErrorChainSolanaMissingLongTerm, "Slot 397535724 was skipped, or missing in long-term storage"),
			expected: false,
		},
		{
			// MAG-2771: another provider may serve a method this node does not.
			name:     "Wrapped NODE_METHOD_NOT_FOUND is retryable",
			err:      common.NewRouterError(common.RouterErrorNodeMethodNotFound, "unsupported method \"eth_test\""),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsSolanaNonRetryableErrorType(tt.err)
			require.Equal(t, tt.expected, result, "IsSolanaNonRetryableErrorType result mismatch")
		})
	}
}
