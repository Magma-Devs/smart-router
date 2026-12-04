package common

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// RedactNodeAddressAs writes the node's host, with its port, as the name it is given, a "$" in it
// included, and every IP address as "[address]".
func TestRedactNodeAddressAs(t *testing.T) {
	text := "failed to dial WebSocket rpc.vendor.example:8546: dial tcp 10.0.0.7:8546: connect: connection refused"
	require.Equal(t, "failed to dial WebSocket node$1-a: dial tcp [address]: connect: connection refused",
		RedactNodeAddressAs(text, "wss://rpc.vendor.example:8546/ws", "node$1-a"))

	cause := errors.New("lookup rpc.vendor.example: no such host")
	err := WithNodeAddressAs(cause, "wss://rpc.vendor.example/ws", "node-a")
	require.EqualError(t, err, "lookup node-a: no such host")
	require.ErrorIs(t, err, cause)
}

// NodeAddressAsIn writes a text read from under the error WithNodeAddressAs made, as the registry
// wrapper's cause is, with the node named as that error names it, and leaves a text alone when no
// such error is in the chain.
func TestNodeAddressAsIn(t *testing.T) {
	cause := errors.New(`Post "https://rpc.vendor.example/v1": dial tcp 10.0.0.7:443: lookup rpc.vendor.example: no such host`)
	err := WithNodeAddressAs(NewRouterErrorWrapping(RouterErrorDNSFailure, cause), "https://rpc.vendor.example/v1", "node-a")
	require.Equal(t, `Post "https://node-a/[redacted]": dial tcp [address]: lookup node-a: no such host`, NodeAddressAsIn(err, cause.Error()))
	require.Equal(t, cause.Error(), NodeAddressAsIn(NewRouterErrorWrapping(RouterErrorDNSFailure, cause), cause.Error()))
}
