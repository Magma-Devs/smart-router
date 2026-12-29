package common

import (
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/version"
	"github.com/stretchr/testify/require"
)

func TestSetDefaultUserAgent(t *testing.T) {
	require.Equal(t, "smart-router/"+version.Version, DefaultUserAgent())

	header := http.Header{}
	SetDefaultUserAgent(header)
	require.Equal(t, []string{DefaultUserAgent()}, header["User-Agent"], "a request with none gets the router's")

	header = http.Header{}
	header.Set("user-agent", "operator/1.0")
	SetDefaultUserAgent(header)
	require.Equal(t, []string{"operator/1.0"}, header["User-Agent"], "one already set stays, however its name was written")

	header = http.Header{}
	header.Set("User-Agent", "")
	SetDefaultUserAgent(header)
	require.Equal(t, []string{""}, header["User-Agent"], "an empty one stays: the operator asked for none")
}

// A configured User-Agent is the gRPC channel's, not a per-call credential: grpc-go would send it
// beside its own.
func TestGRPCUserAgentIsNotAPerCallCredential(t *testing.T) {
	require.Equal(t, DefaultUserAgent(), (&NodeUrl{}).grpcUserAgent())

	url := &NodeUrl{AuthConfig: AuthConfig{AuthHeaders: map[string]string{"User-Agent": "operator/1.0"}}}
	require.Equal(t, "operator/1.0", url.grpcUserAgent())
	require.Empty(t, url.GrpcAuthDialOptions(), "nothing is left to attach to each call")
	require.Equal(t, map[string]string{"user-agent": "operator/1.0"}, url.GRPCAuthHeaders(), "the transaction wire client sets it itself")

	url.AuthConfig.AuthHeaders["Authorization"] = "Bearer unit-test-token"
	require.Len(t, url.GrpcAuthDialOptions(), 1, "the credential stays")
}
