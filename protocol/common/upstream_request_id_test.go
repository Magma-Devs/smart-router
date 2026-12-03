package common

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

func TestUpstreamRequestID_UsesOnlyUnambiguousResponseIDs(t *testing.T) {
	cases := []struct {
		name     string
		metadata []pairingtypes.Metadata
		want     string
	}{
		{"provider response", []pairingtypes.Metadata{{Name: "X-Request-Id", Value: "vendor-0123456789abcdef"}}, "vendor-0123456789abcdef"},
		{"case insensitive", []pairingtypes.Metadata{{Name: "ReQuEsT-Id", Value: "other-request-2"}}, "other-request-2"},
		{"fixed precedence", []pairingtypes.Metadata{{Name: "Request-Id", Value: "secondary"}, {Name: "x-request-id", Value: "primary"}}, "primary"},
		{"same duplicate", []pairingtypes.Metadata{{Name: "X-Request-Id", Value: "same"}, {Name: "x-request-id", Value: "same"}}, "same"},
		{"conflicting duplicate", []pairingtypes.Metadata{{Name: "X-Request-Id", Value: "one"}, {Name: "x-request-id", Value: "two"}}, ""},
		{"node or edge identifier is not a request ID", []pairingtypes.Metadata{{Name: "X-Node-Id", Value: "node"}, {Name: "CF-Ray", Value: "ray"}}, ""},
		{"router header cannot be supplied by upstream", []pairingtypes.Metadata{{Name: ProviderRequestIDHeader, Value: "spoof"}}, ""},
		{"oversized", []pairingtypes.Metadata{{Name: "X-Request-Id", Value: strings.Repeat("a", 129)}}, ""},
		{"injection", []pairingtypes.Metadata{{Name: "X-Request-Id", Value: "id\r\nAuthorization: secret"}}, ""},
		{"URL", []pairingtypes.Metadata{{Name: "X-Request-Id", Value: "https://node.example/private-key"}}, ""},
		{"absent", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, UpstreamRequestID(tc.metadata)) })
	}
}

func TestUpstreamRequestID_ErrorKeepsOriginalCauseAndText(t *testing.T) {
	cause := errors.New("original transport failure")
	err := fmt.Errorf("outer: %w", WithUpstreamRequestID(cause, "provider-attempt-1"))
	require.ErrorIs(t, err, cause)
	require.EqualError(t, err, "outer: original transport failure")
	require.Equal(t, "provider-attempt-1", UpstreamRequestIDFromError(err))
	require.Same(t, err, WithUpstreamRequestID(err, "another-attempt"))
	require.Nil(t, WithUpstreamRequestID(nil, "provider-attempt-1"))
	require.Same(t, cause, WithUpstreamRequestID(cause, "invalid secret"))
}

func TestUpstreamRequestID_DoesNotEchoAConfiguredSecret(t *testing.T) {
	const secret = "MAG4261FakeSecretToken000000"
	utils.RegisterSecrets(secret)
	metadata := []pairingtypes.Metadata{{Name: "X-Request-Id", Value: "vendor-" + secret}}
	require.Empty(t, UpstreamRequestID(metadata))
	cause := errors.New("transport failure")
	require.Same(t, cause, WithUpstreamRequestID(cause, secret))
}
