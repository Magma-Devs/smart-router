package routersession

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// A direct gRPC connection dials its node through a connector given the url without its scheme. The
// lines the connector and the url's own checks write still name the node by the configured url's
// fingerprint, the url label of its per-url series, as the connection's own lines do.
func TestGRPCDirectConnection_ConnectorLinesNameTheConfiguredURL(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close()) // nothing listens: every dial is refused

	for _, configured := range []string{
		"grpc://" + address,
		"grpcs://" + address,
		"grpc://" + address + "/cosmos/node",
	} {
		t.Run(configured, func(t *testing.T) {
			lines := captureConnectorLines(t)
			g := newGRPCDirectRPCConnection(common.NodeUrl{
				Url:        configured,
				GrpcConfig: common.GrpcConfig{AllowInsecure: true},
				// An illegal header name and a token: the header check's line and, over grpc://,
				// the plaintext-token warning.
				AuthConfig: common.AuthConfig{AuthHeaders: map[string]string{"Bad Name": "x", "x-api-key": "token"}},
			})
			t.Cleanup(func() { _ = g.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			require.Error(t, g.ensureInitialized(ctx))

			// The url the connector dials: the configured one without its scheme (initialize).
			dialed := metrics.URLFingerprint(configured[strings.Index(configured, "://")+3:])
			want := metrics.URLFingerprint(configured)
			named := map[string]bool{}
			for _, line := range lines.all() {
				var fields map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &fields), line)
				// The connection returns its set-up failure without a line of its own: the
				// connector's `grpc failed to create the first connection` is the line.
				require.NotEqual(t, "failed to create gRPC connector", fields["message"], line)
				endpoint, ok := fields["endpoint"]
				if !ok {
					continue
				}
				require.NotEqual(t, dialed, endpoint, "a line names the node by the dialed url's fingerprint: %s", line)
				if endpoint == want {
					message, _ := fields["message"].(string)
					named[message] = true
				}
			}
			expected := []string{
				"dropping illegal gRPC auth-header name",
				"grpc failed to create the first connection",
			}
			if strings.HasPrefix(configured, "grpc://") {
				expected = append(expected, "sending gRPC auth headers over an insecure (plaintext) connection")
			}
			for _, message := range expected {
				require.True(t, linesNamed(named, message), "no %q line names the node; lines naming it: %v", message, named)
			}
		})
	}
}

// linesNamed reports whether a message that names the node starts with prefix.
func linesNamed(named map[string]bool, prefix string) bool {
	for message := range named {
		if strings.HasPrefix(message, prefix) {
			return true
		}
	}
	return false
}

type connectorLines struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (c *connectorLines) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buffer.Write(p)
}

func (c *connectorLines) all() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Split(strings.TrimSpace(c.buffer.String()), "\n")
}

// captureConnectorLines captures every log line, at trace level, until the test ends.
func captureConnectorLines(t *testing.T) *connectorLines {
	t.Helper()
	captured := &connectorLines{}
	utils.SetGlobalLoggingLevel("trace")
	restore := utils.SetStdLogger(zerolog.New(captured).Level(zerolog.TraceLevel))
	t.Cleanup(func() {
		restore()
		utils.SetGlobalLoggingLevel("debug")
	})
	return captured
}
