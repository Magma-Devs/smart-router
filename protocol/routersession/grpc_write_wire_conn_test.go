package routersession

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/internal/testutil"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/testcert"
	"github.com/stretchr/testify/require"
)

// wireConnReports records what the connection's observer is told.
type wireConnReports struct {
	mu     sync.Mutex
	counts map[string]int
}

func (r *wireConnReports) add(what string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = map[string]int{}
	}
	r.counts[what]++
}

func (r *wireConnReports) get(what string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counts[what]
}

func (r *wireConnReports) StageDone(stage common.UpstreamConnStage, _ time.Duration) {
	r.add(string(stage) + " done")
}

func (r *wireConnReports) StageFailed(stage common.UpstreamConnStage) {
	r.add(string(stage) + " failed")
}
func (r *wireConnReports) Opened()          { r.add("opened") }
func (r *wireConnReports) RequestSent(bool) {}

// A transaction's own connection, which no pool holds, is a connection the router opened to the
// provider like any other (rpc_endpoint_connections_opened_total).
func TestTransactionWireConnectionIsObserved(t *testing.T) {
	serverTLS, serverCA, _ := testcert.SelfSigned(t)
	reply := []byte{10, 0}
	server := startTransactionWireServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/grpc+proto")
		w.Header().Set("Trailer", "Grpc-Status")
		_, _ = w.Write(transactionFrame(reply))
		w.Header().Set("Grpc-Status", "0")
	}, serverTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	t.Run("opened, its dial and TLS handshake timed", func(t *testing.T) {
		reports := &wireConnReports{}
		connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpcs" + strings.TrimPrefix(server.URL, "https"), AuthConfig: common.AuthConfig{CaCert: serverCA}}}
		connection.SetConnObserver(reports)
		response, err := connection.invokeTransaction(ctx, wireTransactionMethod, []byte{10, 1, 1})
		require.NoError(t, err)
		require.Equal(t, reply, response.Data)
		require.Equal(t, 1, reports.get("opened"))
		require.Equal(t, 1, reports.get("dial done"))
		require.Equal(t, 1, reports.get("tls done"))
	})
	t.Run("a refused connect", func(t *testing.T) {
		closed := httptest.NewServer(http.NotFoundHandler())
		closed.Close()
		reports := &wireConnReports{}
		connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpc" + strings.TrimPrefix(closed.URL, "http")}}
		connection.SetConnObserver(reports)
		_, err := connection.invokeTransaction(ctx, wireTransactionMethod, []byte{10, 1, 1})
		require.Error(t, err)
		require.Equal(t, 1, reports.get("dial failed"))
		require.Zero(t, reports.get("opened"))
	})
	t.Run("no observer", func(t *testing.T) {
		connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpcs" + strings.TrimPrefix(server.URL, "https"), AuthConfig: common.AuthConfig{CaCert: serverCA}}}
		response, err := connection.invokeTransaction(ctx, wireTransactionMethod, []byte{10, 1, 1})
		require.NoError(t, err)
		require.Equal(t, reply, response.Data)
	})
}

// A write whose connection is cut has an unknown outcome, so its transport asks for small HTTP/2
// frames too (common.HTTP2MaxReadFrameSize).
func TestTransactionWireAsksForSmallHTTP2Frames(t *testing.T) {
	size := testutil.AnnouncedMaxFrameSize(t, nil, func(address string) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpc://" + address}}
		_, err := connection.invokeTransaction(ctx, wireTransactionMethod, []byte{10, 1, 1})
		require.Error(t, err)
	})
	require.EqualValues(t, 16<<10, size)
}
