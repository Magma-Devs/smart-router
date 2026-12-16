package routersession

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/testcert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

const wireTransactionMethod = "cosmos.tx.v1beta1.Service/BroadcastTx"

func transactionFrame(body []byte) []byte {
	result := make([]byte, 5+len(body))
	binary.BigEndian.PutUint32(result[1:], uint32(len(body)))
	copy(result[5:], body)
	return result
}

func startTransactionWireServer(t *testing.T, handler http.HandlerFunc, serverTLS *tls.Config) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.TLS = serverTLS
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func TestTransactionWireTLSAuthAndMetadata(t *testing.T) {
	serverTLS, serverCA, _ := testcert.SelfSigned(t)
	_, clientCA, clientKey := testcert.SelfSigned(t)
	cert, err := os.ReadFile(clientCA)
	require.NoError(t, err)
	serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	serverTLS.ClientCAs = x509.NewCertPool()
	require.True(t, serverTLS.ClientCAs.AppendCertsFromPEM(cert))
	var received atomic.Int64
	request := []byte{10, 3, 1, 2, 3, 16, 2}
	reply := []byte{10, 0}
	server := startTransactionWireServer(t, func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		require.Equal(t, 2, r.ProtoMajor)
		require.Equal(t, "/"+wireTransactionMethod, r.URL.Path)
		require.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
		require.Equal(t, "client-request", r.Header.Get("X-Request-Id"))
		require.Equal(t, "AP8=", r.Header.Get("Request-Proof-Bin"))
		require.NotEmpty(t, r.Header.Get("Grpc-Timeout"))
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		require.Equal(t, transactionFrame(request), body)
		w.Header().Set("Content-Type", "application/grpc+proto")
		w.Header().Set("Proof-Bin", "AP8=, AQ==")
		w.Header().Set("Trailer", "Grpc-Status")
		_, _ = w.Write(transactionFrame(reply))
		w.Header().Set("Grpc-Status", "0")
	}, serverTLS)
	connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpcs" + strings.TrimPrefix(server.URL, "https"), AuthConfig: common.AuthConfig{CaCert: serverCA, CertPem: clientCA, KeyPem: clientKey, AuthHeaders: map[string]string{"Authorization": "Bearer test-token"}}}}
	ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-request-id", "client-request", "request-proof-bin", string([]byte{0, 255}))), 3*time.Second)
	defer cancel()
	response, err := connection.invokeTransaction(ctx, wireTransactionMethod, request)
	require.NoError(t, err)
	require.Equal(t, reply, response.Data)
	require.Equal(t, []string{string([]byte{0, 255}), string([]byte{1})}, response.Metadata["proof-bin"])
	require.EqualValues(t, 1, received.Load())
	// The explicit TLS flag on grpc:// has the same meaning as grpcs://.
	connection.nodeUrl.Url = "grpc" + strings.TrimPrefix(server.URL, "https")
	connection.nodeUrl.AuthConfig.UseTLS = true
	response, err = connection.invokeTransaction(ctx, wireTransactionMethod, request)
	require.NoError(t, err)
	require.Equal(t, reply, response.Data)
	require.EqualValues(t, 2, received.Load())
	// The same endpoint must refuse a client that presents no certificate, before any write arrives.
	connection.nodeUrl.AuthConfig.CertPem = ""
	connection.nodeUrl.AuthConfig.KeyPem = ""
	_, err = connection.invokeTransaction(ctx, wireTransactionMethod, request)
	require.Error(t, err)
	require.EqualValues(t, 2, received.Load())
	// An unrelated CA must never verify the upstream.
	_, wrongCA, _ := testcert.SelfSigned(t)
	connection.nodeUrl.AuthConfig.CaCert = wrongCA
	_, err = connection.invokeTransaction(ctx, wireTransactionMethod, request)
	var notSent *common.GRPCCallUndeliveredError
	require.ErrorAs(t, err, &notSent)
	require.EqualValues(t, 2, received.Load())
}

func TestTransactionWireReplyProvenance(t *testing.T) {
	reply := []byte{10, 0}
	frame := transactionFrame(reply)
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, _ = writer.Write(bytes.Repeat([]byte{8, 1}, 100))
	require.NoError(t, writer.Close())
	gzipFrame := transactionFrame(compressed.Bytes())
	gzipFrame[0] = 1
	for _, tc := range []struct {
		name                      string
		body                      []byte
		status, message, encoding string
		duplicateStatus           bool
		invalidContentType        bool
		limit                     int
		node                      bool
		want                      []byte
	}{
		{name: "OK", body: frame, status: "0", want: reply},
		{name: "node size error after response headers", status: "8", message: "grpc: received message larger than max (402 vs. 64)", limit: 64, node: true},
		{name: "local size error with OK trailer", body: transactionFrame(bytes.Repeat([]byte{8, 1}, 201)), status: "0", limit: 64},
		{name: "gzip", body: gzipFrame, status: "0", encoding: "gzip", want: bytes.Repeat([]byte{8, 1}, 100)},
		{name: "decompression limit", body: gzipFrame, status: "0", encoding: "gzip", limit: 64},
		{name: "truncated body", body: frame[:6], status: "0"},
		{name: "two messages", body: append(append([]byte(nil), frame...), frame...), status: "0"},
		{name: "no message", status: "0"},
		{name: "missing status", body: frame},
		{name: "invalid status", body: frame, status: "99"},
		{name: "duplicate status", body: frame, status: "0", duplicateStatus: true},
		{name: "invalid content-type", body: frame, status: "0", invalidContentType: true},
		{name: "invalid compression flag", body: []byte{2, 0, 0, 0, 0}, status: "0"},
		{name: "unsupported compression", body: gzipFrame, status: "0", encoding: "unsupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serverTLS, ca, _ := testcert.SelfSigned(t)
			var calls atomic.Int64
			server := startTransactionWireServer(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/grpc+proto")
				if tc.invalidContentType {
					w.Header().Set("Content-Type", "text/html")
				}
				w.Header().Set("Trailer", "Grpc-Status, Grpc-Message, Grpc-Retry-Pushback-Ms")
				if tc.encoding != "" {
					w.Header().Set("Grpc-Encoding", tc.encoding)
				}
				w.WriteHeader(http.StatusOK)
				require.NoError(t, http.NewResponseController(w).Flush())
				_, _ = w.Write(tc.body)
				w.Header().Set("Grpc-Status", tc.status)
				if tc.duplicateStatus {
					w.Header().Add("Grpc-Status", "8")
				}
				w.Header().Set("Grpc-Message", tc.message)
				w.Header().Set("Grpc-Retry-Pushback-Ms", "1200")
			}, serverTLS)
			connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpcs" + strings.TrimPrefix(server.URL, "https"), AuthConfig: common.AuthConfig{CaCert: ca}, GrpcConfig: common.GrpcConfig{MaxReceiveMessageSize: tc.limit}}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			response, err := connection.invokeTransaction(ctx, wireTransactionMethod, []byte{8, 1})
			if tc.want != nil {
				require.NoError(t, err)
				require.Equal(t, tc.want, response.Data)
			} else if tc.node {
				var node *GRPCStatusError
				require.ErrorAs(t, err, &node)
				require.EqualValues(t, codes.ResourceExhausted, node.Code)
				require.Equal(t, tc.message, node.Message)
				wait, ok := common.RetryAfterFrom(err)
				require.True(t, ok)
				require.Equal(t, 1200*time.Millisecond, wait)
			} else {
				require.Nil(t, response)
				var lost *common.GRPCReplyLostError
				require.ErrorAs(t, err, &lost)
				var node *GRPCStatusError
				require.False(t, errors.As(err, &node))
			}
			require.EqualValues(t, 1, calls.Load(), "no copy is retried")
		})
	}
}

func TestTransactionWireCancellationAndResetAreNotRetried(t *testing.T) {
	for _, reset := range []bool{false, true} {
		t.Run(map[bool]string{true: "reset", false: "deadline"}[reset], func(t *testing.T) {
			serverTLS, ca, _ := testcert.SelfSigned(t)
			var calls atomic.Int64
			server := startTransactionWireServer(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				if reset {
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Content-Type", "application/grpc+proto")
				w.WriteHeader(200)
				require.NoError(t, http.NewResponseController(w).Flush())
				<-r.Context().Done()
			}, serverTLS)
			connection := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpcs" + strings.TrimPrefix(server.URL, "https"), AuthConfig: common.AuthConfig{CaCert: ca}}}
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			response, err := connection.invokeTransaction(ctx, wireTransactionMethod, []byte{8, 1})
			require.Nil(t, response)
			var lost *common.GRPCReplyLostError
			require.ErrorAs(t, err, &lost)
			if !reset {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			require.EqualValues(t, 1, calls.Load())
		})
	}
}
