package routersession

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"golang.org/x/net/http2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// A transaction gets one HTTP/2 stream on one connection, with no transparent retries.
// Read its envelope before allocating its body. This is also the provenance boundary:
// a local size failure is a lost reply, whereas grpc-status in the HTTP trailers is
// the node's answer, even when it uses exactly the same words as a local error.
// grpc-go's public unary API loses that distinction when an OK trailer races its
// own receive-limit error; stats.InTrailer records arrival, but omits grpc-status.
func grpcTransactionMethod(method string) bool {
	switch strings.TrimPrefix(method, "/") {
	case "sui.rpc.v2.TransactionExecutionService/ExecuteTransaction", "cosmos.tx.v1beta1.Service/BroadcastTx", "concordium.v2.Queries/SendBlockItem":
		return true
	}
	return false
}

func (g *GRPCDirectRPCConnection) invokeTransaction(ctx context.Context, method string, body []byte) (*DirectRPCResponse, error) {
	target, err := url.Parse(g.nodeUrl.Url)
	if err != nil {
		return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
	}
	secure := target.Scheme == "grpcs" || g.nodeUrl.AuthConfig.GetUseTls()
	target.Scheme = "http"
	if secure {
		target.Scheme = "https"
	}
	// Match the grpc-go dialer's host-only target; credentials come from auth-config.
	target.User = nil
	target.RawQuery = ""
	target.Fragment = ""
	target.RawPath = ""
	target.Path = "/" + strings.TrimPrefix(method, "/")
	addr := target.Host
	if target.Port() == "" {
		port := "80"
		if secure {
			port = "443"
		}
		addr = net.JoinHostPort(target.Hostname(), port)
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
	}
	baseConn := conn
	defer baseConn.Close()
	stop := context.AfterFunc(ctx, func() { _ = baseConn.Close() })
	defer stop()
	if secure {
		config := g.nodeUrl.AuthConfig.TLSConfig()
		config.ServerName = target.Hostname()
		config.NextProtos = []string{"h2"}
		tlsConn := tls.Client(conn, config)
		if err = tlsConn.HandshakeContext(ctx); err != nil {
			return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
		}
		conn = tlsConn
	}
	transport := &http2.Transport{}
	client, err := transport.NewClientConn(conn)
	if err != nil {
		return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
	}
	defer client.Close()
	var frame [5]byte
	if uint64(len(body)) > uint64(^uint32(0)) {
		return nil, common.NewGRPCCallUndeliveredError(fmt.Errorf("transaction request exceeds gRPC frame size"), g.nodeUrl.Url)
	}
	binary.BigEndian.PutUint32(frame[1:], uint32(len(body)))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), io.MultiReader(bytes.NewReader(frame[:]), bytes.NewReader(body)))

	if err != nil {
		return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
	}
	// ClientConn.RoundTrip, unlike Transport.RoundTrip, never reconnects or retries.
	request.GetBody = nil
	request.ContentLength = int64(5) + int64(len(body))

	if outgoing, ok := metadata.FromOutgoingContext(ctx); ok {
		for key, values := range outgoing {
			for _, value := range values {
				if strings.HasSuffix(key, "-bin") {
					value = base64.StdEncoding.EncodeToString([]byte(value))
				}
				request.Header.Add(key, value)
			}
		}
	}
	for key, value := range g.nodeUrl.GRPCAuthHeaders() {
		request.Header.Set(key, value)
	}
	request.Header.Set("Content-Type", "application/grpc+proto")
	request.Header.Set("TE", "trailers")
	request.Header.Set("Grpc-Accept-Encoding", "gzip")
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, common.NewGRPCCallUndeliveredError(context.DeadlineExceeded, g.nodeUrl.Url)
		}
		request.Header.Set("Grpc-Timeout", grpcWriteTimeout(remaining))
	}

	response, err := client.RoundTrip(request)
	if err != nil {
		return nil, g.transactionReplyLost(ctx, common.WithoutNodeAddress(err, g.nodeUrl.Url))
	}
	defer response.Body.Close()
	headers := grpcWireMetadata(response.Header)
	if response.StatusCode != http.StatusOK {
		code := codes.Unknown
		switch response.StatusCode {
		case http.StatusBadRequest:
			code = codes.Internal
		case 401:
			code = codes.Unauthenticated
		case 403:
			code = codes.PermissionDenied
		case 429, 502, 503, 504:
			code = codes.Unavailable
		case 404:
			code = codes.Unimplemented
		}
		return g.handleGRPCError(ctx, status.Errorf(code, "unexpected HTTP status code received from server: %d (%s)", response.StatusCode, http.StatusText(response.StatusCode)), headers, nil, grpcCallAnswered)
	}
	contentType, _, typeErr := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if typeErr != nil || (contentType != "application/grpc" && !strings.HasPrefix(contentType, "application/grpc+")) {
		return nil, g.transactionReplyLost(ctx, status.Error(codes.Unknown, "transaction reply has invalid gRPC content-type"))
	}
	limit := common.GRPCMaxCallRecvMsgSize
	if g.nodeUrl.GrpcConfig.MaxReceiveMessageSize > 0 {
		limit = g.nodeUrl.GrpcConfig.MaxReceiveMessageSize
	}
	var envelope [5]byte
	_, readErr := io.ReadFull(response.Body, envelope[:])
	var reply []byte
	hasReply := readErr == nil
	if hasReply {
		size := binary.BigEndian.Uint32(envelope[1:])
		if uint64(size) > uint64(limit) {
			return nil, g.transactionReplyLost(ctx, status.Errorf(codes.ResourceExhausted, "grpc: received message larger than max (%d vs. %d)", size, limit))
		}
		if envelope[0] > 1 {
			return nil, g.transactionReplyLost(ctx, status.Error(codes.Internal, "invalid transaction reply compression flag"))
		}
		reply = make([]byte, int(size))
		if _, err = io.ReadFull(response.Body, reply); err != nil {
			return nil, g.transactionReplyLost(ctx, err)
		}
		if envelope[0] == 1 {
			if response.Header.Get("Grpc-Encoding") != "gzip" {
				return nil, g.transactionReplyLost(ctx, status.Error(codes.Internal, "unsupported transaction reply compression"))
			}
			reader, err := gzip.NewReader(bytes.NewReader(reply))
			if err != nil {
				return nil, g.transactionReplyLost(ctx, err)
			}
			decoded, readErr := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
			closeErr := reader.Close()
			if readErr != nil {
				return nil, g.transactionReplyLost(ctx, readErr)
			}
			if closeErr != nil {
				return nil, g.transactionReplyLost(ctx, closeErr)
			}
			if len(decoded) > limit {
				return nil, g.transactionReplyLost(ctx, status.Error(codes.ResourceExhausted, "decompressed transaction reply exceeds receive limit"))
			}
			reply = decoded
		}
		var extra [1]byte
		n, err := io.ReadFull(response.Body, extra[:])
		if n != 0 || err != io.EOF {
			return nil, g.transactionReplyLost(ctx, status.Error(codes.Internal, "transaction reply did not contain exactly one message"))
		}
	} else if readErr != io.EOF {
		return nil, g.transactionReplyLost(ctx, readErr)
	}
	trailers := grpcWireMetadata(response.Trailer)
	statusValues := response.Trailer.Values("Grpc-Status")
	message := response.Trailer.Get("Grpc-Message")
	if len(statusValues) == 0 {
		statusValues = response.Header.Values("Grpc-Status")
		message = response.Header.Get("Grpc-Message")
	}
	if len(statusValues) != 1 {
		return nil, g.transactionReplyLost(ctx, status.Error(codes.Unknown, "transaction reply has no unique grpc-status"))
	}
	codeText := statusValues[0]

	code, err := strconv.ParseUint(codeText, 10, 32)
	if err != nil || code > 16 {
		return nil, g.transactionReplyLost(ctx, status.Error(codes.Unknown, "transaction reply has no valid grpc-status"))
	}
	if code != 0 {
		if decoded, e := url.PathUnescape(message); e == nil {
			message = decoded
		}
		return g.handleGRPCError(ctx, status.Error(codes.Code(code), message), headers, trailers, grpcCallAnswered)
	}
	if !hasReply {
		return nil, g.transactionReplyLost(ctx, status.Error(codes.Internal, "transaction reply has no message"))
	}
	return &DirectRPCResponse{Data: reply, Metadata: headers, StatusCode: http.StatusOK}, nil
}

func grpcWireMetadata(header http.Header) metadata.MD {
	result := metadata.MD{}
	for key, values := range header {
		key = strings.ToLower(key)
		if key == "grpc-status" || key == "grpc-message" {
			continue
		}
		for _, value := range values {
			if !strings.HasSuffix(key, "-bin") {
				result.Append(key, value)
				continue
			}
			for _, encoded := range strings.Split(value, ",") {
				decoded, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(strings.TrimSpace(encoded), "="))
				if err == nil {
					result.Append(key, string(decoded))
				}
			}
		}
	}
	return result
}

func (g *GRPCDirectRPCConnection) transactionReplyLost(ctx context.Context, err error) error {
	lost := common.NewGRPCReplyLostError(common.WithoutNodeAddress(err, g.nodeUrl.Url))
	if ctx.Err() != nil {
		return fmt.Errorf("gRPC transaction ended: %w: %w", ctx.Err(), lost)
	}
	return lost
}

func grpcWriteTimeout(remaining time.Duration) string {
	for _, unit := range []struct {
		duration time.Duration
		suffix   string
	}{
		{time.Nanosecond, "n"}, {time.Microsecond, "u"}, {time.Millisecond, "m"}, {time.Second, "S"}, {time.Minute, "M"}, {time.Hour, "H"},
	} {
		value := remaining / unit.duration
		if remaining%unit.duration != 0 {
			value++
		}
		if value < 100000000 {
			return strconv.FormatInt(int64(value), 10) + unit.suffix
		}
	}
	return "99999999H"
}
