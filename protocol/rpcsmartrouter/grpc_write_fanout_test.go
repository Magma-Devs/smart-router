package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Real unary providers with stalled reflection record every received byte. The same client
// and listener serve a read after the write, catching outcome metadata leaking across calls.
func TestGRPCWriteFanoutEvidence(t *testing.T) {
	for _, tc := range []struct {
		name          string
		count         int
		chain, method string
		replies       [][]byte
		errors        []error
		outcome       string
		code          codes.Code
		limit         int
	}{
		{name: "one Sui provider", count: 1, chain: "SUI", method: suiGRPCExecuteMethod, replies: [][]byte{relayEndHexBytes(t, suiGRPCExecutedSuccess)}, outcome: writeOutcomeAccepted},
		{name: "three Sui providers", count: 3, chain: "SUI", method: suiGRPCExecuteMethod, replies: [][]byte{relayEndHexBytes(t, suiGRPCExecutedSuccess)}, outcome: writeOutcomeAccepted},
		{name: "accepted beats refused", count: 2, chain: "SUI", method: suiGRPCExecuteMethod, replies: [][]byte{nil, relayEndHexBytes(t, suiGRPCExecutedSuccess)}, errors: []error{status.Error(codes.PermissionDenied, "refused"), nil}, outcome: writeOutcomeAccepted},
		// A rate limit may have run on every interface: a gateway can throttle after it passed the
		// write on, and can answer RESOURCE_EXHAUSTED itself.
		{name: "Cosmos all rate limited may run", count: 3, chain: "COSMOSHUB", method: cosmosGRPCBroadcastMethod, errors: []error{status.Error(codes.ResourceExhausted, "rate limit")}, outcome: writeOutcomeUnknown, code: codes.Unknown},
		{name: "Cosmos rate limited beside refused may run", count: 2, chain: "COSMOSHUB", method: cosmosGRPCBroadcastMethod, errors: []error{status.Error(codes.ResourceExhausted, "rate limit"), status.Error(codes.PermissionDenied, "refused")}, outcome: writeOutcomeUnknown, code: codes.Unknown},
		{name: "Cosmos all refused", count: 2, chain: "COSMOSHUB", method: cosmosGRPCBroadcastMethod, errors: []error{status.Error(codes.PermissionDenied, "refused")}, outcome: writeOutcomeRejected, code: codes.PermissionDenied},
		{name: "Sui all rate limited may run", count: 3, chain: "SUI", method: suiGRPCExecuteMethod, errors: []error{status.Error(codes.ResourceExhausted, "Validators overloaded")}, outcome: writeOutcomeUnknown, code: codes.Unknown},
		{name: "local receive limit", count: 1, chain: "COSMOSHUB", method: cosmosGRPCBroadcastMethod, replies: [][]byte{append([]byte{10, 0}, bytes.Repeat([]byte{16, 0}, 200)...)}, limit: 64, outcome: writeOutcomeUnknown, code: codes.Unknown},
		{name: "identical node size error is refusal", count: 1, chain: "COSMOSHUB", method: cosmosGRPCBroadcastMethod, errors: []error{status.Error(codes.ResourceExhausted, "grpc: received message larger than max (402 vs. 64)")}, limit: 64, outcome: writeOutcomeRejected, code: codes.ResourceExhausted},
		{name: "malformed OK may run", count: 1, chain: "SUI", method: suiGRPCExecuteMethod, replies: [][]byte{{255}}, outcome: writeOutcomeUnknown, code: codes.Unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			var mu sync.Mutex
			received := make([][][]byte, tc.count)
			allReceived := make(chan struct{})
			nodes := make([]grpcReplyLostNode, tc.count)
			request := relayEndHexBytes(t, suiGRPCExecuteRequest)
			if tc.method == cosmosGRPCBroadcastMethod {
				request = []byte{10, 3, 1, 2, 3, 16, 2}
			}
			for i := range nodes {
				index := i
				addr := startStalledReflectionNodeAnswering(t, func(method string, body []byte) ([]byte, error) {
					if method == "/test.v1.Query/Read" {
						return []byte{8, 1}, nil
					}
					mu.Lock()
					received[index] = append(received[index], append([]byte(nil), body...))
					complete := true
					for _, calls := range received {
						if len(calls) == 0 {
							complete = false
						}
					}
					if complete {
						select {
						case <-allReceived:
						default:
							close(allReceived)
						}
					}
					mu.Unlock()
					select {
					case <-allReceived:
					case <-time.After(5 * time.Second):
						return nil, status.Error(codes.DeadlineExceeded, "fanout did not arrive")
					}
					if len(tc.errors) > 0 {
						if failure := tc.errors[index%len(tc.errors)]; failure != nil {
							return nil, failure
						}
					}
					if len(tc.replies) == 0 {
						return []byte{8, 1}, nil
					}
					return tc.replies[index%len(tc.replies)], nil
				})
				nodes[i] = grpcReplyLostNode{name: fmt.Sprintf("node-%d", i), addr: addr}
			}
			apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}, {"name":"test.v1.Query/Read","enabled":true,"compute_units":10}`, tc.method)
			client := startGRPCRouterWithReceiveLimit(t, tc.chain, apis, nodes, nil, tc.limit)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var reply []byte
			var header, trailer metadata.MD
			err := client.Invoke(ctx, "/"+tc.method, request, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))
			require.Equal(t, tc.code, status.Code(err), "%v", err)
			md := metadata.Join(header, trailer)
			require.Equal(t, []string{tc.outcome}, md.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.NotEmpty(t, md.Get(common.TX_HASH_HEADER_NAME))
			// Give any erroneous resend time to arrive before checking all provider records.
			time.Sleep(100 * time.Millisecond)
			mu.Lock()
			for i, calls := range received {
				require.Equal(t, [][]byte{request}, calls, "provider %d received the original request once", i)
			}
			mu.Unlock()
			// A rate refusal intentionally holds every provider off, so the next read can fail;
			// even then it must carry no transaction outcome or hash.
			header, trailer = nil, nil
			_ = client.Invoke(ctx, "/test.v1.Query/Read", []byte{8, 1}, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))
			require.Empty(t, metadata.Join(header, trailer).Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Empty(t, metadata.Join(header, trailer).Get(common.TX_HASH_HEADER_NAME))
		})
	}
}

// A Cosmos BroadcastTx code 19 ("tx already in mempool", often a node that got the transaction by
// gossip) is an accepted write, but a refusal to the fan-out, so the broadcast waits for a sibling
// that takes the transaction (#769). The client gets that sibling's code 0 when one comes, else a
// code-19 copy, never a refusal beside it: OK, Router-Write-Outcome: accepted, and the request's
// headers naming the provider whose copy it gets, with no node-error flag.
func TestGRPCWriteCosmosAlreadyInMempoolIsAccepted(t *testing.T) {
	inMempool := []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 19}
	sequence := []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 32}
	taken := []byte{10, 4, 18, 2, 'A', 'B'}
	for _, tc := range []struct {
		name         string
		first, later []byte
		laterErr     error
		want         int // the node whose copy the client gets
	}{
		{name: "code 19 at once, code 0 later", first: inMempool, later: taken, want: 1},
		{name: "code 32 at once, code 19 later", first: sequence, later: inMempool, want: 1},
		{name: "code 19 at once, code 32 later", first: inMempool, later: sequence, want: 0},
		{name: "code 19 from both", first: inMempool, later: inMempool, want: 0},
		// Accepted beats a copy that may have run.
		{name: "code 19 at once, UNAVAILABLE later", first: inMempool, laterErr: status.Error(codes.Unavailable, "node is shutting down"), want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			var calls [2]atomic.Int64
			replies := [][]byte{tc.first, tc.later}
			nodes := make([]grpcReplyLostNode, 2)
			for i := range nodes {
				index := i
				addr := startStalledReflectionNodeAnswering(t, func(method string, body []byte) ([]byte, error) {
					calls[index].Add(1)
					if index == 1 {
						time.Sleep(300 * time.Millisecond)
						if tc.laterErr != nil {
							return nil, tc.laterErr
						}
					}
					return replies[index], nil
				})
				nodes[i] = grpcReplyLostNode{name: fmt.Sprintf("node-%d", i), addr: addr}
			}
			apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
			client := startGRPCRouterWithReceiveLimit(t, "COSMOSHUB", apis, nodes, nil, 0)
			read := captureRelayEnds(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var reply []byte
			var header, trailer metadata.MD
			err := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, []byte{10, 3, 1, 2, 3, 16, 2}, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))
			require.NoError(t, err)
			// relay_end names the copy the client got, under the status it got.
			var end struct {
				Status   int    `json:"status"`
				ServedBy string `json:"served_by"`
			}
			lines := read()
			require.NotEmpty(t, lines)
			require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &end))
			require.Equal(t, 200, end.Status)
			require.Equal(t, nodes[tc.want].name, end.ServedBy)
			require.Equal(t, replies[tc.want], reply)
			md := metadata.Join(header, trailer)
			require.Equal(t, []string{writeOutcomeAccepted}, md.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.NotEmpty(t, md.Get(common.TX_HASH_HEADER_NAME))
			require.Equal(t, []string{nodes[tc.want].name}, md.Get(common.PROVIDER_ADDRESS_HEADER_NAME))
			require.NotEmpty(t, md.Get(common.GUID_HEADER_NAME))
			require.Empty(t, md.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			require.EqualValues(t, 1, calls[0].Load())
			require.EqualValues(t, 1, calls[1].Load())
		})
	}
}

// A Cosmos code 19 beside a copy whose connection broke after the request went out. The broken copy
// may have run, so the relay's unclear-write check says unknown, but the code 19 shows the chain has
// the transaction, so the write is accepted. relay_end reads the reply the client got, status 200,
// never the router's unclear-write status.
func TestGRPCWriteCosmosAlreadyInMempoolBesideALostReplyIsAccepted(t *testing.T) {
	inMempool := []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 19}
	withFreshRelayHoldoff(t)
	var calls atomic.Int64
	inMempoolAddr := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
		calls.Add(1)
		return inMempool, nil
	})
	cutAddr, cut := startCuttingGRPCNode(t, replyLostCut{afterHeaders: true})
	nodes := []grpcReplyLostNode{{name: "node-in-mempool", addr: inMempoolAddr}, {name: "node-cut", addr: cutAddr}}
	apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
	client := startGRPCRouterWithReceiveLimit(t, "COSMOSHUB", apis, nodes, nil, 0)
	read := captureRelayEnds(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var reply []byte
	var header, trailer metadata.MD
	err := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, []byte{10, 3, 1, 2, 3, 16, 2}, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))
	require.NoError(t, err)
	require.Equal(t, inMempool, reply)
	md := metadata.Join(header, trailer)
	require.Equal(t, []string{writeOutcomeAccepted}, md.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.NotEmpty(t, md.Get(common.TX_HASH_HEADER_NAME))
	require.Equal(t, []string{"node-in-mempool"}, md.Get(common.PROVIDER_ADDRESS_HEADER_NAME))
	require.Empty(t, md.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
	var end struct {
		Status   int    `json:"status"`
		ServedBy string `json:"served_by"`
	}
	lines := read()
	require.NotEmpty(t, lines)
	require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &end))
	require.Equal(t, 200, end.Status, "the status the client got, not the unclear-write status")
	require.Equal(t, "node-in-mempool", end.ServedBy)
	require.EqualValues(t, 1, calls.Load())
	require.EqualValues(t, 1, cut.calls.Load())
}

// A copy's INVALID_ARGUMENT beside a copy that may have run: the client gets UNKNOWN with the hash
// and the outcome, never the node's INVALID_ARGUMENT, whichever copy answers first.
func TestGRPCWriteInvalidArgumentBesideAMayHaveRunCopyIsUnknown(t *testing.T) {
	for _, invalidFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "INVALID_ARGUMENT first", false: "UNAVAILABLE first"}[invalidFirst], func(t *testing.T) {
			withFreshRelayHoldoff(t)
			var calls [2]atomic.Int64
			answers := []error{status.Error(codes.InvalidArgument, "tx parse error"), status.Error(codes.Unavailable, "node is shutting down")}
			nodes := make([]grpcReplyLostNode, 2)
			for i := range nodes {
				index := i
				addr := startStalledReflectionNodeAnswering(t, func(method string, body []byte) ([]byte, error) {
					calls[index].Add(1)
					if (index == 0) != invalidFirst {
						time.Sleep(300 * time.Millisecond)
					}
					return nil, answers[index]
				})
				nodes[i] = grpcReplyLostNode{name: fmt.Sprintf("node-%d", i), addr: addr}
			}
			apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
			client := startGRPCRouterWithReceiveLimit(t, "COSMOSHUB", apis, nodes, nil, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var reply []byte
			var header, trailer metadata.MD
			err := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, []byte{10, 3, 1, 2, 3, 16, 2}, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))
			require.Equal(t, codes.Unknown, status.Code(err), "%v", err)
			require.Contains(t, status.Convert(err).Message(), "OUTCOME_UNKNOWN")
			md := metadata.Join(header, trailer)
			require.Equal(t, []string{writeOutcomeUnknown}, md.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.NotEmpty(t, md.Get(common.TX_HASH_HEADER_NAME))
			require.EqualValues(t, 1, calls[0].Load())
			require.EqualValues(t, 1, calls[1].Load())
		})
	}
}

// A read whose reply is over the receive limit is the node's answer, as grpc-go reports it: the
// client gets RESOURCE_EXHAUSTED with grpc-go's text, not the router's no-answer UNAVAILABLE. Only
// the three transaction methods read their replies with the transaction client.
func TestGRPCReadReplyOverReceiveLimitIsTheNodesAnswer(t *testing.T) {
	withFreshRelayHoldoff(t)
	big := append([]byte{10, 0}, bytes.Repeat([]byte{16, 0}, 2<<20)...)
	addr := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) { return big, nil })
	client := startGRPCRouterWithReceiveLimit(t, "GRPCTEST", `{"name":"test.v1.Query/Read","enabled":true,"compute_units":10}`, []grpcReplyLostNode{{name: "node-0", addr: addr}}, nil, 1<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var reply []byte
	err := client.Invoke(ctx, "/test.v1.Query/Read", []byte{8, 1}, &reply, grpc.ForceCodec(stalledReflectionCodec{}))
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.Contains(t, status.Convert(err).Message(), "grpc: received message larger than max")
}
