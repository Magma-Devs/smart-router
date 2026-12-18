package rpcsmartrouter

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// TestProviderWait drives the count with the times of each attempt, in milliseconds from the request's
// start, and reads what it adds up to.
func TestProviderWait(t *testing.T) {
	start := time.Now()
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }

	for _, tc := range []struct {
		name  string
		drive func(w *providerWait)
		want  int
	}{
		{"no attempt", func(w *providerWait) { w.stop(at(50)) }, 0},
		{"one attempt", func(w *providerWait) { w.begin(at(5)); w.end(at(45)); w.stop(at(50)) }, 40},
		{"a retry after a pause, which is the router's", func(w *providerWait) {
			w.begin(at(0))
			w.end(at(10))
			w.begin(at(30))
			w.end(at(50))
			w.stop(at(60))
		}, 30},
		{"a hedge that wins while the first attempt is out", func(w *providerWait) {
			w.begin(at(0))
			w.begin(at(20))
			w.end(at(50)) // the hedge
			w.stop(at(52))
			w.end(at(90)) // the loser, after the reply
		}, 52},
		{"a round of three, one answering after the reply", func(w *providerWait) {
			w.begin(at(0))
			w.begin(at(1))
			w.begin(at(2))
			w.end(at(30))
			w.end(at(40))
			w.stop(at(41))
			w.end(at(400))
		}, 41},
		{"an attempt that starts after the reply", func(w *providerWait) {
			w.begin(at(0))
			w.end(at(10))
			w.stop(at(12))
			w.begin(at(20))
			w.end(at(30))
		}, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wait := &providerWait{}
			tc.drive(wait)
			require.Equal(t, time.Duration(tc.want)*time.Millisecond, wait.stop(at(1000)), "a second stop changes nothing")
		})
	}

	t.Run("nil counts nothing", func(t *testing.T) {
		var none *providerWait
		none.begin(start)
		none.end(start)
		require.Zero(t, none.stop(start))
	})
}

// An attempt ends on its own goroutine while the request's reads the count. Run with -race.
func TestProviderWait_AttemptsEndWhileTheRequestDoes(t *testing.T) {
	wait := &providerWait{}
	var attempts sync.WaitGroup
	for range 16 {
		attempts.Go(func() {
			for range 200 {
				wait.begin(time.Now())
				wait.end(time.Now())
			}
		})
	}
	total := wait.stop(time.Now())
	attempts.Wait()
	require.Equal(t, total, wait.stop(time.Now()))
}

// Every sender's exchange with its provider starts and ends on the request's count. An exchange left
// open would read what the router does with the reply, and a pause before a retry, as the provider's.
func TestProviderWait_EverySenderEndsItsExchange(t *testing.T) {
	graphQL := broadcastRefusalPath{apiInterface: spectypes.APIInterfaceGraphQL}
	for _, tc := range []struct {
		name    string
		path    broadcastRefusalPath
		message func(t *testing.T) chainlib.ChainMessage
		reply   []byte
	}{
		{name: "Tendermint RPC, as JSON-RPC", path: tendermintBroadcast(tmSyncRequest), reply: []byte(tmSyncAccepted)},
		{name: "REST", path: tronBroadcast("/wallet/broadcasttransaction", tronTxRequest), reply: []byte(tronTxAccepted)},
		{name: "gRPC", path: grpcBroadcast(), reply: grpcBroadcastAccepted},
		{name: "GraphQL", path: graphQL, reply: []byte(`{"data":{"chainIdentifier":"35834a8a"}}`), message: func(t *testing.T) chainlib.ChainMessage {
			message, err := newGatewayTestGraphQLParser(t).ParseMsg("", []byte(`{"query":"{ chainIdentifier }"}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			return message
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const providerTakes = 50 * time.Millisecond
			path := tc.path
			message := path.chainMessage
			if tc.message != nil {
				message = tc.message
				path.body = []byte(`{"query":"{ chainIdentifier }"}`)
			}
			url := path.upstreamAnswering(t, func(context.Context) []byte { time.Sleep(providerTakes); return tc.reply })
			conn, err := routersession.NewDirectRPCConnection(t.Context(), url, 5, "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			sender := &DirectRPCRelaySender{directConnection: conn, endpointName: "node-a", chainFamily: common.ChainFamily(-1)}

			ctx, wait := withProviderWait(t.Context())
			result, err := sender.SendDirectRelay(ctx, message(t), 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, tc.reply, result.Reply.Data)
			require.Zero(t, wait.inFlight)
			require.GreaterOrEqual(t, wait.total, providerTakes)
		})
	}
}
