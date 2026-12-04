package chainlib

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	zerolog "github.com/rs/zerolog"
)

// The JSON-RPC listener's cost per request and per WebSocket frame at warn, the level the router's
// chart runs at, where the request and frame lines are dropped. The client is in the same process,
// so the figures hold both ends; what the listener's dropped lines build is the difference between
// two runs.
//
//	go test ./protocol/chainlib/ -run '^$' -bench JSONRPCListenerAtWarn -benchmem -count 5 -p 1
func BenchmarkJSONRPCListenerAtWarn(b *testing.B) {
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	utils.SetGlobalLoggingLevel("warn")
	utils.SetStdLogger(zerolog.New(io.Discard))
	b.Cleanup(func() { utils.SetGlobalLoggingLevel("debug"); restore() })
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	body := `{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x` + strings.Repeat("ab", 1000) + `"]}`
	reply := `{"jsonrpc":"2.0","id":1,"result":"0x` + strings.Repeat("cd", 1000) + `"}`
	relay := &benchRelaySender{reply: []byte(reply)}
	addr := serveForBench(b, relay)

	b.Run("http/body=2KB", func(b *testing.B) {
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			resp, err := client.Post("http://"+addr+"/", "application/json", strings.NewReader(body))
			if err != nil {
				b.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	})
	b.Run("websocket/frame=2KB", func(b *testing.B) {
		conn, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", nil)
		if err != nil {
			b.Fatal(err)
		}
		defer conn.Close()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(body)); err != nil {
				b.Fatal(err)
			}
			if _, _, err := conn.ReadMessage(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// serveForBench starts a JSON-RPC listener in front of relay and returns its address.
func serveForBench(b *testing.B, relay RelaySender) string {
	b.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	if err != nil {
		b.Fatal(err)
	}
	listener := NewJrpcChainListener(ctx, &routersession.RPCEndpoint{
		NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, HealthCheckPath: common.DEFAULT_HEALTH_PATH,
	}, relay, alwaysHealthyReporter{}, logger, nil, nil)
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if addr := listener.GetListeningAddress(); addr != "" {
			return addr
		}
	}
	b.Fatal("listener never reported a listening address")
	return ""
}

// benchRelaySender answers every relay and every WebSocket frame with reply, and records nothing.
type benchRelaySender struct {
	reply []byte
}

func (r *benchRelaySender) SendRelay(context.Context, string, string, string, string, string, *metrics.RelayMetrics, []pairingtypes.Metadata) (*common.RelayResult, error) {
	return r.result(), nil
}

func (r *benchRelaySender) ParseRelay(context.Context, string, string, string, string, string, []pairingtypes.Metadata) (ProtocolMessage, error) {
	return plainRelayMessage{}, nil
}

func (r *benchRelaySender) SendParsedRelay(context.Context, *metrics.RelayMetrics, ProtocolMessage) (*common.RelayResult, error) {
	return r.result(), nil
}

func (r *benchRelaySender) result() *common.RelayResult {
	return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: r.reply}, StatusCode: http.StatusOK}
}
