package chainlib

import (
	"context"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// namedNodeRouter answers every SendNodeMsg with a fixed 200 body from a node url whose host holds a
// key-shaped label.
type namedNodeRouter struct{ url, body string }

func (r namedNodeRouter) SendNodeMsg(context.Context, ChainMessageForSend, []string) (*RelayReplyWrapper, common.NodeUrl, string, error) {
	return &RelayReplyWrapper{StatusCode: 200, RelayReply: &pairingtypes.RelayReply{Data: []byte(r.body)}}, common.NodeUrl{Url: r.url}, "ETH1", nil
}

func (r namedNodeRouter) ExtensionsSupported(string, []string) bool { return true }

// The head and block-hash fetches log a reply they cannot use (a rate limit, an error, a reply with
// no block) with the node named by its provider and its url's fingerprint, never by its host, in the
// line and in the error the line returns at debug level.
func TestChainFetcher_HeadAndHashLinesNameTheNodeByProviderAndFingerprint(t *testing.T) {
	label := "sk" + strings.Repeat("9e", 12)
	nodeURL := "https://" + label + ".rpc.vendor.example/v2/path"
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "ETH1")
	require.NoError(t, err)
	parser, err := NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	parser.SetSpec(spec)

	for reply, body := range map[string]string{
		"a rate limit": rateLimitBody,
		"an error":     `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`,
		"no block":     `{"jsonrpc":"2.0","id":1,"result":"not-a-block"}`,
	} {
		for name, fetch := range map[string]func(*ChainFetcher) error{
			"head": func(cf *ChainFetcher) error {
				_, err := cf.FetchLatestBlockNum(context.Background())
				return err
			},
			"block hash": func(cf *ChainFetcher) error {
				_, err := cf.FetchBlockHashByNum(context.Background(), 100)
				return err
			},
		} {
			t.Run(name+", "+reply, func(t *testing.T) {
				lines := &lockedLines{}
				utils.SetGlobalLoggingLevel("debug") // the attributes reach the error text at debug only
				restore := utils.SetStdLogger(zerolog.New(lines).Level(zerolog.TraceLevel))
				t.Cleanup(restore)
				cf := &ChainFetcher{
					endpoint:    &routersession.RPCProviderEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, Name: "node-a"},
					chainRouter: namedNodeRouter{url: nodeURL, body: body},
					chainParser: parser,
				}

				err := fetch(cf)
				require.Error(t, err)
				for _, text := range []string{lines.String(), err.Error()} {
					require.NotContains(t, text, label)
					require.NotContains(t, text, "vendor.example")
				}
				require.Contains(t, lines.String(), `"endpoint":"`+metrics.NodeLogName("node-a", nodeURL)+`"`)
			})
		}
	}
}
