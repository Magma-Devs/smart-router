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
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// graphQLChainWithoutAListParser is newGatewayTestGraphQLParser's spec on FUELNETWORK, a GraphQL
// chain with no GraphQL list of its own, so the interface's default rows read its replies. The SUI
// test parser reads them through Sui's rows (MAG-4909).
func graphQLChainWithoutAListParser(t *testing.T) chainlib.ChainParser {
	t.Helper()
	chainParser, err := chainlib.NewGraphQLChainParser()
	require.NoError(t, err)
	chainParser.SetSpec(spectypes.Spec{
		Index:            "FUELNETWORK",
		Enabled:          true,
		AverageBlockTime: 1000,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGraphQL, Type: http.MethodPost},
			Apis: []*spectypes.Api{{
				Name:         "chainIdentifier",
				Enabled:      true,
				ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			}},
		}},
	})
	return chainParser
}

// sendGraphQLReadFromGoroutine is sendGatewayTestRequest for a goroutine other than the test's: it
// returns what fails instead of failing the test.
func sendGraphQLReadFromGoroutine(ctx context.Context, server *RPCSmartRouterServer, query string) error {
	body := []byte(query)
	chainMessage, err := server.chainParser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	if err != nil {
		return err
	}
	relayData := relayprotocol.NewRelayData(ctx, http.MethodPost, "", body, 0, spectypes.LATEST_BLOCK, spectypes.APIInterfaceGraphQL,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err = server.SendParsedRelay(callCtx, nil, chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4"))
	return err
}

const (
	graphQLReadInternalError = `{"data":null,"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`
	graphQLReadTimedOut      = `{"data":null,"errors":[{"message":"took too long","extensions":{"code":"REQUEST_TIMEOUT"}}]}`
	// suiCheckpointNotReached is Sui's INTERNAL_SERVER_ERROR with no number (Checkpoint.query): R5,
	// a provider that has not reached the checkpoint yet.
	suiCheckpointNotReached = `{"data":null,"errors":[{"message":"Checkpoint in the future","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`
)

// TestGraphQLRead_AFaultBurstBenchesNoneUnderEitherReading: a burst of reads sent at once, which every
// provider fails with a fault inside an errors list, counts toward --bench-after against neither
// provider. It holds under Sui's rows, where INTERNAL_SERVER_ERROR is R19, and under the default rows
// of a GraphQL chain with no list. On Sui, REQUEST_TIMEOUT is R20 (another provider, never a fault),
// so it is a default-rows case only.
func TestGraphQLRead_AFaultBurstBenchesNoneUnderEitherReading(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	benchAfter(t, threshold)

	internalError := refusalReply{http.StatusOK, graphQLReadInternalError}
	internalErrorUnder500 := refusalReply{http.StatusInternalServerError, graphQLReadInternalError}
	timedOut := refusalReply{http.StatusOK, graphQLReadTimedOut}
	for _, c := range []struct {
		name    string
		chainID string
		parser  func(*testing.T) chainlib.ChainParser
		fault   refusalReply
	}{
		{"Sui R19 inside a 200", "SUI", newGatewayTestGraphQLParser, internalError},
		{"Sui R19 under a 500", "SUI", newGatewayTestGraphQLParser, internalErrorUnder500},
		{"default rows, INTERNAL_SERVER_ERROR inside a 200", "FUELNETWORK", graphQLChainWithoutAListParser, internalError},
		{"default rows, INTERNAL_SERVER_ERROR under a 500", "FUELNETWORK", graphQLChainWithoutAListParser, internalErrorUnder500},
		{"default rows, REQUEST_TIMEOUT inside a 200", "FUELNETWORK", graphQLChainWithoutAListParser, timedOut},
	} {
		t.Run(c.name, func(t *testing.T) {
			server, endpoints := newReadFaultTestServerOn(t, c.chainID, c.parser(t), c.fault, c.fault)
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range threshold {
						_ = sendGraphQLReadFromGoroutine(context.Background(), server, gatewayTestQuery)
					}
				}()
			}
			wg.Wait()
			for i, endpoint := range endpoints {
				require.True(t, endpoint.IsEnabled(), "endpoint %d must stay in rotation", i)
				require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d must not be counted", i)
			}
		})
	}
}

// TestGraphQLRead_AFaultBesideAnAnswerCountsByTheChainsReading: a provider that fails a read another
// provider answers is counted, and benched at --bench-after, when the chain's reading of its reply is
// a fault. Sui's R19 is one; Sui's "Checkpoint in the future" is R5 (a provider behind), never
// counted, while a chain with no list reads the same reply as a fault by its code.
func TestGraphQLRead_AFaultBesideAnAnswerCountsByTheChainsReading(t *testing.T) {
	rand.InitRandomSeed()
	const threshold = 3
	benchAfter(t, threshold)

	for _, c := range []struct {
		name    string
		chainID string
		parser  func(*testing.T) chainlib.ChainParser
		fault   string
		counted bool
	}{
		{"Sui R19 is counted", "SUI", newGatewayTestGraphQLParser, graphQLReadInternalError, true},
		{"Sui R5 is not counted", "SUI", newGatewayTestGraphQLParser, suiCheckpointNotReached, false},
		{"the default rows count the same reply", "FUELNETWORK", graphQLChainWithoutAListParser, suiCheckpointNotReached, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			server, endpoints := newReadFaultTestServerOn(t, c.chainID, c.parser(t), refusalReply{http.StatusOK, c.fault}, refusalReply{http.StatusOK, gatewayPeerAnswer})
			for range 2 * threshold {
				result, err := sendGatewayTestRequest(t, context.Background(), server.chainParser, server, gatewayTestQuery)
				require.NoError(t, err)
				require.JSONEq(t, gatewayPeerAnswer, string(result.Reply.Data), "the caller gets the answer")
			}
			require.True(t, endpoints[1].IsEnabled())
			require.Zero(t, endpoints[1].ConnectionRefusals, "the provider that answered is not counted")
			if c.counted {
				require.False(t, endpoints[0].IsEnabled(), "the provider that failed a read another answered is benched")
				return
			}
			require.True(t, endpoints[0].IsEnabled(), "a provider behind is not benched")
			require.Zero(t, endpoints[0].ConnectionRefusals, "a provider behind is not counted")
		})
	}
}
