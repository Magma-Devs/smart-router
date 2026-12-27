package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

const (
	servedLagFamily      = "smartrouter_served_lag_blocks"
	servedLagBlockNumber = `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`
	servedLagLatestBlock = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["latest",false],"id":1}`
	servedLagBlock90     = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x5a",false],"id":1}`
	servedLagBatch       = `[{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}]`
)

func servedLagHeight(hex string) string {
	return `{"jsonrpc":"2.0","id":1,"result":"` + hex + `"}`
}

func servedLagBlock(hex string) string {
	return `{"jsonrpc":"2.0","id":1,"result":{"number":"` + hex + `","hash":"0x88e96d4537bea4d9c05d12549907b32561d3bf31f45aae734cdc119f13406cb6"}}`
}

// servedLagEvent is the fields of a relay_end line this file reads.
type servedLagEvent struct {
	ServedBy    string `json:"served_by"`
	ServedBlock *int64 `json:"served_block"`
}

// servedLagObservations sums a histogram's observations over series.
func servedLagObservations(series []*dto.Metric) (count uint64, sum float64) {
	for _, s := range series {
		count += s.GetHistogram().GetSampleCount()
		sum += s.GetHistogram().GetSampleSum()
	}
	return count, sum
}

// A provider's answer to a request for the chain's latest block is one observation of how far
// behind the router's head it was, under the provider's name, and relay_end carries its block.
// Nothing else is: a block the request named, a read that names no block, a batch.
func TestServedLag_PerLatestBlockRequest(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	const head = 100

	for _, tc := range []struct {
		name     string
		body     string
		reply    string
		observed bool
		block    int64 // served_block; 0 when relay_end carries none
		lag      float64
	}{
		{name: "the block number, behind the head", body: servedLagBlockNumber, reply: servedLagHeight("0x5a"), observed: true, block: 90, lag: 10},
		{name: "the block number, at the head", body: servedLagBlockNumber, reply: servedLagHeight("0x64"), observed: true, block: 100, lag: 0},
		{name: "the block number, ahead of the head", body: servedLagBlockNumber, reply: servedLagHeight("0x6e"), observed: true, block: 110, lag: 0},
		{name: "the latest block, behind the head", body: servedLagLatestBlock, reply: servedLagBlock("0x5f"), observed: true, block: 95, lag: 5},
		{name: "a block the request names", body: servedLagBlock90, reply: servedLagBlock("0x5a")},
		{name: "a read that names no block", body: relayEndRead, reply: relayEndBalance},
		{name: "a batch", body: servedLagBatch, reply: "[" + servedLagHeight("0x5a") + "]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, relayEndNode{"node-a", relayEndReply(200, tc.reply, 0)})
			server.chainState = seedChainTip(head)
			series := metricsOf(server)
			guid := relayEndCaseGUID("served lag " + tc.name)
			_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", tc.body)
			require.NoError(t, err)

			var event servedLagEvent
			require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, read(), guid)), &event))
			require.Equal(t, "node-a", event.ServedBy, "premise: the provider answered")

			if !tc.observed {
				require.Nil(t, event.ServedBlock)
				require.Empty(t, series(t, servedLagFamily, nil))
				return
			}
			require.NotNil(t, event.ServedBlock)
			require.Equal(t, tc.block, *event.ServedBlock)
			observed := series(t, servedLagFamily, map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "endpoint_id": "node-a"})
			require.Len(t, observed, 1)
			require.Len(t, series(t, servedLagFamily, nil), 1, "the provider's series is the only one")
			count, sum := servedLagObservations(observed)
			require.EqualValues(t, 1, count, "one request is one observation")
			require.InDelta(t, tc.lag, sum, 0)
		})
	}
}

// A cross-validated request asks three providers and hands the client one reply: that reply is the
// one observation, whatever the other two said.
func TestServedLag_OnlyTheReplyTheClientGot(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	read := captureRelayEnds(t)
	nodes := []relayEndNode{
		{"node-a", relayEndReply(200, servedLagHeight("0x5a"), 0)},
		{"node-b", relayEndReply(200, servedLagHeight("0x5a"), 0)},
		{"node-c", relayEndReply(200, servedLagHeight("0x5a"), 0)},
	}
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, nodes...)
	server.chainState = seedChainTip(100)
	series := metricsOf(server)
	const guid = 9310
	result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", servedLagBlockNumber, relayEndCrossValidate(3, 2)...)
	require.NoError(t, err)

	var event servedLagEvent
	require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, read(), guid)), &event))
	require.NotNil(t, event.ServedBlock)
	require.EqualValues(t, 90, *event.ServedBlock)

	all := series(t, servedLagFamily, nil)
	count, sum := servedLagObservations(all)
	require.EqualValues(t, 1, count, "three replies, one served")
	require.InDelta(t, 10, sum, 0)
	require.Len(t, series(t, servedLagFamily, map[string]string{"endpoint_id": result.GetProvider()}), 1, "under the provider whose reply was served")
}

// With no fresh head there is nothing to measure the reply against: relay_end still says which
// block the reply was at, and the histogram takes no observation.
func TestServedLag_NoHeadNoObservation(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	read := captureRelayEnds(t)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, relayEndNode{"node-a", relayEndReply(200, servedLagHeight("0x5a"), 0)})
	series := metricsOf(server)
	const guid = 9311
	_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", servedLagBlockNumber)
	require.NoError(t, err)

	var event servedLagEvent
	require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, read(), guid)), &event))
	require.NotNil(t, event.ServedBlock)
	require.EqualValues(t, 90, *event.ServedBlock)
	require.Empty(t, series(t, servedLagFamily, nil))
}

// A reply the cache served names no provider's head, whatever the result carries.
func TestServedLag_CacheHitIsNotAProvidersAnswer(t *testing.T) {
	reply := &pairingtypes.RelayReply{Data: []byte(servedLagHeight("0x5a")), LatestBlock: 90}
	fromProvider := relayEndUnit(t, relayEndInput{result: &common.RelayResult{
		Reply: reply, TipBlock: 90, ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"},
	}})
	require.EqualValues(t, 90, fromProvider.servedBlock, "premise: a provider's reply carries its block")

	fromCache := relayEndUnit(t, relayEndInput{result: &common.RelayResult{
		Reply: reply, TipBlock: 90, CacheLookup: common.CacheLookupReport{ServedTier: common.CacheTierPrimary},
	}})
	require.Equal(t, relayEndCachedUpstream, fromCache.servedBy)
	require.Zero(t, fromCache.servedBlock)
}

// A Solana reply's slot follows the commitment its client asked for, so it says nothing of how far
// behind the provider is: the event carries no block for it.
func TestServedLag_SolanaIsNotMeasured(t *testing.T) {
	result := &common.RelayResult{
		Reply:    &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":90},"value":1}}`)},
		TipBlock: 90, ProviderInfo: common.ProviderInfo{ProviderAddress: "node-a"},
	}
	for chain, want := range map[string]int64{"ETH1": 90, "SOLANA": 0, "SOLANAT": 0} {
		server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: chain, ApiInterface: spectypes.APIInterfaceJsonRPC}}
		end := server.buildRelayEnd(utils.WithUniqueIdentifier(context.Background(), 1), relayEndInput{result: result})
		require.Equal(t, "node-a", end.servedBy, chain)
		require.Equal(t, want, end.servedBlock, chain)
	}
}

// The harvest hands back the block a reply reported even when the tip stores take nothing from it:
// here no tracker follows the endpoint, so the store refuses the observation.
func TestServedLag_HarvestReturnsTheBlockTheStoresRefuse(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth, relayEndNode{"node-a", nil})
	reply := &pairingtypes.RelayReply{Data: []byte(servedLagHeight("0x5a")), LatestBlock: 90}

	latest := ethProtocolMessage(t, eth, servedLagBlockNumber, 0)
	require.EqualValues(t, 90, server.harvestAndUpdateTipFromRelay(nil, latest, reply, 0, "node-a"))

	historical := ethProtocolMessage(t, eth, servedLagBlock90, 0)
	require.Zero(t, server.harvestAndUpdateTipFromRelay(nil, historical, reply, 0, "node-a"))
}
