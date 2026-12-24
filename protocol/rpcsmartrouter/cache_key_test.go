package rpcsmartrouter

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// cacheKeyOf for each kind of request. The hash is the message's own; the block is the one the
// request names, the constant block of a request keyed by what it names, or, for the newest block,
// the tip the request was parsed at and else the tip known now.
func TestCacheKeyOf(t *testing.T) {
	parser := ethJsonRPCParser(t)
	const parsedAt = decisionTip - 10
	receipt := ethRequest("eth_getTransactionReceipt", `["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`)
	balance := func(block string) string {
		return ethRequest("eth_getBalance", `["`+decisionAddress+`","`+block+`"]`)
	}
	for _, tc := range []struct {
		name        string
		body        string
		seenBlock   int64
		noTip       bool
		noRelayData bool
		block       int64
		identity    bool
	}{
		{name: "a numbered block", body: balance("0x64"), seenBlock: parsedAt, block: 100},
		{name: "a numbered block, no tip known", body: balance("0x64"), noTip: true, block: 100},
		{name: "the newest block, parsed at a tip", body: balance("latest"), seenBlock: parsedAt, block: parsedAt},
		{name: "the newest block, parsed at a tip the router no longer holds", body: balance("latest"), seenBlock: parsedAt, noTip: true, block: parsedAt},
		{name: "the newest block, parsed before a tip was known", body: balance("latest"), block: decisionTip},
		{name: "the newest block, no tip then or now", body: balance("latest"), noTip: true, block: 0},
		{name: "the newest block, by naming none", body: ethRequest("eth_blockNumber", `[]`), seenBlock: parsedAt, block: parsedAt},
		{name: "the newest block, without relay data", body: balance("latest"), seenBlock: parsedAt, noRelayData: true, block: decisionTip},
		{name: "a receipt", body: receipt, seenBlock: parsedAt, block: identityKeyBlock, identity: true},
		{name: "a receipt, no tip known", body: receipt, noTip: true, block: identityKeyBlock, identity: true},
		{name: "the earliest tag", body: balance("earliest"), seenBlock: parsedAt, block: -3},
		{name: "the finalized tag", body: balance("finalized"), seenBlock: parsedAt, block: -6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := ethDecisionServer(parser)
			if tc.noTip {
				server.chainState = nil
			}
			msg := ethProtocolMessage(t, parser, tc.body, tc.seenBlock)
			relayData := msg.RelayPrivateData()
			if tc.noRelayData {
				relayData = nil
			}

			key, err := server.cacheKeyOf(msg, relayData)
			require.NoError(t, err)

			hash, formatter, err := msg.HashCacheRequest("ETH1")
			require.NoError(t, err)
			require.Equal(t, hash, key.hash)
			require.Equal(t, tc.block, key.block)
			require.Equal(t, tc.identity, key.identity)
			stored := []byte(`{"jsonrpc":"2.0","id":77,"result":"0x10"}`)
			require.Equal(t, string(formatter(append([]byte{}, stored...))), string(key.formatter(append([]byte{}, stored...))), "the message's own formatter")
		})
	}
}

// A request whose hash fails has no key.
func TestCacheKeyOf_AHashThatFails(t *testing.T) {
	parser := ethJsonRPCParser(t)
	failure := errors.New("no hash")
	msg := messageOverride{ProtocolMessage: ethProtocolMessage(t, parser, ethRequest("eth_getBalance", `["`+decisionAddress+`","latest"]`), decisionTip), hashErr: failure}

	key, err := ethDecisionServer(parser).cacheKeyOf(msg, msg.RelayPrivateData())

	require.ErrorIs(t, err, failure)
	require.Equal(t, cacheKey{}, key)
}

// The write files an answer under cacheKeyOf's key for the message and the relay data it is handed,
// whatever the router's tip is by then, and a backfill replaces only the block.
func TestCacheKeyOf_IsTheKeyTheWriteFilesUnder(t *testing.T) {
	parser := ethJsonRPCParser(t)
	const parsedAt = decisionTip - 10
	receipt := ethRequest("eth_getTransactionReceipt", `["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`)
	foundAt := parsedAt - 5
	for _, tc := range []struct {
		name     string
		body     string
		reply    string
		resolved *int64
		block    int64
	}{
		{"a numbered block", ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`), decisionBalance, nil, 100},
		{"the newest block", ethRequest("eth_getBalance", `["`+decisionAddress+`","latest"]`), decisionBalance, nil, parsedAt},
		{"a receipt", receipt, decisionReceipt, nil, identityKeyBlock},
		{"the newest block, a backfill", ethRequest("eth_getBalance", `["`+decisionAddress+`","latest"]`), decisionBalance, &foundAt, foundAt},
		{"a receipt, a backfill", receipt, decisionReceipt, &foundAt, identityKeyBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := ethDecisionServer(parser)
			msg := ethProtocolMessage(t, parser, tc.body, parsedAt)
			key, err := server.cacheKeyOf(msg, msg.RelayPrivateData())
			require.NoError(t, err)
			reply := &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(tc.reply)}, StatusCode: 200}

			write, skip := server.decideCacheWrite(context.Background(), msg, reply, tc.resolved, 0)

			require.Empty(t, skip)
			require.Equal(t, key.hash, write.set.RequestHash)
			require.Equal(t, tc.block, write.set.RequestedBlock)
			if tc.resolved == nil {
				require.Equal(t, key.block, write.set.RequestedBlock)
			}
		})
	}
}
