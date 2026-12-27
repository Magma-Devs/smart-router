package routersession

import (
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/stretchr/testify/require"
)

// TestEndpointTipBlock_NotCurrentIsUnknown: a parked backup's stored block is from before its polls
// were skipped, so a relay it serves does not score it by that block (MAG-4275).
func TestEndpointTipBlock_NotCurrentIsUnknown(t *testing.T) {
	csm := CreateConsumerSessionManager()
	info := csm.RPCEndpoint()
	session := func(url string) *SingleConsumerSession {
		key := endpointtip.Key(info.ChainID, info.ApiInterface, url)
		endpointtip.Default().Set(key, endpointtip.Tip{Block: 1000, ObservedAt: time.Now(), Source: endpointtip.SourcePoll}, time.Minute)
		t.Cleanup(func() { endpointtip.Default().Remove(key) })
		return &SingleConsumerSession{Connection: &DirectRPCSessionConnection{Endpoint: &Endpoint{NetworkAddress: url}}}
	}
	parked, polled := session("http://parked.tip-not-current"), session("http://polled.tip-not-current")
	require.Equal(t, int64(1000), csm.endpointTipBlock(parked), "with no check installed every tip counts")
	csm.SetTipNotCurrent(func(url string) bool { return url == "http://parked.tip-not-current" })
	require.Zero(t, csm.endpointTipBlock(parked))
	require.Equal(t, int64(1000), csm.endpointTipBlock(polled))
}
