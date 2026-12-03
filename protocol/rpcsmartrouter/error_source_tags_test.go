package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// requireCountedAs asserts that errors were counted, and every one with source on jsonrpc: none of
// the router's own traffic may land in the SLA's source=~"client|" (MAG-5598).
func requireCountedAs(t *testing.T, counted []countedError, source common.ErrorSource) {
	t.Helper()
	require.NotEmpty(t, counted, "premise: the failing upstream's errors are counted")
	for _, c := range counted {
		require.Equal(t, source, c.source, "%+v", c)
		require.Equal(t, spectypes.APIInterfaceJsonRPC, c.apiInterface, "%+v", c)
	}
}

// The relays monitor's crafted relays are the router's own. The ones until its first healthy
// verdict count their errors as boot; the later ones as probe (MAG-5598). A node's error answer
// and a refused connection both take the source the relay's ctx carries.
func TestSendCraftedRelaysCountTheirErrorsAsBootThenProbe(t *testing.T) {
	errorAnswer := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`))
	}
	for _, tc := range []struct {
		name    string
		initial bool
		refused bool
		want    common.ErrorSource
	}{
		{name: "boot, an error answer", initial: true, want: common.ErrorSourceBoot},
		{name: "probe, an error answer", want: common.ErrorSourceProbe},
		{name: "boot, a refused connection", initial: true, refused: true, want: common.ErrorSourceBoot},
		{name: "probe, a refused connection", refused: true, want: common.ErrorSourceProbe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fleet := newHealthRelayFleetServing(t, nil, errorAnswer)
			if tc.refused {
				fleet.stopUpstream()
			}
			counted := captureCountedErrors(t)
			_, _ = fleet.server.sendCraftedRelays(1, tc.initial)
			requireCountedAs(t, counted(), tc.want)
		})
	}
}

// A provider verified again counts its verification errors as reverify on each pass that verifies
// again: the epoch pass, the retry of a paired provider, and the retry of a provider out of the
// pairing (MAG-5598). Its url answers 401, which the verification counts as a node error.
func TestReverificationCountsItsErrorsAsReverify(t *testing.T) {
	setup := func(t *testing.T) (*pairedRetryRig, *routersession.RPCStaticProviderEndpoint) {
		t.Helper()
		up := newFakeUpstreams(t)
		const path = "/rv/a/node"
		up.become(path, upArchive)
		provider := staticProvider("ETH1", common.NodeUrl{Url: up.httpURL(path)})
		rig := newPairedRetryRig(t, provider)
		up.become(path, upDead)
		return rig, provider
	}
	t.Run("the epoch pass", func(t *testing.T) {
		rig, _ := setup(t)
		counted := captureCountedErrors(t)
		rig.rpsr.verifyAndUpdateEpochForTest(context.Background(), rig.rpsr.epochTimer.GetCurrentEpoch())
		requireCountedAs(t, counted(), common.ErrorSourceReverify)
	})
	t.Run("a retry of a paired provider", func(t *testing.T) {
		rig, provider := setup(t)
		counted := captureCountedErrors(t)
		rig.retryOnly(provider, chainlib.CheckID{Name: "chain-id"})
		requireCountedAs(t, counted(), common.ErrorSourceReverify)
	})
	t.Run("a retry of a provider out of the pairing", func(t *testing.T) {
		rig, provider := setup(t)
		counted := captureCountedErrors(t)
		rig.rpsr.retryOutOfPairing(context.Background(), rig.chainKey, rig.inputs.chainParser, rig.endpoint,
			fakeConvertSessions(0), []*routersession.RPCStaticProviderEndpoint{provider}, nil, nil, false)
		requireCountedAs(t, counted(), common.ErrorSourceReverify)
	})
}
