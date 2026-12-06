package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// The catalog's provider_reverified row is the lines the re-verifier writes: a provider kept under
// the demote threshold, then demoted, then recovered, and a provider rebuilt when its admitted
// services change, each line at a level the row names and with the row's fields in their order,
// every field it marks always among them (telemetrycatalog.MatchLine). Those are the four calls
// that write the event.
func TestProviderReverifiedCatalog_MatchesTheLinesWritten(t *testing.T) {
	event, err := ProviderReverifiedCatalogEvent()
	require.NoError(t, err)
	require.Equal(t, routersession.EventProviderReverified.Name, event.Name)

	failing := true
	inputs := &chainReverifyInputs{
		rpcEndpoint:                &routersession.RPCEndpoint{ChainID: "TEST", ApiInterface: "rest"},
		convertProvidersToSessions: fakeConvert,
		configuredStatic:           []*routersession.RPCStaticProviderEndpoint{makeProvider("A"), makeProvider("B")},
		validateFn: func(_ context.Context, p *routersession.RPCStaticProviderEndpoint) error {
			if failing && p.Name == "B" {
				return errors.New("mock outage")
			}
			return nil
		},
	}
	cycle := func(epoch uint64, present ...string) {
		fresh := map[uint64]*routersession.ConsumerSessionsWithProvider{}
		for i, name := range present {
			fresh[uint64(i)] = makeSession(name)
		}
		probeAndApplyReverification(context.Background(), inputs, fresh, reverifyTierStatic, epoch)
	}

	captured := captureLogs(t)
	cycle(1, "A", "B") // B kept
	cycle(2, "A", "B") // B demoted
	failing = false
	cycle(3, "A") // B recovered
	// A passes a pass that admits it for other services than the last one did: rebuilt.
	inputs.recordAdmission = func(*routersession.RPCStaticProviderEndpoint, chainlib.ProviderAdmission) bool { return true }
	applyReverification(inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession("A")}, reverifyTierStatic, 4,
		[]reverifyProbe{{provider: inputs.configuredStatic[0], validated: true, started: time.Now()}})

	var outcomes []string
	for _, line := range captured.all() {
		var head struct {
			Event   string `json:"event"`
			Outcome string `json:"outcome"`
		}
		if json.Unmarshal([]byte(line), &head) != nil || head.Event != event.Name {
			continue
		}
		require.NoError(t, telemetrycatalog.MatchLine(event, []byte(line)), line)
		outcomes = append(outcomes, head.Outcome)
	}
	require.Equal(t, []string{reverifyOutcomeKept, reverifyOutcomeDemoted, reverifyOutcomeRecovered, reverifyOutcomeRebuilt}, outcomes)
}
