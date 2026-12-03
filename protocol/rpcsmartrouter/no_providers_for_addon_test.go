package rpcsmartrouter

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// "No Providers For Addon" is written once for a relay task that ends without a provider for its
// add-on, and never for a selection the consistency fallback goes on to serve (MAG-5973).
func TestNoProvidersForAddon_WrittenOnlyWhenTheFallbackCannotFollow(t *testing.T) {
	const line = "No Providers For Addon"

	// run drives one relay task: selections return each outcome in turn, a consistency
	// rejection first recording the provider the check passed over.
	run := func(t *testing.T, selection relaycore.Selection, outcomes ...string) (int, error) {
		t.Helper()
		var logs bytes.Buffer
		restore := utils.SetStdLogger(zerolog.New(&logs))
		defer restore()

		state := newConsistencyFallbackState()
		usedProviders := routersession.NewUsedProviders(nil)
		routerKey := routersession.NewRouterKey(nil)
		attempt := 0
		err := sendRelayTaskWithConsistencyFallback(context.Background(), selection, state, usedProviders,
			func() error {
				require.Less(t, attempt, len(outcomes), "an attempt the case did not plan")
				outcome := outcomes[attempt]
				attempt++
				switch outcome {
				case "stale":
					state.recordRejected(routersession.ConsumerSessionsMap{"lagging": &routersession.SessionInfo{}})
					usedProviders.AddUnwantedAddresses("lagging", routerKey)
					return routersession.ConsistencyPreValidationError
				case "no-addon-provider":
					return noProvidersForAddon(selection, state, routersession.PairingListEmptyError,
						utils.LogAttr("addon", "debug"))
				case "served":
					return nil
				}
				t.Fatalf("unknown outcome %q", outcome)
				return nil
			})
		require.Equal(t, len(outcomes), attempt, "every planned attempt runs")
		return strings.Count(logs.String(), line), err
	}

	t.Run("the fallback serves it: no line", func(t *testing.T) {
		lines, err := run(t, relaycore.Stateless, "stale", "no-addon-provider", "served")
		require.NoError(t, err)
		require.Zero(t, lines)
	})

	t.Run("the fallback finds no provider either: one line", func(t *testing.T) {
		lines, err := run(t, relaycore.Stateless, "stale", "no-addon-provider", "no-addon-provider")
		require.ErrorIs(t, err, routersession.PairingListEmptyError)
		require.Equal(t, 1, lines)
	})

	t.Run("nothing for the fallback to reopen: one line", func(t *testing.T) {
		lines, err := run(t, relaycore.Stateless, "no-addon-provider")
		require.ErrorIs(t, err, routersession.PairingListEmptyError)
		require.Equal(t, 1, lines)
	})

	t.Run("cross-validation runs no fallback: one line", func(t *testing.T) {
		var logs bytes.Buffer
		restore := utils.SetStdLogger(zerolog.New(&logs))
		defer restore()
		state := newConsistencyFallbackState()
		state.recordRejected(routersession.ConsumerSessionsMap{"lagging": &routersession.SessionInfo{}})
		err := noProvidersForAddon(relaycore.CrossValidation, state, routersession.PairingListEmptyError)
		require.ErrorIs(t, err, routersession.PairingListEmptyError)
		require.Equal(t, 1, strings.Count(logs.String(), line))
	})

	t.Run("the silent error reads as the written one", func(t *testing.T) {
		state := newConsistencyFallbackState()
		state.recordRejected(routersession.ConsumerSessionsMap{"lagging": &routersession.SessionInfo{}})
		silent := noProvidersForAddon(relaycore.Stateless, state, routersession.PairingListEmptyError, utils.LogAttr("addon", "debug"))
		written := noProvidersForAddon(relaycore.Stateless, nil, routersession.PairingListEmptyError, utils.LogAttr("addon", "debug"))
		require.Equal(t, written.Error(), silent.Error())
		require.True(t, errors.Is(silent, routersession.PairingListEmptyError))
	})
}
