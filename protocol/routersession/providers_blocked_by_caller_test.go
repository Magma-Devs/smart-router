package routersession

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// blockedProviders is a request's router-providers-block list.
type blockedProviders []string

func (b blockedProviders) GetBlockedProviders() []string { return b }

// MAG-5255: a request's router-providers-block empties the pool by the caller's own doing only when it
// names every provider that could serve this request: its add-on and extensions decide which do, as
// GetSessions filters them, not every provider the router has.
func TestCallerBlockedEveryProvider_CountsTheProvidersOfTheRequestsRoute(t *testing.T) {
	withAddon := &ConsumerSessionsWithProvider{PublicAddress: "with-debug", Endpoints: []*Endpoint{{
		NetworkAddress: "https://with-debug.example", Enabled: true,
		Addons: map[string]struct{}{"debug": {}}, Extensions: map[string]struct{}{},
	}}}
	baseOnly := &ConsumerSessionsWithProvider{PublicAddress: "base-only", Endpoints: []*Endpoint{{
		NetworkAddress: "https://base-only.example", Enabled: true,
		Addons: map[string]struct{}{}, Extensions: map[string]struct{}{},
	}}}
	backup := &ConsumerSessionsWithProvider{PublicAddress: "backup", Endpoints: []*Endpoint{{
		NetworkAddress: "https://backup.example", Enabled: true,
		Addons: map[string]struct{}{}, Extensions: map[string]struct{}{},
	}}}
	csm := &ConsumerSessionManager{
		pairing:         map[string]*ConsumerSessionsWithProvider{"with-debug": withAddon, "base-only": baseOnly},
		backupProviders: map[string]*ConsumerSessionsWithProvider{"backup": backup},
	}
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		blocked blockedProviders
		addon   string
		want    bool
	}{
		{"the add-on's only provider, on an add-on request", blockedProviders{"with-debug"}, "debug", true},
		{"the add-on's only provider, on a base request", blockedProviders{"with-debug"}, "", false},
		{"every primary, the backup left", blockedProviders{"with-debug", "base-only"}, "", false},
		{"every provider, primaries and backup", blockedProviders{"with-debug", "base-only", "backup"}, "", true},
		{"no block list", nil, "", false},
		{"an add-on no provider serves", blockedProviders{"with-debug", "base-only", "backup"}, "trace", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := csm.callerBlockedEveryProvider(ctx, NewUsedProviders(tc.blocked), tc.addon, nil, nil)
			require.Equal(t, tc.want, got)
		})
	}
}

// The mark keeps the empty pool's error word for word, so the other interfaces, which put the error's
// text in their reply, read as before; errors.Is still finds the empty pool and the mark.
func TestProvidersBlockedByCaller_KeepsTheErrorsText(t *testing.T) {
	inner := fmt.Errorf("selection: %w", PairingListEmptyError)
	marked := error(&providersBlockedByCaller{err: inner})
	require.Equal(t, inner.Error(), marked.Error())
	require.ErrorIs(t, marked, PairingListEmptyError)
	require.ErrorIs(t, marked, ProvidersBlockedByCallerError)
	wrapped := fmt.Errorf("relay failed: %w", marked)
	require.ErrorIs(t, wrapped, ProvidersBlockedByCallerError)
	require.False(t, errors.Is(inner, ProvidersBlockedByCallerError))
}
