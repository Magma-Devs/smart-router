package routersession

import (
	"context"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-2786 at the selection layer: GetSessionsOptions.RequiredBlock keeps a request off every
// provider, primary or backup, that the optimizer knows to be below the block, and leaves one it has
// never observed eligible.

const (
	// requiredBlock is the block the requests below require. A provider "behind" is one block short.
	requiredBlock = servicedBlockNumber
	behindBlock   = requiredBlock - 1
)

// knownProvider is a provider and the block the optimizer has observed of it, 0 for never.
type knownProvider struct {
	address string
	block   int64
}

func requiredBlockCSM(t *testing.T, primaries, backups []knownProvider) *ConsumerSessionManager {
	t.Helper()
	csm := CreateConsumerSessionManager()
	pool := func(providers []knownProvider) map[uint64]*ConsumerSessionsWithProvider {
		if len(providers) == 0 {
			return nil
		}
		built := make(map[uint64]*ConsumerSessionsWithProvider, len(providers))
		for i, provider := range providers {
			built[uint64(i)] = mkBlockListProvider(provider.address)
		}
		return built
	}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, pool(primaries), pool(backups)))
	for _, provider := range append(append([]knownProvider{}, primaries...), backups...) {
		if provider.block > 0 {
			csm.providerOptimizer.AppendSyncData(provider.address, uint64(provider.block), provideroptimizer.SyncReference{})
		}
	}
	return csm
}

func requiredBlockSessions(csm *ConsumerSessionManager, wanted int, opts GetSessionsOptions) (ConsumerSessionsMap, error) {
	return csm.GetSessions(context.Background(), wanted, cuForFirstRequest, NewUsedProviders(nil), requiredBlock, "", nil, common.NO_STATE, 0, "", "", opts)
}

func TestGetSessions_RequiredBlockSetsAsideProvidersBelowIt(t *testing.T) {
	primaries := []knownProvider{{"behind", behindBlock}, {"holds", requiredBlock}, {"never-observed", 0}}

	t.Run("a primary below the block is set aside, an unobserved one is not", func(t *testing.T) {
		sessions, err := requiredBlockSessions(requiredBlockCSM(t, primaries, nil), len(primaries), GetSessionsOptions{RequiredBlock: requiredBlock})
		require.NoError(t, err)
		require.Len(t, sessions, 2)
		require.Contains(t, sessions, "holds")
		require.Contains(t, sessions, "never-observed")
	})

	t.Run("control: without a required block the request block alone sets nothing aside", func(t *testing.T) {
		sessions, err := requiredBlockSessions(requiredBlockCSM(t, primaries, nil), len(primaries), GetSessionsOptions{})
		require.NoError(t, err)
		require.Contains(t, sessions, "behind")
	})

	t.Run("a backup below the block is set aside too", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"behind", behindBlock}}, []knownProvider{{"backup-behind", behindBlock}, {"backup-holds", requiredBlock}})
		sessions, err := requiredBlockSessions(csm, 1, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.NoError(t, err)
		require.Len(t, sessions, 1)
		require.Contains(t, sessions, "backup-holds")
	})

	t.Run("nothing holds the block: selection runs out rather than settle", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"behind-1", behindBlock}, {"behind-2", behindBlock}}, nil)
		sessions, err := requiredBlockSessions(csm, 2, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.ErrorIs(t, err, PairingListEmptyError)
		require.Empty(t, sessions)
	})
}

// The backup tier sets aside for itself too. Within a request the primary pass has already set aside
// every backup below the block, but the backup pass starts by forgetting every provider set aside when
// the pairing's epoch has moved on since the request began, so it must set them aside again. One
// backup, below the block, and a request whose set-aside list dates from the previous epoch: the
// backup tier must refuse the request, not hand that backup out.
func TestBackupTier_RequiredBlockSetsAsideAgainAfterItsEpochReset(t *testing.T) {
	csm := requiredBlockCSM(t, []knownProvider{{"behind", behindBlock}}, []knownProvider{{"backup-behind", behindBlock}})
	ignored := &ignoredProviders{
		providers:          map[string]struct{}{},
		triedByThisRequest: map[string]struct{}{},
		currentEpoch:       csm.atomicReadCurrentEpoch() - 1,
		requiredBlock:      requiredBlock,
	}
	sessions, err := csm.getValidConsumerSessionsWithProviderFromBackupProviderList(context.Background(), 1, ignored, cuForFirstRequest, requiredBlock, "", nil, nil, 0, NewUsedProviders(nil))
	require.Error(t, err, "a backup below the block was handed out after the epoch reset")
	require.Empty(t, sessions)
	require.Contains(t, ignored.providers, "backup-behind")
}

// A provider set aside for height goes on the request's record only when height is why it was not
// asked: one of its urls can take the request. That record is what keeps "No Providers For Addon"
// from being written when the add-on's providers exist and are only behind (MAG-5843), so a provider
// with no url for the request must stay off it, or a router with no provider for the add-on would
// go quiet. One url must pass the whole rule selection applies (servesRequest): add-on, every
// extension, method list and internal path.
func TestGetSessions_RequiredBlockRecordsOnlyProvidersWithAURLForTheRequest(t *testing.T) {
	const (
		addon     = "debug"
		extension = "archive"
		method    = "debug_traceBlockByNumber"
	)
	set := func(names ...string) map[string]struct{} {
		built := make(map[string]struct{}, len(names))
		for _, name := range names {
			built[name] = struct{}{}
		}
		return built
	}
	// url is one url of a provider: what it serves, the methods it is restricted to, and its path.
	type url struct {
		addons, extensions, methods []string
		path                        string
	}
	debugURL := url{addons: []string{addon}}
	provider := func(address string, urls ...url) *ConsumerSessionsWithProvider {
		built := mkBlockListProvider(address)
		built.Endpoints = nil
		for _, u := range urls {
			built.Endpoints = append(built.Endpoints, &Endpoint{
				NetworkAddress: grpcListener, Enabled: true, Connections: []*EndpointConnection{},
				Addons: set(u.addons...), Extensions: set(u.extensions...), InternalPath: u.path,
			})
			if len(u.methods) > 0 {
				built.Endpoints[len(built.Endpoints)-1].Methods = set(u.methods...)
			}
		}
		return built
	}
	// known is a provider and the block the optimizer has observed of it.
	type known struct {
		provider *ConsumerSessionsWithProvider
		block    int64
	}
	build := func(t *testing.T, primaries, backups []known) *ConsumerSessionManager {
		t.Helper()
		csm := CreateConsumerSessionManager()
		pool := func(providers []known) map[uint64]*ConsumerSessionsWithProvider {
			if len(providers) == 0 {
				return nil
			}
			built := make(map[uint64]*ConsumerSessionsWithProvider, len(providers))
			for i, k := range providers {
				built[uint64(i)] = k.provider
			}
			return built
		}
		require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, pool(primaries), pool(backups)))
		for _, k := range append(append([]known{}, primaries...), backups...) {
			csm.providerOptimizer.AppendSyncData(k.provider.PublicAddress, uint64(k.block), provideroptimizer.SyncReference{})
		}
		return csm
	}
	// request is what one selection asks for, the add-on always.
	type request struct {
		extensions []string
		method     string
		path       *string
	}
	getSessions := func(csm *ConsumerSessionManager, used *UsedProviders, req request) error {
		extensions := []*spectypes.Extension{}
		for _, name := range req.extensions {
			extensions = append(extensions, &spectypes.Extension{Name: name})
		}
		_, err := csm.GetSessions(context.Background(), 2, cuForFirstRequest, used, requiredBlock, addon, extensions, common.NO_STATE, 0, "", "",
			GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true, IncludeBackups: true, Method: req.method, InternalPath: req.path})
		return err
	}
	reasons := func(used *UsedProviders) map[string]SkipReason {
		got := map[string]SkipReason{}
		for _, skip := range used.ConsistencySkips() {
			got[skip.Provider] = skip.Reason
		}
		return got
	}
	height := map[string]SkipReason{"debug-1": SkipBelowRequestedBlock, "debug-2": SkipBelowRequestedBlock}
	v1 := "/v1"

	t.Run("the add-on's providers are below the block: they are on the record, the base-only one is not", func(t *testing.T) {
		csm := build(t, []known{{provider("debug-1", debugURL), behindBlock}, {provider("debug-2", debugURL), behindBlock}, {provider("base-behind", url{}), behindBlock}}, nil)
		used := NewUsedProviders(nil)
		require.ErrorIs(t, getSessions(csm, used, request{}), PairingListEmptyError)
		require.Equal(t, height, reasons(used))
		for _, skip := range used.ConsistencySkips() {
			require.Zero(t, skip.Lag, "a height skip has no lag")
			require.Zero(t, skip.Threshold, "a height skip has no threshold")
			require.Zero(t, skip.Batch, "set aside before the first batch")
		}

		require.ErrorIs(t, getSessions(csm, used, request{}), PairingListEmptyError)
		require.Len(t, used.ConsistencySkips(), 2, "a second selection sets the same providers aside again; each is recorded once")
	})

	t.Run("no provider serves the add-on: nothing goes on the record", func(t *testing.T) {
		csm := build(t, []known{{provider("base-behind", url{}), behindBlock}, {provider("base-holds", url{}), requiredBlock}}, nil)
		used := NewUsedProviders(nil)
		require.ErrorIs(t, getSessions(csm, used, request{}), PairingListEmptyError)
		require.Empty(t, used.ConsistencySkips())
	})

	t.Run("control: the add-on's providers hold the block, nothing is set aside", func(t *testing.T) {
		csm := build(t, []known{{provider("debug-1", debugURL), requiredBlock}, {provider("debug-2", debugURL), requiredBlock}}, nil)
		used := NewUsedProviders(nil)
		require.NoError(t, getSessions(csm, used, request{}))
		require.Empty(t, used.ConsistencySkips())
	})

	// Below the block in every case: only what the providers' urls serve differs. Each case is two
	// providers of the same shape.
	for _, tc := range []struct {
		name    string
		urls    []url
		request request
		want    map[string]SkipReason
	}{
		{
			name:    "the add-on on one url and the extension on another: no url for a request of both",
			urls:    []url{{addons: []string{addon}}, {extensions: []string{extension}}},
			request: request{extensions: []string{extension}},
			want:    map[string]SkipReason{},
		},
		{
			name:    "one url serves the add-on and the extension",
			urls:    []url{{addons: []string{addon}, extensions: []string{extension}}, {}},
			request: request{extensions: []string{extension}},
			want:    height,
		},
		{
			name:    "every url with the add-on is restricted to another method",
			urls:    []url{{addons: []string{addon}, methods: []string{"debug_traceTransaction"}}},
			request: request{method: method},
			want:    map[string]SkipReason{},
		},
		{
			name:    "a url with the add-on names the method",
			urls:    []url{{addons: []string{addon}, methods: []string{"debug_traceTransaction", method}}},
			request: request{method: method},
			want:    height,
		},
		{
			name:    "the add-on is on another path's url",
			urls:    []url{{addons: []string{addon}}, {path: v1}},
			request: request{path: &v1},
			want:    map[string]SkipReason{},
		},
		{
			name:    "the add-on is on the request's path",
			urls:    []url{{}, {addons: []string{addon}, path: v1}},
			request: request{path: &v1},
			want:    height,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			csm := build(t, []known{{provider("debug-1", tc.urls...), behindBlock}, {provider("debug-2", tc.urls...), behindBlock}}, nil)
			used := NewUsedProviders(nil)
			require.Error(t, getSessions(csm, used, tc.request))
			require.Equal(t, tc.want, reasons(used))
		})
	}

	// The backup tier sets aside for itself after an epoch reset, and must apply the same rule.
	t.Run("a backup restricted to another method is not on the record, one that names it is", func(t *testing.T) {
		restricted := url{addons: []string{addon}, methods: []string{"debug_traceTransaction"}}
		named := url{addons: []string{addon}, methods: []string{method}}
		csm := build(t, nil, []known{{provider("backup-restricted", restricted), behindBlock}, {provider("backup-named", named), behindBlock}})
		ignored := &ignoredProviders{
			providers:          map[string]struct{}{},
			triedByThisRequest: map[string]struct{}{},
			currentEpoch:       csm.atomicReadCurrentEpoch() - 1,
			requiredBlock:      requiredBlock,
			relayRoute:         newRelayRoute(nil, method),
		}
		_, err := csm.getValidConsumerSessionsWithProviderFromBackupProviderList(context.Background(), 1, ignored, cuForFirstRequest, requiredBlock, addon, nil, ignored.relayRoute, 0, NewUsedProviders(nil))
		require.Error(t, err)
		require.Equal(t, []string{"backup-named"}, ignored.belowRequiredBlock)
	})
}
