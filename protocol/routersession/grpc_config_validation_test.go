package routersession

import (
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

func grpcProvider(chainID, name string, configs ...common.GrpcConfig) *RPCStaticProviderEndpoint {
	provider := &RPCStaticProviderEndpoint{}
	provider.ChainID, provider.ApiInterface, provider.Name = chainID, spectypes.APIInterfaceGrpc, name
	for i, config := range configs {
		provider.NodeUrls = append(provider.NodeUrls, common.NodeUrl{Url: "grpcs://" + name + "-" + string(rune('a'+i)) + ".example:443", GrpcConfig: config})
	}
	return provider
}

// urlsOf lists the urls of verdicts, in their order.
func urlsOf(verdicts []GRPCConfigRefusal) []string {
	urls := []string{}
	for _, verdict := range verdicts {
		urls = append(urls, verdict.URL)
	}
	return urls
}

// The router refuses a gRPC node url whose grpc-config is invalid on its own (MAG-5134), and only
// that url, when its chain keeps a valid static gRPC url to serve from.
func TestGRPCConfigRefusals(t *testing.T) {
	reflection := common.GrpcConfig{}
	file := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "/etc/cosmos.pb"}

	require.Empty(t, GRPCConfigRefusals([]*RPCStaticProviderEndpoint{{
		ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, Name: "evm",
		NodeUrls: []common.NodeUrl{{Url: "https://eth.example", GrpcConfig: common.GrpcConfig{DescriptorSource: "bogus"}}},
	}}, nil), "only gRPC node urls are checked")

	refusals := GRPCConfigRefusals([]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p1",
		common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile},
		common.GrpcConfig{DescriptorSource: "reflect"},
		common.GrpcConfig{ReflectionTimeout: time.Minute},
		reflection,
	)}, []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "backup", common.GrpcConfig{DescriptorSource: "reflect"}, file)})
	require.Equal(t, []string{"grpcs://p1-a.example:443", "grpcs://p1-b.example:443", "grpcs://p1-c.example:443", "grpcs://backup-a.example:443"}, urlsOf(refusals),
		"each invalid url is refused on its own, a backup's too; the valid ones are not")
	require.Contains(t, refusals[0].Reason, "descriptor-set-path is required when descriptor-source is file")
	require.Contains(t, refusals[1].Reason, "invalid gRPC descriptor source")
	require.Contains(t, refusals[2].Reason, "reflection-timeout too long")
}

// A chain's gRPC urls may resolve method definitions differently (MAG-5134): a url shares
// definitions only with the urls that resolve them as it does (ChainDescriptorGroups), so none is
// refused for differing from the others, whatever the tier, the count or the order. These are the
// configs the router used to refuse, each of which started before.
func TestGRPCConfigRefusals_UrlsThatResolveDefinitionsDifferentlyAreAllKept(t *testing.T) {
	reflection := common.GrpcConfig{}
	file := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "/etc/cosmos.pb"}
	hybrid := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid, DescriptorSetPath: "/etc/cosmos.pb"}
	for name, config := range map[string]struct{ static, backup []*RPCStaticProviderEndpoint }{
		"a reflection primary, two file backups": {
			static: []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "primary", reflection)},
			backup: []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "backup", file, file)},
		},
		"a hybrid primary, a default backup": {
			static: []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "primary", hybrid)},
			backup: []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "backup", reflection)},
		},
		"two primaries, reflection and hybrid": {
			static: []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p1", reflection), grpcProvider("COSMOSHUB", "p2", hybrid)},
		},
		"the same, listed the other way round": {
			static: []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p2", hybrid), grpcProvider("COSMOSHUB", "p1", reflection)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, GRPCConfigRefusals(config.static, config.backup))
			require.Empty(t, GRPCConfigWarnings(config.static, config.backup))
		})
	}
}

// A chain every static gRPC url of which is invalid keeps them (MAG-5134): refusing them would
// leave its listener nothing to start with, where the router always started it. Each is warned of,
// is kept, and fails every request before dialing, as before. A backup's invalid url is still refused.
func TestGRPCConfigRefusals_AChainWhoseEveryStaticURLIsInvalidKeepsThem(t *testing.T) {
	invalid := common.GrpcConfig{ReflectionTimeout: time.Minute}
	static := []*RPCStaticProviderEndpoint{grpcProvider("SUI", "p1", invalid), grpcProvider("SUI", "p2", invalid), grpcProvider("COSMOSHUB", "p3", invalid, common.GrpcConfig{})}
	backup := []*RPCStaticProviderEndpoint{grpcProvider("SUI", "backup", invalid, common.GrpcConfig{})}

	require.Equal(t, []string{"grpcs://p3-a.example:443", "grpcs://backup-a.example:443"}, urlsOf(GRPCConfigRefusals(static, backup)),
		"refused where the chain keeps a valid static url, and on a backup")
	warnings := GRPCConfigWarnings(static, backup)
	require.Equal(t, []string{"grpcs://p1-a.example:443", "grpcs://p2-a.example:443"}, urlsOf(warnings), "SUI keeps both")
	require.Contains(t, warnings[0].Reason, "is kept, and fails every request before dialing, as before: reflection-timeout too long")
}

// Hybrid with no descriptor-set-path runs as reflection alone, as the router always ran it (MAG-5134):
// it is warned of, not refused.
func TestGRPCConfigWarnings_HybridWithoutAPathRunsAsReflection(t *testing.T) {
	hybridWithoutPath := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid}
	list := []*RPCStaticProviderEndpoint{grpcProvider("SUI", "p1", hybridWithoutPath), grpcProvider("SUI", "p2", common.GrpcConfig{})}
	require.Empty(t, GRPCConfigRefusals(list, nil), "not refused")
	warnings := GRPCConfigWarnings(list, nil)
	require.Len(t, warnings, 1)
	require.Equal(t, "grpcs://p1-a.example:443", warnings[0].URL)
	require.Contains(t, warnings[0].Reason, "runs as reflection alone")
}

// The refused urls leave their providers; a provider left with none leaves the list.
func TestWithoutGRPCConfigRefusals(t *testing.T) {
	reflection := common.GrpcConfig{}
	invalid := common.GrpcConfig{DescriptorSource: "reflect"}
	mixed := grpcProvider("COSMOSHUB", "mixed", invalid, reflection)
	onlyInvalid := grpcProvider("COSMOSHUB", "only-invalid", invalid)
	clean := grpcProvider("COSMOSHUB", "clean", reflection)
	list := []*RPCStaticProviderEndpoint{mixed, onlyInvalid, clean}

	kept := WithoutGRPCConfigRefusals(list, GRPCConfigRefusals(list, nil))

	require.Len(t, kept, 2)
	require.Equal(t, "mixed", kept[0].Name)
	require.Equal(t, []string{"grpcs://mixed-b.example:443"}, []string{kept[0].NodeUrls[0].Url}, "the valid url stays")
	require.Len(t, mixed.NodeUrls, 2, "the configured provider is not changed")
	require.Same(t, clean, kept[1])
}
