package routersession

import (
	"path/filepath"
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

// The router refuses a gRPC node url whose grpc-config it cannot run as written (MAG-5134): one
// invalid on its own, or one whose descriptor resolution is not the chain's, the one most of its
// valid gRPC urls declare, across providers and tiers. Only that url is refused.
func TestGRPCConfigRefusals(t *testing.T) {
	reflection := common.GrpcConfig{}
	file := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "/etc/cosmos.pb"}
	urlsOf := func(refusals []GRPCConfigRefusal) []string {
		urls := []string{}
		for _, refusal := range refusals {
			urls = append(urls, refusal.URL)
		}
		return urls
	}

	require.Empty(t, GRPCConfigRefusals(
		[]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p1", reflection, common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceReflection})},
		[]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "backup", reflection)},
	), "reflection, spelled out or by default, is one source")
	require.Empty(t, GRPCConfigRefusals(
		[]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p1", file), grpcProvider("SUI", "p2", reflection)},
	), "different chains may use different sources")
	require.Empty(t, GRPCConfigRefusals([]*RPCStaticProviderEndpoint{{
		ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, Name: "evm",
		NodeUrls: []common.NodeUrl{{Url: "https://eth.example", GrpcConfig: common.GrpcConfig{DescriptorSource: "bogus"}}},
	}}), "only gRPC node urls are checked")

	refusals := GRPCConfigRefusals(
		[]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p1", reflection)},
		[]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "backup", file)},
	)
	require.Equal(t, []string{"grpcs://p1-a.example:443", "grpcs://backup-a.example:443"}, urlsOf(refusals),
		"two configs declared equally often: neither is the chain's, and both urls are refused")
	require.Contains(t, refusals[0].Reason, "declare file (/etc/cosmos.pb) (1), reflection (1) equally often")

	refusals = GRPCConfigRefusals([]*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "p1",
		common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile},
		common.GrpcConfig{DescriptorSource: "reflect"},
		common.GrpcConfig{ReflectionTimeout: time.Minute},
		reflection,
	)})
	require.Equal(t, []string{"grpcs://p1-a.example:443", "grpcs://p1-b.example:443", "grpcs://p1-c.example:443"}, urlsOf(refusals),
		"each invalid url is refused on its own; the valid one is not")
	require.Contains(t, refusals[0].Reason, "descriptor-set-path is required when descriptor-source is file")
	require.Contains(t, refusals[1].Reason, "invalid gRPC descriptor source")
	require.Contains(t, refusals[2].Reason, "reflection-timeout too long")
}

// The chain's config is the one most of its urls declare, so which urls are refused does not depend
// on the order the config lists its providers in (MAG-5134).
func TestGRPCConfigRefusals_TheMostDeclaredConfigWinsInEitherOrder(t *testing.T) {
	reflection := common.GrpcConfig{}
	file := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "/etc/cosmos.pb"}
	fileFirst := []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "odd", file), grpcProvider("COSMOSHUB", "a", reflection, reflection)}
	reflectionFirst := []*RPCStaticProviderEndpoint{grpcProvider("COSMOSHUB", "a", reflection, reflection), grpcProvider("COSMOSHUB", "odd", file)}
	for name, list := range map[string][]*RPCStaticProviderEndpoint{"the odd url first": fileFirst, "the odd url last": reflectionFirst} {
		t.Run(name, func(t *testing.T) {
			refusals := GRPCConfigRefusals(list)
			require.Len(t, refusals, 1)
			require.Equal(t, "grpcs://odd-a.example:443", refusals[0].URL, "the url the fewest declare is refused, wherever it sits")
			require.Contains(t, refusals[0].Reason, "differs from the chain's, reflection, which most of its gRPC node urls declare")
		})
	}
}

// Hybrid with no descriptor-set-path runs as reflection alone, as the router always ran it (MAG-5134):
// it is warned of, not refused, and agrees with the chain's reflection urls.
func TestGRPCConfigWarnings_HybridWithoutAPathRunsAsReflection(t *testing.T) {
	hybridWithoutPath := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid}
	list := []*RPCStaticProviderEndpoint{grpcProvider("SUI", "p1", hybridWithoutPath), grpcProvider("SUI", "p2", common.GrpcConfig{})}
	require.Empty(t, GRPCConfigRefusals(list), "not refused, and no disagreement with reflection")
	warnings := GRPCConfigWarnings(list)
	require.Len(t, warnings, 1)
	require.Equal(t, "grpcs://p1-a.example:443", warnings[0].URL)
	require.Contains(t, warnings[0].Reason, "runs as reflection alone")
}

// Two configs that behave the same are one config, so neither is refused (MAG-5134): a reflection url
// that leaves a descriptor-set-path behind, which reflection never reads, beside one with the defaults;
// and one protoset written as a relative and as an absolute path.
func TestGRPCConfigRefusals_ConfigsThatBehaveTheSameAgree(t *testing.T) {
	leftoverPath := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceReflection, DescriptorSetPath: "/etc/old.protoset"}
	require.Empty(t, GRPCConfigRefusals([]*RPCStaticProviderEndpoint{
		grpcProvider("SUI", "p1", common.GrpcConfig{}),
		grpcProvider("SUI", "p2", leftoverPath),
	}), "reflection reads no descriptor set")

	dir := t.TempDir()
	t.Chdir(dir)
	absolute := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: filepath.Join(dir, "x.protoset")}
	relative := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "./x.protoset"}
	require.Empty(t, GRPCConfigRefusals([]*RPCStaticProviderEndpoint{
		grpcProvider("COSMOSHUB", "p1", absolute),
		grpcProvider("COSMOSHUB", "p2", relative),
	}), "one protoset, written two ways")
}

// The refused urls leave their providers; a provider left with none leaves the list.
func TestWithoutGRPCConfigRefusals(t *testing.T) {
	reflection := common.GrpcConfig{}
	invalid := common.GrpcConfig{DescriptorSource: "reflect"}
	mixed := grpcProvider("COSMOSHUB", "mixed", invalid, reflection)
	onlyInvalid := grpcProvider("COSMOSHUB", "only-invalid", invalid)
	clean := grpcProvider("COSMOSHUB", "clean", reflection)
	list := []*RPCStaticProviderEndpoint{mixed, onlyInvalid, clean}

	kept := WithoutGRPCConfigRefusals(list, GRPCConfigRefusals(list))

	require.Len(t, kept, 2)
	require.Equal(t, "mixed", kept[0].Name)
	require.Equal(t, []string{"grpcs://mixed-b.example:443"}, []string{kept[0].NodeUrls[0].Url}, "the valid url stays")
	require.Len(t, mixed.NodeUrls, 2, "the configured provider is not changed")
	require.Same(t, clean, kept[1])
}
